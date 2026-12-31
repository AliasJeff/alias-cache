use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::{Bytes, BytesMut};
use serde::{Deserialize, Serialize};

use crate::collections::{
    ArrayHash, ArraySet, DeterministicRng, LexBound, ScoreBound, ScoreChange, SetCombine,
    SortedSet, SortedSetMode,
};
use crate::error::{Error, Result};
use crate::protocol::{Frame, Request, Resp2MapEncoding, format_double};

mod bitmap;
mod bloom;
mod hash;
mod list;
mod scan;
mod set;
mod sorted_set;
mod stream;
#[cfg(test)]
mod tests;

use bitmap::{BitLogic, compute_bitop, syntax_error_frame};
use bloom::{
    BLOOM_LAYER_BYTES, BLOOM_TIGHTENING, BloomLayer, DEFAULT_BLOOM_EXPANSION, NOT_FOUND, oom_frame,
};
use list::{normalize_list_index, normalize_list_range, remove_list_elements};
pub(crate) use scan::glob_match;
use scan::{ScanOrder, ScanTarget};
use set::combine_sets;
use sorted_set::{format_score, parse_score, score_as_f64, score_frame, sorted_set_head};
use stream::{stream_entry_bytes, stream_parts_mut};

pub type ClientRequestId = u128;

const CLIENT_RESULT_CACHE_CAPACITY: usize = 4_096;

/// Timers one expiry sweep may look at. A sweep runs inside apply, where
/// every read and write waits for it, so a mass expiry is reclaimed a slice
/// at a time: a thousand timers is well under a millisecond.
pub(crate) const EXPIRY_SWEEP_SLICE: usize = 1_000;

const WRONG_TYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

const OVERFLOW: &str = "ERR increment or decrement would overflow";
const NOT_A_NUMBER: &str = "ERR resulting score is not a number (NaN)";

/// The fields of one stream entry, in the order XADD gave them.
type StreamFields = Vec<(Bytes, Bytes)>;
/// Entries of one stream, by ID.
type StreamEntries = BTreeMap<(u64, u64), StreamFields>;
/// One entry of a range walk: its ID and its fields.
type StreamEntryRef<'a> = (&'a (u64, u64), &'a StreamFields);

/// Where an XREAD starts in a stream.
#[derive(Clone, Copy)]
enum XReadCursor {
    After((u64, u64)),
    /// `$`: only what is added after the read.
    Tail,
    /// `+`: the newest entry alone.
    Latest,
}

/// Commands whose execution only reads replicated state.
///
/// The pipeline layer uses this to order reads after preceding writes on the
/// same connection without serializing independent writes. It must stay in
/// sync with `prepare_request_inner`: a write command missing here would let
/// a read observe a stale value, and a read command listed here would only
/// lose concurrency, never correctness.
pub fn is_replicated_write(command: &[u8]) -> bool {
    command_spec(command).is_some_and(|(_, _, _, write)| *write)
}

/// The table row for a command name, matched case-insensitively.
fn command_spec(command: &[u8]) -> Option<&'static (&'static [u8], usize, usize, bool)> {
    COMMANDS
        .iter()
        .find(|(name, ..)| command.eq_ignore_ascii_case(name))
}

/// Which arguments of a command name keys.
#[derive(Debug, Eq, PartialEq)]
pub enum RequestKeys {
    /// These keys, and no others.
    Named(Vec<Bytes>),
    /// The command reads or writes whatever keys there are.
    EveryKey,
}

/// The keys a command names, laid out the way Redis's key specifications
/// lay them out. `None` for a command the state machine does not have; a
/// command there is no key where a key should be is left to fail its own
/// arity check.
pub fn request_keys(arguments: &[Bytes]) -> Option<RequestKeys> {
    let command = arguments.first()?;
    command_spec(command)?;
    let name = command.to_ascii_uppercase();
    let rest = &arguments[1..];
    let named = |keys: Vec<Bytes>| Some(RequestKeys::Named(keys));
    match name.as_slice() {
        b"KEYS" | b"DBSIZE" | b"FLUSHALL" | b"FLUSHDB" | b"SCAN" => Some(RequestKeys::EveryKey),
        b"PING" | b"ECHO" => named(Vec::new()),
        b"DEL" | b"UNLINK" | b"EXISTS" | b"MGET" => named(rest.to_vec()),
        // Every set named, the destination of a store first.
        b"SDIFF" | b"SINTER" | b"SUNION" | b"SDIFFSTORE" | b"SINTERSTORE" | b"SUNIONSTORE" => {
            named(rest.to_vec())
        }
        b"RENAME" | b"RENAMENX" => named(rest.iter().take(2).cloned().collect()),
        // BITOP AND dest source...: the operation is not one.
        b"BITOP" => named(rest.iter().skip(1).cloned().collect()),
        b"MSET" => named(
            rest.chunks(2)
                .filter_map(|pair| pair.first().cloned())
                .collect(),
        ),
        b"XREAD" => {
            let Some(streams) = rest
                .iter()
                .position(|argument| argument.eq_ignore_ascii_case(b"STREAMS"))
            else {
                return named(Vec::new());
            };
            let after = &rest[streams + 1..];
            named(after[..after.len() / 2].to_vec())
        }
        _ => named(rest.first().cloned().into_iter().collect()),
    }
}

/// The argument counts a command takes, at least and at most, the way its
/// table row gives them. `None` for a command the state machine does not
/// have.
pub fn command_arity(command: &[u8]) -> Option<(usize, usize)> {
    command_spec(command).map(|(_, min_args, max_args, _)| (*min_args, *max_args))
}

/// Whether a write is safe to combine into a bounded batch RPC.
///
/// SET GET, GETSET and list pops may return values that are much larger
/// than their request. They stay on the single-request path so one batch cannot exceed
/// the bounded Raft response frame because of stored data.
pub fn is_batchable_write(command: &[u8], _request: &Request) -> bool {
    if !is_replicated_write(command) {
        return false;
    }
    if [b"LPOP".as_slice(), b"RPOP", b"GETSET"]
        .iter()
        .any(|name| command.eq_ignore_ascii_case(name))
    {
        return false;
    }
    if command.eq_ignore_ascii_case(b"SET") && request_has_set_get_option(_request) {
        return false;
    }
    true
}

fn request_has_set_get_option(request: &Request) -> bool {
    let Request::Command(arguments) = request;
    arguments
        .iter()
        .skip(3)
        .any(|argument| argument.eq_ignore_ascii_case(b"GET"))
}

pub fn batch_request_has_unique_keys(command: &[u8], request: &Request) -> bool {
    if !command.eq_ignore_ascii_case(b"DEL") && !command.eq_ignore_ascii_case(b"UNLINK") {
        return true;
    }
    let Request::Command(arguments) = request;
    let mut keys = BTreeSet::new();
    !arguments
        .iter()
        .skip(1)
        .any(|key| !keys.insert(key.as_ref()))
}

pub fn batchable_write_has_bounded_response(command: &[u8], request: &Request) -> bool {
    if !is_batchable_write(command, request) {
        return false;
    }
    if !batch_request_has_unique_keys(command, request) {
        return false;
    }
    true
}

/// Argument-count bounds for one command, counted with the command name.
const ANY_ARGS: usize = usize::MAX;

/// One row per command the state machine dispatches: the argument-count
/// bounds checked before any executor indexes into the arguments, and
/// whether the command writes. The write flag is the single source for
/// pipeline routing: a command cannot become dispatchable without being
/// classified here.
const COMMANDS: &[(&[u8], usize, usize, bool)] = &[
    (b"GET", 2, 2, false),
    (b"SET", 3, ANY_ARGS, true),
    (b"DEL", 2, ANY_ARGS, true),
    (b"UNLINK", 2, ANY_ARGS, true),
    (b"EXISTS", 2, ANY_ARGS, false),
    (b"KEYS", 2, 2, false),
    (b"RENAME", 3, 3, true),
    (b"RENAMENX", 3, 3, true),
    (b"MGET", 2, ANY_ARGS, false),
    (b"MSET", 3, ANY_ARGS, true),
    (b"INCRBY", 3, 3, true),
    (b"INCR", 2, 2, true),
    (b"DECR", 2, 2, true),
    (b"DECRBY", 3, 3, true),
    (b"SETEX", 4, 4, true),
    (b"SETNX", 3, 3, true),
    (b"APPEND", 3, 3, true),
    (b"GETSET", 3, 3, true),
    (b"PSETEX", 4, 4, true),
    (b"STRLEN", 2, 2, false),
    (b"GETRANGE", 4, 4, false),
    (b"SUBSTR", 4, 4, false),
    (b"SETBIT", 4, 4, true),
    (b"GETBIT", 3, 3, false),
    (b"BITCOUNT", 2, 5, false),
    (b"BITPOS", 3, 6, false),
    (b"BITOP", 4, ANY_ARGS, true),
    (b"BF.RESERVE", 4, 7, true),
    (b"BF.ADD", 3, 3, true),
    (b"BF.MADD", 3, ANY_ARGS, true),
    (b"BF.INSERT", 4, ANY_ARGS, true),
    (b"BF.EXISTS", 3, 3, false),
    (b"BF.MEXISTS", 3, ANY_ARGS, false),
    (b"BF.INFO", 2, 3, false),
    (b"BF.CARD", 2, 2, false),
    (b"BF.SCANDUMP", 3, 3, false),
    (b"BF.LOADCHUNK", 4, 4, true),
    (b"XADD", 5, ANY_ARGS, true),
    (b"XLEN", 2, 2, false),
    (b"XRANGE", 4, ANY_ARGS, false),
    (b"XREVRANGE", 4, ANY_ARGS, false),
    (b"XREAD", 4, ANY_ARGS, false),
    (b"XDEL", 3, ANY_ARGS, true),
    (b"XTRIM", 4, 7, true),
    (b"HSET", 4, ANY_ARGS, true),
    (b"HMSET", 4, ANY_ARGS, true),
    (b"HSETNX", 4, 4, true),
    (b"HINCRBY", 4, 4, true),
    (b"HDEL", 3, ANY_ARGS, true),
    (b"HGET", 3, 3, false),
    (b"HMGET", 3, ANY_ARGS, false),
    (b"HGETALL", 2, 2, false),
    (b"HKEYS", 2, 2, false),
    (b"HVALS", 2, 2, false),
    (b"HLEN", 2, 2, false),
    (b"HEXISTS", 3, 3, false),
    (b"LPUSH", 3, ANY_ARGS, true),
    (b"RPUSH", 3, ANY_ARGS, true),
    (b"LPOP", 2, 3, true),
    (b"RPOP", 2, 3, true),
    (b"LINDEX", 3, 3, false),
    (b"LPOS", 3, 9, false),
    (b"LRANGE", 4, 4, false),
    (b"LLEN", 2, 2, false),
    (b"LREM", 4, 4, true),
    (b"LSET", 4, 4, true),
    (b"LTRIM", 4, 4, true),
    (b"SADD", 3, ANY_ARGS, true),
    (b"SREM", 3, ANY_ARGS, true),
    (b"SPOP", 2, ANY_ARGS, true),
    (b"SRANDMEMBER", 2, ANY_ARGS, false),
    (b"HRANDFIELD", 2, ANY_ARGS, false),
    (b"SMEMBERS", 2, 2, false),
    (b"SISMEMBER", 3, 3, false),
    (b"SCARD", 2, 2, false),
    (b"SDIFF", 2, ANY_ARGS, false),
    (b"SINTER", 2, ANY_ARGS, false),
    (b"SUNION", 2, ANY_ARGS, false),
    (b"SINTERSTORE", 3, ANY_ARGS, true),
    (b"SUNIONSTORE", 3, ANY_ARGS, true),
    (b"SDIFFSTORE", 3, ANY_ARGS, true),
    (b"ZADD", 4, ANY_ARGS, true),
    (b"ZINCRBY", 4, 4, true),
    (b"ZREM", 3, ANY_ARGS, true),
    (b"ZSCORE", 3, 3, false),
    (b"ZCARD", 2, 2, false),
    (b"ZRANGE", 4, ANY_ARGS, false),
    (b"ZRANGEBYSCORE", 4, ANY_ARGS, false),
    (b"ZREVRANGEBYSCORE", 4, ANY_ARGS, false),
    (b"ZCOUNT", 4, 4, false),
    (b"ZPOPMIN", 2, ANY_ARGS, true),
    (b"ZPOPMAX", 2, ANY_ARGS, true),
    (b"ZREVRANGE", 4, ANY_ARGS, false),
    (b"ZRANK", 3, 3, false),
    (b"ZREVRANK", 3, 3, false),
    (b"TYPE", 2, 2, false),
    (b"DBSIZE", 1, 1, false),
    (b"FLUSHALL", 1, ANY_ARGS, true),
    (b"FLUSHDB", 1, ANY_ARGS, true),
    (b"SCAN", 2, ANY_ARGS, false),
    (b"HSCAN", 3, ANY_ARGS, false),
    (b"SSCAN", 3, ANY_ARGS, false),
    (b"ZSCAN", 3, ANY_ARGS, false),
    (b"PEXPIRE", 3, 5, true),
    (b"EXPIRE", 3, 5, true),
    (b"PEXPIREAT", 3, 5, true),
    (b"EXPIREAT", 3, 5, true),
    (b"TTL", 2, 2, false),
    (b"PTTL", 2, 2, false),
    (b"PERSIST", 2, 2, true),
    // Connection replies, queueable inside MULTI.
    (b"PING", 1, 2, false),
    (b"ECHO", 2, 2, false),
];

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Value {
    String(Bytes),
    Stream {
        /// Fields are an ordered list, not a map: duplicate field names
        /// are kept, in the order XADD gave them.
        entries: StreamEntries,
        last_id: (u64, u64),
    },
    BloomFilter {
        bits: Bytes,
        hash_count: u8,
        inserted: u64,
    },
    Hash(Box<ArrayHash>),
    List(VecDeque<Bytes>),
    Set(Box<ArraySet>),
    SortedSet(Box<SortedSet>),
    /// A RedisBloom-style scalable filter. `BloomFilter` above is the
    /// layout filters written before it had: those still load and answer.
    ScalableBloom(Box<ScalableBloom>),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Operation {
    Client {
        request_id: ClientRequestId,
        operation: Box<Operation>,
    },
    Set {
        key: Bytes,
        value: Bytes,
    },
    SetWithExpiration {
        key: Bytes,
        value: Bytes,
        expire_at: Option<u64>,
        write_time: u64,
        only_if_exists: bool,
        only_if_missing: bool,
        keep_ttl: bool,
        return_previous: bool,
    },
    MultiSet {
        pairs: Vec<(Bytes, Bytes)>,
    },
    HashSet {
        key: Bytes,
        fields: Vec<(Bytes, Bytes)>,
        return_simple: bool,
    },
    HashDelete {
        key: Bytes,
        fields: Vec<Bytes>,
    },
    HashSetNx {
        key: Bytes,
        field: Bytes,
        value: Bytes,
    },
    HashIncrement {
        key: Bytes,
        field: Bytes,
        increment: i64,
    },
    SortedSetIncrement {
        key: Bytes,
        member: Bytes,
        increment: i64,
    },
    ListPush {
        key: Bytes,
        elements: Vec<Bytes>,
        left: bool,
    },
    ListPop {
        key: Bytes,
        count: Option<u64>,
        left: bool,
    },
    ListRemove {
        key: Bytes,
        count: i64,
        element: Bytes,
    },
    ListSet {
        key: Bytes,
        index: i64,
        value: Bytes,
    },
    ListTrim {
        key: Bytes,
        start: i64,
        stop: i64,
    },
    SetAdd {
        key: Bytes,
        members: Vec<Bytes>,
    },
    SetRemove {
        key: Bytes,
        members: Vec<Bytes>,
    },
    SortedSetAdd {
        key: Bytes,
        entries: Vec<(Bytes, i64)>,
    },
    SortedSetRemove {
        key: Bytes,
        members: Vec<Bytes>,
    },
    Increment {
        key: Bytes,
        increment: i64,
    },
    Append {
        key: Bytes,
        suffix: Bytes,
    },
    BitmapSet {
        key: Bytes,
        offset: u64,
        bit: bool,
    },
    BloomReserve {
        key: Bytes,
        error_rate_numerator: u32,
        capacity: u64,
    },
    BloomAdd {
        key: Bytes,
        item: Bytes,
    },
    StreamAdd {
        key: Bytes,
        /// `None` ms/seq means auto-ID from the staged logical clock.
        id: Option<(u64, u64)>,
        fields: Vec<(Bytes, Bytes)>,
    },
    StreamDelete {
        key: Bytes,
        ids: Vec<(u64, u64)>,
    },
    StreamTrim {
        key: Bytes,
        max_len: u64,
    },
    BitmapOp {
        operation: Bytes,
        dest: Bytes,
        sources: Vec<Bytes>,
    },
    Delete {
        keys: Vec<Bytes>,
    },
    Expire {
        key: Bytes,
        expire_at: u64,
        write_time: u64,
    },
    ExpireSeconds {
        key: Bytes,
        expire_at: u64,
        write_time: u64,
    },
    Persist {
        key: Bytes,
        write_time: u64,
    },
    AdvanceTime {
        write_time: u64,
    },
    /// Leader-initiated expiry sweep: carries the leader's clock so every
    /// replica advances deterministically, and the apply unlinks all keys
    /// whose TTL the wheel reports due. One consensus entry per sweep,
    /// regardless of how many keys expire.
    ExpireSweep {
        write_time: u64,
    },
    Transaction {
        operations: Vec<Operation>,
        write_time: u64,
        /// WATCH optimistic-lock expectations: the per-key version the client
        /// observed before queuing the transaction. Apply aborts the whole
        /// transaction (replying Null) when any key's live version differs.
        watch_expectations: Vec<(Bytes, Option<u64>)>,
    },
    /// SPOP: deterministic-random removal. The seed (the leader's logical
    /// clock at prepare) rides inside the operation, so every replica
    /// resolves the same members from the identical member array at O(1)
    /// per pop. Kept last: bincode encodes variants by index, and the
    /// established order of the older variants must never shift.
    SetPop {
        key: Bytes,
        count: Option<u64>,
        write_time: u64,
    },
    ClientBatch {
        request_id: ClientRequestId,
        request: Request,
        write_time: u64,
        /// Captured from the leader so every replica applies the same OOM
        /// admission decision even if local runtime configuration differs.
        /// Each entry is evaluated against the state at its actual log position.
        max_memory: Option<u64>,
        max_batch_memory: u64,
    },
    /// One queued command of a MULTI/EXEC transaction. Like a batch item it
    /// runs inside apply on every replica, against the state at this log
    /// position: reads and state-dependent errors are seen at commit time.
    /// Kept last: bincode encodes variants by index and older entries must
    /// keep decoding.
    Request {
        request: Request,
    },
    /// XADD with everything that applies with it. `id` is `None` for `*`,
    /// `Some((ms, None))` for `ms-*`, `Some((ms, Some(seq)))` otherwise.
    /// `StreamAdd` stays for entries written before XADD had options.
    StreamAppend {
        key: Bytes,
        id: Option<(u64, Option<u64>)>,
        fields: Vec<(Bytes, Bytes)>,
        /// Reply nil and touch nothing when the key does not exist.
        no_create: bool,
        /// Trim applied right after the append.
        trim: Option<StreamTrim>,
    },
    /// XTRIM with either strategy.
    StreamTrimTo {
        key: Bytes,
        trim: StreamTrim,
    },
    /// BF.RESERVE.
    BloomCreate {
        key: Bytes,
        spec: BloomSpec,
    },
    /// BF.ADD, BF.MADD and BF.INSERT: add every item, creating the filter
    /// from `create` when the key is missing. BF.ADD alone wants a single
    /// integer back, hence `single`.
    BloomAddMany {
        key: Bytes,
        items: Vec<Bytes>,
        create: Option<BloomSpec>,
        single: bool,
    },
    /// BF.LOADCHUNK.
    BloomLoadChunk {
        key: Bytes,
        iterator: i64,
        data: Bytes,
    },
    /// SETNX: its reply is 1 or 0, which SET NX cannot say.
    SetIfMissing {
        key: Bytes,
        value: Bytes,
    },
    /// GETSET: the old value is the reply.
    GetSet {
        key: Bytes,
        value: Bytes,
    },
    /// RENAME, and RENAMENX when `only_if_missing`.
    Rename {
        key: Bytes,
        to: Bytes,
        only_if_missing: bool,
    },
    /// FLUSHALL and FLUSHDB: there is one keyspace here, so both drop it.
    Flush,
    /// ZADD with NX, XX, GT, LT or CH. `SortedSetAdd` stays for entries
    /// written before the flags.
    SortedSetUpsert {
        key: Bytes,
        entries: Vec<(Bytes, i64)>,
        mode: SortedSetMode,
        /// CH: the reply counts the scores that moved too.
        count_changes: bool,
    },
    /// ZPOPMIN and ZPOPMAX: the `greatest` scored members go.
    SortedSetPop {
        key: Bytes,
        count: Option<u64>,
        greatest: bool,
    },
    /// SDIFFSTORE, SINTERSTORE and SUNIONSTORE, combined at apply.
    SetStore {
        dest: Bytes,
        sources: Vec<Bytes>,
        combine: SetCombine,
    },
}

/// The filter to create when a bloom key is missing.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BloomSpec {
    /// As its `f64` bits, so the struct stays comparable.
    error_rate: u64,
    capacity: u64,
    expansion: u32,
    non_scaling: bool,
}

/// How a trim decides which entries go.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TrimStrategy {
    /// Keep at most this many newest entries.
    MaxLen(u64),
    /// Drop every entry older than this ID.
    MinId((u64, u64)),
}

/// A trim, and for the `~` form how many of the oldest entries it may look
/// at. Exact trimming looks at all of them.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct StreamTrim {
    pub strategy: TrimStrategy,
    pub budget: Option<u64>,
}

impl Operation {
    pub fn write_time(&self) -> u64 {
        match self {
            Self::Client { operation, .. } => operation.write_time(),
            Self::ClientBatch { write_time, .. } => *write_time,
            Self::SetWithExpiration { write_time, .. }
            | Self::Expire { write_time, .. }
            | Self::ExpireSeconds { write_time, .. }
            | Self::ExpireSweep { write_time }
            | Self::SetPop { write_time, .. }
            | Self::Persist { write_time, .. } => *write_time,
            Self::Set { .. }
            | Self::MultiSet { .. }
            | Self::HashSet { .. }
            | Self::HashDelete { .. }
            | Self::HashSetNx { .. }
            | Self::HashIncrement { .. }
            | Self::SortedSetIncrement { .. }
            | Self::ListPush { .. }
            | Self::ListPop { .. }
            | Self::ListRemove { .. }
            | Self::ListSet { .. }
            | Self::ListTrim { .. }
            | Self::SetAdd { .. }
            | Self::SetRemove { .. }
            | Self::SortedSetAdd { .. }
            | Self::SortedSetRemove { .. }
            | Self::Increment { .. }
            | Self::Append { .. }
            | Self::BitmapSet { .. }
            | Self::BitmapOp { .. }
            | Self::BloomReserve { .. }
            | Self::BloomAdd { .. }
            | Self::BloomCreate { .. }
            | Self::BloomAddMany { .. }
            | Self::BloomLoadChunk { .. }
            | Self::StreamAdd { .. }
            | Self::StreamDelete { .. }
            | Self::StreamTrim { .. }
            | Self::StreamAppend { .. }
            | Self::StreamTrimTo { .. }
            | Self::Delete { .. }
            | Self::SetIfMissing { .. }
            | Self::GetSet { .. }
            | Self::Rename { .. }
            | Self::Flush
            | Self::SortedSetUpsert { .. }
            | Self::SortedSetPop { .. }
            | Self::SetStore { .. } => 0,
            Self::AdvanceTime { write_time } => *write_time,
            Self::Transaction { write_time, .. } => *write_time,
            Self::Request { .. } => 0,
        }
    }

    fn keys(&self) -> &[Bytes] {
        match self {
            Self::Delete { keys } => keys,
            Self::Client { .. }
            | Self::ClientBatch { .. }
            | Self::Set { .. }
            | Self::SetWithExpiration { .. }
            | Self::MultiSet { .. }
            | Self::HashSet { .. }
            | Self::HashDelete { .. }
            | Self::HashSetNx { .. }
            | Self::HashIncrement { .. }
            | Self::SortedSetIncrement { .. }
            | Self::ListPush { .. }
            | Self::ListPop { .. }
            | Self::ListRemove { .. }
            | Self::ListSet { .. }
            | Self::ListTrim { .. }
            | Self::SetAdd { .. }
            | Self::SetRemove { .. }
            | Self::SortedSetAdd { .. }
            | Self::SortedSetRemove { .. }
            | Self::Increment { .. }
            | Self::Append { .. }
            | Self::BitmapSet { .. }
            | Self::BitmapOp { .. }
            | Self::BloomReserve { .. }
            | Self::BloomAdd { .. }
            | Self::BloomCreate { .. }
            | Self::BloomAddMany { .. }
            | Self::BloomLoadChunk { .. }
            | Self::StreamAdd { .. }
            | Self::StreamDelete { .. }
            | Self::StreamTrim { .. }
            | Self::StreamAppend { .. }
            | Self::StreamTrimTo { .. }
            | Self::Expire { .. }
            | Self::ExpireSeconds { .. }
            | Self::Persist { .. }
            | Self::AdvanceTime { .. }
            | Self::ExpireSweep { .. }
            | Self::SetPop { .. }
            | Self::Transaction { .. }
            | Self::SetIfMissing { .. }
            | Self::GetSet { .. }
            | Self::Rename { .. }
            | Self::Flush
            | Self::SortedSetUpsert { .. }
            | Self::SortedSetPop { .. }
            | Self::SetStore { .. }
            | Self::Request { .. } => &[],
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ApplyResult {
    Response(Frame),
    NoResponse,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct StateMachine {
    /// A hash map (not a BTreeMap): apply, reads, and writes are all
    /// point operations, and the one whole-keyset iteration (SCAN) walks
    /// its own order, `scan_index`. O(1) point access, like every hot
    /// path here.
    values: HashMap<Bytes, Entry>,
    /// SCAN's order over the keys, built by the first SCAN and mended as
    /// keys come and go. Derived from `values`, so it is not serialized.
    #[serde(skip, default)]
    scan_order: ScanOrder,

    /// Best-effort live payload size in bytes, maintained incrementally.
    /// Skipped by serde and recomputed after recovery; it excludes BTreeMap
    /// and queue structural overhead.
    #[serde(skip, default)]
    memory_bytes: u64,
    /// Write rejection threshold; `None` disables the check.
    #[serde(skip, default)]
    max_memory: Option<u64>,
    logical_time: u64,
    /// Clock carried by replicated entries only. While applying, this is the
    /// clock every expiry check and timestamp sees: it is a pure function of
    /// the log, so leader and followers compute identical results even though
    /// the leader's own `logical_time` runs ahead between prepare and apply.
    /// Not serialized: a recovered state starts with both clocks equal.
    #[serde(skip, default)]
    replicated_time: u64,
    /// Idempotency cache: request_id → response for client retries.
    /// A plain HashMap: every touch on the write path (prepare-time dedup
    /// get, apply-time dedup get, cache insert, eviction) is a point
    /// operation, matching the values map's O(1) model.
    client_results: HashMap<ClientRequestId, Frame>,
    /// Insertion order backing FIFO eviction of `client_results`. IDs are
    /// near-monotonic (timestamp-prefixed), so deque order ≈ id order.
    /// Skipped by serde; rebuilt lazily from the restored keys after a
    /// snapshot recovery.
    #[serde(skip, default)]
    client_results_order: std::collections::VecDeque<ClientRequestId>,
    /// Monotonic source of WATCH versions: one global counter, never a
    /// per-key count, so a deleted and recreated key always looks changed
    /// to a client that watched it. Occupies the slot of a retired dedup
    /// field, which is what keeps existing snapshots loading.
    version_clock: u128,
    /// Latest wall-clock time a read path has seen. Expiry checks outside
    /// apply take it on top of the logical clock, so a key whose TTL passed
    /// disappears from reads at once instead of when the next replicated
    /// entry happens to carry the new time.
    #[serde(skip, default)]
    observed_now: ObservedNow,
    /// Set while `apply` runs: apply must see the replicated clock alone.
    #[serde(skip, default)]
    applying: bool,
    /// Hierarchical timing wheel tracking keys with a TTL. Not replicated:
    /// expire_at rides inside the replicated entries, so every replica
    /// rebuilds equivalent timers locally; the wheel only schedules the
    /// physical unlink (memory reclamation), which reads never observe
    /// because expiry is enforced lazily on access.
    #[serde(skip, default)]
    expiry_wheel: crate::timer_wheel::TimerWheel,
    /// Streams the operation being applied appended to. Drained by the raft
    /// layer after each apply to wake blocked XREADs.
    #[serde(skip, default)]
    stream_appends: Vec<Bytes>,
}

fn request_memory_bytes(request: &Request) -> u64 {
    let Request::Command(arguments) = request;
    arguments
        .iter()
        .skip(1)
        .map(|argument| argument.len() as u64)
        .sum()
}

/// A RedisBloom-style scalable filter: layers that grow as they fill. A
/// lookup asks every layer; an add goes to the newest, which is replaced
/// by a larger one once full.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScalableBloom {
    layers: Vec<BloomLayer>,
    /// Items the filter judged new over its lifetime.
    items: u64,
    /// How many times larger each new layer is than the one before.
    growth: u32,
    /// Never add layers: adding to a full filter fails instead.
    non_scaling: bool,
}

/// Approximate payload size of one live entry, excluding tree overhead.
/// How many digits a counter gains from one step: none when the step
/// overflows, since then nothing is written.
fn digit_growth(current: i64, increment: i64) -> u64 {
    current.checked_add(increment).map_or(0, |total| {
        total
            .to_string()
            .len()
            .saturating_sub(current.to_string().len()) as u64
    })
}

fn entry_size(key: &Bytes, entry: &Entry) -> u64 {
    let value_size = match &entry.value {
        Value::String(bytes) => bytes.len() as u64,
        Value::BloomFilter { bits, .. } => bits.len() as u64 + 8,
        Value::ScalableBloom(bloom) => {
            bloom.bitmap_bytes() as u64 + 8 + BLOOM_LAYER_BYTES * bloom.layers.len() as u64
        }
        Value::Stream { entries, .. } => entries
            .values()
            .map(|fields| stream_entry_bytes(fields))
            .sum(),
        Value::Hash(map) => map
            .iter()
            .map(|(field, value)| (field.len() + value.len()) as u64)
            .sum(),
        Value::List(list) => list.iter().map(|bytes| bytes.len() as u64).sum(),
        Value::Set(set) => set.iter().map(|bytes| bytes.len() as u64).sum(),
        Value::SortedSet(sorted_set) => sorted_set
            .iter()
            .map(|(member, _)| member.len() as u64 + 8)
            .sum(),
    };
    key.len() as u64 + value_size
}

/// Equality ignores derived bookkeeping: the memory counter is recomputed
/// after recovery and the limit is runtime configuration, so two state
/// machines with identical replicated content are equal.
impl PartialEq for StateMachine {
    fn eq(&self, other: &Self) -> bool {
        self.values == other.values
            && self.logical_time == other.logical_time
            && self.client_results == other.client_results
    }
}

impl Eq for StateMachine {}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Entry {
    value: Value,
    expire_at: Option<u64>,
    /// Modification stamp backing WATCH optimistic locking. It comes from
    /// the state's global `version_clock`, so it never repeats.
    version: u64,
}

/// Wall-clock observation for read paths. A clone starts empty: it only
/// colors what one node's own reads show, never replicated state.
#[derive(Debug, Default)]
struct ObservedNow(AtomicU64);

impl Clone for ObservedNow {
    fn clone(&self) -> Self {
        Self(AtomicU64::new(0))
    }
}

impl PartialEq for ObservedNow {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for ObservedNow {}

impl Entry {
    fn expired_at(&self, now: u64) -> bool {
        self.expire_at.is_some_and(|expire_at| expire_at <= now)
    }
}

impl StateMachine {
    /// Apply one replicated entry. For the duration of the call the visible
    /// clock is the replicated one (see `replicated_time`); the node's own
    /// clock is restored afterwards and never falls behind it.
    pub fn apply(&mut self, operation: Operation) -> ApplyResult {
        std::mem::swap(&mut self.logical_time, &mut self.replicated_time);
        self.applying = true;
        self.stream_appends.clear();
        let result = self.apply_inner(operation);
        self.applying = false;
        std::mem::swap(&mut self.logical_time, &mut self.replicated_time);
        self.logical_time = self.logical_time.max(self.replicated_time);
        result
    }

    /// The state as a snapshot stores it: with the replicated clock, so the
    /// bytes depend on the log alone and not on which node built it.
    pub fn for_snapshot(mut self) -> Self {
        self.logical_time = self.replicated_time;
        self
    }

    /// The clock replicated entries have carried so far.
    pub fn replicated_clock(&self) -> u64 {
        self.replicated_time
    }

    /// Call once after a state is loaded from a snapshot: both clocks start
    /// from the stored value.
    pub fn finish_recovery(&mut self) {
        self.replicated_time = self.logical_time;
    }

    /// The live entry of a key, expired ones counting as absent.
    fn live_entry(&self, key: &Bytes) -> Option<&Entry> {
        self.values.get(key).filter(|entry| !self.is_expired(entry))
    }

    /// Growth of a write that brings `incoming` bytes of elements to a key:
    /// nothing for the key when it already holds that type, the key itself
    /// when it is new, and whatever a value of another type frees when it
    /// is replaced.
    fn collection_growth(
        &self,
        key: &Bytes,
        incoming: u64,
        same_type: impl Fn(&Value) -> bool,
    ) -> u64 {
        match self.live_entry(key) {
            Some(entry) if same_type(&entry.value) => incoming,
            Some(entry) => (key.len() as u64 + incoming).saturating_sub(entry_size(key, entry)),
            None => key.len() as u64 + incoming,
        }
    }

    /// Bytes a write would add to the store: what it brings in on top of
    /// what it replaces or frees. The memory gate looks at this, so a write
    /// that rewrites in place, shrinks a value, or only removes passes at
    /// the limit. An upper bound, never an underestimate.
    fn memory_growth(&self, operation: &Operation) -> u64 {
        let is_string = |value: &Value| matches!(value, Value::String(_));
        match operation {
            Operation::Client { operation, .. } => self.memory_growth(operation),
            Operation::Transaction { operations, .. } => operations
                .iter()
                .map(|operation| self.memory_growth(operation))
                .sum(),
            Operation::Set { key, value }
            | Operation::SetWithExpiration { key, value, .. }
            | Operation::GetSet { key, value } => {
                ((key.len() + value.len()) as u64).saturating_sub(self.live_size(key))
            }
            Operation::SetIfMissing { key, value } => match self.live_entry(key) {
                Some(_) => 0,
                None => (key.len() + value.len()) as u64,
            },
            Operation::MultiSet { pairs } => {
                // The last value for a key is the one that lands.
                let latest: BTreeMap<&Bytes, &Bytes> =
                    pairs.iter().map(|(key, value)| (key, value)).collect();
                latest
                    .iter()
                    .map(|(key, value)| {
                        ((key.len() + value.len()) as u64).saturating_sub(self.live_size(key))
                    })
                    .sum()
            }
            Operation::Append { key, suffix } => {
                self.collection_growth(key, suffix.len() as u64, is_string)
            }
            // A counter grows by the digits the sum has over the ones it has.
            Operation::Increment { key, increment } => {
                let fresh = u64::from(self.live_entry(key).is_none());
                key.len() as u64 * fresh
                    + digit_growth(self.counter_value(key).unwrap_or(0), *increment)
            }
            Operation::HashSet { key, fields, .. } => {
                let hash = self.hash_for_key(key).ok().flatten();
                let mut delta = 0_i64;
                let mut seen: HashMap<&Bytes, usize> = HashMap::with_capacity(fields.len());
                for (field, value) in fields {
                    let old = seen
                        .get(field)
                        .copied()
                        .or_else(|| hash.and_then(|hash| hash.get(field)).map(|old| old.len()));
                    delta += value.len() as i64 - old.unwrap_or(0) as i64;
                    seen.insert(field, value.len());
                }
                self.collection_growth(key, delta.max(0) as u64, |value| {
                    matches!(value, Value::Hash(_))
                })
            }
            Operation::HashSetNx { key, field, value } => {
                let taken = self
                    .hash_for_key(key)
                    .ok()
                    .flatten()
                    .is_some_and(|hash| hash.contains_field(field));
                if taken {
                    0
                } else {
                    self.collection_growth(key, (field.len() + value.len()) as u64, |value| {
                        matches!(value, Value::Hash(_))
                    })
                }
            }
            Operation::HashIncrement {
                key,
                field,
                increment,
            } => {
                let current = self
                    .hash_for_key(key)
                    .ok()
                    .flatten()
                    .and_then(|hash| hash.get(field));
                let field_bytes = current.map_or(field.len() as u64, |_| 0);
                let digits = digit_growth(
                    current
                        .and_then(|old| parse_canonical_i64(old, "").ok())
                        .unwrap_or(0),
                    *increment,
                );
                self.collection_growth(key, field_bytes + digits, |value| {
                    matches!(value, Value::Hash(_))
                })
            }
            Operation::ListPush { key, elements, .. } => self.collection_growth(
                key,
                elements.iter().map(|element| element.len() as u64).sum(),
                |value| matches!(value, Value::List(_)),
            ),
            Operation::ListSet { key, value, .. } => self
                .list_for_key(key)
                .ok()
                .flatten()
                .map_or(0, |_| value.len() as u64),
            Operation::SetAdd { key, members } => {
                let set = self.set_for_key(key).ok().flatten();
                let incoming = members
                    .iter()
                    .filter(|member| set.is_none_or(|set| !set.contains(member)))
                    .map(|member| member.len() as u64)
                    .sum();
                self.collection_growth(key, incoming, |value| matches!(value, Value::Set(_)))
            }
            Operation::SortedSetAdd { key, entries } => {
                let sorted_set = self.sorted_set_for_key(key).ok().flatten();
                let incoming = entries
                    .iter()
                    .filter(|(member, _)| sorted_set.is_none_or(|set| set.score(member).is_none()))
                    .map(|(member, _)| member.len() as u64 + 8)
                    .sum();
                self.collection_growth(key, incoming, |value| matches!(value, Value::SortedSet(_)))
            }
            Operation::SortedSetIncrement { key, member, .. } => {
                let known = self
                    .sorted_set_for_key(key)
                    .ok()
                    .flatten()
                    .is_some_and(|sorted_set| sorted_set.score(member).is_some());
                self.collection_growth(
                    key,
                    if known { 0 } else { member.len() as u64 + 8 },
                    |value| matches!(value, Value::SortedSet(_)),
                )
            }
            Operation::StreamAppend {
                key,
                fields,
                no_create,
                ..
            } => match self.live_entry(key) {
                None if *no_create => 0,
                _ => self.collection_growth(key, stream_entry_bytes(fields), |value| {
                    matches!(value, Value::Stream { .. })
                }),
            },
            Operation::Rename { key, to, .. } => match self.live_entry(to) {
                // The old value under the new name goes; count the key only.
                Some(_) => 0,
                None => (to.len() as u64).saturating_sub(key.len() as u64),
            },
            Operation::BitmapOp { dest, sources, .. } => {
                // The result is as long as the longest source.
                let widest = sources
                    .iter()
                    .filter_map(|key| self.string_bytes(key).ok().flatten())
                    .map(|bytes| bytes.len() as u64)
                    .max()
                    .unwrap_or(0);
                self.collection_growth(dest, widest, is_string)
            }
            Operation::BloomAddMany { key, create, .. } => match create {
                // The first layer is paid in full; the ones that open later
                // are gated as they open.
                Some(spec) if self.live_entry(key).is_none() => {
                    let rate = f64::from_bits(spec.error_rate);
                    key.len() as u64
                        + BloomLayer::shape_bytes(
                            spec.capacity,
                            if spec.non_scaling || spec.expansion == 0 {
                                rate
                            } else {
                                rate * BLOOM_TIGHTENING
                            },
                        )
                }
                _ => 0,
            },
            Operation::SortedSetUpsert {
                key, entries, mode, ..
            } => {
                let sorted_set = self.sorted_set_for_key(key).ok().flatten();
                let incoming = entries
                    .iter()
                    .filter(|(member, _)| sorted_set.is_none_or(|set| set.score(member).is_none()))
                    .map(|(member, _)| member.len() as u64 + 8)
                    .sum();
                // XX cannot add a member.
                self.collection_growth(key, if mode.add_missing { incoming } else { 0 }, |value| {
                    matches!(value, Value::SortedSet(_))
                })
            }
            Operation::SetStore {
                dest,
                sources,
                combine,
            } => {
                let bytes =
                    |set: &ArraySet| set.iter().map(|member| member.len() as u64).sum::<u64>();
                // A union is at most the sources together, anything else at
                // most the first one.
                let bound = match combine {
                    SetCombine::Union => sources
                        .iter()
                        .filter_map(|key| self.set_for_key(key).ok().flatten())
                        .map(bytes)
                        .sum(),
                    _ => sources
                        .first()
                        .and_then(|key| self.set_for_key(key).ok().flatten())
                        .map_or(0, bytes),
                };
                (dest.len() as u64 + bound).saturating_sub(self.live_size(dest))
            }
            // Everything else frees, rewrites in place, or is gated where
            // its size becomes known.
            _ => 0,
        }
    }

    /// Whether `more` bytes would push the store past max_memory.
    fn exceeds_memory(&self, more: u64) -> bool {
        self.max_memory
            .is_some_and(|limit| self.memory_bytes.saturating_add(more) > limit)
    }

    /// Run one queued transaction command at its log position. A command
    /// that fails is one error element; the rest of the transaction still
    /// runs, as in Redis.
    fn apply_queued(&mut self, request: Request) -> ApplyResult {
        match self.prepare_request_inner(request) {
            Ok((Some(operation), _)) => {
                if self.check_memory(&operation).is_err() {
                    return ApplyResult::Response(Frame::error(
                        "OOM command not allowed when used memory > 'maxmemory'",
                    ));
                }
                self.apply_inner(operation)
            }
            Ok((None, response)) => ApplyResult::Response(response),
            Err(error) => ApplyResult::Response(crate::protocol::error_frame(error)),
        }
    }

    fn apply_inner(&mut self, operation: Operation) -> ApplyResult {
        let write_time = match &operation {
            Operation::Client { operation, .. } => Some(operation.write_time()),
            Operation::ClientBatch { write_time, .. } => Some(*write_time),
            Operation::SetWithExpiration { write_time, .. }
            | Operation::Expire { write_time, .. }
            | Operation::ExpireSeconds { write_time, .. }
            | Operation::Persist { write_time, .. }
            | Operation::ExpireSweep { write_time }
            | Operation::SetPop { write_time, .. } => Some(*write_time),
            Operation::Set { .. }
            | Operation::MultiSet { .. }
            | Operation::Append { .. }
            | Operation::HashSet { .. }
            | Operation::HashDelete { .. }
            | Operation::HashSetNx { .. }
            | Operation::HashIncrement { .. }
            | Operation::SortedSetIncrement { .. }
            | Operation::ListPush { .. }
            | Operation::ListPop { .. }
            | Operation::ListRemove { .. }
            | Operation::ListSet { .. }
            | Operation::ListTrim { .. }
            | Operation::SetAdd { .. }
            | Operation::SetRemove { .. }
            | Operation::SortedSetAdd { .. }
            | Operation::SortedSetRemove { .. }
            | Operation::Increment { .. }
            | Operation::BitmapSet { .. }
            | Operation::BitmapOp { .. }
            | Operation::BloomReserve { .. }
            | Operation::BloomAdd { .. }
            | Operation::BloomCreate { .. }
            | Operation::BloomAddMany { .. }
            | Operation::BloomLoadChunk { .. }
            | Operation::StreamAdd { .. }
            | Operation::StreamDelete { .. }
            | Operation::StreamTrim { .. }
            | Operation::StreamAppend { .. }
            | Operation::StreamTrimTo { .. }
            | Operation::Delete { .. }
            | Operation::SetIfMissing { .. }
            | Operation::GetSet { .. }
            | Operation::Rename { .. }
            | Operation::Flush
            | Operation::SortedSetUpsert { .. }
            | Operation::SortedSetPop { .. }
            | Operation::SetStore { .. } => None,
            Operation::AdvanceTime { write_time } => Some(*write_time),
            Operation::Transaction { write_time, .. } => Some(*write_time),
            Operation::Request { .. } => None,
        };
        if let Some(write_time) = write_time {
            self.advance_logical_time(write_time);
        }
        match operation {
            Operation::Client {
                request_id,
                operation,
            } => {
                if let Some(response) = self.client_results.get(&request_id) {
                    return ApplyResult::Response(response.clone());
                }
                let result = self.apply_inner(*operation);
                if let ApplyResult::Response(response) = &result {
                    self.cache_client_response(request_id, response.clone());
                }
                result
            }
            Operation::ClientBatch {
                request_id,
                request,
                max_memory,
                max_batch_memory,
                ..
            } => {
                if let Some(cached) = self.client_results.get(&request_id) {
                    return ApplyResult::Response(cached.clone());
                }
                if request_memory_bytes(&request) > max_batch_memory {
                    let response =
                        Frame::error("ERR client batch command exceeds the memory admission limit");
                    self.cache_client_response(request_id, response.clone());
                    return ApplyResult::Response(response);
                }
                let response = match self.prepare_request_inner(request) {
                    Ok((Some(operation), _)) => {
                        if max_memory.is_some_and(|limit| {
                            self.check_memory_with_limit(&operation, Some(limit))
                                .is_err()
                        }) {
                            Frame::error("OOM command not allowed when used memory > 'maxmemory'")
                        } else {
                            match self.apply_inner(operation) {
                                ApplyResult::Response(response) => response,
                                ApplyResult::NoResponse => Frame::Null,
                            }
                        }
                    }
                    Ok((None, response)) => response,
                    Err(error) => crate::protocol::error_frame(error),
                };
                self.cache_client_response(request_id, response.clone());
                ApplyResult::Response(response)
            }
            Operation::Set { key, value } => {
                self.insert_entry(
                    key,
                    Entry {
                        value: Value::String(value),
                        expire_at: None,
                        version: 0,
                    },
                );
                ApplyResult::Response(Frame::simple_string("OK"))
            }
            Operation::SetWithExpiration {
                key,
                value,
                expire_at,
                only_if_exists,
                only_if_missing,
                keep_ttl,
                return_previous,
                ..
            } => {
                let existing = self
                    .values
                    .get(&key)
                    .filter(|entry| !self.is_expired(entry));
                if (only_if_exists && existing.is_none()) || (only_if_missing && existing.is_some())
                {
                    return ApplyResult::Response(Frame::Null);
                }
                let previous = match existing.map(|entry| &entry.value) {
                    Some(Value::String(old)) => Some(Frame::BulkString(old.clone())),
                    Some(_) if return_previous => {
                        return ApplyResult::Response(wrong_type_frame());
                    }
                    Some(_) => None,
                    None => None,
                };
                let expire_at = if keep_ttl {
                    existing.and_then(|entry| entry.expire_at)
                } else {
                    expire_at
                };
                self.insert_entry(
                    key,
                    Entry {
                        value: Value::String(value),
                        expire_at,
                        version: 0,
                    },
                );
                if return_previous {
                    ApplyResult::Response(previous.unwrap_or(Frame::Null))
                } else {
                    ApplyResult::Response(Frame::simple_string("OK"))
                }
            }
            Operation::MultiSet { pairs } => {
                for (key, value) in pairs {
                    self.insert_entry(
                        key,
                        Entry {
                            value: Value::String(value),
                            expire_at: None,
                            version: 0,
                        },
                    );
                }
                ApplyResult::Response(Frame::simple_string("OK"))
            }
            Operation::HashSet {
                key,
                fields,
                return_simple,
            } => {
                // In place like the set writes: memory moves by the field
                // delta, not a whole-hash recount.
                let existing = self
                    .values
                    .get(&key)
                    .filter(|entry| !self.is_expired(entry));
                match existing {
                    None => {
                        let mut hash = Box::new(ArrayHash::new());
                        let mut added = 0_i64;
                        for (field, value) in fields {
                            if hash.insert(field, value) {
                                added += 1;
                            }
                        }
                        self.insert_entry(
                            key,
                            Entry {
                                value: Value::Hash(hash),
                                expire_at: None,
                                version: 0,
                            },
                        );
                        hash_reply(return_simple, added)
                    }
                    Some(entry) if !matches!(entry.value, Value::Hash(_)) => {
                        ApplyResult::Response(wrong_type_frame())
                    }
                    Some(_) => {
                        let mut added = 0_i64;
                        let mut delta_bytes: i64 = 0;
                        {
                            let entry = self.values.get_mut(&key).expect("verified live above");
                            let Value::Hash(hash) = &mut entry.value else {
                                unreachable!("type verified above");
                            };
                            for (field, value) in fields {
                                let field_len = field.len() as i64;
                                let incoming = field_len + value.len() as i64;
                                let old_value_len =
                                    hash.get(&field).map_or(0, |old| old.len() as i64);
                                if hash.insert(field, value) {
                                    added += 1;
                                    delta_bytes += incoming;
                                } else {
                                    // Overwrite: only the value bytes moved.
                                    delta_bytes += incoming - field_len - old_value_len;
                                }
                            }
                            // insert_entry bumped the version on every
                            // overwrite; keep WATCH seeing no-op HSETs.
                            entry.version = entry.version.wrapping_add(1);
                        }
                        self.memory_bytes = self.memory_bytes.saturating_add_signed(delta_bytes);
                        hash_reply(return_simple, added)
                    }
                }
            }
            Operation::HashDelete { key, fields } => {
                let existing = self
                    .values
                    .get(&key)
                    .filter(|entry| !self.is_expired(entry));
                let is_hash = existing.is_some_and(|entry| matches!(entry.value, Value::Hash(_)));
                let Some(_) = existing else {
                    return ApplyResult::Response(Frame::Integer(0));
                };
                if !is_hash {
                    return ApplyResult::Response(wrong_type_frame());
                }
                let mut removed = 0_i64;
                let mut removed_bytes = 0_u64;
                let mut drained = false;
                {
                    let entry = self.values.get_mut(&key).expect("verified live above");
                    let Value::Hash(hash) = &mut entry.value else {
                        unreachable!("type verified above");
                    };
                    for field in &fields {
                        if let Some(old) = hash.get(field) {
                            removed_bytes += (field.len() + old.len()) as u64;
                            hash.remove(field);
                            removed += 1;
                        }
                    }
                    if hash.is_empty() {
                        drained = true;
                    } else {
                        // Matches the old path: the surviving entry always
                        // re-inserted, so the version moves even when
                        // nothing matched.
                        entry.version = entry.version.wrapping_add(1);
                    }
                }
                // Removed field bytes leave the counter here; on drain,
                // remove_entry charges only the empty entry's key bytes.
                if removed > 0 {
                    self.memory_bytes = self.memory_bytes.saturating_sub(removed_bytes);
                }
                if drained {
                    let _ = self.remove_entry(&key);
                }
                ApplyResult::Response(Frame::Integer(removed))
            }
            Operation::HashSetNx { key, field, value } => {
                let existing = self
                    .values
                    .get(&key)
                    .filter(|entry| !self.is_expired(entry));
                match existing {
                    None => {
                        let mut hash = Box::new(ArrayHash::new());
                        hash.insert(field, value);
                        self.insert_entry(
                            key,
                            Entry {
                                value: Value::Hash(hash),
                                expire_at: None,
                                version: 0,
                            },
                        );
                        ApplyResult::Response(Frame::Integer(1))
                    }
                    Some(entry) if !matches!(entry.value, Value::Hash(_)) => {
                        ApplyResult::Response(wrong_type_frame())
                    }
                    Some(_) => {
                        {
                            let entry = self.values.get_mut(&key).expect("verified live above");
                            let Value::Hash(hash) = &mut entry.value else {
                                unreachable!("type verified above");
                            };
                            if hash.contains_field(&field) {
                                // Old path: no re-insert, version unchanged.
                                return ApplyResult::Response(Frame::Integer(0));
                            }
                            let incoming = (field.len() + value.len()) as u64;
                            hash.insert(field, value);
                            entry.version = entry.version.wrapping_add(1);
                            self.memory_bytes = self.memory_bytes.saturating_add(incoming);
                        }
                        ApplyResult::Response(Frame::Integer(1))
                    }
                }
            }
            Operation::HashIncrement {
                key,
                field,
                increment,
            } => {
                const NOT_INTEGER: &str = "ERR hash value is not an integer";
                // In place like the other hash writes: only the replaced
                // value's byte delta moves the memory counter.
                let existing = self
                    .values
                    .get(&key)
                    .filter(|entry| !self.is_expired(entry));
                match existing {
                    None => {
                        let mut hash = Box::new(ArrayHash::new());
                        let total = increment;
                        hash.insert(field, Bytes::from(total.to_string()));
                        self.insert_entry(
                            key,
                            Entry {
                                value: Value::Hash(hash),
                                expire_at: None,
                                version: 0,
                            },
                        );
                        ApplyResult::Response(Frame::Integer(total))
                    }
                    Some(entry) if !matches!(entry.value, Value::Hash(_)) => {
                        ApplyResult::Response(wrong_type_frame())
                    }
                    Some(_) => {
                        let current = {
                            let entry = self.values.get(&key).expect("verified live above");
                            let Value::Hash(hash) = &entry.value else {
                                unreachable!("type verified above");
                            };
                            match hash.get(&field) {
                                None => 0,
                                Some(bytes) => match parse_canonical_i64(bytes, NOT_INTEGER) {
                                    Ok(value) => value,
                                    Err(error) => {
                                        return ApplyResult::Response(
                                            crate::protocol::error_frame(error),
                                        );
                                    }
                                },
                            }
                        };
                        let Some(total) = current.checked_add(increment) else {
                            return ApplyResult::Response(Frame::error(OVERFLOW));
                        };
                        let new_value = Bytes::from(total.to_string());
                        let new_len = new_value.len() as i64;
                        let field_len = field.len() as i64;
                        let delta = {
                            let entry = self.values.get_mut(&key).expect("verified live above");
                            let Value::Hash(hash) = &mut entry.value else {
                                unreachable!("type verified above");
                            };
                            let old_len = hash.get(&field).map_or(0, |old| old.len() as i64);
                            let delta = if hash.insert(field, new_value) {
                                field_len + new_len
                            } else {
                                new_len - old_len
                            };
                            // The old path always re-inserted the entry:
                            // bump the version on every successful INCRBY.
                            entry.version = entry.version.wrapping_add(1);
                            delta
                        };
                        self.memory_bytes = self.memory_bytes.saturating_add_signed(delta);
                        ApplyResult::Response(Frame::Integer(total))
                    }
                }
            }
            Operation::SortedSetIncrement {
                key,
                member,
                increment,
            } => {
                // In place: a score change moves one entry between index
                // positions; the member map never changes size.
                let existing = self
                    .values
                    .get(&key)
                    .filter(|entry| !self.is_expired(entry));
                let current = match existing {
                    None => 0,
                    Some(entry) => match &entry.value {
                        Value::SortedSet(sorted_set) => sorted_set.score(&member).unwrap_or(0),
                        _ => return ApplyResult::Response(wrong_type_frame()),
                    },
                };
                let total = score_as_f64(current) + score_as_f64(increment);
                // The two infinities do not add up to a score.
                if total.is_nan() {
                    return ApplyResult::Response(Frame::error(NOT_A_NUMBER));
                }
                let member_bytes = member.len() as u64 + 8;
                let mut added_bytes = 0_u64;
                match existing {
                    None => {
                        let mut sorted_set = SortedSet::new();
                        sorted_set.insert(member, total.to_bits() as i64);
                        self.insert_entry(
                            key,
                            Entry {
                                value: Value::SortedSet(Box::new(sorted_set)),
                                expire_at: None,
                                version: 0,
                            },
                        );
                    }
                    Some(_) => {
                        let entry = self.values.get_mut(&key).expect("verified live above");
                        let Value::SortedSet(sorted_set) = &mut entry.value else {
                            unreachable!("type verified above");
                        };
                        // A score change never moves memory; a member that
                        // is new does, and used to go uncounted.
                        added_bytes = u64::from(sorted_set.score(&member).is_none()) * member_bytes;
                        sorted_set.insert(member, total.to_bits() as i64);
                        // The old path always re-inserted on success.
                        entry.version = entry.version.wrapping_add(1);
                    }
                }
                self.memory_bytes = self.memory_bytes.saturating_add(added_bytes);
                ApplyResult::Response(score_frame(total))
            }
            Operation::ListPush {
                key,
                elements,
                left,
            } => {
                // In place like the set/hash writes: no per-push clone of
                // the whole list.
                let existing = self
                    .values
                    .get(&key)
                    .filter(|entry| !self.is_expired(entry));
                let is_list = existing.is_some_and(|entry| matches!(entry.value, Value::List(_)));
                match existing {
                    None => {
                        let mut list = VecDeque::with_capacity(elements.len());
                        if left {
                            for element in elements {
                                list.push_front(element);
                            }
                        } else {
                            list.extend(elements);
                        }
                        let length = list.len();
                        self.insert_entry(
                            key,
                            Entry {
                                value: Value::List(list),
                                expire_at: None,
                                version: 0,
                            },
                        );
                        ApplyResult::Response(Frame::Integer(length as i64))
                    }
                    Some(_) if !is_list => ApplyResult::Response(wrong_type_frame()),
                    Some(_) => {
                        let pushed_bytes = elements.iter().map(|e| e.len() as u64).sum::<u64>();
                        let length = {
                            let entry = self.values.get_mut(&key).expect("verified live above");
                            let Value::List(list) = &mut entry.value else {
                                unreachable!("type verified above");
                            };
                            if left {
                                for element in elements {
                                    list.push_front(element);
                                }
                            } else {
                                list.extend(elements);
                            }
                            let length = list.len();
                            // The old path always re-inserted; keep the
                            // WATCH version moving on every push.
                            entry.version = entry.version.wrapping_add(1);
                            length
                        };
                        self.memory_bytes = self.memory_bytes.saturating_add(pushed_bytes);
                        ApplyResult::Response(Frame::Integer(length as i64))
                    }
                }
            }
            Operation::ListPop { key, count, left } => {
                // In place: LPOP/RPOP stays O(popped), not O(list).
                let live = matches!(self.values.get(&key), Some(entry) if !self.is_expired(entry));
                if !live {
                    return ApplyResult::Response(match count {
                        Some(_) => Frame::Array(Vec::new()),
                        None => Frame::Null,
                    });
                }
                if !matches!(
                    self.values.get(&key).map(|entry| &entry.value),
                    Some(Value::List(_))
                ) {
                    return ApplyResult::Response(wrong_type_frame());
                }
                if count == Some(0) {
                    return ApplyResult::Response(Frame::Array(Vec::new()));
                }
                let popped_bytes;
                let mut drained = false;
                let response = {
                    let entry = self.values.get_mut(&key).expect("verified live above");
                    let Value::List(list) = &mut entry.value else {
                        unreachable!("type verified above");
                    };
                    let response = match count {
                        Some(count) => {
                            let count = count.min(list.len() as u64) as usize;
                            let values: Vec<Bytes> = if left {
                                list.drain(..count).collect()
                            } else {
                                let start = list.len().saturating_sub(count);
                                let mut popped = list.drain(start..).collect::<Vec<_>>();
                                // RPOP reports the rightmost member first;
                                // drain yields left-to-right.
                                popped.reverse();
                                popped
                            };
                            popped_bytes = values.iter().map(|v| v.len() as u64).sum();
                            Frame::Array(values.into_iter().map(Frame::BulkString).collect())
                        }
                        None => {
                            let value = if left {
                                list.pop_front()
                            } else {
                                list.pop_back()
                            };
                            popped_bytes = value.as_ref().map_or(0, |v| v.len() as u64);
                            value.map_or(Frame::Null, Frame::BulkString)
                        }
                    };
                    if list.is_empty() {
                        drained = true;
                    } else {
                        // The old path re-inserted on every successful
                        // pop; keep the WATCH version moving.
                        entry.version = entry.version.wrapping_add(1);
                    }
                    response
                };
                self.memory_bytes = self.memory_bytes.saturating_sub(popped_bytes);
                if drained {
                    let _ = self.remove_entry(&key);
                }
                ApplyResult::Response(response)
            }
            Operation::ListRemove {
                key,
                count,
                element,
            } => {
                let live = matches!(self.values.get(&key), Some(entry) if !self.is_expired(entry));
                if !live {
                    return ApplyResult::Response(Frame::Integer(0));
                }
                if !matches!(
                    self.values.get(&key).map(|entry| &entry.value),
                    Some(Value::List(_))
                ) {
                    return ApplyResult::Response(wrong_type_frame());
                }
                let (removed, removed_bytes) = {
                    let entry = self.values.get_mut(&key).expect("verified live above");
                    let Value::List(list) = &mut entry.value else {
                        unreachable!("type verified above");
                    };
                    let (removed, removed_bytes) = remove_list_elements(list, count, &element);
                    if list.is_empty() {
                        // drained: memory handled below via remove_entry
                    } else if removed > 0 {
                        // Old path only re-inserted when something was
                        // actually removed; the version follows.
                        entry.version = entry.version.wrapping_add(1);
                    }
                    (removed, removed_bytes)
                };
                if removed > 0 {
                    self.memory_bytes = self.memory_bytes.saturating_sub(removed_bytes);
                }
                let drained = self.values.get(&key).is_some_and(
                    |entry| matches!(&entry.value, Value::List(list) if list.is_empty()),
                );
                if drained {
                    let _ = self.remove_entry(&key);
                }
                ApplyResult::Response(Frame::Integer(removed))
            }
            Operation::ListSet { key, index, value } => {
                let live = matches!(self.values.get(&key), Some(entry) if !self.is_expired(entry));
                if !live {
                    return ApplyResult::Response(Frame::error("ERR no such key"));
                }
                let length = match self.values.get(&key).map(|entry| &entry.value) {
                    Some(Value::List(list)) => list.len(),
                    Some(_) => return ApplyResult::Response(wrong_type_frame()),
                    None => unreachable!("verified live above"),
                };
                let Some(index) = normalize_list_index(index, length) else {
                    return ApplyResult::Response(Frame::error("ERR index out of range"));
                };
                let new_len = value.len() as i64;
                let old_len = {
                    let entry = self.values.get_mut(&key).expect("verified live above");
                    let Value::List(list) = &mut entry.value else {
                        unreachable!("type verified above");
                    };
                    let old_len = list[index].len() as i64;
                    list[index] = value;
                    // Old path always re-inserted.
                    entry.version = entry.version.wrapping_add(1);
                    old_len
                };
                self.memory_bytes = self.memory_bytes.saturating_add_signed(new_len - old_len);
                ApplyResult::Response(Frame::simple_string("OK"))
            }
            Operation::ListTrim { key, start, stop } => {
                let live = matches!(self.values.get(&key), Some(entry) if !self.is_expired(entry));
                if !live {
                    return ApplyResult::Response(Frame::simple_string("OK"));
                }
                let length = match self.values.get(&key).map(|entry| &entry.value) {
                    Some(Value::List(list)) => list.len(),
                    Some(_) => return ApplyResult::Response(wrong_type_frame()),
                    None => unreachable!("verified live above"),
                };
                let Some((start, stop)) = normalize_list_range(start, stop, length) else {
                    // The whole list falls outside the window: drop the key.
                    let _ = self.remove_entry(&key);
                    return ApplyResult::Response(Frame::simple_string("OK"));
                };
                let trimmed_bytes = {
                    let entry = self.values.get_mut(&key).expect("verified live above");
                    let Value::List(list) = &mut entry.value else {
                        unreachable!("type verified above");
                    };
                    let keep = stop - start + 1;
                    // Drain the head before the window, then the tail
                    // after it; the middle stays put.
                    let mut trimmed_bytes =
                        list.drain(..start).map(|v| v.len() as u64).sum::<u64>();
                    let excess = list.len() - keep;
                    if excess > 0 {
                        trimmed_bytes += list.drain(keep..).map(|v| v.len() as u64).sum::<u64>();
                    }
                    if list.is_empty() {
                        // memory settled below via remove_entry
                    } else {
                        // Old path always re-inserted, even when the trim
                        // removed nothing; keep the version moving.
                        entry.version = entry.version.wrapping_add(1);
                    }
                    trimmed_bytes
                };
                self.memory_bytes = self.memory_bytes.saturating_sub(trimmed_bytes);
                let drained = self.values.get(&key).is_some_and(
                    |entry| matches!(&entry.value, Value::List(list) if list.is_empty()),
                );
                if drained {
                    let _ = self.remove_entry(&key);
                }
                ApplyResult::Response(Frame::simple_string("OK"))
            }
            Operation::SetAdd { key, members } => {
                // In place like SetPop: bulk SADD stays O(added) instead of
                // cloning and re-counting the whole set per command, which
                // made growing a large set quadratic.
                let existing = self
                    .values
                    .get(&key)
                    .filter(|entry| !self.is_expired(entry));
                let is_set = existing.is_some_and(|entry| matches!(entry.value, Value::Set(_)));
                match existing {
                    None => {
                        let mut set = Box::new(ArraySet::new());
                        let mut added = 0_i64;
                        for member in members {
                            if set.insert(member) {
                                added += 1;
                            }
                        }
                        // insert_entry charges the whole new entry; nothing
                        // to adjust afterwards.
                        self.insert_entry(
                            key,
                            Entry {
                                value: Value::Set(set),
                                expire_at: None,
                                version: 0,
                            },
                        );
                        ApplyResult::Response(Frame::Integer(added))
                    }
                    Some(_) if !is_set => ApplyResult::Response(wrong_type_frame()),
                    Some(_) => {
                        let mut added = 0_i64;
                        let mut added_bytes = 0_u64;
                        {
                            let entry = self.values.get_mut(&key).expect("verified live above");
                            let Value::Set(set) = &mut entry.value else {
                                unreachable!("type verified above");
                            };
                            for member in members {
                                let size = member.len() as u64;
                                if set.insert(member) {
                                    added += 1;
                                    added_bytes += size;
                                }
                            }
                            // insert_entry bumped the version on every
                            // overwrite, even a no-op SADD; WATCH depends
                            // on that, so keep the behavior.
                            entry.version = entry.version.wrapping_add(1);
                        }
                        self.memory_bytes = self.memory_bytes.saturating_add(added_bytes);
                        ApplyResult::Response(Frame::Integer(added))
                    }
                }
            }
            Operation::SetRemove { key, members } => {
                let existing = self
                    .values
                    .get(&key)
                    .filter(|entry| !self.is_expired(entry));
                let is_set = existing.is_some_and(|entry| matches!(entry.value, Value::Set(_)));
                let Some(_) = existing else {
                    return ApplyResult::Response(Frame::Integer(0));
                };
                if !is_set {
                    return ApplyResult::Response(wrong_type_frame());
                }
                let mut removed = 0_i64;
                let mut removed_bytes = 0_u64;
                let mut drained = false;
                {
                    let entry = self.values.get_mut(&key).expect("verified live above");
                    let Value::Set(set) = &mut entry.value else {
                        unreachable!("type verified above");
                    };
                    for member in &members {
                        if set.remove(member) {
                            removed += 1;
                            removed_bytes += member.len() as u64;
                        }
                    }
                    if set.is_empty() {
                        drained = true;
                    } else if removed > 0 {
                        // Matches the old path: the version only moves
                        // when something was actually removed.
                        entry.version = entry.version.wrapping_add(1);
                    }
                }
                // Member bytes leave the counter here; on drain,
                // remove_entry charges only the empty entry's key bytes.
                if removed > 0 {
                    self.memory_bytes = self.memory_bytes.saturating_sub(removed_bytes);
                }
                if drained {
                    let _ = self.remove_entry(&key);
                }
                ApplyResult::Response(Frame::Integer(removed))
            }
            Operation::SetPop {
                key,
                count,
                write_time,
            } => {
                // Same replay discipline as ListPop: the response is
                // recomputed against applying state, so a pipeline of SPOPs
                // sees each pop shrink the set. The seed is replicated, and
                // the member array is identical on every replica, so the
                // sampled indices — and therefore the popped members — are
                // too.
                //
                // Unlike the other set writes (clone-on-write + full
                // entry_size recount), SPOP mutates in place with
                // incremental bookkeeping: the whole point of the array
                // layout is O(1) per pop, and the clone would put O(n)
                // back on every SPOP.
                let live = matches!(self.values.get(&key), Some(entry) if !self.is_expired(entry));
                if !live {
                    return ApplyResult::Response(match count {
                        Some(_) => Frame::Array(Vec::new()),
                        None => Frame::Null,
                    });
                }
                if count == Some(0) {
                    return ApplyResult::Response(Frame::Array(Vec::new()));
                }
                if !matches!(
                    self.values.get(&key).map(|entry| &entry.value),
                    Some(Value::Set(_))
                ) {
                    return ApplyResult::Response(wrong_type_frame());
                }
                let mut popped: Vec<Bytes> = Vec::new();
                let mut drained = false;
                {
                    let entry = self.values.get_mut(&key).expect("verified above");
                    let Value::Set(set) = &mut entry.value else {
                        unreachable!("type verified above");
                    };
                    let mut rng = DeterministicRng::new(&key, write_time);
                    let pops = match count {
                        None => set.len().min(1),
                        Some(count) => (count as usize).min(set.len()),
                    };
                    for _ in 0..pops {
                        let member = set.swap_remove_at(rng.next_index(set.len()));
                        popped.push(member);
                    }
                    if set.is_empty() {
                        drained = true;
                    } else {
                        entry.version = entry.version.wrapping_add(1);
                        // expire_at is unchanged, so the expiry timer stays
                        // armed and the wheel is left alone.
                    }
                }
                // Popped member bytes leave the counter here; on drain,
                // remove_entry afterwards charges only the empty entry's
                // key bytes.
                let popped_bytes = popped.iter().map(|member| member.len() as u64).sum::<u64>();
                self.memory_bytes = self.memory_bytes.saturating_sub(popped_bytes);
                if drained {
                    let _ = self.remove_entry(&key);
                }
                let response = match count {
                    None => popped
                        .first()
                        .map_or(Frame::Null, |member| Frame::BulkString(member.clone())),
                    Some(_) => Frame::Array(popped.into_iter().map(Frame::BulkString).collect()),
                };
                ApplyResult::Response(response)
            }
            Operation::SortedSetAdd { key, entries } => {
                // In place: both the member map and the score index move
                // by O(log n) per member, no whole-set clone.
                let existing = self
                    .values
                    .get(&key)
                    .filter(|entry| !self.is_expired(entry));
                let is_sorted_set =
                    existing.is_some_and(|entry| matches!(entry.value, Value::SortedSet(_)));
                match existing {
                    None => {
                        let mut sorted_set = SortedSet::new();
                        let mut added = 0_i64;
                        for (member, score) in entries {
                            if sorted_set.insert(member, score) {
                                added += 1;
                            }
                        }
                        self.insert_entry(
                            key,
                            Entry {
                                value: Value::SortedSet(Box::new(sorted_set)),
                                expire_at: None,
                                version: 0,
                            },
                        );
                        ApplyResult::Response(Frame::Integer(added))
                    }
                    Some(_) if !is_sorted_set => ApplyResult::Response(wrong_type_frame()),
                    Some(_) => {
                        let mut added = 0_i64;
                        let mut added_bytes = 0_u64;
                        {
                            let entry = self.values.get_mut(&key).expect("verified live above");
                            let Value::SortedSet(sorted_set) = &mut entry.value else {
                                unreachable!("type verified above");
                            };
                            for (member, score) in entries {
                                let size = member.len() as u64 + 8;
                                if sorted_set.insert(member, score) {
                                    added += 1;
                                    added_bytes += size;
                                }
                            }
                            // The old path always re-inserted.
                            entry.version = entry.version.wrapping_add(1);
                        }
                        self.memory_bytes = self.memory_bytes.saturating_add(added_bytes);
                        ApplyResult::Response(Frame::Integer(added))
                    }
                }
            }
            Operation::SortedSetRemove { key, members } => {
                let live = matches!(self.values.get(&key), Some(entry) if !self.is_expired(entry));
                if !live {
                    return ApplyResult::Response(Frame::Integer(0));
                }
                if !matches!(
                    self.values.get(&key).map(|entry| &entry.value),
                    Some(Value::SortedSet(_))
                ) {
                    return ApplyResult::Response(wrong_type_frame());
                }
                let mut removed = 0_i64;
                let mut removed_bytes = 0_u64;
                let drained = {
                    let entry = self.values.get_mut(&key).expect("verified live above");
                    let Value::SortedSet(sorted_set) = &mut entry.value else {
                        unreachable!("type verified above");
                    };
                    for member in &members {
                        if sorted_set.remove(member) {
                            removed += 1;
                            removed_bytes += member.len() as u64 + 8;
                        }
                    }
                    if sorted_set.is_empty() {
                        // memory settled below via remove_entry
                    } else if removed > 0 {
                        // Old path only re-inserted when something was
                        // actually removed; the version follows.
                        entry.version = entry.version.wrapping_add(1);
                    }
                    sorted_set.is_empty()
                };
                if removed > 0 {
                    self.memory_bytes = self.memory_bytes.saturating_sub(removed_bytes);
                }
                if drained {
                    let _ = self.remove_entry(&key);
                }
                ApplyResult::Response(Frame::Integer(removed))
            }
            Operation::Append { key, suffix } => self.apply_append(key, suffix),
            Operation::Increment { key, increment } => {
                let current = match self.counter_value(&key) {
                    Ok(current) => current,
                    Err(error) => {
                        return ApplyResult::Response(crate::protocol::error_frame(error));
                    }
                };
                let Some(total) = current.checked_add(increment) else {
                    return ApplyResult::Response(Frame::error(OVERFLOW));
                };
                let expire_at = self.live_entry(&key).and_then(|entry| entry.expire_at);
                self.insert_entry(
                    key,
                    Entry {
                        value: Value::String(Bytes::from(total.to_string())),
                        expire_at,
                        version: 0,
                    },
                );
                ApplyResult::Response(Frame::Integer(total))
            }
            Operation::BitmapSet { key, offset, bit } => {
                // In place: the flip reuses the existing Bytes whenever this
                // entry uniquely owns it; only growth reallocates. A bitmap
                // that turns all zero stays a key, as in Redis.
                let byte_index = (offset / 8) as usize;
                let bit_mask = 0x80 >> (offset % 8);
                let existing = self
                    .values
                    .get(&key)
                    .filter(|entry| !self.is_expired(entry));
                if existing.is_some_and(|entry| !matches!(entry.value, Value::String(_))) {
                    return ApplyResult::Response(wrong_type_frame());
                }
                match existing {
                    None => {
                        let mut bytes = vec![0_u8; byte_index + 1];
                        if bit {
                            bytes[byte_index] |= bit_mask;
                        }
                        self.insert_entry(
                            key,
                            Entry {
                                value: Value::String(Bytes::from(bytes)),
                                expire_at: None,
                                version: 0,
                            },
                        );
                        ApplyResult::Response(Frame::Integer(0))
                    }
                    Some(_) => {
                        let mut grew = 0_i64;
                        let previous;
                        {
                            let entry = self.values.get_mut(&key).expect("verified live above");
                            let Value::String(bytes) = &mut entry.value else {
                                unreachable!("type verified above");
                            };
                            if byte_index >= bytes.len() {
                                // Growth reallocates by necessity.
                                let mut grown = bytes.to_vec();
                                grew = (byte_index + 1 - grown.len()) as i64;
                                grown.resize(byte_index + 1, 0);
                                *bytes = Bytes::from(grown);
                            }
                            // try_into_mut avoids the copy whenever this
                            // entry uniquely owns the Bytes; a shared one (a
                            // snapshot clone holds a reference) copies,
                            // which stays correct.
                            let owned = std::mem::take(bytes);
                            let mut buffer = match owned.try_into_mut() {
                                Ok(buffer) => buffer,
                                Err(shared) => BytesMut::from(&shared[..]),
                            };
                            let slice = buffer.as_mut();
                            previous = slice[byte_index] & bit_mask != 0;
                            if bit {
                                slice[byte_index] |= bit_mask;
                            } else {
                                slice[byte_index] &= !bit_mask;
                            }
                            *bytes = buffer.freeze();
                            entry.version = entry.version.wrapping_add(1);
                        }
                        self.memory_bytes = self.memory_bytes.saturating_add_signed(grew);
                        ApplyResult::Response(Frame::Integer(previous as i64))
                    }
                }
            }
            Operation::BitmapOp {
                operation,
                dest,
                sources,
            } => {
                let Some(logic) = BitLogic::parse(&operation) else {
                    return ApplyResult::Response(syntax_error_frame());
                };
                if logic == BitLogic::Not && sources.len() != 1 {
                    return ApplyResult::Response(Frame::error(
                        "ERR BITOP NOT must be called with a single source key.",
                    ));
                }
                if !self.holds_bytes_or_nothing(&dest) {
                    return ApplyResult::Response(wrong_type_frame());
                }
                // Sources shorter than the longest are zero-padded, as in
                // Redis; a missing source is all zeros.
                let (width, result) = {
                    let mut loaded: Vec<&[u8]> = Vec::with_capacity(sources.len());
                    for source in &sources {
                        match self.values.get(source) {
                            Some(entry) if !self.is_expired(entry) => match &entry.value {
                                Value::String(bytes) => loaded.push(bytes),
                                _ => return ApplyResult::Response(wrong_type_frame()),
                            },
                            _ => loaded.push(&[]),
                        }
                    }
                    let width = loaded.iter().map(|bytes| bytes.len()).max().unwrap_or(0);
                    (width, compute_bitop(logic, &loaded, width))
                };
                if width == 0 {
                    // Every source is missing: nothing to store, and
                    // Redis drops the destination.
                    let _ = self.remove_entry(&dest);
                    return ApplyResult::Response(Frame::Integer(0));
                }
                self.insert_entry(
                    dest,
                    Entry {
                        value: Value::String(Bytes::from(result)),
                        expire_at: None,
                        version: 0,
                    },
                );
                ApplyResult::Response(Frame::Integer(width as i64))
            }
            Operation::BloomReserve {
                key,
                error_rate_numerator,
                capacity,
            } => {
                // Entries written before the scalable layout: a filter
                // sized for the given error rate, 1024 items by default.
                let error_rate = (error_rate_numerator.clamp(1, 500) as f64) / 1_000.0;
                match self.create_bloom(&key, capacity, error_rate, DEFAULT_BLOOM_EXPANSION, false)
                {
                    Ok(response) => ApplyResult::Response(response),
                    Err(response) => ApplyResult::Response(response),
                }
            }
            Operation::BloomAdd { key, item } => {
                // The older single-item add, with the default filter.
                let items = vec![item];
                self.apply_bloom_add(&key, items, Some(BloomSpec::for_missing()), true)
            }
            Operation::BloomCreate { key, spec } => {
                let rate = f64::from_bits(spec.error_rate);
                match self.create_bloom(&key, spec.capacity, rate, spec.expansion, spec.non_scaling)
                {
                    Ok(response) => ApplyResult::Response(response),
                    Err(response) => ApplyResult::Response(response),
                }
            }
            Operation::BloomAddMany {
                key,
                items,
                create,
                single,
            } => self.apply_bloom_add(&key, items, create, single),
            Operation::BloomLoadChunk {
                key,
                iterator,
                data,
            } => {
                // The header chunk (iterator 1) may create the filter;
                // any other chunk needs one to write into.
                let creating = self.live_entry_mut(&key).is_none();
                if creating {
                    if iterator != 1 {
                        return ApplyResult::Response(Frame::error(NOT_FOUND));
                    }
                    let admit = |bytes| !self.exceeds_memory(bytes);
                    let bloom = match ScalableBloom::from_dump_header(&data, admit) {
                        Ok(Some(bloom)) => bloom,
                        Ok(None) => return ApplyResult::Response(oom_frame()),
                        Err(message) => return ApplyResult::Response(Frame::error(message)),
                    };
                    self.insert_entry(
                        key,
                        Entry {
                            value: Value::ScalableBloom(Box::new(bloom)),
                            expire_at: None,
                            version: 0,
                        },
                    );
                    return ApplyResult::Response(Frame::simple_string("OK"));
                }
                if let Err(response) = self.upgrade_bloom(&key) {
                    return ApplyResult::Response(response);
                }
                let Some(entry) = self.live_entry_mut(&key) else {
                    unreachable!("the filter was just borrowed");
                };
                let Value::ScalableBloom(bloom) = &mut entry.value else {
                    unreachable!("upgrade_bloom leaves a scalable filter");
                };
                match bloom.load_dump_chunk(iterator, &data) {
                    Ok(()) => {
                        entry.version = entry.version.wrapping_add(1);
                        ApplyResult::Response(Frame::simple_string("OK"))
                    }
                    Err(message) => ApplyResult::Response(Frame::error(message)),
                }
            }
            Operation::StreamAdd { key, id, fields } => {
                // Entries written before XADD had options: an explicit ID
                // or an auto ID from the replicated clock.
                let id = id.map(|(ms, seq)| (ms, Some(seq)));
                ApplyResult::Response(match self.append_stream(&key, id, fields, false) {
                    Ok(response) | Err(response) => response,
                })
            }
            Operation::StreamAppend {
                key,
                id,
                fields,
                no_create,
                trim,
            } => {
                let response = match self.append_stream(&key, id, fields, no_create) {
                    Ok(response) => response,
                    Err(response) => return ApplyResult::Response(response),
                };
                if let Some(trim) = trim {
                    self.trim_stream(&key, &trim);
                }
                ApplyResult::Response(response)
            }
            Operation::StreamDelete { key, ids } => {
                let existing = match self.stream_entry_mut(&key) {
                    Ok(existing) => existing,
                    Err(response) => return ApplyResult::Response(response),
                };
                let Some(entry) = existing else {
                    return ApplyResult::Response(Frame::Integer(0));
                };
                let (entries, _) = stream_parts_mut(entry);
                let mut removed = 0_i64;
                let mut removed_bytes = 0_u64;
                for stream_id in ids {
                    if let Some(fields) = entries.remove(&stream_id) {
                        removed += 1;
                        removed_bytes += stream_entry_bytes(&fields);
                    }
                }
                if removed > 0 {
                    entry.version = entry.version.wrapping_add(1);
                    self.memory_bytes = self.memory_bytes.saturating_sub(removed_bytes);
                }
                // An emptied stream stays a stream key. Its last ID has to
                // outlive its entries, or the next XADD would hand out an
                // ID a consumer may already have seen.
                ApplyResult::Response(Frame::Integer(removed))
            }
            Operation::StreamTrim { key, max_len } => {
                let trim = StreamTrim {
                    strategy: TrimStrategy::MaxLen(max_len),
                    budget: None,
                };
                self.apply_stream_trim(&key, &trim)
            }
            Operation::StreamTrimTo { key, trim } => self.apply_stream_trim(&key, &trim),
            Operation::Delete { keys } => {
                let mut removed = 0;
                for key in keys {
                    let should_remove = self
                        .values
                        .get(&key)
                        .is_some_and(|entry| !self.is_expired(entry));
                    if should_remove && self.remove_entry(&key) {
                        removed += 1;
                    }
                }
                ApplyResult::Response(Frame::Integer(removed as i64))
            }
            Operation::SetIfMissing { key, value } => {
                if self.live_entry(&key).is_some() {
                    return ApplyResult::Response(Frame::Integer(0));
                }
                self.insert_entry(
                    key,
                    Entry {
                        value: Value::String(value),
                        expire_at: None,
                        version: 0,
                    },
                );
                ApplyResult::Response(Frame::Integer(1))
            }
            Operation::GetSet { key, value } => {
                let previous = match self.live_entry(&key).map(|entry| &entry.value) {
                    Some(Value::String(old)) => Frame::BulkString(old.clone()),
                    Some(_) => return ApplyResult::Response(wrong_type_frame()),
                    None => Frame::Null,
                };
                self.insert_entry(
                    key,
                    Entry {
                        value: Value::String(value),
                        expire_at: None,
                        version: 0,
                    },
                );
                ApplyResult::Response(previous)
            }
            Operation::Rename {
                key,
                to,
                only_if_missing,
            } => {
                if self.live_entry(&key).is_none() {
                    return ApplyResult::Response(Frame::error("ERR no such key"));
                }
                if key == to {
                    let reply = if only_if_missing {
                        Frame::Integer(0)
                    } else {
                        Frame::simple_string("OK")
                    };
                    return ApplyResult::Response(reply);
                }
                if only_if_missing && self.live_entry(&to).is_some() {
                    return ApplyResult::Response(Frame::Integer(0));
                }
                let moved = self.values.remove(&key).expect("the source is live above");
                self.memory_bytes = self.memory_bytes.saturating_sub(entry_size(&key, &moved));
                self.note_scan_key_removed(&key);
                self.insert_entry(to, moved);
                let reply = if only_if_missing {
                    Frame::Integer(1)
                } else {
                    Frame::simple_string("OK")
                };
                ApplyResult::Response(reply)
            }
            Operation::Flush => {
                // A fresh table: clearing in place would keep the capacity
                // of the keyspace it just dropped.
                self.values = HashMap::new();
                self.memory_bytes = 0;
                self.expiry_wheel.reset(self.logical_time);
                self.scan_order.reset();
                ApplyResult::Response(Frame::simple_string("OK"))
            }
            Operation::SortedSetUpsert {
                key,
                entries,
                mode,
                count_changes,
            } => self.apply_sorted_set_upsert(key, entries, mode, count_changes),
            Operation::SortedSetPop {
                key,
                count,
                greatest,
            } => {
                let popped = sorted_set_head(&key, count, greatest, self);
                if popped.is_empty() {
                    return ApplyResult::Response(Frame::Array(Vec::new()));
                }
                let mut reply = Vec::with_capacity(popped.len() * 2);
                let mut removed_bytes = 0_u64;
                let drained = {
                    let entry = self.live_entry_mut(&key).expect("a live sorted set above");
                    let Value::SortedSet(sorted_set) = &mut entry.value else {
                        unreachable!("a sorted set above");
                    };
                    for (member, score) in &popped {
                        sorted_set.remove(member);
                        removed_bytes += member.len() as u64 + 8;
                        reply.push(Frame::BulkString(member.clone()));
                        reply.push(Frame::bulk_string(format_score(*score)));
                    }
                    entry.version = entry.version.wrapping_add(1);
                    sorted_set.is_empty()
                };
                self.memory_bytes = self.memory_bytes.saturating_sub(removed_bytes);
                if drained {
                    let _ = self.remove_entry(&key);
                }
                ApplyResult::Response(Frame::Array(reply))
            }
            Operation::SetStore {
                dest,
                sources,
                combine,
            } => {
                // Every source is read first: one of another type fails the
                // whole command, and the destination is not its own source.
                let mut sets = Vec::with_capacity(sources.len());
                for source in &sources {
                    sets.push(match self.live_entry(source).map(|entry| &entry.value) {
                        None => None,
                        Some(Value::Set(set)) => Some(set.as_ref()),
                        Some(_) => return ApplyResult::Response(wrong_type_frame()),
                    });
                }
                let members = combine_sets(sets.into_iter(), combine);
                let kept = members.len();
                let _ = self.remove_entry(&dest);
                if !members.is_empty() {
                    let mut set = ArraySet::new();
                    set.extend(members);
                    self.insert_entry(
                        dest,
                        Entry {
                            value: Value::Set(Box::new(set)),
                            expire_at: None,
                            version: 0,
                        },
                    );
                }
                ApplyResult::Response(Frame::Integer(kept as i64))
            }
            Operation::Expire { key, expire_at, .. }
            | Operation::ExpireSeconds { key, expire_at, .. } => {
                let version = self.version_clock.wrapping_add(1);
                let mut changed = false;
                let response = match self.live_entry_mut(&key) {
                    Some(entry) => {
                        // A changed deadline is a modification (WATCH sees
                        // it) and re-arms the wheel that eventually
                        // reclaims the key. EXPIRE used to do neither.
                        if entry.expire_at != Some(expire_at) {
                            entry.expire_at = Some(expire_at);
                            entry.version = version as u64;
                            changed = true;
                        }
                        1
                    }
                    None => 0,
                };
                if changed {
                    self.version_clock = version;
                    self.schedule_expiry(&key, Some(expire_at));
                }
                ApplyResult::Response(Frame::Integer(response))
            }
            Operation::Persist { key, .. } => {
                let version = self.version_clock.wrapping_add(1);
                let mut changed = false;
                let response = match self.live_entry_mut(&key) {
                    Some(entry) if entry.expire_at.is_some() => {
                        entry.expire_at = None;
                        entry.version = version as u64;
                        changed = true;
                        1
                    }
                    _ => 0,
                };
                if changed {
                    self.version_clock = version;
                }
                ApplyResult::Response(Frame::Integer(response))
            }
            Operation::ExpireSweep { .. } => {
                self.expire_sweep();
                ApplyResult::NoResponse
            }
            Operation::AdvanceTime { .. } => ApplyResult::NoResponse,
            Operation::Transaction {
                operations,
                write_time,
                watch_expectations,
            } => {
                // WATCH optimistic locking: the queued commands run only
                // when every watched key still sits at the version the
                // client observed. Validation happens inside the log, so
                // the check and the writes commit atomically on every
                // replica.
                for (key, expected) in &watch_expectations {
                    if self.watch_token(key) != *expected {
                        return ApplyResult::Response(Frame::NullArray);
                    }
                }
                self.advance_logical_time(write_time);
                let mut responses = Vec::with_capacity(operations.len());
                for operation in operations {
                    let result = match operation {
                        Operation::Request { request } => self.apply_queued(request),
                        operation => self.apply_inner(operation),
                    };
                    responses.push(match result {
                        ApplyResult::Response(response) => response,
                        ApplyResult::NoResponse => Frame::Null,
                    });
                }
                ApplyResult::Response(Frame::Array(responses))
            }
            // A queued command outside a transaction runs the same way.
            Operation::Request { request } => self.apply_queued(request),
        }
    }

    /// Prepare on an owned working copy that the caller obtained from
    /// `MemStateMachine::state()`; advancing the logical clock mutates that
    /// copy in place, so no second full-state clone is needed. A failed
    /// prepare leaves the copy discarded, never the shared state.
    pub fn prepare_request_at_with_id_mut(
        &mut self,
        request: Request,
        write_time: u64,
        request_id: Option<ClientRequestId>,
    ) -> Result<(Option<Operation>, Frame)> {
        self.advance_logical_time(write_time);
        self.prepare_request_with_id(request, request_id)
    }

    pub fn prepare_time_advance(&self, write_time: u64) -> Operation {
        Operation::AdvanceTime {
            write_time: self.logical_time.max(write_time),
        }
    }

    pub fn prepare_request(&self, request: Request) -> Result<(Option<Operation>, Frame)> {
        self.prepare_request_with_id(request, None)
    }

    pub fn prepare_request_with_id(
        &self,
        request: Request,
        request_id: Option<ClientRequestId>,
    ) -> Result<(Option<Operation>, Frame)> {
        if let Some(request_id) = request_id
            && let Some(response) = self.client_results.get(&request_id)
        {
            return Ok((None, response.clone()));
        }
        let (operation, response) =
            self.prepare_request_inner(request)
                .and_then(|(operation, response)| {
                    // OOM gate: reject writes whose new payload would push the
                    // store past max_memory before they enter the log.
                    if let Some(operation) = &operation {
                        self.check_memory(operation)?;
                    }
                    Ok((operation, response))
                })?;
        let operation = match (request_id, operation) {
            (Some(request_id), Some(operation)) => Some(Operation::Client {
                request_id,
                operation: Box::new(operation),
            }),
            (_, operation) => operation,
        };
        Ok((operation, response))
    }

    /// Prepare a sequence of independent pipeline writes against one staged
    /// state-machine snapshot. The resulting commands execute in Raft apply
    /// order, so interleaved clients cannot invalidate prepared responses.
    pub fn prepare_client_batch_with_ids(
        &self,
        request_ids: &[ClientRequestId],
        requests: &[Request],
        write_time: u64,
    ) -> Result<Vec<Operation>> {
        let max_memory = self.max_memory;
        self.prepare_client_batch_with_limits(
            request_ids,
            requests,
            write_time,
            max_memory,
            1 + 1_024 * 4_096,
        )
    }

    /// Prepare on an owned working copy (see `prepare_request_at_with_id_mut`):
    /// the batch mutates the copy in place so queued commands observe earlier
    /// ones, and a failed batch simply discards the copy.
    /// Validate and wrap each request into a `ClientBatch` operation without
    /// any trial execution: responses are produced by the real apply on the
    /// replicas (openraft streams them back after commit), so the prepare
    /// path never clones or mutates state. Idempotency caching, OOM gating
    /// and per-command validation all re-run under apply, which is the
    /// authoritative outcome.
    pub fn prepare_client_batch_with_limits(
        &self,
        request_ids: &[ClientRequestId],
        requests: &[Request],
        write_time: u64,
        max_memory: Option<u64>,
        max_batch_memory: u64,
    ) -> Result<Vec<Operation>> {
        if request_ids.len() != requests.len() {
            return Err(Error::server(
                "client batch request IDs and requests have different lengths",
            ));
        }
        let mut operations = Vec::with_capacity(requests.len());
        for (request_id, request) in request_ids.iter().copied().zip(requests.iter()) {
            operations.push(Operation::ClientBatch {
                request_id,
                request: request.clone(),
                write_time,
                max_memory,
                max_batch_memory,
            });
        }
        Ok(operations)
    }

    fn prepare_request_inner(&self, request: Request) -> Result<(Option<Operation>, Frame)> {
        let Request::Command(arguments) = request;
        let command = arguments
            .first()
            .ok_or_else(|| Error::protocol("command array must not be empty"))?;
        // Name and arity come from the table before any executor runs, so
        // no client input can index past its argument list.
        let Some((name, min_args, max_args, _)) = command_spec(command) else {
            return Err(Error::protocol(format!(
                "ERR unknown command '{}'",
                String::from_utf8_lossy(command)
            )));
        };
        if arguments.len() < *min_args || arguments.len() > *max_args {
            return Err(Error::protocol(format!(
                "ERR wrong number of arguments for '{}' command",
                String::from_utf8_lossy(name).to_ascii_lowercase()
            )));
        }
        if command.eq_ignore_ascii_case(b"GET") {
            return self.execute_get(arguments);
        }
        if command.eq_ignore_ascii_case(b"SET") {
            return self.execute_set(arguments);
        }
        if command.eq_ignore_ascii_case(b"DEL") || command.eq_ignore_ascii_case(b"UNLINK") {
            return self.execute_del(arguments);
        }
        if command.eq_ignore_ascii_case(b"RENAME") {
            return self.execute_rename(arguments, false);
        }
        if command.eq_ignore_ascii_case(b"RENAMENX") {
            return self.execute_rename(arguments, true);
        }
        if command.eq_ignore_ascii_case(b"KEYS") {
            return self.execute_keys(arguments);
        }
        if command.eq_ignore_ascii_case(b"FLUSHALL") || command.eq_ignore_ascii_case(b"FLUSHDB") {
            return self.execute_flush(arguments);
        }
        if command.eq_ignore_ascii_case(b"EXISTS") {
            return self.execute_exists(arguments);
        }
        if command.eq_ignore_ascii_case(b"MGET") {
            return self.execute_mget(arguments);
        }
        if command.eq_ignore_ascii_case(b"MSET") {
            return self.execute_mset(arguments);
        }
        if command.eq_ignore_ascii_case(b"INCRBY") {
            return self.execute_increment(arguments);
        }
        if command.eq_ignore_ascii_case(b"INCR") || command.eq_ignore_ascii_case(b"DECR") {
            let name = if command.eq_ignore_ascii_case(b"DECR") {
                "DECR"
            } else {
                "INCR"
            };
            return self.execute_increment_simple(&arguments, name);
        }
        if command.eq_ignore_ascii_case(b"DECRBY") {
            return self.execute_decrby(&arguments);
        }
        if command.eq_ignore_ascii_case(b"SETEX") {
            return self.execute_set_expiring(arguments, "setex", 1_000);
        }
        if command.eq_ignore_ascii_case(b"PSETEX") {
            return self.execute_set_expiring(arguments, "psetex", 1);
        }
        if command.eq_ignore_ascii_case(b"SETNX") {
            return self.execute_setnx(arguments);
        }
        if command.eq_ignore_ascii_case(b"GETSET") {
            return self.execute_get_set(arguments);
        }
        if command.eq_ignore_ascii_case(b"APPEND") {
            return self.execute_append(&arguments);
        }
        if command.eq_ignore_ascii_case(b"STRLEN") {
            return self.execute_strlen(&arguments);
        }
        if command.eq_ignore_ascii_case(b"GETRANGE") || command.eq_ignore_ascii_case(b"SUBSTR") {
            return self.execute_string_range(arguments);
        }
        if command.eq_ignore_ascii_case(b"SETBIT") {
            return self.execute_set_bit(arguments);
        }
        if command.eq_ignore_ascii_case(b"GETBIT") {
            return self.execute_get_bit(arguments);
        }
        if command.eq_ignore_ascii_case(b"BITCOUNT") {
            return self.execute_bit_count(arguments);
        }
        if command.eq_ignore_ascii_case(b"BITPOS") {
            return self.execute_bit_pos(arguments);
        }
        if command.eq_ignore_ascii_case(b"BITOP") {
            return self.prepare_bitmap_op(arguments);
        }
        if command.eq_ignore_ascii_case(b"BF.RESERVE") {
            return self.execute_bloom_reserve(arguments);
        }
        if command.eq_ignore_ascii_case(b"BF.ADD") {
            return self.prepare_bloom_add(arguments, false);
        }
        if command.eq_ignore_ascii_case(b"BF.MADD") {
            return self.prepare_bloom_add(arguments, true);
        }
        if command.eq_ignore_ascii_case(b"BF.INSERT") {
            return self.execute_bloom_insert(arguments);
        }
        if command.eq_ignore_ascii_case(b"BF.EXISTS") {
            return self.execute_bloom_exists(arguments, false);
        }
        if command.eq_ignore_ascii_case(b"BF.MEXISTS") {
            return self.execute_bloom_exists(arguments, true);
        }
        if command.eq_ignore_ascii_case(b"BF.INFO") {
            return self.execute_bloom_info(arguments);
        }
        if command.eq_ignore_ascii_case(b"BF.CARD") {
            return self.execute_bloom_card(arguments);
        }
        if command.eq_ignore_ascii_case(b"BF.SCANDUMP") {
            return self.execute_bloom_scandump(arguments);
        }
        if command.eq_ignore_ascii_case(b"BF.LOADCHUNK") {
            return self.prepare_bloom_load_chunk(arguments);
        }
        if command.eq_ignore_ascii_case(b"XADD") {
            return self.execute_xadd(arguments);
        }
        if command.eq_ignore_ascii_case(b"XLEN") {
            return self.execute_xlen(arguments);
        }
        if command.eq_ignore_ascii_case(b"XRANGE") {
            return self.execute_stream_range(arguments, false);
        }
        if command.eq_ignore_ascii_case(b"XREVRANGE") {
            return self.execute_stream_range(arguments, true);
        }
        if command.eq_ignore_ascii_case(b"XREAD") {
            return self.execute_xread(arguments);
        }
        if command.eq_ignore_ascii_case(b"XDEL") {
            return self.execute_xdel(arguments);
        }
        if command.eq_ignore_ascii_case(b"XTRIM") {
            return self.execute_xtrim(arguments);
        }
        if command.eq_ignore_ascii_case(b"HSET") {
            return self.execute_hash_set(arguments, false);
        }
        if command.eq_ignore_ascii_case(b"HMSET") {
            return self.execute_hash_set(arguments, true);
        }
        if command.eq_ignore_ascii_case(b"HSETNX") {
            return self.execute_hash_set_nx(arguments);
        }
        if command.eq_ignore_ascii_case(b"HINCRBY") {
            return self.execute_hash_increment(arguments);
        }
        if command.eq_ignore_ascii_case(b"HDEL") {
            return self.execute_hash_delete(arguments);
        }
        if command.eq_ignore_ascii_case(b"HGET") {
            return self.execute_hash_get(arguments);
        }
        if command.eq_ignore_ascii_case(b"HMGET") {
            return self.execute_hash_mget(arguments);
        }
        if command.eq_ignore_ascii_case(b"HGETALL") {
            return self.execute_hash_getall(arguments);
        }
        if command.eq_ignore_ascii_case(b"HKEYS") {
            return self.execute_hash_keys(arguments);
        }
        if command.eq_ignore_ascii_case(b"HVALS") {
            return self.execute_hash_values(arguments);
        }
        if command.eq_ignore_ascii_case(b"HLEN") {
            return self.execute_hash_len(arguments);
        }
        if command.eq_ignore_ascii_case(b"HEXISTS") {
            return self.execute_hash_exists(arguments);
        }
        if command.eq_ignore_ascii_case(b"LPUSH") {
            return self.execute_list_push(arguments, true);
        }
        if command.eq_ignore_ascii_case(b"RPUSH") {
            return self.execute_list_push(arguments, false);
        }
        if command.eq_ignore_ascii_case(b"LPOP") {
            return self.execute_list_pop(arguments, true);
        }
        if command.eq_ignore_ascii_case(b"RPOP") {
            return self.execute_list_pop(arguments, false);
        }
        if command.eq_ignore_ascii_case(b"LINDEX") {
            return self.execute_list_index(arguments);
        }
        if command.eq_ignore_ascii_case(b"LPOS") {
            return self.execute_list_position(arguments);
        }
        if command.eq_ignore_ascii_case(b"LRANGE") {
            return self.execute_list_range(arguments);
        }
        if command.eq_ignore_ascii_case(b"LLEN") {
            return self.execute_list_len(arguments);
        }
        if command.eq_ignore_ascii_case(b"LREM") {
            return self.execute_list_remove(arguments);
        }
        if command.eq_ignore_ascii_case(b"LSET") {
            return self.execute_list_set(arguments);
        }
        if command.eq_ignore_ascii_case(b"LTRIM") {
            return self.execute_list_trim(arguments);
        }
        if command.eq_ignore_ascii_case(b"SADD") {
            return self.execute_set_add(arguments);
        }
        if command.eq_ignore_ascii_case(b"SREM") {
            return self.execute_set_remove(arguments);
        }
        if command.eq_ignore_ascii_case(b"SPOP") {
            return self.execute_set_pop(arguments);
        }
        if command.eq_ignore_ascii_case(b"SRANDMEMBER") {
            return self.execute_set_random_member(arguments);
        }
        if command.eq_ignore_ascii_case(b"HRANDFIELD") {
            return self.execute_hash_random_field(arguments);
        }
        if command.eq_ignore_ascii_case(b"SMEMBERS") {
            return self.execute_set_members(arguments);
        }
        if command.eq_ignore_ascii_case(b"SISMEMBER") {
            return self.execute_set_is_member(arguments);
        }
        if command.eq_ignore_ascii_case(b"SCARD") {
            return self.execute_set_cardinality(arguments);
        }
        if command.eq_ignore_ascii_case(b"SDIFF") {
            return self.execute_set_difference(arguments);
        }
        if command.eq_ignore_ascii_case(b"SINTER") {
            return self.execute_set_intersection(arguments);
        }
        if command.eq_ignore_ascii_case(b"SUNION") {
            return self.execute_set_union(arguments);
        }
        if command.eq_ignore_ascii_case(b"SINTERSTORE") {
            return self.execute_set_store(arguments, SetCombine::Intersection);
        }
        if command.eq_ignore_ascii_case(b"SUNIONSTORE") {
            return self.execute_set_store(arguments, SetCombine::Union);
        }
        if command.eq_ignore_ascii_case(b"SDIFFSTORE") {
            return self.execute_set_store(arguments, SetCombine::Difference);
        }
        if command.eq_ignore_ascii_case(b"ZADD") {
            return self.execute_sorted_set_add(arguments);
        }
        if command.eq_ignore_ascii_case(b"ZINCRBY") {
            return self.execute_sorted_set_increment(arguments);
        }
        if command.eq_ignore_ascii_case(b"ZREM") {
            return self.execute_sorted_set_remove(arguments);
        }
        if command.eq_ignore_ascii_case(b"ZSCORE") {
            return self.execute_sorted_set_score(arguments);
        }
        if command.eq_ignore_ascii_case(b"ZCARD") {
            return self.execute_sorted_set_cardinality(arguments);
        }
        if command.eq_ignore_ascii_case(b"ZRANGE") {
            return self.execute_sorted_set_range(arguments);
        }
        if command.eq_ignore_ascii_case(b"ZREVRANGE") {
            return self.execute_sorted_set_reverse_range(arguments);
        }
        if command.eq_ignore_ascii_case(b"ZRANGEBYSCORE") {
            return self.execute_sorted_set_range_by_score(arguments, false);
        }
        if command.eq_ignore_ascii_case(b"ZREVRANGEBYSCORE") {
            return self.execute_sorted_set_range_by_score(arguments, true);
        }
        if command.eq_ignore_ascii_case(b"ZCOUNT") {
            return self.execute_sorted_set_count(arguments);
        }
        if command.eq_ignore_ascii_case(b"ZPOPMIN") {
            return self.execute_sorted_set_pop(arguments, false);
        }
        if command.eq_ignore_ascii_case(b"ZPOPMAX") {
            return self.execute_sorted_set_pop(arguments, true);
        }
        if command.eq_ignore_ascii_case(b"ZRANK") {
            return self.execute_sorted_set_rank(arguments, false);
        }
        if command.eq_ignore_ascii_case(b"ZREVRANK") {
            return self.execute_sorted_set_rank(arguments, true);
        }
        if command.eq_ignore_ascii_case(b"TYPE") {
            return self.execute_type(arguments);
        }
        if command.eq_ignore_ascii_case(b"DBSIZE") {
            return self.execute_dbsize(arguments);
        }
        if command.eq_ignore_ascii_case(b"SCAN") {
            return self.execute_scan(arguments);
        }
        if command.eq_ignore_ascii_case(b"HSCAN") {
            return self.execute_collection_scan(arguments, ScanTarget::Hash);
        }
        if command.eq_ignore_ascii_case(b"SSCAN") {
            return self.execute_collection_scan(arguments, ScanTarget::Set);
        }
        if command.eq_ignore_ascii_case(b"ZSCAN") {
            return self.execute_collection_scan(arguments, ScanTarget::SortedSet);
        }
        if command.eq_ignore_ascii_case(b"PEXPIRE") {
            return self.execute_expire(arguments, "pexpire", 1, false);
        }
        if command.eq_ignore_ascii_case(b"EXPIRE") {
            return self.execute_expire(arguments, "expire", 1_000, false);
        }
        if command.eq_ignore_ascii_case(b"PEXPIREAT") {
            return self.execute_expire(arguments, "pexpireat", 1, true);
        }
        if command.eq_ignore_ascii_case(b"EXPIREAT") {
            return self.execute_expire(arguments, "expireat", 1_000, true);
        }
        if command.eq_ignore_ascii_case(b"TTL") {
            return self.execute_ttl(arguments);
        }
        if command.eq_ignore_ascii_case(b"PTTL") {
            return self.execute_pttl(arguments);
        }
        if command.eq_ignore_ascii_case(b"PERSIST") {
            return self.execute_persist(arguments);
        }
        if command.eq_ignore_ascii_case(b"PING") {
            let reply = match arguments.len() {
                1 => Frame::simple_string("PONG"),
                _ => Frame::bulk_string(arguments[1].clone()),
            };
            return Ok((None, reply));
        }
        if command.eq_ignore_ascii_case(b"ECHO") {
            return Ok((None, Frame::bulk_string(arguments[1].clone())));
        }
        Err(Error::protocol(format!(
            "unknown command '{}'",
            String::from_utf8_lossy(command)
        )))
    }

    pub fn prepare_transaction(
        &self,
        requests: &[Request],
        write_time: u64,
    ) -> Result<(Operation, Frame)> {
        self.prepare_transaction_with_id(requests, write_time, None, Vec::new())
    }

    /// Wrap queued commands as one transaction entry. Nothing executes
    /// here: the commands run inside apply on every replica, so EXEC needs
    /// no trial run and no copy of the state.
    pub fn prepare_transaction_with_id(
        &self,
        requests: &[Request],
        write_time: u64,
        request_id: Option<ClientRequestId>,
        watch_expectations: Vec<(Bytes, Option<u64>)>,
    ) -> Result<(Operation, Frame)> {
        let operations = requests
            .iter()
            .cloned()
            .map(|request| Operation::Request { request })
            .collect();
        let operation = Operation::Transaction {
            operations,
            write_time: self.logical_time.max(write_time),
            watch_expectations,
        };
        let operation = request_id.map_or(operation.clone(), |request_id| Operation::Client {
            request_id,
            operation: Box::new(operation),
        });
        // The preview frame is never sent: the reply is produced by apply.
        Ok((operation, Frame::Array(Vec::new())))
    }

    /// Queue-time check for MULTI. A command that can never run — unknown
    /// name or wrong arity — is reported when it is queued and marks the
    /// transaction for an EXECABORT, instead of surfacing at EXEC.
    pub fn validate_queued_command(request: &Request) -> std::result::Result<(), String> {
        let Request::Command(arguments) = request;
        let Some(command) = arguments.first() else {
            return Err("ERR unknown command ''".to_string());
        };
        if command.eq_ignore_ascii_case(b"UNWATCH") {
            return if arguments.len() == 1 {
                Ok(())
            } else {
                Err("ERR wrong number of arguments for 'unwatch' command".to_string())
            };
        }
        let Some((name, min_args, max_args, _)) = command_spec(command) else {
            return Err(format!(
                "ERR unknown command '{}'",
                String::from_utf8_lossy(command)
            ));
        };
        if arguments.len() < *min_args || arguments.len() > *max_args {
            return Err(format!(
                "ERR wrong number of arguments for '{}' command",
                String::from_utf8_lossy(name).to_ascii_lowercase()
            ));
        }
        Ok(())
    }

    pub fn execute_request(&mut self, request: Request) -> Result<(Option<Operation>, Frame)> {
        let (operation, response) = self.prepare_request(request)?;
        if let Some(operation) = operation.clone() {
            let applied = self.apply(operation);
            if applied != ApplyResult::Response(response.clone()) {
                return Err(Error::server(format!(
                    "prepared response differs from applied response: prepared={response:?} applied={applied:?}"
                )));
            }
        }
        Ok((operation, response))
    }

    /// A private, empty view of this state for a script to run against:
    /// a key is brought over as the script first touches it, so the script
    /// reads and writes what it alone has seen, and this state is not
    /// touched. The view keeps this state's clocks.
    pub fn script_view(&self) -> Self {
        Self {
            logical_time: self.logical_time,
            replicated_time: self.replicated_time,
            observed_now: ObservedNow(AtomicU64::new(self.observed_now.0.load(Ordering::Relaxed))),
            // The view is empty, but what it writes lands next to all of this.
            memory_bytes: self.memory_bytes,
            max_memory: self.max_memory,
            ..Self::default()
        }
    }

    /// `take_key_from` for a view: the key is in its memory count already,
    /// with everything else the source holds.
    pub fn borrow_key_from(&mut self, source: &StateMachine, key: &Bytes) {
        let counted = self.memory_bytes;
        self.take_key_from(source, key);
        self.memory_bytes = counted;
    }

    /// Bring one key over from another state, as it is there: value, expiry
    /// and all. A key that is gone or expired there is gone here.
    pub fn take_key_from(&mut self, source: &StateMachine, key: &Bytes) {
        match source
            .values
            .get(key)
            .filter(|entry| !source.is_expired(entry))
        {
            Some(entry) => self.insert_entry(key.clone(), entry.clone()),
            None => {
                self.remove_entry(key);
            }
        }
    }

    /// The WATCH version of one key; `None` when the key does not exist,
    /// which is itself a version to compare against.
    pub fn key_version(&self, key: &Bytes) -> Option<u64> {
        self.watch_token(key)
    }

    /// The name of every key there is, expired ones included.
    pub fn key_names(&self) -> Vec<Bytes> {
        self.values.keys().cloned().collect()
    }

    /// Current WATCH version of each key; `None` means the key does not
    /// exist, which is itself a version clients can watch for.
    pub fn key_versions(&self, keys: &[Bytes]) -> Vec<(Bytes, Option<u64>)> {
        keys.iter()
            .map(|key| (key.clone(), self.watch_token(key)))
            .collect()
    }

    /// The WATCH version of a key. A logically expired key counts as
    /// absent, exactly as a later sweep will make it.
    fn watch_token(&self, key: &Bytes) -> Option<u64> {
        self.values
            .get(key)
            .filter(|entry| !self.is_expired(entry))
            .map(|entry| entry.version)
    }

    /// Cache a client response and evict the oldest entry once over
    /// capacity. With the deque the three per-write touches (dedup get,
    /// insert, oldest-entry removal) are all O(1); the BTreeMap variant
    /// paid O(log n) on each.
    fn cache_client_response(&mut self, request_id: ClientRequestId, response: Frame) {
        if self.client_results.insert(request_id, response).is_none() {
            self.client_results_order.push_back(request_id);
        }
        if self.client_results.len() > CLIENT_RESULT_CACHE_CAPACITY {
            // Post-recovery the deque starts empty while the map was
            // restored from the snapshot; rebuild the order once from the
            // restored keys (≤ capacity entries, sorted ≈ insertion order).
            if self.client_results_order.len() < self.client_results.len() {
                let mut ids: Vec<_> = self.client_results.keys().copied().collect();
                ids.sort_unstable();
                self.client_results_order = ids.into();
            }
            while self.client_results.len() > CLIENT_RESULT_CACHE_CAPACITY {
                let Some(oldest) = self.client_results_order.pop_front() else {
                    break;
                };
                self.client_results.remove(&oldest);
            }
        }
    }

    /// Replace or create a key, keeping the memory counter exact via one
    /// HashMap entry-API walk (merged get+insert into a single lookup).
    fn insert_entry(&mut self, key: Bytes, mut entry: Entry) {
        // Version lives inside Entry: on update, carry forward the old
        // version + 1; on insert, start at 1. One HashMap operation covers
        // both value write and version bump in one map operation.
        let new_expire_at = entry.expire_at;
        let old_expire_at = match self.values.entry(key.clone()) {
            std::collections::hash_map::Entry::Occupied(mut slot) => {
                self.version_clock = self.version_clock.wrapping_add(1);
                let new_version = self.version_clock as u64;
                let new_size = entry_size(&key, &entry);
                let old_expire_at = slot.get().expire_at;
                entry.version = new_version;
                let old = slot.insert(entry);
                self.memory_bytes = self
                    .memory_bytes
                    .saturating_sub(entry_size(&key, &old))
                    .saturating_add(new_size);
                old_expire_at
            }
            std::collections::hash_map::Entry::Vacant(slot) => {
                self.version_clock = self.version_clock.wrapping_add(1);
                entry.version = self.version_clock as u64;
                self.memory_bytes = self
                    .memory_bytes
                    .saturating_add(entry_size(slot.key(), &entry));
                if self.scan_order.is_built() {
                    self.scan_order.locked().key_added(slot.key());
                }
                slot.insert(entry);
                None
            }
        };
        // Rewrites that keep a TTL (INCR on a TTL'd counter) do not touch the
        // wheel, and persisting (expire_at -> None) leaves the timer to find
        // out when it fires.
        if new_expire_at != old_expire_at {
            self.schedule_expiry(&key, new_expire_at);
        }
    }

    /// Arm the expiry wheel for a key whose expiration changed. Timers are
    /// advisory: one that fires asks for the entry's current expire_at, so
    /// overwrites, persists, and deletes render an early one harmless.
    fn schedule_expiry(&mut self, key: &Bytes, expire_at: Option<u64>) {
        if let Some(expire_at) = expire_at {
            // The replicated clock, so the timer lands in the same bucket
            // on every replica.
            self.expiry_wheel
                .insert_at(self.logical_time, key.clone(), expire_at);
        }
    }

    /// Whether the wheel holds a timer at or before the logical clock, live
    /// or stale: a sweep is what takes both kinds out again. A peek through
    /// the wheel — no keyspace scan.
    pub fn expiration_due(&self) -> bool {
        self.expiry_wheel.needs_sweep(self.visible_now())
    }

    /// Timers the expiry wheel is holding, stale ones included.
    pub fn expiry_timers(&self) -> usize {
        self.expiry_wheel.len()
    }

    /// Advance the wheel and unlink the due keys it comes across. Pure
    /// memory reclamation: reads already hide logically expired entries, and
    /// this runs on every replica through the replicated sweep operation.
    ///
    /// One sweep looks at `EXPIRY_SWEEP_SLICE` timers, so a mass expiry is
    /// reclaimed over several entries rather than in one apply that every
    /// read and write would wait behind. What is left of it stays due, and
    /// the leader's worker sweeps again until the wheel is clean.
    pub fn expire_sweep(&mut self) -> usize {
        let mut due: Vec<Bytes> = Vec::new();
        self.expiry_wheel.advance_to(
            self.logical_time,
            EXPIRY_SWEEP_SLICE,
            |key| self.values.get(key).and_then(|entry| entry.expire_at),
            |key, _| due.push(key),
        );
        let mut unlinked = 0;
        for key in &due {
            if self.remove_entry(key) {
                unlinked += 1;
            }
        }
        unlinked
    }

    /// Rebuild the wheel from the recovered entries (the wheel itself is
    /// not serialized).
    pub fn rebuild_expiry_wheel(&mut self) {
        self.expiry_wheel.reset(self.logical_time);
        let timers: Vec<(Bytes, u64)> = self
            .values
            .iter()
            .filter_map(|(key, entry)| entry.expire_at.map(|at| (key.clone(), at)))
            .collect();
        for (key, expire_at) in timers {
            self.expiry_wheel.insert(key, expire_at);
        }
    }

    /// Delete a key, keeping the memory counter exact; reports whether the
    /// key existed.
    fn remove_entry(&mut self, key: &Bytes) -> bool {
        match self.values.remove(key) {
            Some(removed) => {
                self.memory_bytes = self.memory_bytes.saturating_sub(entry_size(key, &removed));
                self.note_scan_key_removed(key);
                true
            }
            None => false,
        }
    }

    /// Set the OOM write-rejection threshold.
    pub fn set_max_memory(&mut self, max_memory: Option<u64>) {
        self.max_memory = max_memory;
    }

    pub fn max_memory_limit(&self) -> Option<u64> {
        self.max_memory
    }

    /// Recompute the memory counter from the stored entries (used after
    /// recovery). Expired entries count too: they are still in memory, and
    /// the sweep that removes them subtracts their size.
    pub fn recompute_memory(&mut self) {
        self.memory_bytes = self
            .values
            .iter()
            .map(|(key, entry)| entry_size(key, entry))
            .sum();
    }

    /// Current live payload size in bytes.
    pub fn memory_usage(&self) -> u64 {
        self.memory_bytes
    }

    /// Reject a write whose new payload would exceed the memory limit.
    ///
    /// The estimate charges the full size of the new data even when it
    /// replaces an existing key, which is deliberately conservative: the
    /// gate may refuse a write slightly early but never admits one that
    /// overshoots. Reads and deletions always pass.
    fn check_memory(&self, operation: &Operation) -> Result<()> {
        self.check_memory_with_limit(operation, self.max_memory)
    }

    fn check_memory_with_limit(
        &self,
        operation: &Operation,
        max_memory: Option<u64>,
    ) -> Result<()> {
        let Some(max_memory) = max_memory else {
            return Ok(());
        };
        let incoming = match operation {
            // The filter is allocated in full when the key is missing.
            Operation::BloomCreate { key, spec } if self.live_entry(key).is_none() => {
                let rate = f64::from_bits(spec.error_rate);
                BloomLayer::shape_bytes(
                    spec.capacity,
                    if spec.non_scaling || spec.expansion == 0 {
                        rate
                    } else {
                        rate * BLOOM_TIGHTENING
                    },
                )
            }
            Operation::BloomLoadChunk {
                key,
                iterator,
                data,
            } if self.live_entry(key).is_none() && *iterator == 1 => {
                // Asked for its size and turned down: nothing is built.
                let mut asked = 0;
                let _ = ScalableBloom::from_dump_header(data, |bytes| {
                    asked = bytes;
                    false
                });
                asked
            }
            // A bit past the end grows the string; anything else flips in
            // place.
            Operation::BitmapSet { key, offset, .. } => {
                let current = self
                    .string_bytes(key)
                    .ok()
                    .flatten()
                    .map_or(0, |bytes| bytes.len() as u64);
                (offset / 8 + 1).saturating_sub(current)
            }
            operation => self.memory_growth(operation),
        };
        if self.memory_bytes.saturating_add(incoming) > max_memory {
            return Err(Error::protocol(
                "OOM command not allowed when used memory > 'maxmemory'",
            ));
        }
        Ok(())
    }

    pub fn snapshot(&self) -> std::collections::HashMap<Bytes, Value> {
        self.values
            .iter()
            .filter(|(_, entry)| !self.is_expired(entry))
            .map(|(key, entry)| (key.clone(), entry.value.clone()))
            .collect()
    }

    pub fn logical_time(&self) -> u64 {
        self.logical_time
    }

    /// Move the replicated clock to at least `logical_time`: what applying
    /// an entry stamped with it does. The node's own clock moves with it.
    pub fn advance_logical_time(&mut self, logical_time: u64) {
        self.logical_time = self.logical_time.max(logical_time);
        self.replicated_time = self.replicated_time.max(logical_time);
    }

    /// Move only this node's own clock. The leader stamps new entries with
    /// it between entries; apply must never see it, so it stays out of
    /// `replicated_time`.
    pub fn advance_local_clock(&mut self, logical_time: u64) {
        self.logical_time = self.logical_time.max(logical_time);
    }

    /// The clock expiry checks read. Inside apply it is the replicated
    /// clock alone; everywhere else the replicated clock or the latest
    /// wall-clock observation, whichever is later.
    fn visible_now(&self) -> u64 {
        if self.applying {
            return self.logical_time;
        }
        self.logical_time
            .max(self.observed_now.0.load(Ordering::Relaxed))
    }

    /// Record the wall clock for read paths. Advisory and local: it only
    /// decides what reads show, never what apply computes.
    pub fn observe_now(&self, now: u64) {
        self.observed_now.0.fetch_max(now, Ordering::Relaxed);
    }

    fn is_expired(&self, entry: &Entry) -> bool {
        entry.expired_at(self.visible_now())
    }

    /// The entry of a live key; a logically expired key counts as absent.
    fn live_entry_mut(&mut self, key: &Bytes) -> Option<&mut Entry> {
        let now = self.visible_now();
        self.values
            .get_mut(key)
            .filter(|entry| !entry.expired_at(now))
    }

    fn execute_get(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("GET", &arguments, 2)?;
        let value = self
            .values
            .get(&arguments[1])
            .filter(|entry| !self.is_expired(entry))
            .map(|entry| &entry.value);
        Ok((None, string_value_to_frame(value)?))
    }

    /// The deadline an expiration argument names: a whole number of units
    /// from now, or an absolute one. Zero and anything past the clock are
    /// not expirations, as in Redis.
    fn expiration_deadline(
        &self,
        value: &Bytes,
        unit_ms: u64,
        absolute: bool,
        name: &'static str,
    ) -> Result<u64> {
        let invalid = |name: &'static str| {
            Error::protocol(format!("ERR invalid expire time in '{name}' command"))
        };
        let value = u64::try_from(parse_canonical_i64(value, NOT_AN_INTEGER)?)
            .map_err(|_| invalid(name))?;
        if value == 0 {
            return Err(invalid(name));
        }
        let milliseconds = value.checked_mul(unit_ms).ok_or_else(|| invalid(name))?;
        if absolute {
            // Deadlines live in a signed 64-bit clock.
            if milliseconds > i64::MAX as u64 {
                return Err(invalid(name));
            }
            Ok(milliseconds)
        } else {
            self.logical_time
                .checked_add(milliseconds)
                .filter(|deadline| *deadline <= i64::MAX as u64)
                .ok_or_else(|| invalid(name))
        }
    }

    /// SET key value [NX|XX] [GET] [EX s|PX ms|EXAT s|PXAT ms|KEEPTTL]
    fn execute_set(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        // `None` for no expiration, `Some(None)` for KEEPTTL.
        let mut expiration: Option<Option<u64>> = None;
        let mut only_if_exists = false;
        let mut only_if_missing = false;
        let mut return_previous = false;
        let mut index = 3;
        while let Some(option) = arguments.get(index) {
            let is = |name: &[u8]| option.eq_ignore_ascii_case(name);
            if is(b"NX") || is(b"XX") {
                if only_if_exists || only_if_missing {
                    return Err(syntax_error());
                }
                only_if_missing = is(b"NX");
                only_if_exists = is(b"XX");
                index += 1;
            } else if is(b"KEEPTTL") {
                if expiration.is_some() {
                    return Err(syntax_error());
                }
                expiration = Some(None);
                index += 1;
            } else if is(b"GET") {
                return_previous = true;
                index += 1;
            } else if is(b"EX") || is(b"PX") || is(b"EXAT") || is(b"PXAT") {
                if expiration.is_some() {
                    return Err(syntax_error());
                }
                let value = arguments.get(index + 1).ok_or_else(syntax_error)?;
                let deadline = self.expiration_deadline(
                    value,
                    if is(b"EX") || is(b"EXAT") { 1_000 } else { 1 },
                    is(b"EXAT") || is(b"PXAT"),
                    "set",
                )?;
                expiration = Some(Some(deadline));
                index += 2;
            } else {
                return Err(syntax_error());
            }
        }
        let existing = self.live_entry(&arguments[1]).map(|entry| &entry.value);
        // GET reads the old value first: a key of another type fails there,
        // NX or not, and nothing is written.
        if return_previous && existing.is_some_and(|value| !matches!(value, Value::String(_))) {
            return Err(Error::protocol(WRONG_TYPE));
        }
        let old_value = || match existing {
            Some(Value::String(old)) => Frame::BulkString(old.clone()),
            _ => Frame::Null,
        };
        let present = existing.is_some();
        if (only_if_missing && present) || (only_if_exists && !present) {
            return Ok((
                None,
                if return_previous {
                    old_value()
                } else {
                    Frame::Null
                },
            ));
        }
        let response = if return_previous {
            old_value()
        } else {
            Frame::simple_string("OK")
        };
        Ok((
            Some(Operation::SetWithExpiration {
                key: arguments[1].clone(),
                value: arguments[2].clone(),
                expire_at: expiration.flatten(),
                write_time: self.logical_time,
                only_if_exists,
                only_if_missing,
                keep_ttl: expiration == Some(None),
                return_previous,
            }),
            response,
        ))
    }

    /// SETEX key seconds value and PSETEX key milliseconds value.
    fn execute_set_expiring(
        &self,
        arguments: Vec<Bytes>,
        name: &'static str,
        unit_ms: u64,
    ) -> Result<(Option<Operation>, Frame)> {
        let expire_at = self.expiration_deadline(&arguments[2], unit_ms, false, name)?;
        Ok((
            Some(Operation::SetWithExpiration {
                key: arguments[1].clone(),
                value: arguments[3].clone(),
                expire_at: Some(expire_at),
                write_time: self.logical_time,
                only_if_exists: false,
                only_if_missing: false,
                keep_ttl: false,
                return_previous: false,
            }),
            Frame::simple_string("OK"),
        ))
    }

    /// SETNX key value: 1 when it set the key, 0 when the key was there.
    fn execute_setnx(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        if self.live_entry(&arguments[1]).is_some() {
            return Ok((None, Frame::Integer(0)));
        }
        Ok((
            Some(Operation::SetIfMissing {
                key: arguments[1].clone(),
                value: arguments[2].clone(),
            }),
            Frame::Integer(1),
        ))
    }

    /// GETSET key value: the old value, and the TTL goes with it.
    fn execute_get_set(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        let previous = match self.live_entry(&arguments[1]).map(|entry| &entry.value) {
            None => Frame::Null,
            Some(Value::String(old)) => Frame::BulkString(old.clone()),
            Some(_) => return Err(Error::protocol(WRONG_TYPE)),
        };
        Ok((
            Some(Operation::GetSet {
                key: arguments[1].clone(),
                value: arguments[2].clone(),
            }),
            previous,
        ))
    }

    fn execute_del(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("DEL", &arguments, 2)?;
        let operation = Operation::Delete {
            keys: unique_keys(&arguments[1..]),
        };
        let removed = operation
            .keys()
            .iter()
            .filter(|key| {
                self.values
                    .get(*key)
                    .is_some_and(|entry| !self.is_expired(entry))
            })
            .count();
        if removed == 0 {
            return Ok((None, Frame::Integer(0)));
        }
        Ok((Some(operation), Frame::Integer(removed as i64)))
    }

    fn execute_exists(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("EXISTS", &arguments, 2)?;
        // Redis counts every argument, duplicates included.
        let count = arguments[1..]
            .iter()
            .filter(|key| {
                self.values
                    .get(*key)
                    .is_some_and(|entry| !self.is_expired(entry))
            })
            .count();
        Ok((None, Frame::Integer(count as i64)))
    }

    fn execute_mget(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("MGET", &arguments, 2)?;
        let mut values = Vec::with_capacity(arguments.len() - 1);
        for key in &arguments[1..] {
            // A key of another type reads as missing here, as in Redis.
            values.push(match self.live_entry(key).map(|entry| &entry.value) {
                Some(Value::String(value)) => Frame::BulkString(value.clone()),
                _ => Frame::Null,
            });
        }
        Ok((None, Frame::Array(values)))
    }

    fn execute_mset(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("MSET", &arguments, 3)?;
        if !(arguments.len() - 1).is_multiple_of(2) {
            return Err(Error::protocol(
                "wrong number of arguments for 'mset' command",
            ));
        }
        let mut pairs = Vec::with_capacity((arguments.len() - 1) / 2);
        for pair in arguments[1..].chunks_exact(2) {
            pairs.push((pair[0].clone(), pair[1].clone()));
        }
        let operation = Operation::MultiSet { pairs };
        Ok((Some(operation), Frame::simple_string("OK")))
    }

    fn execute_increment(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("INCRBY", &arguments, 3)?;
        let increment = parse_canonical_i64(&arguments[2], NOT_AN_INTEGER)?;
        self.prepare_increment(arguments[1].clone(), increment)
    }

    /// INCR/DECR: INCRBY with an implicit ±1 step.
    fn execute_increment_simple(
        &self,
        arguments: &[Bytes],
        name: &str,
    ) -> Result<(Option<Operation>, Frame)> {
        let increment: i64 = if name == "DECR" { -1 } else { 1 };
        expect_arity(name, arguments, 2)?;
        self.prepare_increment(arguments[1].clone(), increment)
    }

    /// DECRBY key n: INCRBY with the negated step. Redis cannot negate its
    /// smallest number and answers with the overflow reply.
    fn execute_decrby(&self, arguments: &[Bytes]) -> Result<(Option<Operation>, Frame)> {
        expect_arity("DECRBY", arguments, 3)?;
        let decrement = parse_canonical_i64(&arguments[2], NOT_AN_INTEGER)?;
        let increment = decrement
            .checked_neg()
            .ok_or_else(|| Error::protocol(OVERFLOW))?;
        self.prepare_increment(arguments[1].clone(), increment)
    }

    /// APPEND key suffix: read-modify-write must happen at apply time so
    /// concurrent appends in one batch cannot lose updates; prepare only
    /// predicts the reply length.
    fn execute_append(&self, arguments: &[Bytes]) -> Result<(Option<Operation>, Frame)> {
        expect_arity("APPEND", arguments, 3)?;
        let key = arguments[1].clone();
        let suffix = arguments[2].clone();
        let current_len = match self
            .values
            .get(&key)
            .filter(|entry| !self.is_expired(entry))
            .map(|entry| &entry.value)
        {
            None => 0,
            Some(Value::String(bytes)) => bytes.len() as u64,
            Some(_) => return Err(Error::protocol(WRONG_TYPE)),
        };
        let operation = Operation::Append {
            key: key.clone(),
            suffix: suffix.clone(),
        };
        Ok((
            Some(operation),
            Frame::Integer((current_len + suffix.len() as u64) as i64),
        ))
    }

    /// STRLEN key: the length of the string value, or 0 when missing.
    fn execute_strlen(&self, arguments: &[Bytes]) -> Result<(Option<Operation>, Frame)> {
        expect_arity("STRLEN", arguments, 2)?;
        let key = &arguments[1];
        let length = match self
            .values
            .get(key)
            .filter(|entry| !self.is_expired(entry))
            .map(|entry| &entry.value)
        {
            None => 0,
            Some(Value::String(bytes)) => bytes.len() as u64,
            Some(_) => return Err(Error::protocol(WRONG_TYPE)),
        };
        Ok((None, Frame::Integer(length as i64)))
    }

    /// INCR and friends: the sum is computed here for the reply, and again
    /// at apply from the state at the log position.
    fn prepare_increment(&self, key: Bytes, increment: i64) -> Result<(Option<Operation>, Frame)> {
        let total = self
            .counter_value(&key)?
            .checked_add(increment)
            .ok_or_else(|| Error::protocol(OVERFLOW))?;
        Ok((
            Some(Operation::Increment { key, increment }),
            Frame::Integer(total),
        ))
    }

    /// The number a counter key holds, read the way Redis reads one: a
    /// canonical integer. 0 when the key is missing.
    fn counter_value(&self, key: &Bytes) -> Result<i64> {
        match self.live_entry(key).map(|entry| &entry.value) {
            None => Ok(0),
            Some(Value::String(bytes)) => parse_canonical_i64(bytes, NOT_AN_INTEGER),
            Some(_) => Err(Error::protocol(WRONG_TYPE)),
        }
    }

    /// Apply-time APPEND: concatenate and report the combined length.
    fn apply_append(&mut self, key: Bytes, suffix: Bytes) -> ApplyResult {
        const WRONG_TYPE: &str =
            "WRONGTYPE Operation against a key holding the wrong kind of value";
        let existing = self
            .values
            .get(&key)
            .filter(|entry| !self.is_expired(entry))
            .cloned();
        let expire_at = existing.as_ref().and_then(|entry| entry.expire_at);
        let mut base = match existing.map(|entry| entry.value) {
            None => Bytes::new(),
            Some(Value::String(bytes)) => bytes,
            Some(_) => {
                return ApplyResult::Response(Frame::error(WRONG_TYPE));
            }
        };
        let mut combined = Vec::with_capacity(base.len() + suffix.len());
        combined.extend_from_slice(&base);
        combined.extend_from_slice(&suffix);
        base = Bytes::from(combined);
        let length = base.len() as i64;
        self.insert_entry(
            key,
            Entry {
                value: Value::String(base),
                expire_at,
                version: 0,
            },
        );
        ApplyResult::Response(Frame::Integer(length))
    }

    fn execute_type(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("TYPE", &arguments, 2)?;
        let value = match self.live_entry(&arguments[1]) {
            Some(entry) => type_name(&entry.value),
            None => "none",
        };
        Ok((None, Frame::simple_string(value)))
    }

    fn execute_dbsize(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("DBSIZE", &arguments, 1)?;
        Ok((
            None,
            Frame::Integer(
                self.values
                    .values()
                    .filter(|entry| !self.is_expired(entry))
                    .count() as i64,
            ),
        ))
    }

    /// KEYS pattern: every live key the glob names, in byte order.
    fn execute_keys(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("KEYS", &arguments, 2)?;
        let mut keys: Vec<Bytes> = self
            .values
            .iter()
            .filter(|(_, entry)| !self.is_expired(entry))
            .filter(|(key, _)| glob_match(&arguments[1], key))
            .map(|(key, _)| key.clone())
            .collect();
        keys.sort_unstable();
        Ok((
            None,
            Frame::Array(keys.into_iter().map(Frame::BulkString).collect()),
        ))
    }

    /// RENAME key newkey, or RENAMENX when the new key must be free. The
    /// value moves with its TTL.
    fn execute_rename(
        &self,
        arguments: Vec<Bytes>,
        only_if_missing: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        let name = if only_if_missing {
            "RENAMENX"
        } else {
            "RENAME"
        };
        expect_arity(name, &arguments, 3)?;
        let key = &arguments[1];
        let to = &arguments[2];
        if self.live_entry(key).is_none() {
            return Err(Error::protocol("ERR no such key"));
        }
        let set = |done: bool| {
            if only_if_missing {
                Frame::Integer(i64::from(done))
            } else {
                Frame::simple_string("OK")
            }
        };
        // Renaming a key to itself changes nothing.
        if key == to {
            return Ok((None, set(!only_if_missing)));
        }
        if only_if_missing && self.live_entry(to).is_some() {
            return Ok((None, set(false)));
        }
        Ok((
            Some(Operation::Rename {
                key: key.clone(),
                to: to.clone(),
                only_if_missing,
            }),
            set(true),
        ))
    }

    /// FLUSHALL [ASYNC|SYNC] and FLUSHDB [ASYNC|SYNC]: nothing is ever
    /// freed on another thread here, so the mode makes no difference.
    fn execute_flush(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        // Either mode may be named, as often as it likes, but not both.
        let mut named: Option<bool> = None;
        for mode in &arguments[1..] {
            let asynchronous = if mode.eq_ignore_ascii_case(b"ASYNC") {
                true
            } else if mode.eq_ignore_ascii_case(b"SYNC") {
                false
            } else {
                return Err(syntax_error());
            };
            if named.is_some_and(|previous| previous != asynchronous) {
                return Err(syntax_error());
            }
            named = Some(asynchronous);
        }
        Ok((Some(Operation::Flush), Frame::simple_string("OK")))
    }

    /// EXPIRE / PEXPIRE / EXPIREAT / PEXPIREAT: one executor over the
    /// unit, whether the timeout is relative, and the NX/XX/GT/LT flags.
    fn execute_expire(
        &self,
        arguments: Vec<Bytes>,
        name: &'static str,
        unit_ms: i64,
        absolute: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        let key = arguments[1].clone();
        let value = parse_signed_i64(&arguments[2], name)?;
        let mut only_without_ttl = false;
        let mut only_with_ttl = false;
        let mut only_greater = false;
        let mut only_smaller = false;
        for flag in &arguments[3..] {
            if flag.eq_ignore_ascii_case(b"NX") {
                if only_with_ttl {
                    return Err(Error::protocol(
                        "ERR NX and XX options at the same time are not compatible",
                    ));
                }
                only_without_ttl = true;
            } else if flag.eq_ignore_ascii_case(b"XX") {
                if only_without_ttl {
                    return Err(Error::protocol(
                        "ERR NX and XX options at the same time are not compatible",
                    ));
                }
                only_with_ttl = true;
            } else if flag.eq_ignore_ascii_case(b"GT") {
                if only_smaller {
                    return Err(Error::protocol(
                        "ERR GT and LT options at the same time are not compatible",
                    ));
                }
                only_greater = true;
            } else if flag.eq_ignore_ascii_case(b"LT") {
                if only_greater {
                    return Err(Error::protocol(
                        "ERR GT and LT options at the same time are not compatible",
                    ));
                }
                only_smaller = true;
            } else {
                return Err(Error::protocol(format!(
                    "ERR wrong number of arguments for '{name}' command"
                )));
            }
        }
        if only_without_ttl && (only_greater || only_smaller) {
            return Err(Error::protocol(
                "ERR GT, LT, and/or NX options at the same time are not compatible",
            ));
        }
        let now = self.visible_now();
        // The key's current deadline; `None` inside means "no TTL".
        let Some(current) = self
            .values
            .get(&key)
            .filter(|entry| !entry.expired_at(now))
            .map(|entry| entry.expire_at)
        else {
            return Ok((None, Frame::Integer(0)));
        };
        // `None` is a deadline in the past: Redis deletes the key.
        let deadline = if absolute {
            // The argument is in the command's unit, the clock in milliseconds.
            let milliseconds = value.checked_mul(unit_ms).ok_or_else(|| {
                Error::protocol(format!("ERR invalid expire time in '{name}' command"))
            })?;
            u64::try_from(milliseconds)
                .ok()
                .filter(|deadline| *deadline > now)
        } else {
            match value.checked_mul(unit_ms) {
                Some(0..) => now
                    .checked_add(value as u64 * unit_ms as u64)
                    .map(Some)
                    .ok_or_else(|| {
                        Error::protocol(format!("ERR invalid expire time in '{name}' command"))
                    })?,
                Some(_) => None,
                None => {
                    return Err(Error::protocol(format!(
                        "ERR invalid expire time in '{name}' command"
                    )));
                }
            }
        };
        let skipped = Ok((None, Frame::Integer(0)));
        if only_without_ttl && current.is_some() {
            return skipped;
        }
        if only_with_ttl && current.is_none() {
            return skipped;
        }
        if only_greater && deadline.is_none_or(|deadline| current.is_none_or(|ttl| deadline <= ttl))
        {
            return skipped;
        }
        if only_smaller
            && deadline.is_some_and(|deadline| current.is_some_and(|ttl| ttl <= deadline))
        {
            return skipped;
        }
        let operation = match deadline {
            Some(expire_at) => Operation::Expire {
                key,
                expire_at,
                write_time: self.logical_time,
            },
            None => Operation::Delete { keys: vec![key] },
        };
        Ok((Some(operation), Frame::Integer(1)))
    }

    fn execute_pttl(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("PTTL", &arguments, 2)?;
        let Some(entry) = self.values.get(&arguments[1]) else {
            return Ok((None, Frame::Integer(-2)));
        };
        let Some(expire_at) = entry.expire_at else {
            return Ok((None, Frame::Integer(-1)));
        };
        let now = self.visible_now();
        if expire_at <= now {
            return Ok((None, Frame::Integer(-2)));
        }
        Ok((None, Frame::Integer(expire_at.saturating_sub(now) as i64)))
    }

    fn execute_ttl(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("TTL", &arguments, 2)?;
        let Some(entry) = self.values.get(&arguments[1]) else {
            return Ok((None, Frame::Integer(-2)));
        };
        let Some(expire_at) = entry.expire_at else {
            return Ok((None, Frame::Integer(-1)));
        };
        let now = self.visible_now();
        if expire_at <= now {
            return Ok((None, Frame::Integer(-2)));
        }
        let milliseconds = expire_at.saturating_sub(now);
        let seconds = milliseconds.saturating_add(500) / 1_000;
        Ok((None, Frame::Integer(seconds.min(i64::MAX as u64) as i64)))
    }

    fn execute_persist(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("PERSIST", &arguments, 2)?;
        let Some(entry) = self.values.get(&arguments[1]) else {
            return Ok((None, Frame::Integer(0)));
        };
        if self.is_expired(entry) || entry.expire_at.is_none() {
            return Ok((None, Frame::Integer(0)));
        }
        Ok((
            Some(Operation::Persist {
                key: arguments[1].clone(),
                write_time: self.logical_time,
            }),
            Frame::Integer(1),
        ))
    }

    /// ZADD key [NX|XX] [GT|LT] [CH] score member [score member ...]
    fn execute_sorted_set_add(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("ZADD", &arguments, 4)?;
        let (mut nx, mut xx, mut gt, mut lt, mut count_changes) =
            (false, false, false, false, false);
        let mut index = 2;
        while let Some(flag) = arguments.get(index) {
            if flag.eq_ignore_ascii_case(b"NX") {
                nx = true;
            } else if flag.eq_ignore_ascii_case(b"XX") {
                xx = true;
            } else if flag.eq_ignore_ascii_case(b"GT") {
                gt = true;
            } else if flag.eq_ignore_ascii_case(b"LT") {
                lt = true;
            } else if flag.eq_ignore_ascii_case(b"CH") {
                count_changes = true;
            } else {
                break;
            }
            index += 1;
        }
        if index == arguments.len() {
            return Err(Error::protocol(
                "ERR wrong number of arguments for 'zadd' command",
            ));
        }
        if !(arguments.len() - index).is_multiple_of(2) {
            return Err(syntax_error());
        }
        if nx && xx {
            return Err(Error::protocol(
                "ERR XX and NX options at the same time are not compatible",
            ));
        }
        if (gt && lt) || (nx && (gt || lt)) {
            return Err(Error::protocol(
                "ERR GT, LT, and/or NX options at the same time are not compatible",
            ));
        }
        let mode = SortedSetMode {
            add_missing: !xx,
            change: match (nx, gt, lt) {
                (true, _, _) => ScoreChange::Never,
                (_, true, _) => ScoreChange::IfGreater,
                (_, _, true) => ScoreChange::IfLesser,
                _ => ScoreChange::Always,
            },
        };
        let key = arguments[1].clone();
        let mut entries = Vec::with_capacity((arguments.len() - index) / 2);
        for pair in arguments[index..].chunks_exact(2) {
            entries.push((pair[1].clone(), parse_score(&pair[0])?));
        }
        // Counted against the set as it is now; apply counts again at its
        // log position.
        let (added, moved) = match self.sorted_set_for_key(&key)? {
            Some(sorted_set) => sorted_set.tally(&entries, &mode),
            None if mode.add_missing => SortedSet::default().tally(&entries, &mode),
            None => (0, 0),
        };
        let counted = added + if count_changes { moved } else { 0 };
        Ok((
            Some(Operation::SortedSetUpsert {
                key,
                entries,
                mode,
                count_changes,
            }),
            Frame::Integer(counted as i64),
        ))
    }
}

fn string_value_to_frame(value: Option<&Value>) -> Result<Frame> {
    match value {
        Some(Value::String(value)) => Ok(Frame::BulkString(value.clone())),
        Some(_) => Err(wrong_type_error()),
        None => Ok(Frame::Null),
    }
}

fn set_frame(members: Vec<Bytes>) -> Frame {
    Frame::Set(members.into_iter().map(Frame::BulkString).collect())
}

/// The no-op SPOP reply: nil without a count, an empty array with one.
fn empty_pop_reply(count: Option<u64>) -> Frame {
    match count {
        Some(_) => Frame::Array(Vec::new()),
        None => Frame::Null,
    }
}

/// Entropy for read-only sampling commands (SRANDMEMBER, HRANDFIELD).
/// Their replies are never replicated, so any stream is correct; mixing a
/// global counter just keeps consecutive calls independent.
static SAMPLER_NONCE: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0x517c_3d4e_19f2_8ab1);

fn read_sampler(key: &Bytes, logical_time: u64) -> DeterministicRng {
    let nonce = SAMPLER_NONCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    DeterministicRng::new(key, logical_time ^ nonce.rotate_left(17))
}

/// Largest `count` for the with-repetition random commands. The reply
/// carries one element per repetition, so the bound keeps a single command
/// from allocating without limit.
const MAX_REPETITIONS: i64 = 1_000_000;

const INVALID_STREAM_ID: &str = "ERR Invalid stream ID specified as stream command argument";
const NOT_AN_INTEGER: &str = "ERR value is not an integer or out of range";

/// An integer exactly as Redis prints it: no plus sign, no leading zeros,
/// no minus zero. `message` is the error for anything else.
fn parse_canonical_i64(value: &Bytes, message: &'static str) -> Result<i64> {
    let text = std::str::from_utf8(value).map_err(|_| Error::protocol(message))?;
    text.parse::<i64>()
        .ok()
        .filter(|number| number.to_string() == text)
        .ok_or_else(|| Error::protocol(message))
}

fn syntax_error() -> Error {
    Error::protocol("ERR syntax error")
}

fn parse_repetition_count(value: &Bytes) -> Result<i64> {
    let count = parse_signed_i64(value, "count")?;
    if count < -MAX_REPETITIONS {
        return Err(Error::protocol(
            "ERR value is out of range, must be positive",
        ));
    }
    Ok(count)
}

fn wrong_type_error() -> Error {
    Error::protocol("WRONGTYPE Operation against a key holding the wrong kind of value")
}

/// The name TYPE answers for a value.
fn type_name(value: &Value) -> &'static str {
    match value {
        Value::String(_) => "string",
        Value::BloomFilter { .. } | Value::ScalableBloom(_) => "MBbloom--",
        Value::Stream { .. } => "stream",
        Value::Hash(_) => "hash",
        Value::List(_) => "list",
        Value::Set(_) => "set",
        Value::SortedSet(_) => "zset",
    }
}

fn wrong_type_frame() -> Frame {
    Frame::error(WRONG_TYPE)
}

/// HSET replies with the added-field count; HMSET (return_simple) with OK.
fn hash_reply(return_simple: bool, added: i64) -> ApplyResult {
    if return_simple {
        ApplyResult::Response(Frame::simple_string("OK"))
    } else {
        ApplyResult::Response(Frame::Integer(added))
    }
}

/// The distinct keys in argument order; `DEL` removes and counts each
/// key once however often it is listed.
fn unique_keys(keys: &[Bytes]) -> Vec<Bytes> {
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity(keys.len());
    let mut unique = Vec::with_capacity(keys.len());
    for key in keys {
        if seen.insert(key) {
            unique.push(key.clone());
        }
    }
    unique
}

fn expect_arity(command: &str, arguments: &[Bytes], expected: usize) -> Result<()> {
    if arguments.len() != expected {
        return Err(Error::protocol(format!(
            "wrong number of arguments for '{command}' command"
        )));
    }
    Ok(())
}

fn expect_min_arity(command: &str, arguments: &[Bytes], minimum: usize) -> Result<()> {
    if arguments.len() < minimum {
        return Err(Error::protocol(format!(
            "wrong number of arguments for '{command}' command"
        )));
    }
    Ok(())
}

/// A count argument, read the way Redis reads one: a canonical whole
/// number, zero included. Anything else is out of range.
fn parse_positive_count(value: &Bytes) -> Result<u64> {
    const OUT_OF_RANGE: &str = "ERR value is out of range, must be positive";
    let count = parse_canonical_i64(value, OUT_OF_RANGE)?;
    u64::try_from(count).map_err(|_| Error::protocol(OUT_OF_RANGE))
}

/// An integer argument, read the way Redis reads one: canonical, so `+1`
/// and `01` are not numbers here either.
fn parse_signed_i64(value: &Bytes, _command: &str) -> Result<i64> {
    parse_canonical_i64(value, NOT_AN_INTEGER)
}
