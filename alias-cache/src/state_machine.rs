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

/// Largest capacity one layer is sized for. A filter is allocated in
/// full up front, so the bound keeps one command from allocating without
/// limit.
const MAX_BLOOM_CAPACITY: u64 = 1 << 30;
const MAX_BLOOM_EXPANSION: u32 = 32_768;

/// The filter BF.ADD creates for a missing key: 100 items at one percent,
/// doubling.
const DEFAULT_BLOOM_CAPACITY: u64 = 100;
const DEFAULT_BLOOM_ERROR: f64 = 0.01;
const DEFAULT_BLOOM_EXPANSION: u32 = 2;
/// Every layer after the first is sized for half the error rate of the
/// one before, so the whole chain keeps the requested rate.
const BLOOM_TIGHTENING: f64 = 0.5;
/// Error rates above this are accepted but sized as this.
const BLOOM_ERROR_CAP: f64 = 0.25;
/// RedisBloom's seed for the first of an item's two hash passes.
const BLOOM_HASH_SEED: u64 = 0xc6a4_a793_5bd1_e995;
/// Bytes one BF.SCANDUMP call hands back at most.
const BLOOM_DUMP_CHUNK: usize = 16 * 1024 * 1024;
/// What a layer's own fields count for in the memory counter, on top
/// of its bitmap.
const BLOOM_LAYER_BYTES: u64 = 16;

const BLOOM_CREATE_FAILED: &str = "ERR could not create filter";
const BLOOM_INSERT_FAILED: &str = "ERR problem inserting into filter";
const BLOOM_FULL: &str = "ERR non scaling filter is full";
const BLOOM_BAD_DUMP: &str = "ERR received bad data";
const BLOOM_BAD_OFFSET: &str = "ERR invalid offset - no link found";
const BLOOM_BIG_CHUNK: &str = "ERR invalid chunk - Too big for current filter";
const NOT_FOUND: &str = "ERR not found";

type BloomResult<T> = std::result::Result<T, &'static str>;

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

#[derive(Clone, Debug, Serialize, Deserialize)]
struct BloomLayer {
    bitmap: Vec<u8>,
    /// Items the layer is sized for.
    capacity: u64,
    /// Items added to it.
    size: u64,
    /// False positive rate the layer is sized for.
    error: f64,
    /// Bits per item it was sized with.
    bits_per_item: f64,
    hashes: u32,
    /// Bits in the bitmap, a multiple of 64.
    bits: u64,
    /// The hash family the bitmap was filled with.
    hash: BloomHash,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
enum BloomHash {
    /// RedisBloom's: two MurmurHash64A passes.
    #[default]
    Murmur,
    /// The FNV pair filters written before this layout used.
    Legacy,
}

// Floats are never NaN here (every rate is checked), so they compare by bits.
impl PartialEq for BloomLayer {
    fn eq(&self, other: &Self) -> bool {
        self.bitmap == other.bitmap
            && self.capacity == other.capacity
            && self.size == other.size
            && self.error.to_bits() == other.error.to_bits()
            && self.bits_per_item.to_bits() == other.bits_per_item.to_bits()
            && self.hashes == other.hashes
            && self.bits == other.bits
            && self.hash == other.hash
    }
}
impl Eq for BloomLayer {}

impl PartialEq for ScalableBloom {
    fn eq(&self, other: &Self) -> bool {
        self.layers == other.layers
            && self.items == other.items
            && self.growth == other.growth
            && self.non_scaling == other.non_scaling
    }
}
impl Eq for ScalableBloom {}

impl ScalableBloom {
    fn new(capacity: u64, error_rate: f64, expansion: u32, non_scaling: bool) -> BloomResult<Self> {
        // EXPANSION 0 means NONSCALING, as in Redis.
        let non_scaling = non_scaling || expansion == 0;
        // A scalable filter halves the requested rate up front; the
        // layers after the first tighten further.
        let first_error = if non_scaling {
            error_rate
        } else {
            error_rate * BLOOM_TIGHTENING
        };
        let layer = BloomLayer::new(capacity, first_error)?;
        let mut layers = Vec::new();
        layers
            .try_reserve_exact(1)
            .map_err(|_| BLOOM_CREATE_FAILED)?;
        layers.push(layer);
        Ok(Self {
            layers,
            items: 0,
            growth: expansion,
            non_scaling,
        })
    }

    /// Whether the item may have been added. It never says no to one
    /// that was.
    fn contains(&self, item: &[u8]) -> bool {
        self.layers.iter().rev().any(|layer| layer.contains(item))
    }

    /// Add an item: `true` when it was new, `false` when the filter
    /// already had it.
    fn add(&mut self, item: &[u8]) -> BloomResult<bool> {
        // Every layer answers first: an item of an older layer must not
        // land in the newest one a second time.
        if self.contains(item) {
            return Ok(false);
        }
        if self.is_full() {
            let Some(capacity) = self.next_capacity() else {
                return Err(BLOOM_FULL);
            };
            let current = self.layers.last().expect("a filter has a layer");
            let error = current.error * BLOOM_TIGHTENING;
            if capacity == 0 || !error.is_finite() || error <= 0.0 {
                return Err(BLOOM_INSERT_FAILED);
            }
            let next = BloomLayer::new(capacity, error)?;
            self.layers
                .try_reserve(1)
                .map_err(|_| BLOOM_INSERT_FAILED)?;
            self.layers.push(next);
        }
        let layer = self.layers.last_mut().expect("a filter has a layer");
        let added = layer.insert(item);
        if added {
            layer.size += 1;
            self.items += 1;
        }
        Ok(added)
    }

    /// Whether the next new item opens a layer.
    fn is_full(&self) -> bool {
        self.layers.iter().all(|layer| layer.size >= layer.capacity)
    }

    /// The capacity of the layer that would open next: `None` for a filter
    /// that cannot grow. A layer carried over from the older layout has no
    /// capacity of its own, so the first new layer starts at the default.
    fn next_capacity(&self) -> Option<u64> {
        if self.non_scaling {
            return None;
        }
        let current = self.layers.last().expect("a filter has a layer");
        Some(if current.capacity == 0 {
            DEFAULT_BLOOM_CAPACITY
        } else {
            current
                .capacity
                .checked_mul(u64::from(self.growth))
                .unwrap_or(u64::MAX)
                .min(MAX_BLOOM_CAPACITY)
        })
    }

    /// Bytes the layers' bitmaps take.
    fn bitmap_bytes(&self) -> usize {
        self.layers.iter().map(|layer| layer.bitmap.len()).sum()
    }

    /// Items every layer is sized for, together.
    fn capacity(&self) -> u64 {
        self.layers
            .iter()
            .map(|layer| layer.capacity)
            .fold(0, u64::saturating_add)
    }

    /// The header BF.SCANDUMP starts with: the shape of the filter and
    /// one link per layer, in RedisBloom's layout.
    fn dump_header(&self) -> Bytes {
        let mut out = Vec::with_capacity(20 + 53 * self.layers.len());
        out.extend_from_slice(&self.items.to_ne_bytes());
        out.extend_from_slice(&(self.layers.len() as u32).to_ne_bytes());
        // RedisBloom's option bits: no rounding, 64-bit words, and no
        // scaling when the filter cannot grow.
        let options = 1 | 4 | (u32::from(self.non_scaling) * 8);
        out.extend_from_slice(&options.to_ne_bytes());
        out.extend_from_slice(&self.growth.to_ne_bytes());
        for layer in &self.layers {
            out.extend_from_slice(&(layer.bitmap.len() as u64).to_ne_bytes());
            out.extend_from_slice(&layer.bits.to_ne_bytes());
            out.extend_from_slice(&layer.size.to_ne_bytes());
            out.extend_from_slice(&layer.error.to_ne_bytes());
            out.extend_from_slice(&layer.bits_per_item.to_ne_bytes());
            out.extend_from_slice(&layer.hashes.to_ne_bytes());
            out.extend_from_slice(&layer.capacity.to_ne_bytes());
            out.push(0);
        }
        Bytes::from(out)
    }

    /// Rebuild a filter from a BF.SCANDUMP header. The chunk offsets
    /// assume bitmaps laid out as 64-bit words, so that is required;
    /// the recorded byte count is not (RedisBloom counts struct
    /// overhead into it).
    fn from_dump_header(data: &[u8]) -> BloomResult<Self> {
        const LINK: usize = 53;
        let bad = |_| BLOOM_BAD_DUMP;
        if data.len() < 20 {
            return Err(BLOOM_BAD_DUMP);
        }
        let items = u64::from_ne_bytes(data[0..8].try_into().expect("eight bytes"));
        let layer_count = u32::from_ne_bytes(data[8..12].try_into().expect("four bytes"));
        let options = u32::from_ne_bytes(data[12..16].try_into().expect("four bytes"));
        let growth = u32::from_ne_bytes(data[16..20].try_into().expect("four bytes"));
        let layer_count = layer_count as usize;
        if layer_count == 0 || data.len() != 20 + LINK * layer_count || options & 4 == 0 {
            return Err(BLOOM_BAD_DUMP);
        }
        let mut layers = Vec::new();
        layers
            .try_reserve_exact(layer_count)
            .map_err(|_| BLOOM_BAD_DUMP)?;
        for link in data[20..].chunks_exact(LINK) {
            let read_u64 =
                |at: usize| u64::from_ne_bytes(link[at..at + 8].try_into().expect("eight bytes"));
            let read_f64 =
                |at: usize| f64::from_ne_bytes(link[at..at + 8].try_into().expect("eight bytes"));
            let bits = read_u64(8);
            let size = read_u64(16);
            let error = read_f64(24);
            let bits_per_item = read_f64(32);
            let hashes = u32::from_ne_bytes(link[40..44].try_into().expect("four bytes"));
            let capacity = read_u64(44);
            if bits == 0
                || bits % 64 != 0
                || hashes == 0
                || !error.is_finite()
                || error <= 0.0
                || error >= 1.0
                || !bits_per_item.is_finite()
                || bits_per_item <= 0.0
            {
                return Err(BLOOM_BAD_DUMP);
            }
            let bytes = usize::try_from(bits / 8).map_err(bad)?;
            let mut bitmap = Vec::new();
            bitmap
                .try_reserve_exact(bytes)
                .map_err(|_| BLOOM_BAD_DUMP)?;
            bitmap.resize(bytes, 0);
            layers.push(BloomLayer {
                bitmap,
                capacity,
                size,
                error,
                bits_per_item,
                hashes,
                bits,
                hash: BloomHash::Murmur,
            });
        }
        Ok(Self {
            layers,
            items,
            growth,
            non_scaling: options & 8 != 0,
        })
    }

    /// One BF.SCANDUMP step: the header for iterator 0, then up to
    /// `BLOOM_DUMP_CHUNK` bytes of the bitmaps per call. An iterator of
    /// 0 with no data means the walk is over.
    fn scan_dump(&self, iterator: i64) -> BloomResult<(i64, Bytes)> {
        if iterator == 0 {
            return Ok((1, self.dump_header()));
        }
        let Some(position) = iterator
            .checked_sub(1)
            .and_then(|position| usize::try_from(position).ok())
        else {
            return Ok((0, Bytes::new()));
        };
        let mut seek = 0_usize;
        for layer in &self.layers {
            // A layer filled with the older hash cannot round-trip
            // through a format every reader interprets the RedisBloom way.
            if layer.hash != BloomHash::Murmur {
                return Err(BLOOM_BAD_DUMP);
            }
            let Some(end) = seek.checked_add(layer.bitmap.len()) else {
                return Ok((0, Bytes::new()));
            };
            if position < end {
                let offset = position - seek;
                let stop = offset
                    .saturating_add(BLOOM_DUMP_CHUNK)
                    .min(layer.bitmap.len());
                let next = i64::try_from(seek + stop)
                    .ok()
                    .and_then(|next| next.checked_add(1));
                return match next {
                    Some(next) => Ok((next, Bytes::copy_from_slice(&layer.bitmap[offset..stop]))),
                    None => Ok((0, Bytes::new())),
                };
            }
            seek = end;
        }
        Ok((0, Bytes::new()))
    }

    /// Write one BF.LOADCHUNK chunk. `iterator` is the position right
    /// past the chunk.
    fn load_dump_chunk(&mut self, iterator: i64, data: &[u8]) -> BloomResult<()> {
        let data_len = i64::try_from(data.len()).map_err(|_| BLOOM_BAD_DUMP)?;
        if iterator <= 0 || iterator < data_len {
            return Err(BLOOM_BAD_DUMP);
        }
        // The iterator sits one past the chunk, as SCANDUMP hands it back.
        let mut offset = usize::try_from(iterator - 1 - data_len).map_err(|_| BLOOM_BAD_OFFSET)?;
        for layer in &mut self.layers {
            let len = layer.bitmap.len();
            if offset < len {
                let end = offset
                    .checked_add(data.len())
                    .filter(|end| *end <= len)
                    .ok_or(BLOOM_BIG_CHUNK)?;
                layer.bitmap[offset..end].copy_from_slice(data);
                return Ok(());
            }
            offset -= len;
        }
        Err(BLOOM_BAD_OFFSET)
    }
}

impl BloomLayer {
    fn new(capacity: u64, error: f64) -> BloomResult<Self> {
        if capacity == 0 || !error.is_finite() || error <= 0.0 || error >= 1.0 {
            return Err(BLOOM_CREATE_FAILED);
        }
        let (bits_per_item, hashes) = bloom_shape(error);
        let raw_bits = (capacity as f64 * bits_per_item) as u64;
        let words = raw_bits.max(1).div_ceil(64);
        let bytes = usize::try_from(words.saturating_mul(8)).map_err(|_| BLOOM_CREATE_FAILED)?;
        let mut bitmap = Vec::new();
        bitmap
            .try_reserve_exact(bytes)
            .map_err(|_| BLOOM_CREATE_FAILED)?;
        bitmap.resize(bytes, 0);
        Ok(Self {
            bits: (bytes * 8) as u64,
            bitmap,
            capacity,
            size: 0,
            error,
            bits_per_item,
            hashes,
            hash: BloomHash::Murmur,
        })
    }

    /// The bytes a layer of this shape takes, without allocating it.
    fn shape_bytes(capacity: u64, error: f64) -> u64 {
        let (bits_per_item, _) = bloom_shape(error);
        ((capacity as f64 * bits_per_item) as u64)
            .max(1)
            .div_ceil(64)
            .saturating_mul(8)
    }

    fn contains(&self, item: &[u8]) -> bool {
        self.positions(item)
            .all(|position| self.bit_is_set(position))
    }

    /// Set every bit of the item; `true` when any of them was still clear.
    fn insert(&mut self, item: &[u8]) -> bool {
        let (a, b) = self.hash_pair(item);
        let mut changed = false;
        for probe in 0..u64::from(self.hashes) {
            let position = a.wrapping_add(probe.wrapping_mul(b)) % self.bits;
            let (byte, mask) = bloom_locate(self.hash, position);
            changed |= self.bitmap[byte] & mask == 0;
            self.bitmap[byte] |= mask;
        }
        changed
    }

    fn bit_is_set(&self, position: u64) -> bool {
        let (byte, mask) = bloom_locate(self.hash, position);
        self.bitmap[byte] & mask != 0
    }

    /// The bits an item hashes to: `a + probe * b` modulo the bit count.
    fn positions(&self, item: &[u8]) -> impl Iterator<Item = u64> + '_ {
        let (a, b) = self.hash_pair(item);
        (0..u64::from(self.hashes))
            .map(move |probe| a.wrapping_add(probe.wrapping_mul(b)) % self.bits)
    }

    /// The two hash values behind an item's bit positions.
    fn hash_pair(&self, item: &[u8]) -> (u64, u64) {
        match self.hash {
            BloomHash::Murmur => {
                let a = murmur_hash64a(item, BLOOM_HASH_SEED);
                (a, murmur_hash64a(item, a))
            }
            BloomHash::Legacy => legacy_bloom_pair(item, self.bits),
        }
    }
}

/// The byte and mask of one bit. RedisBloom numbers bits from the least
/// significant one; the older layout counted from the top.
fn bloom_locate(hash: BloomHash, position: u64) -> (usize, u8) {
    match hash {
        BloomHash::Murmur => ((position >> 3) as usize, 1 << (position & 7)),
        BloomHash::Legacy => ((position / 8) as usize, 0x80 >> (position % 8)),
    }
}

/// Bits per item and hash probes that give a layer its error rate.
fn bloom_shape(error: f64) -> (f64, u32) {
    let ln2 = std::f64::consts::LN_2;
    let bits_per_item = -error.ln() / (ln2 * ln2);
    let hashes = (ln2 * bits_per_item).ceil();
    (
        bits_per_item,
        if hashes.is_finite() {
            hashes.clamp(1.0, u32::MAX as f64) as u32
        } else {
            1
        },
    )
}

/// The older layout's hash pair: two FNV-1a 64 passes with different
/// offsets, reduced to the bit count.
fn legacy_bloom_pair(item: &[u8], bits: u64) -> (u64, u64) {
    let mut a: u64 = 0xcbf2_9ce4_8422_2325;
    let mut b: u64 = 0x6c62_272e_07bb_0142;
    for byte in item {
        a ^= u64::from(*byte);
        a = a.wrapping_mul(0x100_0000_01b3);
        b ^= u64::from(*byte);
        b = b.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
    (a % bits, b % bits)
}

/// A filter in the older layout, carried over: its bitmap becomes a
/// full layer, so the next new item opens a layer sized the RedisBloom
/// way. Lookups keep using the hash the bits were set with.
fn legacy_bloom(bits: Bytes, hash_count: u8, inserted: u64) -> ScalableBloom {
    // Nothing was ever set: any layer works.
    if bits.is_empty() {
        let mut bloom = ScalableBloom::new(
            DEFAULT_BLOOM_CAPACITY,
            DEFAULT_BLOOM_ERROR,
            DEFAULT_BLOOM_EXPANSION,
            false,
        )
        .expect("the default filter is always valid");
        bloom.items = inserted;
        return bloom;
    }
    ScalableBloom {
        layers: vec![BloomLayer {
            bits: bits.len() as u64 * 8,
            bitmap: bits.to_vec(),
            capacity: 0,
            size: 0,
            error: DEFAULT_BLOOM_ERROR,
            bits_per_item: 1.0,
            hashes: u32::from(hash_count.max(1)),
            hash: BloomHash::Legacy,
        }],
        items: inserted,
        growth: DEFAULT_BLOOM_EXPANSION,
        non_scaling: false,
    }
}

/// RedisBloom's hash: MurmurHash64A over little-endian words.
fn murmur_hash64a(data: &[u8], seed: u64) -> u64 {
    const MULTIPLIER: u64 = 0xc6a4_a793_5bd1_e995;
    const ROTATE: u32 = 47;
    let mut hash = seed ^ (data.len() as u64).wrapping_mul(MULTIPLIER);
    let mut chunks = data.chunks_exact(8);
    for chunk in &mut chunks {
        let mut value =
            u64::from_le_bytes(chunk.try_into().expect("eight bytes")).wrapping_mul(MULTIPLIER);
        value ^= value >> ROTATE;
        value = value.wrapping_mul(MULTIPLIER);
        hash ^= value;
        hash = hash.wrapping_mul(MULTIPLIER);
    }
    let tail = chunks.remainder();
    if !tail.is_empty() {
        // The trailing bytes as one little-endian number.
        let mut value = 0_u64;
        for (index, byte) in tail.iter().enumerate() {
            value |= u64::from(*byte) << (8 * index);
        }
        hash ^= value;
        hash = hash.wrapping_mul(MULTIPLIER);
    }
    hash ^= hash >> ROTATE;
    hash = hash.wrapping_mul(MULTIPLIER);
    hash ^= hash >> ROTATE;
    hash
}

impl BloomSpec {
    fn for_missing() -> Self {
        Self {
            error_rate: DEFAULT_BLOOM_ERROR.to_bits(),
            capacity: DEFAULT_BLOOM_CAPACITY,
            expansion: DEFAULT_BLOOM_EXPANSION,
            non_scaling: false,
        }
    }

    /// The options of BF.RESERVE after the key: the rate and capacity,
    /// then EXPANSION and NONSCALING in either order.
    fn parse_reserve(options: &[Bytes]) -> Result<Self> {
        let rate =
            parse_bloom_rate(&options[0]).map_err(|()| Error::protocol("ERR bad error rate"))?;
        if rate <= 0.0 || rate >= 1.0 {
            return Err(Error::protocol(
                "ERR error rate must be in the range (0.000000, 1.000000)",
            ));
        }
        let mut spec = Self {
            // A rate above the ceiling is sized as the ceiling.
            error_rate: rate.min(BLOOM_ERROR_CAP).to_bits(),
            capacity: {
                let capacity = parse_bloom_capacity(&options[1], "ERR bad capacity")?;
                if capacity == 0 || capacity > MAX_BLOOM_CAPACITY {
                    return Err(Error::protocol(format!(
                        "ERR capacity must be in the range [1, {MAX_BLOOM_CAPACITY}]"
                    )));
                }
                capacity
            },
            expansion: DEFAULT_BLOOM_EXPANSION,
            non_scaling: false,
        };
        let mut expansion_given = false;
        let mut index = 2;
        while let Some(option) = options.get(index) {
            if option.eq_ignore_ascii_case(b"NONSCALING") {
                if spec.non_scaling {
                    return Err(syntax_error());
                }
                spec.non_scaling = true;
                index += 1;
            } else if option.eq_ignore_ascii_case(b"EXPANSION") {
                if expansion_given {
                    return Err(syntax_error());
                }
                let value = options
                    .get(index + 1)
                    .ok_or_else(|| Error::protocol("ERR no expansion"))?;
                let expansion = parse_bloom_expansion(value, "ERR bad expansion")?;
                if expansion > MAX_BLOOM_EXPANSION {
                    return Err(Error::protocol(
                        "ERR expansion must be in the range [0, 32768]",
                    ));
                }
                spec.expansion = expansion;
                expansion_given = true;
                index += 2;
            } else {
                return Err(syntax_error());
            }
        }
        // EXPANSION 0 means NONSCALING; a nonzero one contradicts it.
        if spec.expansion == 0 {
            spec.non_scaling = true;
        } else if spec.non_scaling && expansion_given {
            return Err(Error::protocol("ERR Nonscaling filters cannot expand"));
        }
        Ok(spec)
    }
}

/// A finite error rate, whatever its range; the callers check it.
fn parse_bloom_rate(value: &Bytes) -> std::result::Result<f64, ()> {
    std::str::from_utf8(value)
        .ok()
        .and_then(|text| text.parse::<f64>().ok())
        .filter(|rate| rate.is_finite())
        .ok_or(())
}

/// A capacity as the bloom commands take it: digits only, so that
/// `+1` and `01` are not one.
fn parse_bloom_capacity(value: &Bytes, message: &'static str) -> Result<u64> {
    let bad = || Error::protocol(message);
    let text = std::str::from_utf8(value).map_err(|_| bad())?;
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(bad());
    }
    text.parse::<u64>().map_err(|_| bad())
}

/// An expansion factor as the bloom commands take it: digits only.
fn parse_bloom_expansion(value: &Bytes, message: &'static str) -> Result<u32> {
    let bad = || Error::protocol(message);
    let text = std::str::from_utf8(value).map_err(|_| bad())?;
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(bad());
    }
    text.parse::<u32>().map_err(|_| bad())
}

/// The reply of a bloom lookup over a missing key: all zeros.
fn empty_bloom_reply(value: i64, count: usize, many: bool) -> Frame {
    if many {
        Frame::Array(vec![Frame::Integer(value); count])
    } else {
        Frame::Integer(value)
    }
}

fn oom_frame() -> Frame {
    Frame::error("OOM command not allowed when used memory > 'maxmemory'")
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BitLogic {
    And,
    Or,
    Xor,
    Not,
    /// The first source minus the union of the rest.
    Diff,
    /// The union of the rest minus the first source.
    Diff1,
    /// The first source and the union of the rest.
    AndOr,
    /// Bits set in exactly one source.
    One,
}

impl BitLogic {
    /// The operation a BITOP argument names, whatever its case.
    fn parse(name: &[u8]) -> Option<Self> {
        [
            (b"AND".as_slice(), Self::And),
            (b"OR", Self::Or),
            (b"XOR", Self::Xor),
            (b"NOT", Self::Not),
            (b"DIFF", Self::Diff),
            (b"DIFF1", Self::Diff1),
            (b"ANDOR", Self::AndOr),
            (b"ONE", Self::One),
        ]
        .into_iter()
        .find(|(candidate, _)| candidate.eq_ignore_ascii_case(name))
        .map(|(_, logic)| logic)
    }
}

/// Whether a BITCOUNT/BITPOS range counts bytes or bits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BitUnit {
    Byte,
    Bit,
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

    /// Streams the operation just applied appended to; empty for every
    /// other operation.
    pub fn take_stream_appends(&mut self) -> Vec<Bytes> {
        std::mem::take(&mut self.stream_appends)
    }

    /// The BLOCK timeout and stream keys of an XREAD, for the connection
    /// layer that waits on them. `None` without BLOCK. The request has
    /// already passed the XREAD parser, so this only reads it back.
    pub fn xread_block(request: &Request) -> Option<(u64, Vec<Bytes>)> {
        let Request::Command(arguments) = request;
        let mut block = None;
        let mut index = 1;
        while index + 1 < arguments.len() && !arguments[index].eq_ignore_ascii_case(b"STREAMS") {
            if arguments[index].eq_ignore_ascii_case(b"BLOCK") {
                block = std::str::from_utf8(&arguments[index + 1])
                    .ok()
                    .and_then(|text| text.parse::<u64>().ok());
            }
            index += 2;
        }
        let block = block?;
        let rest = arguments.get(index + 1..)?;
        let stream_count = rest.len() / 2;
        Some((block, rest.get(..stream_count)?.to_vec()))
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

    /// Borrow a live stream. `Ok(None)` is a missing or expired key,
    /// `Err(reply)` a key holding another type.
    fn stream_entry_mut(&mut self, key: &Bytes) -> std::result::Result<Option<&mut Entry>, Frame> {
        match self.live_entry_mut(key) {
            None => Ok(None),
            Some(entry) if matches!(entry.value, Value::Stream { .. }) => Ok(Some(entry)),
            Some(_) => Err(wrong_type_frame()),
        }
    }

    /// Append one entry to a stream, creating the key unless `no_create`.
    /// `Ok(reply)` is the new ID as a bulk string, or nil for a
    /// `no_create` append to a missing stream.
    fn append_stream(
        &mut self,
        key: &Bytes,
        id: Option<(u64, Option<u64>)>,
        fields: Vec<(Bytes, Bytes)>,
        no_create: bool,
    ) -> std::result::Result<Frame, Frame> {
        let clock_ms = self.logical_time;
        let existing = self.stream_entry_mut(key)?;
        let last_id = existing
            .as_ref()
            .map_or((0, 0), |entry| stream_parts(entry).1);
        let (ms, seq) = resolve_stream_id(id, last_id, clock_ms).map_err(Frame::error)?;
        let entry_bytes = stream_entry_bytes(&fields);
        match existing {
            None if no_create => return Ok(Frame::Null),
            None => {
                self.insert_entry(
                    key.clone(),
                    Entry {
                        value: Value::Stream {
                            entries: StreamEntries::from([((ms, seq), fields)]),
                            last_id: (ms, seq),
                        },
                        expire_at: None,
                        version: 0,
                    },
                );
            }
            Some(entry) => {
                let (entries, last_id) = stream_parts_mut(entry);
                entries.insert((ms, seq), fields);
                *last_id = (ms, seq);
                entry.version = entry.version.wrapping_add(1);
                self.memory_bytes = self.memory_bytes.saturating_add(entry_bytes);
            }
        }
        // Whomever is blocked in XREAD on this stream gets woken once
        // this entry is applied.
        self.stream_appends.push(key.clone());
        Ok(Frame::bulk_string(format!("{ms}-{seq}")))
    }

    fn apply_stream_trim(&mut self, key: &Bytes, trim: &StreamTrim) -> ApplyResult {
        let existing = match self.stream_entry_mut(key) {
            Ok(existing) => existing,
            Err(response) => return ApplyResult::Response(response),
        };
        let Some(entry) = existing else {
            return ApplyResult::Response(Frame::Integer(0));
        };
        let (entries, _) = stream_parts_mut(entry);
        let mut removed = 0_i64;
        let mut removed_bytes = 0_u64;
        while trim_removes_oldest(entries, trim, removed as u64) {
            // Checked by trim_removes_oldest a moment ago.
            let (_, fields) = entries.pop_first().expect("oldest entry exists");
            removed += 1;
            removed_bytes += stream_entry_bytes(&fields);
        }
        if removed > 0 {
            entry.version = entry.version.wrapping_add(1);
            self.memory_bytes = self.memory_bytes.saturating_sub(removed_bytes);
        }
        ApplyResult::Response(Frame::Integer(removed))
    }

    fn trim_stream(&mut self, key: &Bytes, trim: &StreamTrim) {
        let _ = self.apply_stream_trim(key, trim);
    }

    /// The live entry of a key, expired ones counting as absent.
    fn live_entry(&self, key: &Bytes) -> Option<&Entry> {
        self.values.get(key).filter(|entry| !self.is_expired(entry))
    }

    /// The filter behind a bloom key, for reading. `None` when the key is
    /// missing, `Err` for any other type. A filter in the older layout is
    /// carried over on the fly.
    fn bloom(&self, key: &Bytes) -> Result<Option<std::borrow::Cow<'_, ScalableBloom>>> {
        match self.live_entry(key) {
            None => Ok(None),
            Some(entry) => match &entry.value {
                Value::ScalableBloom(bloom) => Ok(Some(std::borrow::Cow::Borrowed(bloom))),
                Value::BloomFilter {
                    bits,
                    hash_count,
                    inserted,
                } => Ok(Some(std::borrow::Cow::Owned(legacy_bloom(
                    bits.clone(),
                    *hash_count,
                    *inserted,
                )))),
                _ => Err(Error::protocol(WRONG_TYPE)),
            },
        }
    }

    /// A key's size as the memory counter sees it; 0 when it is missing.
    fn live_size(&self, key: &Bytes) -> u64 {
        self.live_entry(key)
            .map_or(0, |entry| entry_size(key, entry))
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

    /// Create a filter at a key that must be free. `Err` is the reply.
    fn create_bloom(
        &mut self,
        key: &Bytes,
        capacity: u64,
        error_rate: f64,
        expansion: u32,
        non_scaling: bool,
    ) -> std::result::Result<Frame, Frame> {
        match self.live_entry(key).map(|entry| &entry.value) {
            None => {}
            Some(Value::ScalableBloom(_) | Value::BloomFilter { .. }) => {
                return Err(Frame::error("ERR item exists"));
            }
            Some(_) => return Err(wrong_type_frame()),
        }
        let first_error = if non_scaling || expansion == 0 {
            error_rate
        } else {
            error_rate * BLOOM_TIGHTENING
        };
        if self.exceeds_memory(BloomLayer::shape_bytes(capacity, first_error)) {
            return Err(oom_frame());
        }
        let bloom = ScalableBloom::new(capacity, error_rate, expansion, non_scaling)
            .map_err(Frame::error)?;
        self.insert_entry(
            key.clone(),
            Entry {
                value: Value::ScalableBloom(Box::new(bloom)),
                expire_at: None,
                version: 0,
            },
        );
        Ok(Frame::simple_string("OK"))
    }

    /// Bring a filter in the older layout up to the current one in
    /// place, memory counter included. `Err` is the reply for a key that
    /// holds something else.
    fn upgrade_bloom(&mut self, key: &Bytes) -> std::result::Result<(), Frame> {
        let Some(entry) = self.live_entry_mut(key) else {
            return Ok(());
        };
        let carried = match &entry.value {
            Value::ScalableBloom(_) => return Ok(()),
            Value::BloomFilter {
                bits,
                hash_count,
                inserted,
            } => legacy_bloom(bits.clone(), *hash_count, *inserted),
            _ => return Err(wrong_type_frame()),
        };
        let before = entry_size(key, entry);
        entry.value = Value::ScalableBloom(Box::new(carried));
        let after = entry_size(key, entry);
        self.memory_bytes = self
            .memory_bytes
            .saturating_sub(before)
            .saturating_add(after);
        Ok(())
    }

    /// Add items to a filter, creating it from `create` when missing.
    fn apply_bloom_add(
        &mut self,
        key: &Bytes,
        items: Vec<Bytes>,
        create: Option<BloomSpec>,
        single: bool,
    ) -> ApplyResult {
        if self.live_entry(key).is_none() {
            let Some(spec) = create else {
                return ApplyResult::Response(Frame::error(NOT_FOUND));
            };
            let spec = BloomSpec {
                non_scaling: spec.non_scaling || spec.expansion == 0,
                ..spec
            };
            match self.create_bloom(
                key,
                spec.capacity,
                f64::from_bits(spec.error_rate),
                spec.expansion,
                spec.non_scaling,
            ) {
                Ok(_) => {}
                Err(response) => return ApplyResult::Response(response),
            }
        }
        if let Err(response) = self.upgrade_bloom(key) {
            return ApplyResult::Response(response);
        }
        // Read before the entry is borrowed for the whole loop.
        let max_memory = self.max_memory;
        let memory_before = self.memory_bytes;
        let Some(entry) = self.live_entry_mut(key) else {
            unreachable!("the filter was created or borrowed above");
        };
        let size_before = entry_size(key, entry);
        let Value::ScalableBloom(bloom) = &mut entry.value else {
            unreachable!("upgrade_bloom leaves a scalable filter");
        };
        // What the layers opened along the way will add.
        let mut opening = 0_u64;
        let mut results = Vec::with_capacity(items.len());
        let mut failure = None;
        for item in &items {
            // The next layer is paid for before it is allocated.
            if let Some(capacity) = bloom.next_capacity().filter(|_| bloom.is_full()) {
                let last = bloom.layers.last().expect("a filter has a layer");
                let layer_bytes = BloomLayer::shape_bytes(capacity, last.error * BLOOM_TIGHTENING)
                    + BLOOM_LAYER_BYTES;
                let used = memory_before.saturating_add(opening);
                if max_memory.is_some_and(|limit| used.saturating_add(layer_bytes) > limit) {
                    failure = Some(oom_frame());
                    break;
                }
                opening = opening.saturating_add(layer_bytes);
            }
            match bloom.add(item) {
                Ok(added) => results.push(Frame::Integer(i64::from(added))),
                Err(message) => {
                    failure = Some(Frame::error(message));
                    break;
                }
            }
        }
        let size_after = entry_size(key, entry);
        entry.version = entry.version.wrapping_add(1);
        self.memory_bytes = memory_before
            .saturating_sub(size_before)
            .saturating_add(size_after);
        if let Some(failure) = failure {
            return ApplyResult::Response(failure);
        }
        ApplyResult::Response(if single {
            results[0].clone()
        } else {
            Frame::Array(results)
        })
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
                    let bloom = match ScalableBloom::from_dump_header(&data) {
                        Ok(bloom) => bloom,
                        Err(message) => return ApplyResult::Response(Frame::error(message)),
                    };
                    if self.exceeds_memory(bloom.bitmap_bytes() as u64) {
                        return ApplyResult::Response(oom_frame());
                    }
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
            ..Self::default()
        }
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
        // One timer per expiry change: rewrites that keep a TTL (INCR on a
        // TTL'd counter) do not re-arm, and persisting (expire_at -> None)
        // leaves the old timer to be discarded by the fire-time guard.
        if new_expire_at != old_expire_at {
            self.schedule_expiry(&key, new_expire_at);
        }
    }

    /// Arm the expiry wheel for a key whose expiration changed. Timers are
    /// advisory: the fire-time guard compares the entry's current expire_at,
    /// so overwrites, persists, and deletes render stale timers harmless.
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
            |key, expire_at| {
                self.values
                    .get(key)
                    .is_some_and(|entry| entry.expire_at == Some(expire_at))
            },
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

    /// A key left the keyspace: SCAN keeps its place with a hole there.
    fn note_scan_key_removed(&self, key: &Bytes) {
        if self.scan_order.is_built() {
            self.scan_order.locked().key_removed(key);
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
                ScalableBloom::from_dump_header(data).map_or(0, |bloom| bloom.bitmap_bytes() as u64)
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

    /// BF.RESERVE key error_rate capacity [EXPANSION n] [NONSCALING]
    fn execute_bloom_reserve(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        let key = arguments[1].clone();
        let spec = BloomSpec::parse_reserve(&arguments[2..])?;
        if let Some(entry) = self.live_entry(&key) {
            return Err(Error::protocol(match entry.value {
                Value::ScalableBloom(_) | Value::BloomFilter { .. } => "ERR item exists",
                _ => WRONG_TYPE,
            }));
        }
        Ok((
            Some(Operation::BloomCreate { key, spec }),
            Frame::simple_string("OK"),
        ))
    }

    /// BF.ADD key item and BF.MADD key item [item ...]
    fn prepare_bloom_add(
        &self,
        arguments: Vec<Bytes>,
        many: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        let key = arguments[1].clone();
        self.bloom(&key)?;
        let items = arguments[2..].to_vec();
        let added = Frame::Integer(1);
        let preview = if many {
            Frame::Array(vec![added; items.len()])
        } else {
            added
        };
        Ok((
            Some(Operation::BloomAddMany {
                key,
                items,
                create: Some(BloomSpec::for_missing()),
                single: !many,
            }),
            preview,
        ))
    }

    /// BF.INSERT key [CAPACITY n] [ERROR n] [EXPANSION n] [NONSCALING]
    ///           [NOCREATE] ITEMS item [item ...]
    fn execute_bloom_insert(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        let key = arguments[1].clone();
        let mut spec = BloomSpec::for_missing();
        let mut create = true;
        let mut index = 2;
        let items_at = loop {
            let Some(option) = arguments.get(index) else {
                return Err(Error::protocol(
                    "ERR wrong number of arguments for 'bf.insert' command",
                ));
            };
            if option.eq_ignore_ascii_case(b"ITEMS") {
                break index + 1;
            }
            if option.eq_ignore_ascii_case(b"NOCREATE") {
                create = false;
                index += 1;
                continue;
            }
            if option.eq_ignore_ascii_case(b"NONSCALING") {
                spec.non_scaling = true;
                index += 1;
                continue;
            }
            let value = arguments.get(index + 1).ok_or_else(|| {
                Error::protocol("ERR wrong number of arguments for 'bf.insert' command")
            })?;
            if option.eq_ignore_ascii_case(b"CAPACITY") {
                spec.capacity = parse_bloom_capacity(value, "ERR Bad capacity")?;
                if spec.capacity == 0 || spec.capacity > MAX_BLOOM_CAPACITY {
                    return Err(Error::protocol("ERR Bad capacity"));
                }
            } else if option.eq_ignore_ascii_case(b"ERROR") {
                let rate =
                    parse_bloom_rate(value).map_err(|()| Error::protocol("ERR Bad error rate"))?;
                if rate <= 0.0 || rate >= 1.0 {
                    return Err(Error::protocol("ERR Bad error rate"));
                }
                spec.error_rate = rate.min(BLOOM_ERROR_CAP).to_bits();
            } else if option.eq_ignore_ascii_case(b"EXPANSION") {
                spec.expansion = parse_bloom_expansion(value, "ERR Bad expansion")?;
                if spec.expansion > MAX_BLOOM_EXPANSION {
                    return Err(Error::protocol("ERR Bad expansion"));
                }
            } else {
                return Err(Error::protocol("ERR Unknown argument received"));
            }
            index += 2;
        };
        if items_at >= arguments.len() {
            return Err(Error::protocol(
                "ERR wrong number of arguments for 'bf.insert' command",
            ));
        }
        if !create && self.live_entry(&key).is_none() {
            return Err(Error::protocol(NOT_FOUND));
        }
        self.bloom(&key)?;
        let items = arguments[items_at..].to_vec();
        Ok((
            Some(Operation::BloomAddMany {
                key,
                items,
                create: create.then_some(spec),
                single: false,
            }),
            Frame::Array(vec![]),
        ))
    }

    fn execute_bloom_exists(
        &self,
        arguments: Vec<Bytes>,
        many: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        let Some(bloom) = self.bloom(&arguments[1])? else {
            return Ok((None, empty_bloom_reply(0, arguments.len() - 2, many)));
        };
        let found: Vec<Frame> = arguments[2..]
            .iter()
            .map(|item| Frame::Integer(i64::from(bloom.contains(item))))
            .collect();
        let response = if many {
            Frame::Array(found)
        } else {
            found[0].clone()
        };
        Ok((None, response))
    }

    /// BF.INFO key [CAPACITY|SIZE|FILTERS|ITEMS|EXPANSION]
    fn execute_bloom_info(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        const INVALID: &str = "Invalid information value";
        let wanted = match arguments.get(2) {
            None => None,
            Some(value) if value.eq_ignore_ascii_case(b"CAPACITY") => Some(0),
            Some(value) if value.eq_ignore_ascii_case(b"SIZE") => Some(1),
            Some(value) if value.eq_ignore_ascii_case(b"FILTERS") => Some(2),
            Some(value) if value.eq_ignore_ascii_case(b"ITEMS") => Some(3),
            Some(value) if value.eq_ignore_ascii_case(b"EXPANSION") => Some(4),
            Some(_) => return Err(Error::protocol(INVALID)),
        };
        let Some(bloom) = self.bloom(&arguments[1])? else {
            return Err(Error::protocol(NOT_FOUND));
        };
        let size = (std::mem::size_of::<ScalableBloom>()
            + bloom.layers.len() * std::mem::size_of::<BloomLayer>()
            + bloom.bitmap_bytes()) as i64;
        let mut fields = vec![
            (
                Frame::simple_string("Capacity"),
                Frame::Integer(bloom.capacity() as i64),
            ),
            (Frame::simple_string("Size"), Frame::Integer(size)),
            (
                Frame::simple_string("Number of filters"),
                Frame::Integer(bloom.layers.len() as i64),
            ),
            (
                Frame::simple_string("Number of items inserted"),
                Frame::Integer(bloom.items as i64),
            ),
            (
                Frame::simple_string("Expansion rate"),
                match bloom.non_scaling {
                    true => Frame::Null,
                    false => Frame::Integer(i64::from(bloom.growth)),
                },
            ),
        ];
        Ok((
            None,
            match wanted {
                None => Frame::Map(fields),
                // Asked for one field, a RESP2 client gets the value alone
                // and a RESP3 one a map with the one entry.
                Some(wanted) => Frame::MapWithResp2 {
                    pairs: vec![fields.swap_remove(wanted)],
                    resp2: Resp2MapEncoding::Values,
                },
            },
        ))
    }

    /// BF.CARD key
    fn execute_bloom_card(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        let items = self
            .bloom(&arguments[1])?
            .map_or(0, |bloom| bloom.items.min(i64::MAX as u64) as i64);
        Ok((None, Frame::Integer(items)))
    }

    /// BF.SCANDUMP key iterator
    fn execute_bloom_scandump(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        let iterator = parse_canonical_i64(&arguments[2], "ERR Second argument must be numeric")?;
        let Some(bloom) = self.bloom(&arguments[1])? else {
            return Err(Error::protocol(NOT_FOUND));
        };
        match bloom.scan_dump(iterator) {
            Ok((iterator, data)) => Ok((
                None,
                Frame::Array(vec![Frame::Integer(iterator), Frame::BulkString(data)]),
            )),
            Err(message) => Err(Error::protocol(message)),
        }
    }

    /// BF.LOADCHUNK key iterator data
    fn prepare_bloom_load_chunk(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        let iterator = parse_canonical_i64(&arguments[2], "ERR Second argument must be numeric")?;
        // Only the header chunk can bring a filter into being.
        if self.live_entry(&arguments[1]).is_none() && iterator != 1 {
            return Err(Error::protocol(NOT_FOUND));
        }
        self.bloom(&arguments[1])?;
        Ok((
            Some(Operation::BloomLoadChunk {
                key: arguments[1].clone(),
                iterator,
                data: arguments[3].clone(),
            }),
            Frame::simple_string("OK"),
        ))
    }

    /// The bytes of a string key: `None` when it is missing or expired,
    /// `Err` for a key holding any other type.
    fn string_bytes(&self, key: &Bytes) -> Result<Option<&[u8]>> {
        match self.values.get(key) {
            Some(entry) if !self.is_expired(entry) => match &entry.value {
                Value::String(bytes) => Ok(Some(bytes)),
                _ => Err(Error::protocol(WRONG_TYPE)),
            },
            _ => Ok(None),
        }
    }

    /// Whether a key is missing (or expired) or holds a string: what a
    /// bitmap command may write to.
    fn holds_bytes_or_nothing(&self, key: &Bytes) -> bool {
        match self.values.get(key) {
            Some(entry) => {
                entry.expired_at(self.visible_now()) || matches!(entry.value, Value::String(_))
            }
            None => true,
        }
    }

    fn execute_set_bit(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        let key = arguments[1].clone();
        let offset = parse_bit_offset(&arguments[2])?;
        let bit = parse_bit_value(&arguments[3])?;
        let previous = bit_at(self.string_bytes(&key)?, offset);
        Ok((
            Some(Operation::BitmapSet { key, offset, bit }),
            Frame::Integer(previous as i64),
        ))
    }

    fn execute_get_bit(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        let offset = parse_bit_offset(&arguments[2])?;
        let bit = bit_at(self.string_bytes(&arguments[1])?, offset);
        Ok((None, Frame::Integer(bit as i64)))
    }

    /// BITCOUNT key [start end [BYTE|BIT]]
    fn execute_bit_count(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        let unit = parse_bit_unit(arguments.get(4))?;
        let range = parse_bit_range(&arguments[2..4.min(arguments.len())])?;
        let Some(bytes) = self.string_bytes(&arguments[1])? else {
            return Ok((None, Frame::Integer(0)));
        };
        let count = match range {
            None => bytes.iter().map(|byte| byte.count_ones()).sum::<u32>() as i64,
            // A reversed negative range counts nothing, even after its
            // ends are clipped.
            Some((start, end)) if start < 0 && end < 0 && start > end => 0,
            Some((start, end)) => match unit {
                BitUnit::Byte => normalize_range(bytes.len(), Some(start), Some(end)).map_or(
                    0,
                    |(first, last)| {
                        bytes[first..=last]
                            .iter()
                            .map(|byte| byte.count_ones())
                            .sum::<u32>() as i64
                    },
                ),
                BitUnit::Bit => normalize_range(bytes.len() * 8, Some(start), Some(end))
                    .map_or(0, |(first, last)| count_bits(bytes, first, last)),
            },
        };
        Ok((None, Frame::Integer(count)))
    }

    /// BITPOS key bit [start [end [BYTE|BIT]]]
    fn execute_bit_pos(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        let unit = parse_bit_unit(arguments.get(5))?;
        let bit = parse_canonical_i64(&arguments[2], NOT_AN_INTEGER)?;
        if bit != 0 && bit != 1 {
            return Err(Error::protocol("ERR The bit argument must be 1 or 0."));
        }
        let start = arguments
            .get(3)
            .map(|value| parse_canonical_i64(value, NOT_AN_INTEGER))
            .transpose()?;
        let end = arguments
            .get(4)
            .map(|value| parse_canonical_i64(value, NOT_AN_INTEGER))
            .transpose()?;
        let Some(bytes) = self.string_bytes(&arguments[1])? else {
            // A missing key is an endless run of zeros.
            return Ok((None, Frame::Integer(if bit == 0 { 0 } else { -1 })));
        };
        let unit_len = match unit {
            BitUnit::Byte => bytes.len(),
            BitUnit::Bit => bytes.len() * 8,
        };
        let Some((first, last)) = normalize_range(unit_len, start, end) else {
            return Ok((None, Frame::Integer(-1)));
        };
        let (first_bit, last_bit) = match unit {
            BitUnit::Byte => (first * 8, last * 8 + 7),
            BitUnit::Bit => (first, last),
        };
        let position = match find_first_bit(bytes, bit == 1, first_bit, last_bit) {
            Some(position) => position,
            // Nothing left in the range. With no end given, Redis treats
            // the right side of the string as zeros, so a 0 is "found"
            // right past it.
            None if bit == 0 && end.is_none() => bytes.len() * 8,
            None => return Ok((None, Frame::Integer(-1))),
        };
        Ok((None, Frame::Integer(position as i64)))
    }

    /// An XADD ID: `*` for auto, `ms-*` for a given millisecond, or
    /// `ms-seq` (a bare `ms` is `ms-0`).
    fn parse_add_id(value: &Bytes) -> Result<Option<(u64, Option<u64>)>> {
        if value.as_ref() == b"*" {
            return Ok(None);
        }
        if let Some(ms) = value.strip_suffix(b"-*") {
            let ms = std::str::from_utf8(ms).map_err(|_| Error::protocol(INVALID_STREAM_ID))?;
            return Ok(Some((stream_id_number(ms)?, None)));
        }
        let (ms, seq) = parse_stream_id(value)?;
        Ok(Some((ms, Some(seq))))
    }

    fn execute_xadd(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        // XADD key [NOMKSTREAM] [MAXLEN|MINID [~|=] n [LIMIT count]]
        //       <*|ms-*|id> field value [field value ...]
        let mut index = 2;
        let mut no_create = false;
        let mut strategy = None;
        let mut approximate = false;
        let mut limit = None;
        while let Some(option) = arguments.get(index) {
            if option.eq_ignore_ascii_case(b"NOMKSTREAM") {
                no_create = true;
                index += 1;
            } else if option.eq_ignore_ascii_case(b"MAXLEN")
                || option.eq_ignore_ascii_case(b"MINID")
            {
                if strategy.is_some() {
                    return Err(Error::protocol(
                        "ERR syntax error, MAXLEN and MINID cannot be specified at the same time",
                    ));
                }
                let (parsed, marker, next) = parse_trim_strategy(&arguments, index)?;
                strategy = Some(parsed);
                approximate = marker;
                index = next;
            } else if option.eq_ignore_ascii_case(b"LIMIT") {
                limit = Some(parse_trim_limit(
                    arguments.get(index + 1).ok_or_else(syntax_error)?,
                )?);
                index += 2;
            } else {
                break;
            }
        }
        let rest = &arguments[index..];
        if rest.len() < 3 || rest.len() % 2 == 0 {
            return Err(Error::protocol(
                "ERR wrong number of arguments for 'xadd' command",
            ));
        }
        if limit.is_some() && !approximate {
            return Err(Error::protocol(
                "ERR syntax error, LIMIT cannot be used without the special ~ option",
            ));
        }
        let trim = strategy.map(|strategy| StreamTrim {
            strategy,
            budget: trim_budget(approximate, limit),
        });
        let key = arguments[1].clone();
        let id = Self::parse_add_id(&arguments[index])?;
        let fields: Vec<(Bytes, Bytes)> = rest[1..]
            .chunks_exact(2)
            .map(|pair| (pair[0].clone(), pair[1].clone()))
            .collect();
        // The reply previews apply: the same ID rule, nil for NOMKSTREAM
        // on a missing key.
        let last_id = match self.stream_entry(&key)? {
            None if no_create => {
                return Ok((
                    Some(Operation::StreamAppend {
                        key,
                        id,
                        fields,
                        no_create,
                        trim,
                    }),
                    Frame::Null,
                ));
            }
            existing => existing.map_or((0, 0), |entry| stream_parts(entry).1),
        };
        let (ms, seq) =
            resolve_stream_id(id, last_id, self.logical_time).map_err(Error::protocol)?;
        Ok((
            Some(Operation::StreamAppend {
                key,
                id,
                fields,
                no_create,
                trim,
            }),
            Frame::bulk_string(format!("{ms}-{seq}")),
        ))
    }

    /// The live entry of a stream key: `None` when the key is missing or
    /// expired, `Err` for a key holding another type.
    fn stream_entry(&self, key: &Bytes) -> Result<Option<&Entry>> {
        match self.values.get(key).filter(|entry| !self.is_expired(entry)) {
            None => Ok(None),
            Some(entry) if matches!(entry.value, Value::Stream { .. }) => Ok(Some(entry)),
            Some(_) => Err(Error::protocol(WRONG_TYPE)),
        }
    }

    fn execute_xlen(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        let count = self
            .stream_entry(&arguments[1])?
            .map_or(0, |entry| stream_parts(entry).0.len() as i64);
        Ok((None, Frame::Integer(count)))
    }

    /// XRANGE key start end [COUNT n] and XREVRANGE key end start [COUNT n].
    fn execute_stream_range(
        &self,
        arguments: Vec<Bytes>,
        reverse: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        let first = parse_range_bound(&arguments[2], reverse)?;
        let second = parse_range_bound(&arguments[3], !reverse)?;
        let (start, end) = if reverse {
            (second, first)
        } else {
            (first, second)
        };
        let count = match &arguments[4..] {
            [] => None,
            [option, value] if option.eq_ignore_ascii_case(b"COUNT") => {
                Some(parse_canonical_i64(value, NOT_AN_INTEGER)?)
            }
            _ => return Err(syntax_error()),
        };
        // COUNT 0 or less selects nothing at all.
        if count.is_some_and(|count| count <= 0) {
            return Ok((None, Frame::NullArray));
        }
        let Some((low, high)) = normalize_stream_range(start, end) else {
            return Ok((None, Frame::Array(Vec::new())));
        };
        let Some(entry) = self.stream_entry(&arguments[1])? else {
            return Ok((None, Frame::Array(Vec::new())));
        };
        let found = stream_parts(entry).0.range(low..=high);
        let limit = count.map_or(usize::MAX, |count| count as usize);
        let frames = take_stream_entries(found, reverse, limit)
            .into_iter()
            .map(|(id, fields)| stream_entry_frame(*id, fields))
            .collect();
        Ok((None, Frame::Array(frames)))
    }

    fn execute_xdel(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        let key = arguments[1].clone();
        let mut ids = Vec::with_capacity(arguments.len() - 2);
        for value in &arguments[2..] {
            ids.push(parse_stream_id(value)?);
        }
        // The reply previews apply's count.
        let removed = match self.stream_entry(&key)? {
            None => 0,
            Some(entry) => {
                let (entries, _) = stream_parts(entry);
                ids.iter().filter(|id| entries.contains_key(id)).count() as i64
            }
        };
        Ok((
            Some(Operation::StreamDelete { key, ids }),
            Frame::Integer(removed),
        ))
    }

    /// XTRIM key MAXLEN|MINID [~|=] threshold [LIMIT count]
    fn execute_xtrim(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        let (strategy, approximate, next) = parse_trim_strategy(&arguments, 2)?;
        let limit = match &arguments[next..] {
            [] => None,
            [option, value] if option.eq_ignore_ascii_case(b"LIMIT") => {
                Some(parse_trim_limit(value)?)
            }
            _ => return Err(syntax_error()),
        };
        if limit.is_some() && !approximate {
            return Err(Error::protocol(
                "ERR syntax error, LIMIT cannot be used without the special ~ option",
            ));
        }
        let trim = StreamTrim {
            strategy,
            budget: trim_budget(approximate, limit),
        };
        // The reply previews apply's count.
        let removed = match self.stream_entry(&arguments[1])? {
            None => 0,
            Some(entry) => preview_stream_trim(stream_parts(entry).0, &trim),
        };
        Ok((
            Some(Operation::StreamTrimTo {
                key: arguments[1].clone(),
                trim,
            }),
            Frame::Integer(removed),
        ))
    }

    /// XREAD [COUNT n] [BLOCK ms] STREAMS key... id...
    ///
    /// Never blocks: the reply is a null array when nothing is past the
    /// given IDs, and the connection layer decides whether to wait on that.
    fn execute_xread(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        let mut count = None;
        let mut index = 1;
        let streams_at = loop {
            match arguments.get(index) {
                Some(option) if option.eq_ignore_ascii_case(b"STREAMS") => break index + 1,
                Some(option) => {
                    let value = arguments.get(index + 1).ok_or_else(syntax_error)?;
                    if option.eq_ignore_ascii_case(b"COUNT") {
                        count = Some(parse_canonical_i64(value, NOT_AN_INTEGER)?);
                    } else if option.eq_ignore_ascii_case(b"BLOCK") {
                        let timeout = parse_canonical_i64(
                            value,
                            "ERR timeout is not an integer or out of range",
                        )?;
                        if timeout < 0 {
                            return Err(Error::protocol("ERR timeout is negative"));
                        }
                    } else {
                        return Err(syntax_error());
                    }
                    index += 2;
                }
                None => {
                    return Err(Error::protocol(
                        "ERR wrong number of arguments for 'xread' command",
                    ));
                }
            }
        };
        let rest = &arguments[streams_at..];
        if rest.is_empty() || rest.len() % 2 != 0 {
            return Err(Error::protocol(
                "ERR Unbalanced XREAD list of streams: for each stream key an ID or '$' must be specified.",
            ));
        }
        let stream_count = rest.len() / 2;
        // Every ID is checked before anything is read.
        let mut cursors = Vec::with_capacity(stream_count);
        for cursor in &rest[stream_count..] {
            cursors.push(match cursor.as_ref() {
                b"$" => XReadCursor::Tail,
                b"+" => XReadCursor::Latest,
                _ => XReadCursor::After(parse_stream_id(cursor)?),
            });
        }
        // COUNT 0 or less reads everything.
        let limit = count.and_then(|count| usize::try_from(count).ok());
        let mut pairs = Vec::new();
        for (key, cursor) in rest[..stream_count].iter().zip(cursors) {
            let Some(entry) = self.stream_entry(key)? else {
                continue;
            };
            let (entries, last_id) = stream_parts(entry);
            let (start, limit, reverse) = match cursor {
                XReadCursor::Tail => (Bound::Excluded(last_id), limit, false),
                XReadCursor::Latest => (Bound::Unbounded, Some(1), true),
                XReadCursor::After(id) => (Bound::Excluded(id), limit, false),
            };
            let found = entries.range((start, Bound::Unbounded));
            let selected = take_stream_entries(found, reverse, limit.unwrap_or(usize::MAX));
            if selected.is_empty() {
                continue;
            }
            pairs.push((
                Frame::bulk_string(key.clone()),
                Frame::Array(
                    selected
                        .iter()
                        .map(|(id, fields)| stream_entry_frame(**id, fields))
                        .collect(),
                ),
            ));
        }
        let response = if pairs.is_empty() {
            Frame::NullArray
        } else {
            // One `[name, entries]` pair per stream for a RESP2 client, a
            // map from name to entries for a RESP3 one.
            Frame::MapWithResp2 {
                pairs,
                resp2: Resp2MapEncoding::Pairs,
            }
        };
        Ok((None, response))
    }

    /// Prepare BITOP: the operation name and every key's type are checked
    /// before replication so a bad request never enters the log; apply
    /// checks again and computes the result.
    fn prepare_bitmap_op(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        let Some(logic) = BitLogic::parse(&arguments[1]) else {
            return Err(syntax_error());
        };
        if logic == BitLogic::Not && arguments.len() != 4 {
            return Err(Error::protocol(
                "ERR BITOP NOT must be called with a single source key.",
            ));
        }
        // Only the type of the destination matters here; it may also be
        // one of the sources.
        self.string_bytes(&arguments[2])?;
        let mut width = 0;
        for source in &arguments[3..] {
            if let Some(bytes) = self.string_bytes(source)? {
                width = width.max(bytes.len());
            }
        }
        Ok((
            Some(Operation::BitmapOp {
                operation: arguments[1].clone(),
                dest: arguments[2].clone(),
                sources: arguments[3..].to_vec(),
            }),
            Frame::Integer(width as i64),
        ))
    }

    fn execute_hash_increment(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        const NOT_INTEGER: &str = "ERR hash value is not an integer";
        expect_arity("HINCRBY", &arguments, 4)?;
        let key = arguments[1].clone();
        let field = arguments[2].clone();
        // The increment is any integer argument; the field is the one that
        // must hold an integer.
        let increment = parse_canonical_i64(&arguments[3], NOT_AN_INTEGER)?;
        let current = match self.hash_for_key(&key)? {
            None => 0,
            Some(hash) => match hash.get(&field) {
                None => 0,
                Some(value) => parse_canonical_i64(value, NOT_INTEGER)?,
            },
        };
        let total = current
            .checked_add(increment)
            .ok_or_else(|| Error::protocol(OVERFLOW))?;
        Ok((
            Some(Operation::HashIncrement {
                key,
                field,
                increment,
            }),
            Frame::Integer(total),
        ))
    }

    fn execute_sorted_set_increment(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("ZINCRBY", &arguments, 4)?;
        let key = arguments[1].clone();
        let increment = parse_score(&arguments[2])?;
        let member = arguments[3].clone();
        // Scores are stored as f64 bit patterns; the increment repeats under
        // apply where the sum is re-checked for finiteness.
        let current = self
            .sorted_set_for_key(&key)?
            .and_then(|sorted_set| sorted_set.score(&member))
            .map(score_as_f64)
            .unwrap_or(0.0);
        let total = score_as_f64(current.to_bits() as i64)
            + f64::from_bits(u64::from_ne_bytes(increment.to_ne_bytes()));
        if total.is_nan() {
            return Err(Error::protocol(NOT_A_NUMBER));
        }
        Ok((
            Some(Operation::SortedSetIncrement {
                key,
                member,
                increment,
            }),
            score_frame(total),
        ))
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

    /// SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]: the keys in
    /// scan order, `count` of them examined a page.
    fn execute_scan(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("SCAN", &arguments, 2)?;
        let cursor = parse_scan_cursor(&arguments[1])?;
        let (count, pattern, wanted) = parse_scan_options(&arguments[2..], true)?;
        let mut index = self.scan_order.locked();
        index.sort(&self.values);
        self.scan_order.built.store(true, Ordering::Relaxed);
        let mut taken = Vec::new();
        let (mut examined, mut next) = (0_usize, 0_u64);
        for (position, name) in index.after(cursor) {
            if examined == count {
                break;
            }
            // A key that went leaves a hole that costs a page nothing.
            let Some(name) = name else {
                continue;
            };
            examined += 1;
            next = *position;
            let Some(entry) = self.live_entry(name) else {
                continue;
            };
            if pattern
                .as_ref()
                .is_some_and(|pattern| !glob_match(pattern, name))
            {
                continue;
            }
            if wanted.is_some_and(|wanted| wanted != type_name(&entry.value)) {
                continue;
            }
            taken.push(Frame::bulk_string(name.clone()));
        }
        // A page that examined less than COUNT walked to the end.
        if examined < count {
            next = 0;
        }
        drop(index);
        Ok((None, scan_reply_page(next, taken)))
    }

    /// HSCAN key cursor [MATCH pattern] [COUNT count], and the same for
    /// SSCAN and ZSCAN: the members in scan order, a page at a time.
    /// HSCAN answers field and value, ZSCAN member and score.
    fn execute_collection_scan(
        &self,
        arguments: Vec<Bytes>,
        target: ScanTarget,
    ) -> Result<(Option<Operation>, Frame)> {
        let (name, value_type) = match target {
            ScanTarget::Hash => ("HSCAN", "hash"),
            ScanTarget::Set => ("SSCAN", "set"),
            ScanTarget::SortedSet => ("ZSCAN", "zset"),
        };
        expect_min_arity(name, &arguments, 3)?;
        let cursor = parse_scan_cursor(&arguments[2])?;
        let (count, pattern, _) = parse_scan_options(&arguments[3..], false)?;
        // (scan position, member, its value in a hash, its score in a
        // sorted set) for every member past the cursor.
        let mut past: Vec<(u64, &Bytes, Option<&Bytes>, i64)> = Vec::new();
        match self.live_entry(&arguments[1]).map(|entry| &entry.value) {
            None => {}
            Some(Value::Hash(hash)) if value_type == "hash" => {
                past.extend(
                    hash.iter()
                        .map(|(field, value)| (scan_position(field), field, Some(value), 0)),
                );
            }
            Some(Value::Set(set)) if value_type == "set" => {
                past.extend(
                    set.iter()
                        .map(|member| (scan_position(member), member, None, 0)),
                );
            }
            Some(Value::SortedSet(sorted_set)) if value_type == "zset" => {
                past.extend(
                    sorted_set
                        .iter()
                        .map(|(member, score)| (scan_position(member), member, None, *score)),
                );
            }
            Some(_) => return Err(wrong_type_error()),
        }
        past.retain(|(position, ..)| *position > cursor);
        // The page is the `count` lowest of them; the rest wait. What is
        // left after the page decides whether the walk is over.
        let complete = past.len() <= count;
        if !complete {
            past.select_nth_unstable_by_key(count, |(position, ..)| *position);
            past.truncate(count);
        }
        past.sort_unstable_by_key(|(position, ..)| *position);
        let next = if complete {
            0
        } else {
            past.last().map_or(0, |(position, ..)| *position)
        };
        let mut taken = Vec::new();
        for (_, member, value, score) in past {
            if pattern
                .as_ref()
                .is_some_and(|pattern| !glob_match(pattern, member))
            {
                continue;
            }
            taken.push(Frame::bulk_string(member.clone()));
            if let Some(value) = value {
                taken.push(Frame::bulk_string(value.clone()));
            }
            if value_type == "zset" {
                taken.push(Frame::bulk_string(format_score(score)));
            }
        }
        Ok((None, scan_reply_page(next, taken)))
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

    fn execute_hash_set(
        &self,
        arguments: Vec<Bytes>,
        return_simple: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        let command = if return_simple { "hmset" } else { "hset" };
        expect_min_arity(command, &arguments, 4)?;
        if !(arguments.len() - 2).is_multiple_of(2) {
            return Err(Error::protocol(format!(
                "wrong number of arguments for '{command}' command"
            )));
        }
        let key = arguments[1].clone();
        let existing = self
            .values
            .get(&key)
            .filter(|entry| !self.is_expired(entry));
        let hash = match existing.map(|entry| &entry.value) {
            None => None,
            Some(Value::Hash(hash)) => Some(hash),
            Some(_) => return Err(wrong_type_error()),
        };
        let mut fields = Vec::with_capacity((arguments.len() - 2) / 2);
        let mut seen = BTreeSet::new();
        let mut added = 0_i64;
        for pair in arguments[2..].chunks_exact(2) {
            if seen.insert(pair[0].clone())
                && !hash.is_some_and(|hash| hash.contains_field(&pair[0]))
            {
                added += 1;
            }
            fields.push((pair[0].clone(), pair[1].clone()));
        }
        Ok((
            Some(Operation::HashSet {
                key,
                fields,
                return_simple,
            }),
            if return_simple {
                Frame::simple_string("OK")
            } else {
                Frame::Integer(added)
            },
        ))
    }

    fn execute_hash_set_nx(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("HSETNX", &arguments, 4)?;
        let key = arguments[1].clone();
        let existing = self
            .values
            .get(&key)
            .filter(|entry| !self.is_expired(entry));
        let Some(existing) = existing else {
            return Ok((
                Some(Operation::HashSetNx {
                    key,
                    field: arguments[2].clone(),
                    value: arguments[3].clone(),
                }),
                Frame::Integer(1),
            ));
        };
        let Value::Hash(hash) = &existing.value else {
            return Err(wrong_type_error());
        };
        if hash.contains_field(&arguments[2]) {
            return Ok((None, Frame::Integer(0)));
        }
        Ok((
            Some(Operation::HashSetNx {
                key,
                field: arguments[2].clone(),
                value: arguments[3].clone(),
            }),
            Frame::Integer(1),
        ))
    }

    fn execute_hash_delete(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("HDEL", &arguments, 3)?;
        let key = arguments[1].clone();
        let existing = self
            .values
            .get(&key)
            .filter(|entry| !self.is_expired(entry));
        let Some(existing) = existing else {
            return Ok((None, Frame::Integer(0)));
        };
        let Value::Hash(hash) = &existing.value else {
            return Err(wrong_type_error());
        };
        let fields = unique_keys(&arguments[2..]);
        let removed = fields
            .iter()
            .filter(|field| hash.contains_field(field))
            .count();
        if removed == 0 {
            return Ok((None, Frame::Integer(0)));
        }
        Ok((
            Some(Operation::HashDelete { key, fields }),
            Frame::Integer(removed as i64),
        ))
    }

    fn hash_for_key(&self, key: &Bytes) -> Result<Option<&ArrayHash>> {
        let Some(entry) = self.values.get(key).filter(|entry| !self.is_expired(entry)) else {
            return Ok(None);
        };
        match &entry.value {
            Value::Hash(hash) => Ok(Some(hash)),
            _ => Err(wrong_type_error()),
        }
    }

    fn execute_hash_get(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("HGET", &arguments, 3)?;
        let value = self
            .hash_for_key(&arguments[1])?
            .and_then(|hash| hash.get(&arguments[2]));
        Ok((
            None,
            value.map_or(Frame::Null, |value| Frame::BulkString(value.clone())),
        ))
    }

    fn execute_hash_mget(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("HMGET", &arguments, 3)?;
        let hash = self.hash_for_key(&arguments[1])?;
        let values = arguments[2..]
            .iter()
            .map(|field| {
                hash.and_then(|hash| hash.get(field))
                    .map_or(Frame::Null, |value| Frame::BulkString(value.clone()))
            })
            .collect();
        Ok((None, Frame::Array(values)))
    }

    fn execute_hash_getall(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("HGETALL", &arguments, 2)?;
        let values = self
            .hash_for_key(&arguments[1])?
            .map(|hash| {
                hash.iter()
                    .map(|(field, value)| {
                        (
                            Frame::BulkString(field.clone()),
                            Frame::BulkString(value.clone()),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok((None, Frame::Map(values)))
    }

    fn execute_hash_keys(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("HKEYS", &arguments, 2)?;
        let values = self
            .hash_for_key(&arguments[1])?
            .map(|hash| {
                hash.iter()
                    .map(|(field, _)| field.clone())
                    .map(Frame::BulkString)
                    .collect()
            })
            .unwrap_or_default();
        Ok((None, Frame::Array(values)))
    }

    fn execute_hash_values(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("HVALS", &arguments, 2)?;
        let values = self
            .hash_for_key(&arguments[1])?
            .map(|hash| {
                hash.iter()
                    .map(|(_, value)| value.clone())
                    .map(Frame::BulkString)
                    .collect()
            })
            .unwrap_or_default();
        Ok((None, Frame::Array(values)))
    }

    fn execute_hash_len(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("HLEN", &arguments, 2)?;
        let length = self.hash_for_key(&arguments[1])?.map_or(0, ArrayHash::len);
        Ok((None, Frame::Integer(length as i64)))
    }

    fn execute_hash_exists(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("HEXISTS", &arguments, 3)?;
        let exists = self
            .hash_for_key(&arguments[1])?
            .is_some_and(|hash| hash.contains_field(&arguments[2]));
        Ok((None, Frame::Integer(i64::from(exists))))
    }

    fn list_for_key(&self, key: &Bytes) -> Result<Option<&VecDeque<Bytes>>> {
        let Some(entry) = self.values.get(key).filter(|entry| !self.is_expired(entry)) else {
            return Ok(None);
        };
        match &entry.value {
            Value::List(list) => Ok(Some(list)),
            _ => Err(wrong_type_error()),
        }
    }

    fn execute_list_push(
        &self,
        arguments: Vec<Bytes>,
        left: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        let command = if left { "LPUSH" } else { "RPUSH" };
        expect_min_arity(command, &arguments, 3)?;
        let key = arguments[1].clone();
        if let Some(entry) = self
            .values
            .get(&key)
            .filter(|entry| !self.is_expired(entry))
            && !matches!(entry.value, Value::List(_))
        {
            return Err(wrong_type_error());
        }
        let elements = arguments[2..].to_vec();
        let current_length = self.list_for_key(&key)?.map_or(0, VecDeque::len);
        let length = current_length
            .checked_add(elements.len())
            .ok_or_else(|| Error::protocol("list length exceeds maximum"))?;
        Ok((
            Some(Operation::ListPush {
                key,
                elements,
                left,
            }),
            Frame::Integer(length as i64),
        ))
    }

    fn execute_list_pop(
        &self,
        arguments: Vec<Bytes>,
        left: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        let command = if left { "LPOP" } else { "RPOP" };
        if arguments.len() < 2 || arguments.len() > 3 {
            return Err(Error::protocol(format!(
                "wrong number of arguments for '{command}'"
            )));
        }
        let key = arguments[1].clone();
        let count = match arguments.get(2) {
            None => None,
            Some(value) => Some(parse_positive_count(value)?),
        };
        let Some(list) = self.list_for_key(&key)? else {
            return Ok((
                None,
                if count.is_some() {
                    Frame::Array(Vec::new())
                } else {
                    Frame::Null
                },
            ));
        };
        if count == Some(0) {
            return Ok((None, Frame::Array(Vec::new())));
        }
        let response = match count {
            None => {
                let value = if left { list.front() } else { list.back() };
                value.map_or(Frame::Null, |value| Frame::BulkString(value.clone()))
            }
            Some(count) => {
                let count = (count as usize).min(list.len());
                Frame::Array(if left {
                    list.iter()
                        .take(count)
                        .cloned()
                        .map(Frame::BulkString)
                        .collect()
                } else {
                    list.iter()
                        .rev()
                        .take(count)
                        .cloned()
                        .map(Frame::BulkString)
                        .collect()
                })
            }
        };
        Ok((Some(Operation::ListPop { key, count, left }), response))
    }

    fn execute_list_index(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("LINDEX", &arguments, 3)?;
        let index = parse_signed_i64(&arguments[2], "LINDEX")?;
        let value = self
            .list_for_key(&arguments[1])?
            .and_then(|list| {
                normalize_list_index(index, list.len()).and_then(|index| list.get(index))
            })
            .cloned()
            .map_or(Frame::Null, Frame::BulkString);
        Ok((None, value))
    }

    /// GETRANGE key start end, by byte: a negative end counts from the
    /// back, both ends stop at the string, and an empty stretch is empty.
    fn execute_string_range(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        let name = String::from_utf8_lossy(&arguments[0]).to_ascii_lowercase();
        expect_arity(&name, &arguments, 4)?;
        let start = parse_signed_i64(&arguments[2], &name)?;
        let end = parse_signed_i64(&arguments[3], &name)?;
        let text = self.string_bytes(&arguments[1])?.unwrap_or_default();
        let length = text.len() as i64;
        let empty = Frame::BulkString(Bytes::new());
        if start < 0 && end < 0 && start > end {
            return Ok((None, empty));
        }
        // A negative end counts from the back, and nothing reaches past
        // the string: `end` names a byte, so it stops one short of it.
        let from_the_back = |index: i64| {
            if index < 0 {
                length.saturating_add(index)
            } else {
                index
            }
        };
        let (start, end) = (from_the_back(start).max(0), from_the_back(end).max(0));
        let end = if end as u64 >= text.len() as u64 {
            length - 1
        } else {
            end
        };
        if start > end || text.is_empty() {
            return Ok((None, empty));
        }
        Ok((
            None,
            Frame::BulkString(Bytes::copy_from_slice(&text[start as usize..=end as usize])),
        ))
    }

    /// LPOS key element [RANK rank] [COUNT num-matches] [MAXLEN len].
    /// The rank-th match from the head, or from the tail for a negative
    /// rank; with COUNT, that many from the rank-th match on.
    fn execute_list_position(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        if !(3..=9).contains(&arguments.len()) {
            return Err(Error::protocol(
                "wrong number of arguments for 'lpos' command",
            ));
        }
        let (mut rank, mut count, mut max_length) = (1_i64, -1_i64, 0_i64);
        let mut index = 3;
        while index < arguments.len() {
            let option = &arguments[index];
            let value = arguments.get(index + 1).ok_or_else(syntax_error)?;
            if option.eq_ignore_ascii_case(b"RANK") {
                rank = parse_signed_i64(value, "LPOS")?;
                if rank == 0 {
                    return Err(Error::protocol(
                        "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second, ...",
                    ));
                }
            } else if option.eq_ignore_ascii_case(b"COUNT") {
                count = parse_signed_i64(value, "LPOS")
                    .ok()
                    .filter(|count| *count >= 0)
                    .ok_or_else(|| Error::protocol("ERR COUNT can't be negative"))?;
            } else if option.eq_ignore_ascii_case(b"MAXLEN") {
                max_length = parse_signed_i64(value, "LPOS")
                    .ok()
                    .filter(|max_length| *max_length >= 0)
                    .ok_or_else(|| Error::protocol("ERR MAXLEN can't be negative"))?;
            } else {
                return Err(syntax_error());
            }
            index += 2;
        }
        let Some(list) = self.list_for_key(&arguments[1])? else {
            return Ok((None, Frame::Null));
        };
        let from_the_head = rank > 0;
        let rank = rank.unsigned_abs();
        let scanned = usize::try_from(max_length)
            .ok()
            .filter(|max_length| *max_length > 0)
            .unwrap_or(list.len())
            .min(list.len());
        let (mut matches, mut found) = (0_u64, Vec::new());
        for step in 0..scanned {
            let at = if from_the_head {
                step
            } else {
                list.len() - 1 - step
            };
            if !list[at].eq(&arguments[2]) {
                continue;
            }
            matches += 1;
            if matches < rank {
                continue;
            }
            if count < 0 {
                return Ok((None, Frame::Integer(at as i64)));
            }
            found.push(Frame::Integer(at as i64));
            if count > 0 && found.len() as i64 >= count {
                break;
            }
        }
        Ok((
            None,
            if count < 0 {
                Frame::Null
            } else {
                Frame::Array(found)
            },
        ))
    }

    fn execute_list_range(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("LRANGE", &arguments, 4)?;
        let start = parse_signed_i64(&arguments[2], "LRANGE")?;
        let stop = parse_signed_i64(&arguments[3], "LRANGE")?;
        let values = self
            .list_for_key(&arguments[1])?
            .and_then(|list| {
                normalize_list_range(start, stop, list.len()).map(|(start, stop)| {
                    list.iter()
                        .skip(start)
                        .take(stop - start + 1)
                        .cloned()
                        .map(Frame::BulkString)
                        .collect()
                })
            })
            .unwrap_or_default();
        Ok((None, Frame::Array(values)))
    }

    fn execute_list_len(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("LLEN", &arguments, 2)?;
        Ok((
            None,
            Frame::Integer(self.list_for_key(&arguments[1])?.map_or(0, VecDeque::len) as i64),
        ))
    }

    fn execute_list_remove(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("LREM", &arguments, 4)?;
        let count = parse_signed_i64(&arguments[2], "LREM")?;
        let Some(list) = self.list_for_key(&arguments[1])? else {
            return Ok((None, Frame::Integer(0)));
        };
        let removed = count_list_matches(list, count, &arguments[3]);
        if removed == 0 {
            return Ok((None, Frame::Integer(0)));
        }
        Ok((
            Some(Operation::ListRemove {
                key: arguments[1].clone(),
                count,
                element: arguments[3].clone(),
            }),
            Frame::Integer(removed),
        ))
    }

    fn execute_list_set(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("LSET", &arguments, 4)?;
        let index = parse_signed_i64(&arguments[2], "LSET")?;
        let Some(list) = self.list_for_key(&arguments[1])? else {
            return Err(Error::protocol("no such key"));
        };
        if normalize_list_index(index, list.len()).is_none() {
            return Err(Error::protocol("index out of range"));
        }
        Ok((
            Some(Operation::ListSet {
                key: arguments[1].clone(),
                index,
                value: arguments[3].clone(),
            }),
            Frame::simple_string("OK"),
        ))
    }

    fn execute_list_trim(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("LTRIM", &arguments, 4)?;
        let start = parse_signed_i64(&arguments[2], "LTRIM")?;
        let stop = parse_signed_i64(&arguments[3], "LTRIM")?;
        let Some(list) = self.list_for_key(&arguments[1])? else {
            return Ok((None, Frame::simple_string("OK")));
        };
        if normalize_list_range(start, stop, list.len()).is_none() {
            return Ok((
                Some(Operation::ListTrim {
                    key: arguments[1].clone(),
                    start,
                    stop,
                }),
                Frame::simple_string("OK"),
            ));
        }
        Ok((
            Some(Operation::ListTrim {
                key: arguments[1].clone(),
                start,
                stop,
            }),
            Frame::simple_string("OK"),
        ))
    }

    fn set_for_key(&self, key: &Bytes) -> Result<Option<&ArraySet>> {
        let Some(entry) = self.values.get(key).filter(|entry| !self.is_expired(entry)) else {
            return Ok(None);
        };
        match &entry.value {
            Value::Set(set) => Ok(Some(set)),
            _ => Err(wrong_type_error()),
        }
    }

    fn execute_set_add(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("SADD", &arguments, 3)?;
        let key = arguments[1].clone();
        let existing = self.set_for_key(&key)?;
        let mut seen = BTreeSet::new();
        let added = arguments[2..]
            .iter()
            .filter(|member| seen.insert((*member).clone()))
            .filter(|member| existing.is_none_or(|set| !set.contains(member)))
            .count() as i64;
        Ok((
            Some(Operation::SetAdd {
                key,
                members: arguments[2..].to_vec(),
            }),
            Frame::Integer(added),
        ))
    }

    fn execute_set_remove(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("SREM", &arguments, 3)?;
        let key = arguments[1].clone();
        let Some(set) = self.set_for_key(&key)? else {
            return Ok((None, Frame::Integer(0)));
        };
        let mut seen = BTreeSet::new();
        let members = arguments[2..]
            .iter()
            .filter(|member| seen.insert((*member).clone()))
            .filter(|member| set.contains(member))
            .cloned()
            .collect::<Vec<_>>();
        if members.is_empty() {
            return Ok((None, Frame::Integer(0)));
        }
        let removed = members.len() as i64;
        Ok((
            Some(Operation::SetRemove { key, members }),
            Frame::Integer(removed),
        ))
    }

    fn execute_set_members(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("SMEMBERS", &arguments, 2)?;
        let members = self
            .set_for_key(&arguments[1])?
            .map(|set| set.iter().cloned().map(Frame::BulkString).collect())
            .unwrap_or_default();
        Ok((None, Frame::Set(members)))
    }

    fn execute_set_is_member(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("SISMEMBER", &arguments, 3)?;
        let member = self
            .set_for_key(&arguments[1])?
            .is_some_and(|set| set.contains(&arguments[2]));
        Ok((None, Frame::Integer(i64::from(member))))
    }

    fn execute_set_cardinality(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_arity("SCARD", &arguments, 2)?;
        Ok((
            None,
            Frame::Integer(self.set_for_key(&arguments[1])?.map_or(0, ArraySet::len) as i64),
        ))
    }

    fn execute_set_difference(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("SDIFF", &arguments, 2)?;
        let mut members: Vec<Bytes> = self
            .set_for_key(&arguments[1])?
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default();
        for key in &arguments[2..] {
            if let Some(set) = self.set_for_key(key)? {
                members.retain(|member| !set.contains(member));
            }
        }
        Ok((None, set_frame(members)))
    }

    fn execute_set_intersection(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("SINTER", &arguments, 2)?;
        let mut members: Vec<Bytes> = self
            .set_for_key(&arguments[1])?
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default();
        for key in &arguments[2..] {
            match self.set_for_key(key)? {
                Some(set) => members.retain(|member| set.contains(member)),
                None => members.clear(),
            }
        }
        Ok((None, set_frame(members)))
    }

    fn execute_set_union(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("SUNION", &arguments, 2)?;
        let mut result = ArraySet::new();
        for key in &arguments[1..] {
            if let Some(set) = self.set_for_key(key)? {
                result.extend(set.iter().cloned());
            }
        }
        Ok((None, set_frame(result.into_entries())))
    }

    fn execute_set_pop(&self, arguments: Vec<Bytes>) -> Result<(Option<Operation>, Frame)> {
        if arguments.len() > 3 {
            return Err(syntax_error());
        }
        let key = arguments[1].clone();
        let count = match arguments.get(2) {
            None => None,
            Some(value) => Some(parse_positive_count(value)?),
        };
        let Some(set) = self.set_for_key(&key)? else {
            return Ok((None, empty_pop_reply(count)));
        };
        if count == Some(0) || set.is_empty() {
            return Ok((None, empty_pop_reply(count)));
        }
        // The seed is stamped here, on the leader, and rides inside the
        // replicated operation; apply recomputes the same pops against
        // applying state. The preview samples virtually (no clone, no
        // mutation): O(pops), so the leader pays nothing per member.
        let write_time = self.logical_time;
        let sampled = set.sample_deterministic(&key, write_time, count);
        let response = match count {
            None => sampled
                .first()
                .map_or(Frame::Null, |member| Frame::BulkString(member.clone())),
            Some(_) => Frame::Array(sampled.into_iter().map(Frame::BulkString).collect()),
        };
        Ok((
            Some(Operation::SetPop {
                key,
                count,
                write_time,
            }),
            response,
        ))
    }

    fn execute_set_random_member(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        if arguments.len() > 3 {
            return Err(syntax_error());
        }
        let key = &arguments[1];
        let set = self.set_for_key(key)?;
        let Some(count_bytes) = arguments.get(2) else {
            // No count: one member, nil on a missing key. Never mutates,
            // so this stays a pure read served off the leader's state.
            return Ok((
                None,
                match set {
                    Some(set) if !set.is_empty() => {
                        let mut rng = read_sampler(key, self.logical_time);
                        Frame::BulkString(set.at(rng.next_index(set.len())).clone())
                    }
                    _ => Frame::Null,
                },
            ));
        };
        let count = parse_repetition_count(count_bytes)?;
        let Some(set) = set else {
            return Ok((None, Frame::Array(Vec::new())));
        };
        let mut rng = read_sampler(key, self.logical_time);
        let response = if count > 0 {
            // Distinct members: partial Fisher-Yates over the member list,
            // same complexity class as Redis (O(N) for the count forms).
            let mut members: Vec<Bytes> = set.iter().cloned().collect();
            let take = (count as usize).min(members.len());
            for slot in 0..take {
                let pick = slot + rng.next_index(members.len() - slot);
                members.swap(slot, pick);
            }
            members.truncate(take);
            Frame::Array(members.into_iter().map(Frame::BulkString).collect())
        } else if count < 0 {
            // With repetition: |count| independent draws.
            Frame::Array(
                (0..(-count) as usize)
                    .map(|_| Frame::BulkString(set.at(rng.next_index(set.len())).clone()))
                    .collect(),
            )
        } else {
            Frame::Array(Vec::new())
        };
        Ok((None, response))
    }

    fn execute_hash_random_field(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        if arguments.len() > 4 {
            return Err(syntax_error());
        }
        let key = &arguments[1];
        let with_values = match arguments.get(3) {
            None => false,
            Some(flag) if flag.eq_ignore_ascii_case(b"WITHVALUES") => true,
            Some(_) => return Err(syntax_error()),
        };
        let hash = self.hash_for_key(key)?;
        let Some(count_bytes) = arguments.get(2) else {
            return Ok((
                None,
                match hash {
                    Some(hash) if !hash.is_empty() => {
                        let mut rng = read_sampler(key, self.logical_time);
                        Frame::BulkString(hash.at(rng.next_index(hash.len())).0.clone())
                    }
                    _ => Frame::Null,
                },
            ));
        };
        let count = parse_repetition_count(count_bytes)?;
        let Some(hash) = hash else {
            return Ok((None, Frame::Array(Vec::new())));
        };
        let mut rng = read_sampler(key, self.logical_time);
        let fields: Vec<Bytes> = if count > 0 {
            let mut fields: Vec<Bytes> = hash.iter().map(|(field, _)| field.clone()).collect();
            let take = (count as usize).min(fields.len());
            for slot in 0..take {
                let pick = slot + rng.next_index(fields.len() - slot);
                fields.swap(slot, pick);
            }
            fields.truncate(take);
            fields
        } else if count < 0 {
            (0..(-count) as usize)
                .map(|_| hash.at(rng.next_index(hash.len())).0.clone())
                .collect()
        } else {
            Vec::new()
        };
        let response = if with_values {
            // Flat field/value array, like Redis.
            let mut flat = Vec::with_capacity(fields.len() * 2);
            for field in fields {
                let value = hash
                    .get(&field)
                    .cloned()
                    .map_or(Frame::Null, Frame::BulkString);
                flat.push(Frame::BulkString(field));
                flat.push(value);
            }
            Frame::Array(flat)
        } else {
            Frame::Array(fields.into_iter().map(Frame::BulkString).collect())
        };
        Ok((None, response))
    }

    fn sorted_set_for_key(&self, key: &Bytes) -> Result<Option<&SortedSet>> {
        let Some(entry) = self.values.get(key).filter(|entry| !self.is_expired(entry)) else {
            return Ok(None);
        };
        match &entry.value {
            Value::SortedSet(sorted_set) => Ok(Some(sorted_set)),
            _ => Err(wrong_type_error()),
        }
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

    /// ZADD at apply: member by member against the set as it is here.
    fn apply_sorted_set_upsert(
        &mut self,
        key: Bytes,
        entries: Vec<(Bytes, i64)>,
        mode: SortedSetMode,
        count_changes: bool,
    ) -> ApplyResult {
        match self
            .live_entry(&key)
            .map(|entry| matches!(entry.value, Value::SortedSet(_)))
        {
            Some(false) => return ApplyResult::Response(wrong_type_frame()),
            // XX never brings a key into being.
            None if !mode.add_missing => return ApplyResult::Response(Frame::Integer(0)),
            None => {
                let mut sorted_set = SortedSet::new();
                let (added, _, _) = sorted_set.upsert(entries, &mode);
                self.insert_entry(
                    key,
                    Entry {
                        value: Value::SortedSet(Box::new(sorted_set)),
                        expire_at: None,
                        version: 0,
                    },
                );
                return ApplyResult::Response(Frame::Integer(added as i64));
            }
            Some(true) => {}
        }
        let (added, moved, added_bytes) = {
            let entry = self.live_entry_mut(&key).expect("a live sorted set above");
            let Value::SortedSet(sorted_set) = &mut entry.value else {
                unreachable!("a sorted set above");
            };
            let outcome = sorted_set.upsert(entries, &mode);
            if outcome != (0, 0, 0) {
                entry.version = entry.version.wrapping_add(1);
            }
            outcome
        };
        self.memory_bytes = self.memory_bytes.saturating_add(added_bytes as u64);
        let counted = added + if count_changes { moved } else { 0 };
        ApplyResult::Response(Frame::Integer(counted as i64))
    }

    fn execute_sorted_set_remove(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("ZREM", &arguments, 3)?;
        let key = arguments[1].clone();
        let Some(sorted_set) = self.sorted_set_for_key(&key)? else {
            return Ok((None, Frame::Integer(0)));
        };
        let mut seen = BTreeSet::new();
        let members = arguments[2..]
            .iter()
            .filter(|member| seen.insert((*member).clone()))
            .filter(|member| sorted_set.contains(member))
            .cloned()
            .collect::<Vec<_>>();
        if members.is_empty() {
            return Ok((None, Frame::Integer(0)));
        }
        let removed = members.len() as i64;
        Ok((
            Some(Operation::SortedSetRemove { key, members }),
            Frame::Integer(removed),
        ))
    }

    fn execute_sorted_set_score(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("ZSCORE", &arguments, 3)?;
        let score = self
            .sorted_set_for_key(&arguments[1])?
            .and_then(|set| set.score(&arguments[2]))
            .map(|score| Frame::bulk_string(format_score(score)));
        Ok((None, score.unwrap_or(Frame::Null)))
    }

    fn execute_sorted_set_cardinality(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("ZCARD", &arguments, 2)?;
        Ok((
            None,
            Frame::Integer(
                self.sorted_set_for_key(&arguments[1])?
                    .map_or(0, SortedSet::len) as i64,
            ),
        ))
    }

    /// The members at ranks `start` through `stop`, lowest first unless
    /// `reverse`.
    fn sorted_set_rank_window(
        &self,
        key: &Bytes,
        start: i64,
        stop: i64,
        reverse: bool,
    ) -> Result<Vec<(Bytes, i64)>> {
        let Some(sorted_set) = self.sorted_set_for_key(key)? else {
            return Ok(Vec::new());
        };
        let Some((start, stop)) = normalize_list_range(start, stop, sorted_set.len()) else {
            return Ok(Vec::new());
        };
        // Walk the score index straight to the window: O(start + width),
        // no ordering work for the members outside it.
        Ok(sorted_set
            .score_order(reverse)
            .skip(start)
            .take(stop - start + 1)
            .map(|(member, score)| (member.clone(), score))
            .collect())
    }

    /// The members with scores from `min` to `max`, lowest first unless
    /// `reverse`.
    fn sorted_set_score_window(
        &self,
        key: &Bytes,
        min: ScoreBound,
        max: ScoreBound,
        reverse: bool,
    ) -> Result<Vec<(Bytes, i64)>> {
        let Some(sorted_set) = self.sorted_set_for_key(key)? else {
            return Ok(Vec::new());
        };
        let mut members: Vec<(Bytes, i64)> = sorted_set
            .by_score(min, max)
            .map(|(member, score)| (member.clone(), score))
            .collect();
        if reverse {
            members.reverse();
        }
        Ok(members)
    }

    /// ZRANGE key start stop [BYSCORE|BYLEX] [REV] [LIMIT offset count]
    /// [WITHSCORES]
    fn execute_sorted_set_range(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("ZRANGE", &arguments, 4)?;
        let mut mode = None;
        let mut reverse = false;
        let mut limit = None;
        let mut with_scores = false;
        let mut index = 4;
        while let Some(option) = arguments.get(index) {
            let is = |name: &[u8]| option.eq_ignore_ascii_case(name);
            if is(b"BYSCORE") || is(b"BYLEX") {
                if mode.is_some() {
                    return Err(syntax_error());
                }
                mode = Some(if is(b"BYSCORE") {
                    RangeMode::Score
                } else {
                    RangeMode::Lex
                });
                index += 1;
            } else if is(b"REV") {
                if reverse {
                    return Err(syntax_error());
                }
                reverse = true;
                index += 1;
            } else if is(b"WITHSCORES") {
                with_scores = true;
                index += 1;
            } else if is(b"LIMIT") {
                let (Some(offset), Some(count)) =
                    (arguments.get(index + 1), arguments.get(index + 2))
                else {
                    return Err(syntax_error());
                };
                limit = Some((
                    parse_canonical_i64(offset, NOT_AN_INTEGER)?,
                    parse_canonical_i64(count, NOT_AN_INTEGER)?,
                ));
                index += 3;
            } else {
                return Err(syntax_error());
            }
        }
        let key = &arguments[1];
        let mut members: Vec<(Bytes, i64)> = match mode {
            None => {
                if limit.is_some_and(|(_, count)| count != -1) {
                    return Err(Error::protocol(
                        "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
                    ));
                }
                // LIMIT <offset> -1 is taken here, and does nothing.
                limit = None;
                let start = parse_canonical_i64(&arguments[2], NOT_AN_INTEGER)?;
                let stop = parse_canonical_i64(&arguments[3], NOT_AN_INTEGER)?;
                self.sorted_set_rank_window(key, start, stop, reverse)?
            }
            Some(RangeMode::Score) => {
                let first = parse_score_bound(&arguments[2])?;
                let second = parse_score_bound(&arguments[3])?;
                // REV walks down from the first argument to the second.
                let (min, max) = if reverse {
                    (second, first)
                } else {
                    (first, second)
                };
                self.sorted_set_score_window(key, min, max, reverse)?
            }
            Some(RangeMode::Lex) => {
                if with_scores {
                    return Err(Error::protocol(
                        "ERR syntax error, WITHSCORES not supported in combination with BYLEX",
                    ));
                }
                let first = parse_lex_bound(&arguments[2])?;
                let second = parse_lex_bound(&arguments[3])?;
                let (min, max) = if reverse {
                    (second, first)
                } else {
                    (first, second)
                };
                self.sorted_set_lex_window(key, min, max, reverse)?
                    .into_iter()
                    .map(|member| (member, 0))
                    .collect()
            }
        };
        apply_limit(&mut members, limit);
        Ok((None, score_range_reply(members, with_scores)))
    }

    fn sorted_set_lex_window(
        &self,
        key: &Bytes,
        min: LexBound<'_>,
        max: LexBound<'_>,
        reverse: bool,
    ) -> Result<Vec<Bytes>> {
        let Some(sorted_set) = self.sorted_set_for_key(key)? else {
            return Ok(Vec::new());
        };
        Ok(sorted_set
            .by_lex(min, max, reverse)
            .into_iter()
            .cloned()
            .collect())
    }

    /// ZREVRANGE key start stop [WITHSCORES]: ranks counted from the top.
    fn execute_sorted_set_reverse_range(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity("ZREVRANGE", &arguments, 4)?;
        if arguments.len() > 5 {
            return Err(syntax_error());
        }
        let with_scores = match arguments.get(4) {
            None => false,
            Some(option) if option.eq_ignore_ascii_case(b"WITHSCORES") => true,
            Some(_) => return Err(syntax_error()),
        };
        let start = parse_canonical_i64(&arguments[2], NOT_AN_INTEGER)?;
        let stop = parse_canonical_i64(&arguments[3], NOT_AN_INTEGER)?;
        let members = self.sorted_set_rank_window(&arguments[1], start, stop, true)?;
        Ok((None, score_range_reply(members, with_scores)))
    }

    /// ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count], and
    /// ZREVRANGEBYSCORE key max min with the same options.
    fn execute_sorted_set_range_by_score(
        &self,
        arguments: Vec<Bytes>,
        reverse: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_min_arity(
            if reverse {
                "ZREVRANGEBYSCORE"
            } else {
                "ZRANGEBYSCORE"
            },
            &arguments,
            4,
        )?;
        let mut with_scores = false;
        let mut limit = None;
        let mut index = 4;
        while let Some(option) = arguments.get(index) {
            if option.eq_ignore_ascii_case(b"WITHSCORES") {
                with_scores = true;
                index += 1;
            } else if option.eq_ignore_ascii_case(b"LIMIT") {
                let (Some(offset), Some(count)) =
                    (arguments.get(index + 1), arguments.get(index + 2))
                else {
                    return Err(syntax_error());
                };
                limit = Some((
                    parse_canonical_i64(offset, NOT_AN_INTEGER)?,
                    parse_canonical_i64(count, NOT_AN_INTEGER)?,
                ));
                index += 3;
            } else {
                return Err(syntax_error());
            }
        }
        let first = parse_score_bound(&arguments[2])?;
        let second = parse_score_bound(&arguments[3])?;
        let (min, max) = if reverse {
            (second, first)
        } else {
            (first, second)
        };
        let mut members = self.sorted_set_score_window(&arguments[1], min, max, reverse)?;
        apply_limit(&mut members, limit);
        Ok((None, score_range_reply(members, with_scores)))
    }

    /// ZCOUNT key min max
    fn execute_sorted_set_count(
        &self,
        arguments: Vec<Bytes>,
    ) -> Result<(Option<Operation>, Frame)> {
        expect_arity("ZCOUNT", &arguments, 4)?;
        let min = parse_score_bound(&arguments[2])?;
        let max = parse_score_bound(&arguments[3])?;
        let count = self
            .sorted_set_for_key(&arguments[1])?
            .map_or(0, |sorted_set| sorted_set.by_score(min, max).count());
        Ok((None, Frame::Integer(count as i64)))
    }

    /// ZPOPMIN key [count] and ZPOPMAX key [count]
    fn execute_sorted_set_pop(
        &self,
        arguments: Vec<Bytes>,
        greatest: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        if arguments.len() > 3 {
            return Err(syntax_error());
        }
        let count = match arguments.get(2) {
            None => None,
            Some(value) => Some(
                u64::try_from(parse_canonical_i64(value, NOT_AN_INTEGER)?)
                    .map_err(|_| Error::protocol(NOT_AN_INTEGER))?,
            ),
        };
        let key = &arguments[1];
        let popped = match self.sorted_set_for_key(key)? {
            Some(_) => sorted_set_head(key, count, greatest, self),
            None => Vec::new(),
        };
        if popped.is_empty() {
            return Ok((None, Frame::Array(Vec::new())));
        }
        let reply = Frame::Array(
            popped
                .iter()
                .flat_map(|(member, score)| {
                    [
                        Frame::BulkString(member.clone()),
                        Frame::bulk_string(format_score(*score)),
                    ]
                })
                .collect(),
        );
        Ok((
            Some(Operation::SortedSetPop {
                key: key.clone(),
                count,
                greatest,
            }),
            reply,
        ))
    }

    /// SINTERSTORE, SUNIONSTORE and SDIFFSTORE dest key [key ...]
    fn execute_set_store(
        &self,
        arguments: Vec<Bytes>,
        combine: SetCombine,
    ) -> Result<(Option<Operation>, Frame)> {
        let name = match combine {
            SetCombine::Union => "SUNIONSTORE",
            SetCombine::Intersection => "SINTERSTORE",
            SetCombine::Difference => "SDIFFSTORE",
        };
        expect_min_arity(name, &arguments, 3)?;
        // The sources are read at apply; only their types are known here.
        let mut sets = Vec::with_capacity(arguments.len() - 2);
        for key in &arguments[2..] {
            sets.push(self.set_for_key(key)?);
        }
        let kept = combine_sets(sets.into_iter(), combine).len();
        Ok((
            Some(Operation::SetStore {
                dest: arguments[1].clone(),
                sources: arguments[2..].to_vec(),
                combine,
            }),
            Frame::Integer(kept as i64),
        ))
    }

    fn execute_sorted_set_rank(
        &self,
        arguments: Vec<Bytes>,
        reverse: bool,
    ) -> Result<(Option<Operation>, Frame)> {
        let command = if reverse { "ZREVRANK" } else { "ZRANK" };
        expect_arity(command, &arguments, 3)?;
        let Some(set) = self.sorted_set_for_key(&arguments[1])? else {
            return Ok((None, Frame::Null));
        };
        let rank = set
            .rank(&arguments[2])
            .map(|rank| {
                let rank = if reverse { set.len() - 1 - rank } else { rank };
                Frame::Integer(rank as i64)
            })
            .unwrap_or(Frame::Null);
        Ok((None, rank))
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

/// Entries the `~` form of a trim looks at when LIMIT is absent. LIMIT 0
/// lifts the budget entirely.
const DEFAULT_TRIM_BUDGET: u64 = 10_000;

/// The examination budget of a trim: none for an exact one, LIMIT for a
/// `~` one when it is positive, the default otherwise.
fn trim_budget(approximate: bool, limit: Option<u64>) -> Option<u64> {
    if !approximate {
        return None;
    }
    Some(
        limit
            .filter(|limit| *limit > 0)
            .unwrap_or(DEFAULT_TRIM_BUDGET),
    )
}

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

/// The two numbers of a stream ID, `ms-seq`. A bare `ms` is `ms-0`.
fn parse_stream_id(value: &[u8]) -> Result<(u64, u64)> {
    let text = std::str::from_utf8(value).map_err(|_| Error::protocol(INVALID_STREAM_ID))?;
    match text.split_once('-') {
        Some((ms, seq)) => Ok((stream_id_number(ms)?, stream_id_number(seq)?)),
        None => Ok((stream_id_number(text)?, 0)),
    }
}

/// One half of a stream ID: digits only, so `+1`, `-0` and `1.5` are not
/// IDs.
fn stream_id_number(text: &str) -> Result<u64> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::protocol(INVALID_STREAM_ID));
    }
    text.parse().map_err(|_| Error::protocol(INVALID_STREAM_ID))
}

/// One end of an XRANGE range: `-` is the first possible ID and `+` the
/// last one, a leading `(` makes the bound exclusive, and a bare `ms` is
/// `ms-0` at the start and `ms-<max>` at the end.
fn parse_range_bound(value: &Bytes, end: bool) -> Result<Bound<(u64, u64)>> {
    let (exclusive, text) = match value.strip_prefix(b"(") {
        Some(text) => (true, text),
        None => (false, value.as_ref()),
    };
    let sentinel = match text {
        b"-" => Some((0, 0)),
        b"+" => Some((u64::MAX, u64::MAX)),
        _ => None,
    };
    if let Some(id) = sentinel {
        return Ok(if exclusive {
            Bound::Excluded(id)
        } else {
            Bound::Included(id)
        });
    }
    let (ms, seq) = parse_stream_id(text)?;
    let id = (
        ms,
        if end && !text.contains(&b'-') {
            u64::MAX
        } else {
            seq
        },
    );
    Ok(if exclusive {
        Bound::Excluded(id)
    } else {
        Bound::Included(id)
    })
}

/// `MAXLEN|MINID [~|=] threshold` starting at `index`: the strategy,
/// whether it was marked `~`, and the index just past it.
fn parse_trim_strategy(arguments: &[Bytes], index: usize) -> Result<(TrimStrategy, bool, usize)> {
    let max_len = arguments[index].eq_ignore_ascii_case(b"MAXLEN");
    if !max_len && !arguments[index].eq_ignore_ascii_case(b"MINID") {
        return Err(syntax_error());
    }
    let mut cursor = index + 1;
    let mut approximate = false;
    if let Some(marker) = arguments.get(cursor) {
        if marker.as_ref() == b"~" {
            approximate = true;
            cursor += 1;
        } else if marker.as_ref() == b"=" {
            cursor += 1;
        }
    }
    let value = arguments.get(cursor).ok_or_else(syntax_error)?;
    let strategy = if max_len {
        let max_len = parse_canonical_i64(value, NOT_AN_INTEGER)?;
        if max_len < 0 {
            return Err(Error::protocol("ERR The MAXLEN argument must be >= 0."));
        }
        TrimStrategy::MaxLen(max_len as u64)
    } else {
        TrimStrategy::MinId(parse_stream_id(value)?)
    };
    Ok((strategy, approximate, cursor + 1))
}

fn parse_trim_limit(value: &Bytes) -> Result<u64> {
    let limit = parse_canonical_i64(value, NOT_AN_INTEGER)?;
    if limit < 0 {
        return Err(Error::protocol("ERR The LIMIT argument must be >= 0."));
    }
    Ok(limit as u64)
}

/// The ID an append gets. An explicit ID has to be past the top of the
/// stream, `ms-*` takes the next free sequence of that millisecond and
/// `*` starts from the replicated clock.
fn resolve_stream_id(
    id: Option<(u64, Option<u64>)>,
    last_id: (u64, u64),
    clock_ms: u64,
) -> std::result::Result<(u64, u64), &'static str> {
    const NOT_INCREASING: &str =
        "ERR The ID specified in XADD is equal or smaller than the target stream top item";
    let (ms, seq) = match id {
        Some((ms, Some(seq))) => {
            if (ms, seq) <= last_id {
                return Err(if (ms, seq) == (0, 0) {
                    "ERR The ID specified in XADD must be greater than 0-0"
                } else {
                    NOT_INCREASING
                });
            }
            (ms, seq)
        }
        // Same rule as auto: that millisecond, or the next sequence when
        // the stream is already in it.
        Some((ms, None)) if ms >= last_id.0 => auto_stream_id(ms, last_id)?,
        Some(_) => return Err(NOT_INCREASING),
        None => auto_stream_id(clock_ms, last_id)?,
    };
    if (ms, seq) == (0, 0) {
        return Err("ERR The ID specified in XADD must be greater than 0-0");
    }
    Ok((ms, seq))
}

/// Bytes one stream entry is charged for its fields; the same figure
/// `entry_size` uses, so deletes and trims keep the counter exact.
fn stream_entry_bytes(fields: &[(Bytes, Bytes)]) -> u64 {
    16 + fields
        .iter()
        .map(|(field, value)| (field.len() + value.len()) as u64)
        .sum::<u64>()
}

/// The entries and last ID of an entry already checked to be a stream.
fn stream_parts(entry: &Entry) -> (&StreamEntries, (u64, u64)) {
    match &entry.value {
        Value::Stream { entries, last_id } => (entries, *last_id),
        _ => unreachable!("caller checked the value is a stream"),
    }
}

fn stream_parts_mut(entry: &mut Entry) -> (&mut StreamEntries, &mut (u64, u64)) {
    match &mut entry.value {
        Value::Stream { entries, last_id } => (entries, last_id),
        _ => unreachable!("caller checked the value is a stream"),
    }
}

/// One stream entry as XRANGE and XREAD return it: `[id, [field, value...]]`.
fn stream_entry_frame(id: (u64, u64), fields: &[(Bytes, Bytes)]) -> Frame {
    let mut field_frames = Vec::with_capacity(fields.len() * 2);
    for (field, value) in fields {
        field_frames.push(Frame::bulk_string(field.clone()));
        field_frames.push(Frame::bulk_string(value.clone()));
    }
    Frame::Array(vec![
        Frame::bulk_string(format!("{}-{}", id.0, id.1)),
        Frame::Array(field_frames),
    ])
}

/// Whether a trim's next step removes the oldest entry: the stream is over
/// its cap or that entry is below the ID boundary, and the `~` budget is
/// not spent yet.
fn trim_removes_oldest(entries: &StreamEntries, trim: &StreamTrim, examined: u64) -> bool {
    if trim.budget.is_some_and(|budget| examined >= budget) {
        return false;
    }
    let Some((oldest, _)) = entries.first_key_value() else {
        return false;
    };
    match &trim.strategy {
        TrimStrategy::MaxLen(max_len) => entries.len() as u64 > *max_len,
        TrimStrategy::MinId(min_id) => *oldest < *min_id,
    }
}

/// How many entries a trim removes, counted instead of popped: the oldest
/// ones until the stream fits its cap or reaches the ID boundary, and
/// never more than the `~` budget lets apply look at.
fn preview_stream_trim(entries: &StreamEntries, trim: &StreamTrim) -> i64 {
    let wanted = match &trim.strategy {
        TrimStrategy::MaxLen(max_len) => (entries.len() as u64).saturating_sub(*max_len),
        TrimStrategy::MinId(min_id) => entries
            .range((Bound::Unbounded, Bound::Excluded(*min_id)))
            .count() as u64,
    };
    wanted.min(trim.budget.unwrap_or(u64::MAX)) as i64
}

/// The first `limit` entries of a range walk, newest first when reversed.
fn take_stream_entries<'a>(
    found: std::collections::btree_map::Range<'a, (u64, u64), StreamFields>,
    reverse: bool,
    limit: usize,
) -> Vec<StreamEntryRef<'a>> {
    if reverse {
        found.rev().take(limit).collect()
    } else {
        found.take(limit).collect()
    }
}

/// The inclusive window of a range, or `None` when it is empty: an
/// exclusive bound moves in by one ID and the ends may be crossed.
fn normalize_stream_range(
    start: Bound<(u64, u64)>,
    end: Bound<(u64, u64)>,
) -> Option<((u64, u64), (u64, u64))> {
    let low = match start {
        Bound::Included(id) => Some(id),
        Bound::Excluded(id) => stream_id_successor(id),
        Bound::Unbounded => Some((0, 0)),
    }?;
    let high = match end {
        Bound::Included(id) => Some(id),
        Bound::Excluded(id) => stream_id_predecessor(id),
        Bound::Unbounded => Some((u64::MAX, u64::MAX)),
    }?;
    (low <= high).then_some((low, high))
}

/// The ID right after this one, or `None` at the very last ID.
fn stream_id_successor(id: (u64, u64)) -> Option<(u64, u64)> {
    match id.1.checked_add(1) {
        Some(seq) => Some((id.0, seq)),
        None => id.0.checked_add(1).map(|ms| (ms, 0)),
    }
}

/// The ID right before this one, or `None` at the very first ID.
fn stream_id_predecessor(id: (u64, u64)) -> Option<(u64, u64)> {
    match id.1.checked_sub(1) {
        Some(seq) => Some((id.0, seq)),
        None => id.0.checked_sub(1).map(|ms| (ms, u64::MAX)),
    }
}

/// The next automatic stream ID: the clock millisecond (never below the
/// last ID's) and, inside the same millisecond, the last sequence + 1.
fn auto_stream_id(
    clock_ms: u64,
    last_id: (u64, u64),
) -> std::result::Result<(u64, u64), &'static str> {
    let ms = clock_ms.max(last_id.0);
    if ms != last_id.0 {
        return Ok((ms, 0));
    }
    last_id
        .1
        .checked_add(1)
        .map(|seq| (ms, seq))
        .ok_or("ERR The stream has exhausted the last possible ID for the current millisecond")
}

/// Largest bit offset Redis accepts: 2^32 - 1, a 512 MB bitmap.
const MAX_BIT_OFFSET: u64 = u32::MAX as u64;

fn parse_repetition_count(value: &Bytes) -> Result<i64> {
    let count = parse_signed_i64(value, "count")?;
    if count < -MAX_REPETITIONS {
        return Err(Error::protocol(
            "ERR value is out of range, must be positive",
        ));
    }
    Ok(count)
}

/// A bit offset: digits only, at most the largest one Redis accepts.
fn parse_bit_offset(value: &Bytes) -> Result<u64> {
    const MESSAGE: &str = "ERR bit offset is not an integer or out of range";
    let text = std::str::from_utf8(value).map_err(|_| Error::protocol(MESSAGE))?;
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::protocol(MESSAGE));
    }
    let offset = text.parse::<u64>().map_err(|_| Error::protocol(MESSAGE))?;
    if offset > MAX_BIT_OFFSET {
        return Err(Error::protocol(MESSAGE));
    }
    Ok(offset)
}

/// A closed index range with GETRANGE rules: negative indexes count
/// from the end, out-of-range ends are clipped, and `None` is left when
/// nothing of `len` units falls inside.
fn normalize_range(len: usize, start: Option<i64>, end: Option<i64>) -> Option<(usize, usize)> {
    if len == 0 {
        return None;
    }
    let len = i128::from(len as i64);
    let mut start = i128::from(start.unwrap_or(0));
    // With no end the range runs to the last unit.
    let mut end = end.map_or(len - 1, i128::from);
    if start < 0 {
        start += len;
    }
    if end < 0 {
        end += len;
    }
    if start < 0 {
        start = 0;
    }
    if end < 0 {
        end = 0;
    }
    if start >= len || start > end {
        return None;
    }
    Some((start as usize, end.min(len - 1) as usize))
}

/// The first bit equal to `wanted` in the closed bit range, most
/// significant bit first inside each byte.
fn find_first_bit(bytes: &[u8], wanted: bool, start_bit: usize, end_bit: usize) -> Option<usize> {
    let mut position = start_bit;
    while position <= end_bit {
        let byte = bytes[position / 8];
        let offset = position % 8;
        if offset == 0 && end_bit - position >= 7 {
            // A whole byte is inside the range: one count leading zeros
            // lands on the match.
            let candidate = if wanted { byte } else { !byte };
            if candidate != 0 {
                return Some(position + candidate.leading_zeros() as usize);
            }
            position += 8;
        } else if (((byte >> (7 - offset)) & 1) != 0) == wanted {
            return Some(position);
        } else {
            position += 1;
        }
    }
    None
}

/// Set bits in the closed bit range; whole bytes are counted at once and
/// only the edges go bit by bit.
fn count_bits(bytes: &[u8], start_bit: usize, end_bit: usize) -> i64 {
    let mut count = 0_u32;
    let mut position = start_bit;
    while position <= end_bit {
        let byte_index = position / 8;
        let offset = position % 8;
        if offset == 0 && end_bit - position >= 7 {
            count += bytes[byte_index].count_ones();
            position += 8;
        } else {
            count += u32::from((bytes[byte_index] >> (7 - offset)) & 1);
            position += 1;
        }
    }
    count as i64
}

/// One BITOP over sources that are zero-padded to `width`.
fn compute_bitop(logic: BitLogic, sources: &[&[u8]], width: usize) -> Vec<u8> {
    let byte_at = |source: &[u8], index: usize| source.get(index).copied().unwrap_or(0);
    let mut result = vec![0_u8; width];
    for (index, slot) in result.iter_mut().enumerate() {
        // The remaining sources as one value.
        let union = || {
            sources
                .iter()
                .skip(1)
                .fold(0_u8, |byte, source| byte | byte_at(source, index))
        };
        *slot = match logic {
            BitLogic::Not => sources
                .first()
                .map_or(u8::MAX, |source| !byte_at(source, index)),
            BitLogic::And => sources
                .iter()
                .fold(u8::MAX, |byte, source| byte & byte_at(source, index)),
            BitLogic::Or => sources
                .iter()
                .fold(0, |byte, source| byte | byte_at(source, index)),
            BitLogic::Xor => sources
                .iter()
                .fold(0, |byte, source| byte ^ byte_at(source, index)),
            BitLogic::Diff | BitLogic::Diff1 | BitLogic::AndOr => {
                let first = sources.first().map_or(0, |source| byte_at(source, index));
                let rest = union();
                match logic {
                    BitLogic::Diff => first & !rest,
                    BitLogic::Diff1 => rest & !first,
                    _ => first & rest,
                }
            }
            BitLogic::One => {
                let mut once = 0_u8;
                let mut multiple = 0_u8;
                for source in sources {
                    let value = byte_at(source, index);
                    multiple |= once & value;
                    once ^= value;
                }
                once & !multiple
            }
        };
    }
    result
}

/// Bit `offset` of a string that may be missing: zero past its end.
fn bit_at(bytes: Option<&[u8]>, offset: u64) -> bool {
    bytes
        .and_then(|bytes| bytes.get((offset / 8) as usize).copied())
        .is_some_and(|byte| byte & (0x80 >> (offset % 8)) != 0)
}

/// The `0` or `1` SETBIT takes.
fn parse_bit_value(value: &Bytes) -> Result<bool> {
    match value.as_ref() {
        b"0" => Ok(false),
        b"1" => Ok(true),
        _ => Err(Error::protocol("ERR bit is not an integer or out of range")),
    }
}

/// The `start end` pair BITCOUNT takes: both or neither.
fn parse_bit_range(arguments: &[Bytes]) -> Result<Option<(i64, i64)>> {
    match arguments {
        [] => Ok(None),
        [start, end] => Ok(Some((
            parse_canonical_i64(start, NOT_AN_INTEGER)?,
            parse_canonical_i64(end, NOT_AN_INTEGER)?,
        ))),
        _ => Err(syntax_error()),
    }
}

/// The optional trailing `BYTE`/`BIT` unit; bytes by default.
fn parse_bit_unit(value: Option<&Bytes>) -> Result<BitUnit> {
    match value {
        None => Ok(BitUnit::Byte),
        Some(value) if value.eq_ignore_ascii_case(b"BYTE") => Ok(BitUnit::Byte),
        Some(value) if value.eq_ignore_ascii_case(b"BIT") => Ok(BitUnit::Bit),
        Some(_) => Err(syntax_error()),
    }
}

fn syntax_error_frame() -> Frame {
    Frame::error("ERR syntax error")
}

#[derive(Clone, Copy)]
enum RangeMode {
    Score,
    Lex,
}

/// A score as Redis reads one: any float, the infinities included, but
/// never NaN.
fn parse_score(value: &Bytes) -> Result<i64> {
    const NOT_A_FLOAT: &str = "ERR value is not a valid float";
    let text = std::str::from_utf8(value).map_err(|_| Error::protocol(NOT_A_FLOAT))?;
    let score = text
        .parse::<f64>()
        .map_err(|_| Error::protocol(NOT_A_FLOAT))?;
    if score.is_nan() {
        return Err(Error::protocol(NOT_A_FLOAT));
    }
    Ok(score.to_bits() as i64)
}

/// One end of a BYSCORE range: `(` excludes the score, and `-inf` and
/// `+inf` are values like any other.
fn parse_score_bound(value: &Bytes) -> Result<ScoreBound> {
    const NOT_A_FLOAT: &str = "ERR min or max is not a float";
    let (excluded, text) = match value.split_first() {
        Some((b'(', rest)) => (true, rest),
        _ => (false, &value[..]),
    };
    let score = std::str::from_utf8(text)
        .map_err(|_| Error::protocol(NOT_A_FLOAT))?
        .parse::<f64>()
        .map_err(|_| Error::protocol(NOT_A_FLOAT))?;
    if score.is_nan() {
        return Err(Error::protocol(NOT_A_FLOAT));
    }
    Ok(ScoreBound { score, excluded })
}

/// One end of a BYLEX range: `-` and `+` are the open ends, `[name`
/// includes the member and `(name` leaves it out.
fn parse_lex_bound(value: &Bytes) -> Result<LexBound<'_>> {
    const INVALID: &str = "ERR min or max is not a valid string range item";
    Ok(match value.split_first() {
        Some((b'-', [])) => LexBound::Lowest,
        Some((b'+', [])) => LexBound::Highest,
        Some((b'[', rest)) => LexBound::Member {
            name: rest,
            excluded: false,
        },
        Some((b'(', rest)) => LexBound::Member {
            name: rest,
            excluded: true,
        },
        _ => return Err(Error::protocol(INVALID)),
    })
}

/// LIMIT offset count over a range: a negative offset gives nothing, a
/// negative count takes everything, as in Redis.
fn apply_limit<T>(items: &mut Vec<T>, limit: Option<(i64, i64)>) {
    if let Some((offset, count)) = limit {
        if offset < 0 {
            items.clear();
        } else {
            items.drain(..(offset as usize).min(items.len()));
            items.truncate(usize::try_from(count).unwrap_or(usize::MAX));
        }
    }
}

/// A sorted-set range reply: the members, and their scores when asked.
fn score_range_reply(members: Vec<(Bytes, i64)>, with_scores: bool) -> Frame {
    let mut reply = Vec::with_capacity(members.len() * if with_scores { 2 } else { 1 });
    for (member, score) in members {
        reply.push(Frame::BulkString(member));
        if with_scores {
            reply.push(Frame::bulk_string(format_score(score)));
        }
    }
    Frame::Array(reply)
}

/// Fold source sets into one, in the order given: the first is the base
/// and a missing source is an empty one.
fn combine_sets<'a>(
    sources: impl Iterator<Item = Option<&'a ArraySet>>,
    combine: SetCombine,
) -> Vec<Bytes> {
    let mut members: Option<Vec<Bytes>> = None;
    for source in sources {
        match (members.take(), source) {
            (None, set) => {
                members = Some(set.map_or_else(Vec::new, |set| set.iter().cloned().collect()))
            }
            (Some(kept), Some(set)) => {
                members = Some(match combine {
                    SetCombine::Union => {
                        let mut kept = kept;
                        let known: HashSet<Bytes> = kept.iter().cloned().collect();
                        kept.extend(
                            set.iter()
                                .filter(|member| !known.contains(*member))
                                .cloned(),
                        );
                        kept
                    }
                    SetCombine::Intersection => kept
                        .into_iter()
                        .filter(|member| set.contains(member))
                        .collect(),
                    SetCombine::Difference => kept
                        .into_iter()
                        .filter(|member| !set.contains(member))
                        .collect(),
                });
            }
            // A missing source empties an intersection or a difference.
            (Some(kept), None) => {
                members = Some(match combine {
                    SetCombine::Union => kept,
                    _ => Vec::new(),
                });
            }
        }
    }
    members.unwrap_or_default()
}

/// The members a ZPOPMIN or ZPOPMAX takes from a key, lowest or highest
/// scored first.
fn sorted_set_head(
    key: &Bytes,
    count: Option<u64>,
    greatest: bool,
    state: &StateMachine,
) -> Vec<(Bytes, i64)> {
    match state.live_entry(key).map(|entry| &entry.value) {
        Some(Value::SortedSet(sorted_set)) => sorted_set
            .score_order(greatest)
            .take(count.unwrap_or(1) as usize)
            .map(|(member, score)| (member.clone(), score))
            .collect(),
        _ => Vec::new(),
    }
}

fn format_score(score: i64) -> Bytes {
    Bytes::from(format_double(score_as_f64(score)))
}

fn score_frame(score: f64) -> Frame {
    Frame::bulk_string(format_double(score))
}

fn score_as_f64(score: i64) -> f64 {
    f64::from_bits(u64::from_ne_bytes(score.to_ne_bytes()))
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

const SCAN_HASH_SEED: u64 = 0x9e37_79b9_7f4a_7c15;

/// Where a name sits in scan order: 63 bits of its hash, made odd so that
/// no name sits on cursor 0. The order follows the name alone, so it is
/// the same on every node and survives any change around it.
fn scan_position(name: &[u8]) -> u64 {
    (murmur_hash64a(name, SCAN_HASH_SEED) >> 1) | 1
}

/// The keys in scan order, for SCAN only. Ordered by scan position, a hash
/// of the name: keys removed ahead of a cursor never shift the ones behind
/// it, so a walk always reaches everything that stayed. Built by the first
/// SCAN and mended as keys come and go.
#[derive(Clone, Debug, Default)]
struct ScanIndex {
    /// (position, name) by position; a removed key leaves a `None`.
    entries: Vec<(u64, Option<Bytes>)>,
    /// Names added since `entries` were last put in order.
    added: Vec<Bytes>,
    /// The `None`s in `entries`.
    removed: usize,
    /// Whether `entries` ever covered the whole keyspace.
    built: bool,
}

impl ScanIndex {
    fn key_added(&mut self, key: &Bytes) {
        if self.built {
            self.added.push(key.clone());
        }
    }

    fn key_removed(&mut self, key: &Bytes) {
        if !self.built {
            return;
        }
        let position = scan_position(key);
        if let Ok(at) = self
            .entries
            .binary_search_by_key(&position, |(there, _)| *there)
            && self.entries[at].1.take().is_some()
        {
            self.removed += 1;
        }
    }

    /// Put every key in order, mending what changed since the last time.
    fn sort(&mut self, values: &HashMap<Bytes, Entry>) {
        if !self.built {
            self.entries = values
                .keys()
                .map(|key| (scan_position(key), Some(key.clone())))
                .collect();
            self.entries.sort_unstable_by_key(|(position, _)| *position);
            self.built = true;
            self.removed = 0;
        } else if !self.added.is_empty() {
            self.entries.extend(
                std::mem::take(&mut self.added)
                    .into_iter()
                    // A key that came and went again needs no line.
                    .filter(|key| values.contains_key(key))
                    .map(|key| (scan_position(&key), Some(key))),
            );
            // Nearly in order already, so the sort walks the old part once.
            self.entries.sort_unstable_by_key(|(position, _)| *position);
            // Named twice before a sort: one line is enough.
            self.entries.dedup();
        }
        // Holes past a quarter of the lines: squeeze them out.
        if self.removed > self.entries.len() / 4 {
            self.entries.retain(|(_, name)| name.is_some());
            self.removed = 0;
        }
    }

    /// The lines past `cursor`, in scan order.
    fn after(&self, cursor: u64) -> &[(u64, Option<Bytes>)] {
        let start = self
            .entries
            .partition_point(|(position, _)| *position <= cursor);
        &self.entries[start..]
    }
}

/// SCAN's order over the keys, with the flag that keeps the write path
/// off it until the first SCAN builds it.
#[derive(Debug, Default)]
struct ScanOrder {
    index: std::sync::Mutex<ScanIndex>,
    built: std::sync::atomic::AtomicBool,
}

impl Clone for ScanOrder {
    fn clone(&self) -> Self {
        Self {
            index: std::sync::Mutex::new(self.locked().clone()),
            built: std::sync::atomic::AtomicBool::new(self.is_built()),
        }
    }
}

impl ScanOrder {
    fn is_built(&self) -> bool {
        self.built.load(Ordering::Relaxed)
    }

    fn locked(&self) -> std::sync::MutexGuard<'_, ScanIndex> {
        self.index
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn reset(&self) {
        *self.locked() = ScanIndex::default();
        self.built.store(false, Ordering::Relaxed);
    }
}

/// Which collection shape a SCAN-family command walks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ScanTarget {
    Hash,
    Set,
    SortedSet,
}

/// Decode a scan cursor: the scan position to start after, zero for the
/// start. Anything but a whole number is refused the way Redis refuses it.
fn parse_scan_cursor(value: &Bytes) -> Result<u64> {
    std::str::from_utf8(value)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| Error::protocol("ERR invalid cursor"))
}

/// Decode the optional `COUNT <n>` and `MATCH <pattern>` arguments, and
/// `TYPE <type>` for the keyspace alone, in any order, with the answers
/// Redis gives: COUNT defaults to 10.
fn parse_scan_options(
    options: &[Bytes],
    keyspace: bool,
) -> Result<(usize, Option<Bytes>, Option<&'static str>)> {
    let mut count = 10_usize;
    let mut pattern: Option<Bytes> = None;
    let mut wanted: Option<&'static str> = None;
    let mut index = 0;
    while index < options.len() {
        let keyword = &options[index];
        let value = options.get(index + 1).ok_or_else(syntax_error)?;
        if keyword.eq_ignore_ascii_case(b"COUNT") {
            let parsed = parse_canonical_i64(value, NOT_AN_INTEGER)?;
            if parsed < 1 {
                return Err(syntax_error());
            }
            count = parsed as usize;
        } else if keyword.eq_ignore_ascii_case(b"MATCH") {
            pattern = Some(value.clone());
        } else if keyspace && keyword.eq_ignore_ascii_case(b"TYPE") {
            // A name that is no type looks at every key, as in Redis.
            wanted = match value.to_ascii_lowercase().as_slice() {
                b"string" => Some("string"),
                b"list" => Some("list"),
                b"set" => Some("set"),
                b"zset" => Some("zset"),
                b"hash" => Some("hash"),
                b"stream" => Some("stream"),
                b"mbbloom--" => Some("MBbloom--"),
                _ => None,
            };
        } else {
            return Err(syntax_error());
        }
        index += 2;
    }
    Ok((count, pattern, wanted))
}

/// Redis glob matching: `*` any run of bytes, `?` any one, `[...]` a byte
/// class (a leading `^` negates it, `a-z` is a range whichever way it is
/// written, `\` escapes), `\` any one byte literally, a trailing one
/// included.
pub(crate) fn glob_match(pattern: &[u8], text: &[u8]) -> bool {
    /// Where the class opened at `from` closes, if it does.
    fn class_end(pattern: &[u8], from: usize) -> Option<usize> {
        let mut index = from;
        while index < pattern.len() {
            match pattern[index] {
                b'\\' => index += 2,
                b']' => return Some(index),
                _ => index += 1,
            }
        }
        None
    }

    fn class_matches(class: &[u8], byte: u8) -> bool {
        let (negated, class) = match class.first() {
            Some(b'^') => (true, &class[1..]),
            _ => (false, class),
        };
        let mut matched = false;
        let mut index = 0;
        while index < class.len() {
            if class[index] == b'\\' && index + 1 < class.len() {
                matched |= class[index + 1] == byte;
                index += 2;
            } else if index + 2 < class.len() && class[index + 1] == b'-' {
                // A range written backwards is the same range.
                let (low, high) = if class[index] <= class[index + 2] {
                    (class[index], class[index + 2])
                } else {
                    (class[index + 2], class[index])
                };
                matched |= low <= byte && byte <= high;
                index += 3;
            } else {
                matched |= class[index] == byte;
                index += 1;
            }
        }
        matched != negated
    }

    // Where the last star stands in the pattern and in the text, to come
    // back to when the rest of the pattern does not fit. One pass: a
    // pattern full of stars costs its length times the text's, no more.
    let mut star: Option<(usize, usize)> = None;
    let (mut next, mut at) = (0, 0);
    while at < text.len() {
        let byte = text[at];
        // How many pattern bytes the match used; `None` when it did not fit.
        let used = match pattern.get(next) {
            Some(b'*') => {
                star = Some((next, at));
                next += 1;
                continue;
            }
            Some(b'?') => Some(1),
            Some(b'\\') => {
                // A backslash quotes the next byte; a trailing one is itself.
                let quoted = pattern.get(next + 1).copied().unwrap_or(b'\\') == byte;
                quoted.then_some(usize::from(next + 1 < pattern.len()) + 1)
            }
            Some(b'[') => {
                let from = next + 1;
                let (class, width, open_ended) = match class_end(pattern, from) {
                    Some(end) => (&pattern[from..end], end - next + 1, false),
                    // A class that never closes runs to the end of the
                    // pattern and loses its last byte; nothing may follow.
                    None => (&pattern[from..], pattern.len() - next - 1, true),
                };
                if !class_matches(class, byte) {
                    None
                } else if open_ended {
                    return at + 1 == text.len();
                } else {
                    Some(width)
                }
            }
            Some(wanted) => (*wanted == byte).then_some(1),
            None => None,
        };
        match used {
            Some(width) => {
                next += width;
                at += 1;
            }
            // The star takes one more byte in; the rest is tried after
            // it, from the star's new position.
            None => match star {
                Some((star_at, text_at)) => {
                    next = star_at + 1;
                    at = text_at + 1;
                    star = Some((star_at, at));
                }
                None => return false,
            },
        }
    }
    // Only stars may be left over.
    pattern[next..].iter().all(|&byte| byte == b'*')
}

/// Shape a scan reply: the next cursor followed by the returned elements.
///
/// `returned` counts logical members, which is one frame for SCAN/HSCAN/SSCAN
/// but two frames (member and score) for ZSCAN. The cursor reaches zero once
/// the scan is over.
fn scan_reply_page(next_cursor: u64, taken: Vec<Frame>) -> Frame {
    Frame::Array(vec![
        Frame::bulk_string(next_cursor.to_string()),
        Frame::Array(taken),
    ])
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

fn normalize_list_index(index: i64, length: usize) -> Option<usize> {
    let length = i64::try_from(length).ok()?;
    let index = if index < 0 {
        length.checked_add(index)?
    } else {
        index
    };
    usize::try_from(index)
        .ok()
        .filter(|index| *index < length as usize)
}

fn normalize_list_range(start: i64, stop: i64, length: usize) -> Option<(usize, usize)> {
    let length = i64::try_from(length).ok()?;
    if length == 0 {
        return None;
    }
    if start >= length || stop < -length {
        return None;
    }
    let start = if start < -length {
        0
    } else if start < 0 {
        length + start
    } else {
        start
    };
    let stop = if stop < 0 {
        length + stop
    } else {
        stop.min(length - 1)
    };
    (start <= stop).then_some((start as usize, stop as usize))
}

fn count_list_matches(list: &VecDeque<Bytes>, count: i64, element: &Bytes) -> i64 {
    if count > 0 {
        list.iter()
            .filter(|value| *value == element)
            .take(count as usize)
            .count() as i64
    } else if count < 0 {
        list.iter()
            .rev()
            .filter(|value| *value == element)
            .take(count.unsigned_abs() as usize)
            .count() as i64
    } else {
        list.iter().filter(|value| *value == element).count() as i64
    }
}

/// Removes up to |count| occurrences (all when count == 0; from the tail
/// when negative) and reports the removed count together with the removed
/// byte total, so the caller books memory incrementally.
fn remove_list_elements(list: &mut VecDeque<Bytes>, count: i64, element: &Bytes) -> (i64, u64) {
    let mut remaining = if count == 0 {
        usize::MAX
    } else {
        count.unsigned_abs() as usize
    };
    let mut removed = 0_i64;
    let mut removed_bytes = 0_u64;
    if count >= 0 {
        let mut kept = VecDeque::with_capacity(list.len());
        while let Some(value) = list.pop_front() {
            if value == *element && remaining > 0 {
                remaining -= 1;
                removed += 1;
                removed_bytes += value.len() as u64;
            } else {
                kept.push_back(value);
            }
        }
        *list = kept;
    } else {
        let mut kept = VecDeque::with_capacity(list.len());
        while let Some(value) = list.pop_back() {
            if value == *element && remaining > 0 {
                remaining -= 1;
                removed += 1;
                removed_bytes += value.len() as u64;
            } else {
                kept.push_front(value);
            }
        }
        *list = kept;
    }
    (removed, removed_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command(parts: &[&[u8]]) -> Request {
        Request::Command(
            parts
                .iter()
                .map(|part| Bytes::copy_from_slice(part))
                .collect(),
        )
    }

    /// States the probe walks: every key type at `k`, so each command
    /// also hits its wrong-type, empty and overflow branches.
    fn probe_seed(seed: usize) -> StateMachine {
        let mut state = StateMachine::default();
        let k: &[u8] = b"k";
        let k2: &[u8] = b"k2";
        match seed {
            1 => {
                let _ = state.execute_request(command(&[b"SET", k, b"1"]));
                let _ = state.execute_request(command(&[b"SET", k2, b"abc"]));
            }
            2 => {
                let _ = state.execute_request(command(&[b"RPUSH", k, b"a", b"b", b"c"]));
                let _ = state.execute_request(command(&[b"RPUSH", k2, b"a"]));
            }
            3 => {
                let _ = state.execute_request(command(&[b"SADD", k, b"a", b"b", b"c", b"d"]));
                let _ = state.execute_request(command(&[b"SADD", k2, b"a"]));
            }
            4 => {
                let _ = state.execute_request(command(&[b"HSET", k, b"a", b"1", b"b", b"2"]));
                let _ = state.execute_request(command(&[b"HSET", k2, b"a", b"1"]));
            }
            5 => {
                let _ = state.execute_request(command(&[b"ZADD", k, b"1", b"a", b"2", b"b"]));
                let _ = state.execute_request(command(&[b"ZADD", k2, b"1", b"a"]));
            }
            6 => {
                let _ = state.execute_request(command(&[b"XADD", k, b"1-0", b"f", b"v"]));
                let _ = state.execute_request(command(&[b"XADD", k2, b"1-0", b"f", b"v"]));
            }
            7 => {
                let _ = state.execute_request(command(&[b"BF.ADD", k, b"a"]));
                let _ = state.execute_request(command(&[b"BF.ADD", k2, b"a"]));
            }
            8 => {
                let _ = state.execute_request(command(&[b"SET", k, b"\xff\x0f\x00"]));
                let _ = state.execute_request(command(&[b"SET", k2, b"\x80"]));
            }
            9 => {
                let _ = state.execute_request(command(&[b"SET", k, b"9223372036854775807"]));
                let _ = state.execute_request(command(&[b"SET", k2, b"-9223372036854775808"]));
            }
            // A lex set: every score equal, so BYLEX takes the tree range.
            10 => {
                let _ = state
                    .execute_request(command(&[b"ZADD", k, b"0", b"a", b"0", b"b", b"0", b"c"]));
                let _ = state.execute_request(command(&[b"ZADD", k2, b"0", b"a"]));
            }
            _ => {}
        }
        state
    }

    /// Invocations the generic probes do not reach; each must prepare into
    /// an operation.
    const WRITE_PROBES: &[&[&[u8]]] = &[
        &[b"BF.RESERVE", b"probe-bloom", b"0.01", b"100"],
        &[b"BF.MADD", b"probe-bloom", b"x"],
        &[b"BF.INSERT", b"probe-bloom", b"ITEMS", b"x"],
        &[b"BF.LOADCHUNK", b"probe-bloom", b"1", b"x"],
        &[b"ZPOPMIN", b"probe-zset"],
        &[b"SUNIONSTORE", b"probe-out", b"probe-set"],
        &[b"BITOP", b"AND", b"probe-dest", b"probe-a", b"probe-b"],
        &[b"LREM", b"probe-list", b"1", b"a"],
        &[b"XTRIM", b"probe-stream", b"MAXLEN", b"1"],
        &[b"PERSIST", b"probe-ttl"],
    ];

    #[test]
    fn no_client_input_can_panic_the_state_machine() {
        const TOKENS: &[&[u8]] = &[
            b"k",
            b"0",
            b"1",
            b"-1",
            b"2",
            b"9223372036854775807",
            b"-9223372036854775808",
            b"18446744073709551615",
            b"1.5",
            b"a",
            b"*",
            b"-",
            b"+",
            b"EX",
            b"PX",
            b"GET",
            b"COUNT",
            b"WITHSCORES",
            b"MATCH",
            b"LIMIT",
            b"NX",
            b"0-0",
            b"k2",
            b"1-1",
            b"MAXLEN",
            b"BYSCORE",
            b"[b",
            b"[a",
            b"BYLEX",
            b"(a",
            b"REV",
        ];
        // The hook is the whole process's and the tests run side by side:
        // only a panic caught on this thread is kept quiet, never another
        // test's, whose failure would then be reported with nothing said.
        let here = std::thread::current().id();
        let previous_hook = std::sync::Arc::new(std::panic::take_hook());
        let others = std::sync::Arc::clone(&previous_hook);
        std::panic::set_hook(Box::new(move |info| {
            if std::thread::current().id() != here {
                others(info);
            }
        }));
        let mut panics = Vec::new();
        let mut produced_writes = std::collections::BTreeSet::new();
        for seed in 0..11 {
            for (name, ..) in COMMANDS {
                for argc in 0..=8_usize {
                    for offset in 0..TOKENS.len() {
                        let mut state = probe_seed(seed);
                        let mut arguments = vec![Bytes::from_static(name)];
                        if argc >= 2 {
                            // The typed seed key always lands in the key slot.
                            arguments.push(Bytes::from_static(b"k"));
                        }
                        for index in 2..argc {
                            arguments
                                .push(Bytes::from_static(TOKENS[(offset + index) % TOKENS.len()]));
                        }
                        let outcome =
                            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match state
                                .prepare_request_inner(Request::Command(arguments))
                            {
                                Ok((Some(operation), _)) => {
                                    produced_writes
                                        .insert(String::from_utf8_lossy(name).into_owned());
                                    state.apply(operation)
                                }
                                Ok((None, frame)) => ApplyResult::Response(frame),
                                Err(_) => ApplyResult::NoResponse,
                            }));
                        if outcome.is_err() {
                            panics.push(format!(
                                "{} seed={seed} argc={argc} offset={offset}",
                                String::from_utf8_lossy(name)
                            ));
                        }
                    }
                }
            }
        }
        std::panic::set_hook(Box::new(move |info| previous_hook(info)));
        assert!(panics.is_empty(), "client input that panics: {panics:#?}");

        // Routing follows the table's write flag, so the flag must match
        // what the dispatcher really does: anything that prepares into an
        // operation is a write, and every write must be reachable.
        for probe in WRITE_PROBES {
            let mut state = probe_seed(0);
            let _ = state.execute_request(command(&[b"SET", b"probe-a", b"\xff"]));
            let _ = state.execute_request(command(&[b"SET", b"probe-b", b"\x0f"]));
            let _ = state.execute_request(command(&[b"RPUSH", b"probe-list", b"a", b"b"]));
            let _ = state.execute_request(command(&[b"XADD", b"probe-stream", b"1-0", b"f", b"v"]));
            let _ = state.execute_request(command(&[b"SET", b"probe-ttl", b"v", b"EX", b"100"]));
            let _ = state.execute_request(command(&[b"ZADD", b"probe-zset", b"1", b"a"]));
            let _ = state.execute_request(command(&[b"SADD", b"probe-set", b"a"]));
            let (operation, _) =
                state
                    .prepare_request_inner(command(probe))
                    .unwrap_or_else(|error| {
                        panic!(
                            "{} must prepare: {error}",
                            String::from_utf8_lossy(probe[0])
                        )
                    });
            assert!(
                operation.is_some(),
                "{} must produce an operation",
                String::from_utf8_lossy(probe[0])
            );
            produced_writes.insert(String::from_utf8_lossy(probe[0]).into_owned());
        }
        let table_writes: std::collections::BTreeSet<String> = COMMANDS
            .iter()
            .filter(|(_, _, _, write)| *write)
            .map(|(name, ..)| String::from_utf8_lossy(name).into_owned())
            .collect();
        assert_eq!(
            produced_writes
                .difference(&table_writes)
                .collect::<Vec<_>>(),
            Vec::<&String>::new(),
            "commands that write but are not flagged as writes"
        );
        assert_eq!(
            table_writes
                .difference(&produced_writes)
                .collect::<Vec<_>>(),
            Vec::<&String>::new(),
            "flagged writes that never produced an operation"
        );

        let mut names: Vec<String> = COMMANDS
            .iter()
            .map(|(name, ..)| String::from_utf8_lossy(name).into_owned())
            .collect();
        names.sort();
        names.dedup();
        assert_eq!(names.len(), COMMANDS.len(), "duplicate command rows");
        assert!(
            COMMANDS.iter().all(|(name, min, max, _)| {
                name.iter()
                    .all(|byte| byte.is_ascii_uppercase() || *byte == b'.')
                    && min <= max
                    && *min >= 1
            }),
            "command rows must be uppercase with a sane arity range"
        );
    }

    #[test]
    fn set_and_get_are_replayable() {
        let mut first = StateMachine::default();
        let (operation, response) = first
            .execute_request(command(&[b"SET", b"key", b"value"]))
            .unwrap();
        assert_eq!(response, Frame::simple_string("OK"));
        let operation = operation.unwrap();

        let mut second = StateMachine::default();
        assert_eq!(
            second.apply(operation.clone()),
            ApplyResult::Response(Frame::simple_string("OK"))
        );
        assert_eq!(
            first.execute_request(command(&[b"GET", b"key"])).unwrap().1,
            second
                .execute_request(command(&[b"GET", b"key"]))
                .unwrap()
                .1
        );
    }

    #[test]
    fn mget_preserves_input_order_and_missing_values() {
        let mut state = StateMachine::default();
        state
            .execute_request(command(&[b"SET", b"a", b"one"]))
            .unwrap();
        assert_eq!(
            state
                .execute_request(command(&[b"MGET", b"missing", b"a"]))
                .unwrap()
                .1,
            Frame::Array(vec![Frame::Null, Frame::bulk_string("one")])
        );
    }

    #[test]
    fn exists_counts_duplicates_and_del_removes_each_key_once() {
        let mut state = StateMachine::default();
        state
            .execute_request(command(&[b"SET", b"a", b"one"]))
            .unwrap();
        // Redis reports one per argument, duplicates included.
        assert_eq!(
            state
                .execute_request(command(&[b"EXISTS", b"a", b"a", b"missing"]))
                .unwrap()
                .1,
            Frame::Integer(2)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"DEL", b"a", b"a"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );
    }

    #[test]
    fn classification_matches_actual_mutation_for_every_command() {
        // Every documented command must be classified, and the classification
        // must agree with what executing it does: classified writes mutate,
        // classified reads do not. This guards the pipeline read-after-write
        // barrier against dispatch drift.
        let commands: Vec<Vec<Vec<u8>>> = vec![
            vec![b"GET".to_vec(), b"key".to_vec()],
            vec![b"SET".to_vec(), b"key".to_vec(), b"value".to_vec()],
            vec![b"DEL".to_vec(), b"key".to_vec()],
            vec![b"EXISTS".to_vec(), b"key".to_vec()],
            vec![b"MGET".to_vec(), b"key".to_vec()],
            vec![b"MSET".to_vec(), b"key".to_vec(), b"value".to_vec()],
            vec![b"INCRBY".to_vec(), b"num".to_vec(), b"1".to_vec()],
            vec![
                b"HINCRBY".to_vec(),
                b"h".to_vec(),
                b"counter".to_vec(),
                b"3".to_vec(),
            ],
            vec![
                b"HSET".to_vec(),
                b"h".to_vec(),
                b"f".to_vec(),
                b"v".to_vec(),
            ],
            vec![
                b"HMSET".to_vec(),
                b"h".to_vec(),
                b"f".to_vec(),
                b"v".to_vec(),
            ],
            vec![
                b"HSETNX".to_vec(),
                b"h".to_vec(),
                b"fresh".to_vec(),
                b"v".to_vec(),
            ],
            vec![b"HDEL".to_vec(), b"h".to_vec(), b"f".to_vec()],
            vec![b"HGET".to_vec(), b"h".to_vec(), b"f".to_vec()],
            vec![b"HMGET".to_vec(), b"h".to_vec(), b"f".to_vec()],
            vec![b"HGETALL".to_vec(), b"h".to_vec()],
            vec![b"HKEYS".to_vec(), b"h".to_vec()],
            vec![b"HVALS".to_vec(), b"h".to_vec()],
            vec![b"HLEN".to_vec(), b"h".to_vec()],
            vec![b"HEXISTS".to_vec(), b"h".to_vec(), b"f".to_vec()],
            vec![b"LPUSH".to_vec(), b"l".to_vec(), b"v".to_vec()],
            vec![b"RPUSH".to_vec(), b"l".to_vec(), b"v".to_vec()],
            vec![b"LPOP".to_vec(), b"l".to_vec()],
            vec![b"RPOP".to_vec(), b"l".to_vec()],
            vec![b"LINDEX".to_vec(), b"l".to_vec(), b"0".to_vec()],
            vec![
                b"LRANGE".to_vec(),
                b"l".to_vec(),
                b"0".to_vec(),
                b"0".to_vec(),
            ],
            vec![b"LLEN".to_vec(), b"l".to_vec()],
            vec![
                b"LREM".to_vec(),
                b"l".to_vec(),
                b"1".to_vec(),
                b"v".to_vec(),
            ],
            vec![
                b"LSET".to_vec(),
                b"l".to_vec(),
                b"0".to_vec(),
                b"v".to_vec(),
            ],
            vec![
                b"LTRIM".to_vec(),
                b"l".to_vec(),
                b"0".to_vec(),
                b"0".to_vec(),
            ],
            vec![b"SADD".to_vec(), b"s".to_vec(), b"m".to_vec()],
            vec![b"SREM".to_vec(), b"s".to_vec(), b"v".to_vec()],
            vec![b"SMEMBERS".to_vec(), b"s".to_vec()],
            vec![b"SISMEMBER".to_vec(), b"s".to_vec(), b"m".to_vec()],
            vec![b"SCARD".to_vec(), b"s".to_vec()],
            vec![b"SDIFF".to_vec(), b"a".to_vec(), b"b".to_vec()],
            vec![b"SINTER".to_vec(), b"a".to_vec(), b"b".to_vec()],
            vec![b"SUNION".to_vec(), b"a".to_vec(), b"b".to_vec()],
            vec![
                b"ZADD".to_vec(),
                b"z".to_vec(),
                b"1".to_vec(),
                b"m".to_vec(),
            ],
            vec![b"ZREM".to_vec(), b"z".to_vec(), b"v".to_vec()],
            vec![
                b"ZINCRBY".to_vec(),
                b"z".to_vec(),
                b"5".to_vec(),
                b"m".to_vec(),
            ],
            vec![b"ZSCORE".to_vec(), b"z".to_vec(), b"m".to_vec()],
            vec![b"ZCARD".to_vec(), b"z".to_vec()],
            vec![
                b"ZRANGE".to_vec(),
                b"z".to_vec(),
                b"0".to_vec(),
                b"0".to_vec(),
            ],
            vec![
                b"ZREVRANGE".to_vec(),
                b"z".to_vec(),
                b"0".to_vec(),
                b"0".to_vec(),
            ],
            vec![b"ZRANK".to_vec(), b"z".to_vec(), b"m".to_vec()],
            vec![b"ZREVRANK".to_vec(), b"z".to_vec(), b"m".to_vec()],
            vec![b"TYPE".to_vec(), b"key".to_vec()],
            vec![b"DBSIZE".to_vec()],
            vec![b"EXPIRE".to_vec(), b"key".to_vec(), b"10".to_vec()],
            vec![b"PEXPIRE".to_vec(), b"key".to_vec(), b"10".to_vec()],
            vec![b"TTL".to_vec(), b"key".to_vec()],
            vec![b"PTTL".to_vec(), b"key".to_vec()],
            vec![b"PERSIST".to_vec(), b"key".to_vec()],
        ];

        for arguments in commands {
            let command = arguments[0].clone();
            // Seed one key of every shape so conditional writes such as DEL
            // and EXPIRE always have a target and produce an operation.
            let mut state = StateMachine::default();
            let seeds: [&[&[u8]]; 6] = [
                &[
                    &b"SET"[..],
                    &b"key"[..],
                    &b"v"[..],
                    &b"PX"[..],
                    &b"5000"[..],
                ],
                &[&b"SET"[..], &b"num"[..], &b"0"[..]],
                &[&b"HSET"[..], &b"h"[..], &b"f"[..], &b"v"[..]],
                &[&b"LPUSH"[..], &b"l"[..], &b"v"[..]],
                &[&b"SADD"[..], &b"s"[..], &b"v"[..]],
                &[&b"ZADD"[..], &b"z"[..], &b"1"[..], &b"v"[..]],
            ];
            for seed in seeds {
                state
                    .execute_request(Request::Command(
                        seed.iter().map(|&part| Bytes::from_static(part)).collect(),
                    ))
                    .expect("seed command must apply");
            }
            let classified_write = is_replicated_write(&command);
            let mut mutated = false;
            if let Ok((operation, _)) = state.execute_request(Request::Command(
                arguments
                    .iter()
                    .map(|part| Bytes::copy_from_slice(part))
                    .collect(),
            )) {
                mutated = operation.is_some();
            }
            assert_eq!(
                classified_write, mutated,
                "command {command:?} classification disagrees with execution"
            );
        }
    }

    #[test]
    fn mset_rejects_odd_pairs_without_mutation() {
        let mut state = StateMachine::default();
        assert!(
            state
                .execute_request(command(&[b"MSET", b"a", b"one", b"b"]))
                .is_err()
        );
        assert_eq!(state.snapshot().len(), 0);
    }

    #[test]
    fn incrby_creates_counts_from_zero_and_keeps_ttl() {
        let mut state = StateMachine::default();
        assert_eq!(
            state
                .execute_request(command(&[b"INCRBY", b"hits", b"5"]))
                .unwrap()
                .1,
            Frame::Integer(5)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"INCRBY", b"hits", b"-2"]))
                .unwrap()
                .1,
            Frame::Integer(3)
        );
        // A prepared operation replays to the same result on a fresh replica.
        let (operation, response) = state
            .prepare_request(command(&[b"INCRBY", b"hits", b"1"]))
            .unwrap();
        let mut replay = StateMachine::default();
        replay.apply(Operation::Set {
            key: Bytes::from_static(b"hits"),
            value: Bytes::from_static(b"3"),
        });
        assert_eq!(
            replay.apply(operation.expect("INCRBY must replicate")),
            ApplyResult::Response(response.clone())
        );
        assert_eq!(response, Frame::Integer(4));

        // INCRBY must not reset an existing TTL.
        state
            .execute_request(command(&[b"SET", b"counter", b"10", b"PX", b"5000"]))
            .unwrap();
        state
            .execute_request(command(&[b"INCRBY", b"counter", b"5"]))
            .unwrap();
        assert_eq!(
            state
                .execute_request(command(&[b"PTTL", b"counter"]))
                .unwrap()
                .1,
            Frame::Integer(5000)
        );
    }

    #[test]
    fn counters_read_integers_the_way_redis_does() {
        let mut state = StateMachine::default();
        let int = Frame::Integer;
        let bulk = Frame::bulk_string;
        let not_integer = "ERR value is not an integer or out of range";
        let overflow = "ERR increment or decrement would overflow";
        assert_eq!(committed(&mut state, &[b"INCR", b"k"]), int(1));
        assert_eq!(committed(&mut state, &[b"INCRBY", b"k", b"41"]), int(42));
        assert_eq!(committed(&mut state, &[b"DECR", b"k"]), int(41));
        assert_eq!(committed(&mut state, &[b"DECRBY", b"k", b"40"]), int(1));
        assert_eq!(committed(&mut state, &[b"GET", b"k"]), bulk("1"));

        // A value is a number only in the one spelling Redis writes them.
        let spellings: &[&[u8]] = &[
            b"01",
            b"+5",
            b"-0",
            b" 5",
            b"5 ",
            b"",
            b"9223372036854775808",
            b"0x10",
            b"1.0",
        ];
        let counters: &[&[&[u8]]] = &[
            &[b"INCR", b"s"],
            &[b"DECR", b"s"],
            &[b"INCRBY", b"s", b"1"],
            &[b"DECRBY", b"s", b"1"],
        ];
        for stored in spellings {
            committed(&mut state, &[b"SET", b"s", stored]);
            for parts in counters {
                assert_eq!(
                    committed_error(&mut state, parts),
                    not_integer,
                    "{stored:?}"
                );
            }
            assert_eq!(
                committed(&mut state, &[b"GET", b"s"]),
                Frame::BulkString(Bytes::copy_from_slice(stored))
            );
        }
        // The step is read just as strictly, on every side.
        let steps: &[&[u8]] = &[
            b"+1",
            b"01",
            b"-0",
            b"1.5",
            b"",
            b"9223372036854775808",
            b"-9223372036854775809",
        ];
        for step in steps {
            let commands: &[&[&[u8]]] = &[&[b"INCRBY", b"k", step], &[b"DECRBY", b"k", step]];
            for parts in commands {
                assert_eq!(committed_error(&mut state, parts), not_integer, "{step:?}");
            }
        }
        assert_eq!(committed(&mut state, &[b"GET", b"k"]), bulk("1"));

        // The ends of the range are an error of their own, and the smallest
        // number cannot be subtracted.
        committed(&mut state, &[b"SET", b"max", b"9223372036854775807"]);
        committed(&mut state, &[b"SET", b"min", b"-9223372036854775808"]);
        let too_far: &[&[&[u8]]] = &[
            &[b"INCR", b"max"],
            &[b"DECR", b"min"],
            &[b"INCRBY", b"min", b"-1"],
            &[b"DECRBY", b"max", b"-1"],
            &[b"DECRBY", b"k", b"-9223372036854775808"],
            &[b"INCRBY", b"min", b"-9223372036854775808"],
        ];
        for parts in too_far {
            assert_eq!(committed_error(&mut state, parts), overflow, "{parts:?}");
        }
        // Nothing moved on a failed step, and the wide steps that fit do go.
        assert_eq!(
            committed(&mut state, &[b"GET", b"max"]),
            bulk("9223372036854775807")
        );
        assert_eq!(
            committed(&mut state, &[b"GET", b"min"]),
            bulk("-9223372036854775808")
        );
        assert_eq!(
            committed(&mut state, &[b"DECRBY", b"min", b"-9223372036854775807"]),
            int(-1)
        );
        // A counter keeps its TTL.
        committed(&mut state, &[b"SET", b"ttl", b"1", b"EX", b"100"]);
        assert_eq!(committed(&mut state, &[b"INCR", b"ttl"]), int(2));
        assert_eq!(committed(&mut state, &[b"TTL", b"ttl"]), int(100));
        // Only string keys count.
        committed(&mut state, &[b"HSET", b"hash", b"f", b"v"]);
        let not_counters: &[&[&[u8]]] = &[&[b"INCRBY", b"hash", b"1"], &[b"DECR", b"hash"]];
        for parts in not_counters {
            assert_eq!(committed_error(&mut state, parts), WRONG_TYPE, "{parts:?}");
        }
        let invalid: &[(&[&[u8]], &str)] = &[
            (
                &[b"INCR", b"k", b"1"],
                "ERR wrong number of arguments for 'incr' command",
            ),
            (
                &[b"INCRBY", b"k"],
                "ERR wrong number of arguments for 'incrby' command",
            ),
            (
                &[b"DECRBY", b"k"],
                "ERR wrong number of arguments for 'decrby' command",
            ),
            (
                &[b"DECR"],
                "ERR wrong number of arguments for 'decr' command",
            ),
        ];
        for (parts, expected) in invalid {
            assert_eq!(committed_error(&mut state, parts), *expected, "{parts:?}");
        }
        // A replica applying the same step answers the same.
        let (operation, _) = state
            .prepare_request(command(&[b"INCRBY", b"k", b"7"]))
            .unwrap();
        let mut replica = state.clone();
        assert_eq!(
            replica.apply(operation.expect("INCRBY replicates")),
            ApplyResult::Response(int(8))
        );
    }

    #[test]
    fn hincrby_reads_both_numbers_the_way_redis_does() {
        let mut state = StateMachine::default();
        let int = Frame::Integer;
        let not_integer = "ERR value is not an integer or out of range";
        let hash_value = "ERR hash value is not an integer";
        let overflow = "ERR increment or decrement would overflow";
        assert_eq!(
            committed(&mut state, &[b"HINCRBY", b"h", b"f", b"5"]),
            int(5)
        );
        assert_eq!(
            committed(
                &mut state,
                &[b"HINCRBY", b"h", b"f", b"-9223372036854775808"]
            ),
            int(-9223372036854775803)
        );
        assert_eq!(
            committed(&mut state, &[b"HGET", b"h", b"f"]),
            Frame::bulk_string("-9223372036854775803")
        );
        // The step is any integer argument.
        let steps: &[&[u8]] = &[b"+1", b"01", b"x", b"9223372036854775808"];
        for step in steps {
            assert_eq!(
                committed_error(&mut state, &[b"HINCRBY", b"h", b"new", step]),
                not_integer,
                "{step:?}"
            );
        }
        assert_eq!(committed(&mut state, &[b"HLEN", b"h"]), int(1));
        // The field must hold a number in the one spelling Redis writes.
        let stored_values: &[&[u8]] = &[b"01", b"+5", b"-0", b"abc"];
        for stored in stored_values {
            committed(&mut state, &[b"HSET", b"h", b"t", stored]);
            assert_eq!(
                committed_error(&mut state, &[b"HINCRBY", b"h", b"t", b"1"]),
                hash_value,
                "{stored:?}"
            );
        }
        committed(&mut state, &[b"HSET", b"h", b"n", b"9223372036854775807"]);
        assert_eq!(
            committed_error(&mut state, &[b"HINCRBY", b"h", b"n", b"1"]),
            overflow
        );
        assert_eq!(
            committed(&mut state, &[b"HGET", b"h", b"n"]),
            Frame::bulk_string("9223372036854775807")
        );
        committed(&mut state, &[b"SET", b"s", b"v"]);
        assert_eq!(
            committed_error(&mut state, &[b"HINCRBY", b"s", b"f", b"1"]),
            WRONG_TYPE
        );
        assert_eq!(
            committed_error(&mut state, &[b"HINCRBY", b"h", b"f"]),
            "ERR wrong number of arguments for 'hincrby' command"
        );

        // The same checks hold at apply, on the field as it is by then.
        committed(&mut state, &[b"HSET", b"h", b"t", b"1"]);
        committed(&mut state, &[b"HSET", b"h", b"n", b"9223372036854775806"]);
        let (later_text, _) = state
            .prepare_request(command(&[b"HINCRBY", b"h", b"t", b"1"]))
            .unwrap();
        let (later_full, _) = state
            .prepare_request(command(&[b"HINCRBY", b"h", b"n", b"1"]))
            .unwrap();
        committed(&mut state, &[b"HSET", b"h", b"t", b"text"]);
        committed(&mut state, &[b"HSET", b"h", b"n", b"9223372036854775807"]);
        assert_eq!(
            state.apply(later_text.expect("it replicated")),
            ApplyResult::Response(Frame::error(hash_value))
        );
        assert_eq!(
            state.apply(later_full.expect("it replicated")),
            ApplyResult::Response(Frame::error(overflow))
        );
        assert_eq!(
            committed(&mut state, &[b"HGET", b"h", b"t"]),
            Frame::bulk_string("text")
        );
    }

    #[test]
    fn hincrby_counts_from_zero_replays_and_rejects_bad_values() {
        let mut state = StateMachine::default();
        assert_eq!(
            state
                .execute_request(command(&[b"HINCRBY", b"h", b"hits", b"5"]))
                .unwrap()
                .1,
            Frame::Integer(5)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"HINCRBY", b"h", b"hits", b"-2"]))
                .unwrap()
                .1,
            Frame::Integer(3)
        );
        // HINCRBY must not reset the key TTL.
        state
            .execute_request(command(&[b"HSET", b"ttl", b"f", b"10"]))
            .unwrap();
        state
            .execute_request(command(&[b"PEXPIRE", b"ttl", b"4000"]))
            .unwrap();
        state
            .execute_request(command(&[b"HINCRBY", b"ttl", b"f", b"1"]))
            .unwrap();
        assert_eq!(
            state
                .execute_request(command(&[b"PTTL", b"ttl"]))
                .unwrap()
                .1,
            Frame::Integer(4000)
        );

        // A prepared operation replays to the same result on a fresh replica.
        let (operation, response) = state
            .prepare_request(command(&[b"HINCRBY", b"h", b"hits", b"1"]))
            .unwrap();
        let mut replay = StateMachine::default();
        replay
            .execute_request(command(&[b"HSET", b"h", b"hits", b"3"]))
            .unwrap();
        assert_eq!(
            replay.apply(operation.expect("HINCRBY must replicate")),
            ApplyResult::Response(response.clone())
        );
        assert_eq!(response, Frame::Integer(4));

        state
            .execute_request(command(&[b"HSET", b"h", b"text", b"abc"]))
            .unwrap();
        let not_integer = state
            .execute_request(command(&[b"HINCRBY", b"h", b"text", b"1"]))
            .unwrap_err()
            .to_string();
        assert!(not_integer.contains("not an integer"));
        state
            .execute_request(command(&[b"HINCRBY", b"h", b"big", b"9223372036854775807"]))
            .unwrap();
        let overflow = state
            .execute_request(command(&[b"HINCRBY", b"h", b"big", b"1"]))
            .unwrap_err()
            .to_string();
        assert!(overflow.contains("overflow"));
        state
            .execute_request(command(&[b"SET", b"str", b"x"]))
            .unwrap();
        let wrong_type = state
            .execute_request(command(&[b"HINCRBY", b"str", b"f", b"1"]))
            .unwrap_err()
            .to_string();
        assert!(wrong_type.contains("WRONGTYPE"));
    }

    #[test]
    fn watch_expectations_abort_stale_transactions_in_apply() {
        let mut state = StateMachine::default();
        state
            .execute_request(command(&[b"SET", b"account", b"100"]))
            .unwrap();
        let watched = state.key_versions(&[Bytes::from_static(b"account")]);
        assert_eq!(watched, vec![(Bytes::from_static(b"account"), Some(1))]);

        // Build a transaction carrying the observed versions.
        let (operation, _) = state
            .prepare_transaction_with_id(
                &[
                    command(&[b"SET", b"account", b"90"]),
                    command(&[b"SET", b"audit", b"debit"]),
                ],
                1_000,
                None,
                watched,
            )
            .unwrap();

        // No concurrent write: the transaction commits.
        let result = state.apply(operation.clone());
        assert_eq!(
            result,
            ApplyResult::Response(Frame::Array(vec![
                Frame::simple_string("OK"),
                Frame::simple_string("OK"),
            ]))
        );

        // Another connection still holds the original watch (version 1);
        // the committed transaction bumped the live version to 2.
        let stale_watched = vec![(Bytes::from_static(b"account"), Some(1))];
        state
            .execute_request(command(&[b"SET", b"other", b"noise"]))
            .unwrap();
        let (stale, _) = state
            .prepare_transaction_with_id(
                &[command(&[b"SET", b"account", b"0"])],
                2_000,
                None,
                stale_watched,
            )
            .unwrap();
        assert_eq!(
            state.apply(stale),
            ApplyResult::Response(Frame::NullArray),
            "a stale watch must abort the transaction"
        );
        // The aborted transaction must not have touched the key.
        assert_eq!(
            state
                .execute_request(command(&[b"GET", b"account"]))
                .unwrap()
                .1,
            Frame::bulk_string("90")
        );

        // Watching a key that does not exist: version None aborts once the
        // key appears.
        let watched_missing = state.key_versions(&[Bytes::from_static(b"fresh")]);
        assert_eq!(watched_missing, vec![(Bytes::from_static(b"fresh"), None)]);
        let (pending, _) = state
            .prepare_transaction_with_id(
                &[command(&[b"SET", b"fresh", b"v"])],
                3_000,
                None,
                watched_missing,
            )
            .unwrap();
        state
            .execute_request(command(&[b"SET", b"fresh", b"interloper"]))
            .unwrap();
        assert_eq!(
            state.apply(pending),
            ApplyResult::Response(Frame::NullArray),
            "creation of a watched-missing key must abort"
        );
    }

    #[test]
    fn max_memory_rejects_overshoot_and_recovers_after_delete() {
        let mut state = StateMachine::default();
        // "key"/"value" costs 3+5 = 8 bytes; the limit admits it but not a
        // large second write.
        state.set_max_memory(Some(16));
        state
            .execute_request(command(&[b"SET", b"key", b"value"]))
            .unwrap();
        assert_eq!(state.memory_usage(), 8);

        let oom = state
            .execute_request(command(&[b"SET", b"big", b"0123456789"]))
            .unwrap_err()
            .to_string();
        assert!(oom.contains("OOM"), "got: {oom}");
        assert_eq!(
            state.execute_request(command(&[b"GET", b"big"])).unwrap().1,
            Frame::Null,
            "rejected write must not have landed"
        );

        // In-place changes that shrink pass, and so does a rewrite that
        // stays under the cap: the gate looks at growth.
        state
            .execute_request(command(&[b"SET", b"key", b"v"]))
            .unwrap();
        assert_eq!(state.memory_usage(), 4);
        state
            .execute_request(command(&[b"SET", b"key", b"value"]))
            .unwrap();
        state
            .execute_request(command(&[b"SET", b"key", b"0123456789"]))
            .unwrap();
        assert_eq!(state.memory_usage(), 13);
        let oom = state
            .execute_request(command(&[b"SET", b"key", b"0123456789012345"]))
            .unwrap_err()
            .to_string();
        assert!(oom.contains("OOM"), "got: {oom}");

        // Deleting frees room again.
        state.execute_request(command(&[b"DEL", b"key"])).unwrap();
        assert_eq!(state.memory_usage(), 0);
        state
            .execute_request(command(&[b"SET", b"fresh", b"0123456789"]))
            .unwrap();
        assert_eq!(state.memory_usage(), 15);

        // Disabling the limit restores unrestricted writes.
        state.set_max_memory(None);
        state
            .execute_request(command(&[b"SET", b"key", b"0123456789"]))
            .unwrap();

        // The counter survives snapshot round-trips after recompute.
        let mut restored = state.clone();
        restored.recompute_memory();
        assert_eq!(restored.memory_usage(), state.memory_usage());
    }

    #[test]
    fn memory_gate_charges_what_a_write_adds() {
        let mut state = StateMachine::default();
        let int = Frame::Integer;
        let oom = "OOM command not allowed when used memory > 'maxmemory'";
        state.set_max_memory(Some(30));
        committed(&mut state, &[b"SET", b"s", b"01234567890123456789"]);
        committed(&mut state, &[b"HSET", b"h", b"a", b"1", b"b", b"22"]);
        assert_eq!(state.memory_usage(), 27);
        // A new sorted set of one member is ten bytes: a key, a member, a
        // score.
        assert_eq!(
            committed_error(&mut state, &[b"ZADD", b"z", b"1", b"q"]),
            oom
        );
        // Removing nothing is free. It used to be charged like a write.
        assert_eq!(
            committed(&mut state, &[b"HDEL", b"h", b"bbbbbbbbbb"]),
            int(0)
        );
        committed(&mut state, &[b"SADD", b"t", b"m"]);
        assert_eq!(state.memory_usage(), 29);
        assert_eq!(
            committed(&mut state, &[b"SREM", b"t", b"zzzzzzzzzz"]),
            int(0)
        );
        // Rewrites are charged by what they add, not by their whole size.
        committed(&mut state, &[b"SET", b"s", b"01234567890123"]);
        assert_eq!(state.memory_usage(), 23);
        committed(&mut state, &[b"HSET", b"h", b"a", b"123456"]);
        assert_eq!(state.memory_usage(), 28);
        committed(&mut state, &[b"SET", b"c", b"5"]);
        assert_eq!(state.memory_usage(), 30);
        assert_eq!(committed(&mut state, &[b"INCR", b"c"]), int(6));
        // One more digit is one byte too many.
        assert_eq!(committed_error(&mut state, &[b"INCRBY", b"c", b"5"]), oom);
        // A key of another type is replaced, not added to.
        committed(&mut state, &[b"SET", b"h", b"x"]);
        assert_eq!(state.memory_usage(), 21);
        let mut recount = state.clone();
        recount.recompute_memory();
        assert_eq!(recount.memory_usage(), state.memory_usage());
    }

    /// Run a command the way the raft path does: prepare, then apply. The
    /// reply is whatever apply said, for writes whose outcome only apply
    /// knows, such as whether a filter already had an item.
    fn commit(state: &mut StateMachine, parts: &[&[u8]]) -> std::result::Result<Frame, Frame> {
        let (operation, preview) = match state.prepare_request(command(parts)) {
            Ok(prepared) => prepared,
            Err(error) => return Err(crate::protocol::error_frame(error)),
        };
        match operation {
            None => Ok(preview),
            Some(operation) => match state.apply(operation) {
                ApplyResult::Response(response) => Ok(response),
                other => panic!("a client command must answer, got {other:?}"),
            },
        }
    }

    fn committed(state: &mut StateMachine, parts: &[&[u8]]) -> Frame {
        match commit(state, parts) {
            Ok(response) => response,
            Err(error) => error,
        }
    }

    /// The error a command answers with, whichever stage produced it.
    fn committed_error(state: &mut StateMachine, parts: &[&[u8]]) -> String {
        let response = match commit(state, parts) {
            Ok(response) => response,
            Err(error) => error,
        };
        match response {
            Frame::Error(message) => String::from_utf8(message.to_vec()).unwrap(),
            other => panic!("expected an error, got {other:?}"),
        }
    }

    /// One BF.SCANDUMP step: the next iterator and the chunk.
    fn scan_bloom(state: &mut StateMachine, key: &[u8], iterator: i64) -> (i64, Vec<u8>) {
        match committed(
            state,
            &[b"BF.SCANDUMP", key, iterator.to_string().as_bytes()],
        ) {
            Frame::Array(parts) => match &parts[..] {
                [Frame::Integer(next), Frame::BulkString(data)] => (*next, data.to_vec()),
                other => panic!("unexpected SCANDUMP reply {other:?}"),
            },
            other => panic!("unexpected SCANDUMP reply {other:?}"),
        }
    }

    /// `BF.INFO key FIELD`: the value alone for a RESP2 client, a map with
    /// the one entry for a RESP3 one.
    fn one(field: Frame, value: Frame) -> Frame {
        Frame::MapWithResp2 {
            pairs: vec![(field, value)],
            resp2: Resp2MapEncoding::Values,
        }
    }

    #[test]
    fn bloom_filters_scale_and_answer_like_redisbloom() {
        let mut state = StateMachine::default();
        let int = Frame::Integer;
        let text = Frame::simple_string;
        let own_bytes =
            (std::mem::size_of::<ScalableBloom>() + std::mem::size_of::<BloomLayer>()) as i64;
        // The default filter holds 100 items. Its first layer is sized for
        // half the requested error rate, the rest paying for the layers to
        // come: 144 bytes and 8 hashes, RedisBloom's own layout.
        assert_eq!(committed(&mut state, &[b"BF.ADD", b"bf", b"alpha"]), int(1));
        assert_eq!(committed(&mut state, &[b"BF.ADD", b"bf", b"alpha"]), int(0));
        assert_eq!(
            committed(&mut state, &[b"BF.EXISTS", b"bf", b"alpha"]),
            int(1)
        );
        assert_eq!(
            committed(&mut state, &[b"BF.EXISTS", b"bf", b"omega"]),
            int(0)
        );
        assert_eq!(
            committed(&mut state, &[b"BF.INFO", b"bf"]),
            Frame::Map(vec![
                (text("Capacity"), int(100)),
                (text("Size"), int(own_bytes + 144)),
                (text("Number of filters"), int(1)),
                (text("Number of items inserted"), int(1)),
                (text("Expansion rate"), int(2)),
            ])
        );
        assert_eq!(
            committed(&mut state, &[b"BF.INFO", b"bf", b"CAPACITY"]),
            one(text("Capacity"), int(100))
        );
        assert_eq!(committed(&mut state, &[b"BF.CARD", b"bf"]), int(1));

        // A full layer stays behind and a larger one opens: at 100 items
        // the second layer opens, at 300 the third. A new item sometimes
        // hashes to bits that are all set, and the filter then takes it for
        // one it already has, as any bloom filter does. Whatever was added
        // is always found back.
        let layers_at = |items: u64| 1 + u64::from(items > 100) + u64::from(items > 300);
        let mut items = 1;
        for index in 0..300_u64 {
            let item = Bytes::from(format!("item-{index}"));
            if committed(&mut state, &[b"BF.ADD", b"bf", &item]) == int(1) {
                items += 1;
            }
            assert_eq!(
                committed(&mut state, &[b"BF.INFO", b"bf", b"ITEMS"]),
                one(text("Number of items inserted"), int(items as i64)),
                "item {index}"
            );
            assert_eq!(
                committed(&mut state, &[b"BF.INFO", b"bf", b"FILTERS"]),
                one(text("Number of filters"), int(layers_at(items) as i64)),
                "item {index}"
            );
        }
        assert!(items >= 290, "only {items} of 301 items were added");
        for index in 0..300_u64 {
            let item = Bytes::from(format!("item-{index}"));
            assert_eq!(committed(&mut state, &[b"BF.EXISTS", b"bf", &item]), int(1));
        }
        assert_eq!(
            committed(&mut state, &[b"BF.INFO", b"bf", b"CAPACITY"]),
            one(
                text("Capacity"),
                int([100, 300, 700][(layers_at(items) - 1) as usize])
            )
        );
        assert_eq!(
            committed(&mut state, &[b"BF.CARD", b"bf"]),
            int(items as i64)
        );
        // Past 300 items the third layer opens, wide enough for all three.
        for index in 0.. {
            let filters = one(text("Number of filters"), int(3));
            if committed(&mut state, &[b"BF.INFO", b"bf", b"FILTERS"]) == filters {
                break;
            }
            assert_ne!(index, 100, "the third layer never opened");
            let item = Bytes::from(format!("fill-{index}"));
            committed(&mut state, &[b"BF.ADD", b"bf", &item]);
        }
        assert_eq!(
            committed(&mut state, &[b"BF.INFO", b"bf", b"CAPACITY"]),
            one(text("Capacity"), int(700))
        );
        // The counter followed every layer.
        let mut recount = state.clone();
        recount.recompute_memory();
        assert_eq!(recount.memory_usage(), state.memory_usage());
        // Layers at their design load misfire on unseen items well under
        // two percent of the time.
        let false_positives = (0..2_000_u64)
            .filter(|index| {
                let item = Bytes::from(format!("absent-{index}"));
                committed(&mut state, &[b"BF.EXISTS", b"bf", &item]) == int(1)
            })
            .count();
        assert!(
            false_positives < 40,
            "false-positive rate too high: {false_positives}/2000"
        );

        // Many items at once.
        assert_eq!(
            committed(&mut state, &[b"BF.MADD", b"m", b"a", b"b", b"a"]),
            Frame::Array(vec![int(1), int(1), int(0)])
        );
        assert_eq!(
            committed(&mut state, &[b"BF.MEXISTS", b"m", b"a", b"b", b"c"]),
            Frame::Array(vec![int(1), int(1), int(0)])
        );
        // A missing key is an empty filter to lookups.
        assert_eq!(
            committed(&mut state, &[b"BF.MEXISTS", b"missing", b"a", b"b"]),
            Frame::Array(vec![int(0), int(0)])
        );
        assert_eq!(
            committed(&mut state, &[b"BF.EXISTS", b"missing", b"a"]),
            int(0)
        );
        assert_eq!(committed(&mut state, &[b"BF.CARD", b"missing"]), int(0));
        assert_eq!(committed(&mut state, &[b"EXISTS", b"missing"]), int(0));

        // BF.INSERT shapes the filter it creates, or leaves a missing key
        // alone under NOCREATE.
        assert_eq!(
            committed(
                &mut state,
                &[
                    b"BF.INSERT",
                    b"ins",
                    b"CAPACITY",
                    b"1000",
                    b"ERROR",
                    b"0.001",
                    b"ITEMS",
                    b"a",
                    b"b",
                ]
            ),
            Frame::Array(vec![int(1), int(1)])
        );
        assert_eq!(
            committed(
                &mut state,
                &[b"BF.INSERT", b"ins", b"NOCREATE", b"ITEMS", b"b", b"c"]
            ),
            Frame::Array(vec![int(0), int(1)])
        );
        assert_eq!(
            committed(&mut state, &[b"BF.INFO", b"ins", b"CAPACITY"]),
            one(text("Capacity"), int(1000))
        );
        assert_eq!(
            committed(&mut state, &[b"BF.INFO", b"ins", b"EXPANSION"]),
            one(text("Expansion rate"), int(2))
        );
        assert_eq!(
            committed_error(
                &mut state,
                &[b"BF.INSERT", b"missing", b"NOCREATE", b"ITEMS", b"x"]
            ),
            "ERR not found"
        );

        // A filter that cannot grow answers "full" for a new item, but
        // still recognizes one it already has.
        assert_eq!(
            committed(
                &mut state,
                &[b"BF.RESERVE", b"ns", b"0.01", b"10", b"NONSCALING"]
            ),
            text("OK")
        );
        for index in 0..10_u64 {
            let item = Bytes::from(format!("n{index}"));
            assert_eq!(committed(&mut state, &[b"BF.ADD", b"ns", &item]), int(1));
        }
        assert_eq!(committed(&mut state, &[b"BF.ADD", b"ns", b"n0"]), int(0));
        assert_eq!(
            committed_error(&mut state, &[b"BF.ADD", b"ns", b"extra"]),
            "ERR non scaling filter is full"
        );
        assert_eq!(
            committed(&mut state, &[b"BF.INFO", b"ns", b"EXPANSION"]),
            one(text("Expansion rate"), Frame::Null)
        );
        assert_eq!(
            committed(&mut state, &[b"BF.INFO", b"ns", b"SIZE"]),
            one(text("Size"), int(own_bytes + 16))
        );
        // EXPANSION 0 says the same thing.
        assert_eq!(
            committed(
                &mut state,
                &[b"BF.RESERVE", b"zero", b"0.01", b"10", b"EXPANSION", b"0"]
            ),
            text("OK")
        );
        assert_eq!(
            committed(&mut state, &[b"BF.INFO", b"zero", b"EXPANSION"]),
            one(text("Expansion rate"), Frame::Null)
        );
        // A rate above the ceiling is sized as the ceiling.
        for (key, rate) in [(b"capped".as_slice(), "0.9"), (b"ceiling", "0.25")] {
            assert_eq!(
                committed(
                    &mut state,
                    &[b"BF.RESERVE", key, rate.as_bytes(), b"1000", b"NONSCALING"]
                ),
                text("OK")
            );
        }
        assert_eq!(
            committed(&mut state, &[b"BF.INFO", b"capped", b"SIZE"]),
            committed(&mut state, &[b"BF.INFO", b"ceiling", b"SIZE"])
        );

        // Rejections, each with the text RedisBloom answers with.
        let out_of_range = "ERR error rate must be in the range (0.000000, 1.000000)";
        let not_enough = "ERR wrong number of arguments for 'bf.insert' command";
        let invalid: &[(&[&[u8]], &str)] = &[
            (
                &[b"BF.RESERVE", b"bad", b"abc", b"100"],
                "ERR bad error rate",
            ),
            (&[b"BF.RESERVE", b"bad", b"0", b"100"], out_of_range),
            (&[b"BF.RESERVE", b"bad", b"1", b"100"], out_of_range),
            (&[b"BF.RESERVE", b"bad", b"-0.01", b"100"], out_of_range),
            (
                &[b"BF.RESERVE", b"bad", b"nan", b"100"],
                "ERR bad error rate",
            ),
            (
                &[b"BF.RESERVE", b"bad", b"0.01", b"abc"],
                "ERR bad capacity",
            ),
            (
                &[b"BF.RESERVE", b"bad", b"0.01", b"0"],
                "ERR capacity must be in the range [1, 1073741824]",
            ),
            (
                &[b"BF.RESERVE", b"bad", b"0.01", b"1073741825"],
                "ERR capacity must be in the range [1, 1073741824]",
            ),
            (&[b"BF.RESERVE", b"bad", b"0.01", b"-1"], "ERR bad capacity"),
            (
                &[b"BF.RESERVE", b"bad", b"0.01", b"10", b"EXPANSION", b"x"],
                "ERR bad expansion",
            ),
            (
                &[
                    b"BF.RESERVE",
                    b"bad",
                    b"0.01",
                    b"10",
                    b"EXPANSION",
                    b"40000",
                ],
                "ERR expansion must be in the range [0, 32768]",
            ),
            (
                &[b"BF.RESERVE", b"bad", b"0.01", b"10", b"EXPANSION", b"-1"],
                "ERR bad expansion",
            ),
            (
                &[b"BF.RESERVE", b"bad", b"0.01", b"10", b"EXPANSION"],
                "ERR no expansion",
            ),
            (
                &[
                    b"BF.RESERVE",
                    b"bad",
                    b"0.01",
                    b"10",
                    b"EXPANSION",
                    b"2",
                    b"NONSCALING",
                ],
                "ERR Nonscaling filters cannot expand",
            ),
            (
                &[b"BF.RESERVE", b"bad", b"0.01", b"10", b"FOO"],
                "ERR syntax error",
            ),
            (
                &[
                    b"BF.RESERVE",
                    b"bad",
                    b"0.01",
                    b"10",
                    b"NONSCALING",
                    b"NONSCALING",
                ],
                "ERR syntax error",
            ),
            (
                &[
                    b"BF.RESERVE",
                    b"bad",
                    b"0.01",
                    b"10",
                    b"EXPANSION",
                    b"2",
                    b"EXPANSION",
                    b"2",
                ],
                "ERR wrong number of arguments for 'bf.reserve' command",
            ),
            (&[b"BF.RESERVE", b"bf", b"0.01", b"10"], "ERR item exists"),
            (
                &[b"BF.RESERVE", b"bad", b"0.01"],
                "ERR wrong number of arguments for 'bf.reserve' command",
            ),
            (&[b"BF.INSERT", b"ins", b"ITEMS"], not_enough),
            (&[b"BF.INSERT", b"ins", b"CAPACITY", b"1000"], not_enough),
            (&[b"BF.INSERT", b"ins"], not_enough),
            (
                &[b"BF.INSERT", b"ins", b"FOO", b"ITEMS", b"x"],
                "ERR Unknown argument received",
            ),
            (
                &[b"BF.INSERT", b"ins", b"ERROR", b"5", b"ITEMS", b"x"],
                "ERR Bad error rate",
            ),
            (
                &[b"BF.INSERT", b"ins", b"CAPACITY", b"x", b"ITEMS", b"x"],
                "ERR Bad capacity",
            ),
            (
                &[
                    b"BF.INSERT",
                    b"ins",
                    b"CAPACITY",
                    b"1073741825",
                    b"ITEMS",
                    b"x",
                ],
                "ERR Bad capacity",
            ),
            (
                &[b"BF.INSERT", b"ins", b"EXPANSION", b"x", b"ITEMS", b"x"],
                "ERR Bad expansion",
            ),
            (
                &[b"BF.INSERT", b"ins", b"EXPANSION", b"40000", b"ITEMS", b"x"],
                "ERR Bad expansion",
            ),
            (
                &[b"BF.INSERT", b"ins", b"CAPACITY", b"0", b"ITEMS", b"x"],
                "ERR Bad capacity",
            ),
            (
                &[b"BF.INFO", b"bf", b"FOO"],
                "ERR Invalid information value",
            ),
            (
                &[b"BF.SCANDUMP", b"bf", b"x"],
                "ERR Second argument must be numeric",
            ),
            (&[b"BF.LOADCHUNK", b"missing", b"2", b"x"], "ERR not found"),
            (&[b"BF.INFO", b"missing"], "ERR not found"),
            (&[b"BF.SCANDUMP", b"missing", b"0"], "ERR not found"),
        ];
        for (parts, expected) in invalid {
            let response = match commit(&mut state, parts) {
                Ok(response) => response,
                Err(error) => error,
            };
            assert_eq!(response, Frame::error(*expected), "{parts:?}");
        }
        assert_eq!(committed(&mut state, &[b"EXISTS", b"bad"]), int(0));
        assert_eq!(committed(&mut state, &[b"EXISTS", b"missing"]), int(0));

        // Only bloom keys answer bloom commands.
        committed(&mut state, &[b"SET", b"text", b"v"]);
        let not_a_filter: &[&[&[u8]]] = &[
            &[b"BF.ADD", b"text", b"x"],
            &[b"BF.MADD", b"text", b"x"],
            &[b"BF.INSERT", b"text", b"ITEMS", b"x"],
            &[b"BF.RESERVE", b"text", b"0.01", b"10"],
            &[b"BF.EXISTS", b"text", b"x"],
            &[b"BF.MEXISTS", b"text", b"x"],
            &[b"BF.INFO", b"text"],
            &[b"BF.CARD", b"text"],
            &[b"BF.SCANDUMP", b"text", b"0"],
            &[b"BF.LOADCHUNK", b"text", b"2", b"x"],
        ];
        for parts in not_a_filter {
            assert_eq!(committed_error(&mut state, parts), WRONG_TYPE, "{parts:?}");
        }
        assert_eq!(
            committed(&mut state, &[b"GET", b"text"]),
            Frame::bulk_string("v")
        );
        assert_eq!(committed(&mut state, &[b"TYPE", b"bf"]), text("MBbloom--"));

        // A dump reloads into the same filter: the header first, then
        // every chunk with the iterator it came with.
        let (next, header) = scan_bloom(&mut state, b"bf", 0);
        assert_eq!((next, header.len()), (1, 20 + 53 * 3));
        assert_eq!(
            committed(
                &mut state,
                &[b"BF.LOADCHUNK", b"copy", b"1", header.as_slice()]
            ),
            text("OK")
        );
        let mut chunks = Vec::new();
        let mut iterator = 1;
        loop {
            let (next, data) = scan_bloom(&mut state, b"bf", iterator);
            if next == 0 {
                assert!(data.is_empty());
                break;
            }
            iterator = next;
            chunks.push((iterator, data));
        }
        let sizes: Vec<usize> = chunks.iter().map(|(_, data)| data.len()).collect();
        assert_eq!(sizes, vec![144, 312, 696]);
        for (iterator, data) in chunks {
            let iterator = iterator.to_string();
            assert_eq!(
                committed(
                    &mut state,
                    &[
                        b"BF.LOADCHUNK",
                        b"copy",
                        iterator.as_bytes(),
                        data.as_slice()
                    ]
                ),
                text("OK"),
                "chunk {iterator}"
            );
        }
        assert_eq!(
            committed(&mut state, &[b"BF.INFO", b"copy"]),
            committed(&mut state, &[b"BF.INFO", b"bf"])
        );
        for index in (0..3_u64).chain(280..302) {
            let item = Bytes::from(format!("item-{index}"));
            assert_eq!(
                committed(&mut state, &[b"BF.EXISTS", b"copy", &item]),
                committed(&mut state, &[b"BF.EXISTS", b"bf", &item]),
                "item {index}"
            );
        }
        assert_eq!(
            committed(&mut state, &[b"BF.ADD", b"copy", b"item-5"]),
            int(0)
        );
        // What LOADCHUNK refuses.
        let junk = [0_u8; 21];
        assert_eq!(
            committed_error(
                &mut state,
                &[b"BF.LOADCHUNK", b"fresh", b"1", junk.as_slice()]
            ),
            "ERR received bad data"
        );
        assert_eq!(committed(&mut state, &[b"EXISTS", b"fresh"]), int(0));
        assert_eq!(
            committed_error(
                &mut state,
                &[b"BF.LOADCHUNK", b"copy", b"5000", junk.as_slice()]
            ),
            "ERR invalid offset - no link found"
        );
        let long = [7_u8; 100];
        assert_eq!(
            committed_error(
                &mut state,
                &[b"BF.LOADCHUNK", b"copy", b"200", long.as_slice()]
            ),
            "ERR invalid chunk - Too big for current filter"
        );
        assert_eq!(
            committed_error(
                &mut state,
                &[b"BF.LOADCHUNK", b"copy", b"20", long.as_slice()]
            ),
            "ERR received bad data"
        );

        // The memory gate sees a filter's whole first layer before it is
        // allocated.
        let mut capped = StateMachine::default();
        capped.set_max_memory(Some(100));
        assert_eq!(
            committed_error(&mut capped, &[b"BF.RESERVE", b"big", b"0.01", b"1000"]),
            "OOM command not allowed when used memory > 'maxmemory'"
        );
        assert_eq!(committed(&mut capped, &[b"EXISTS", b"big"]), int(0));
        assert_eq!(
            committed(&mut capped, &[b"BF.RESERVE", b"small", b"0.01", b"2"]),
            text("OK")
        );
    }

    #[test]
    fn filters_written_in_the_old_layout_keep_their_items() {
        let int = Frame::Integer;
        let text = Frame::simple_string;
        // One item in the layout from before the scalable filter: an FNV
        // hash into a 16-byte bitmap, most significant bit first.
        let (a, _) = legacy_bloom_pair(b"kept", 128);
        let mut bitmap = vec![0_u8; 16];
        bitmap[(a / 8) as usize] |= 0x80 >> (a % 8);
        let mut old = StateMachine::default();
        old.values.insert(
            Bytes::from_static(b"old"),
            Entry {
                value: Value::BloomFilter {
                    bits: Bytes::from(bitmap),
                    hash_count: 1,
                    inserted: 1,
                },
                expire_at: None,
                version: 1,
            },
        );
        old.recompute_memory();

        // Reads answer with the hash the bits were set with.
        assert_eq!(
            committed(&mut old, &[b"BF.EXISTS", b"old", b"kept"]),
            int(1)
        );
        assert_eq!(
            committed(&mut old, &[b"BF.EXISTS", b"old", b"gone"]),
            int(0)
        );
        assert_eq!(committed(&mut old, &[b"BF.CARD", b"old"]), int(1));
        assert_eq!(committed(&mut old, &[b"TYPE", b"old"]), text("MBbloom--"));
        // A write carries the filter over: the item is still found, and
        // the next new one opens a layer sized the new way.
        assert_eq!(committed(&mut old, &[b"BF.ADD", b"old", b"kept"]), int(0));
        assert_eq!(committed(&mut old, &[b"BF.ADD", b"old", b"fresh"]), int(1));
        assert_eq!(
            committed(&mut old, &[b"BF.EXISTS", b"old", b"kept"]),
            int(1)
        );
        assert_eq!(
            committed(&mut old, &[b"BF.EXISTS", b"old", b"fresh"]),
            int(1)
        );
        assert_eq!(
            committed(&mut old, &[b"BF.INFO", b"old", b"FILTERS"]),
            one(text("Number of filters"), int(2))
        );
        assert_eq!(
            committed(&mut old, &[b"BF.INFO", b"old", b"CAPACITY"]),
            one(text("Capacity"), int(100))
        );
        assert_eq!(committed(&mut old, &[b"BF.CARD", b"old"]), int(2));
        let mut recount = old.clone();
        recount.recompute_memory();
        assert_eq!(recount.memory_usage(), old.memory_usage());
        // Its bits cannot be read the RedisBloom way, so no dump of it
        // is handed out.
        assert_eq!(
            committed_error(&mut old, &[b"BF.SCANDUMP", b"old", b"1"]),
            "ERR received bad data"
        );
        // And it survives a snapshot like any other value.
        let mut restored: StateMachine =
            bincode::deserialize(&bincode::serialize(&old).unwrap()).unwrap();
        assert_eq!(restored, old);
        assert_eq!(
            committed(&mut restored, &[b"BF.EXISTS", b"old", b"kept"]),
            int(1)
        );
    }

    #[test]
    fn stream_ids_are_deterministic_and_ranges_are_stable() {
        let mut state = StateMachine::default();
        // Auto IDs derive from the staged logical clock: two adds at the
        // same staged time must produce strictly increasing IDs on every
        // replica replaying the same log.
        state.advance_logical_time(1_000);
        let (add1, id1) = state
            .execute_request(command(&[b"XADD", b"s", b"*", b"sensor", b"one"]))
            .unwrap();
        // XADD is a replicated write: prepare yields a StreamAdd with no
        // explicit ID (apply derives it from the staged logical clock), and
        // the reply carries the concrete auto ID.
        assert!(matches!(
            add1,
            Some(Operation::StreamAppend {
                id: None,
                trim: None,
                no_create: false,
                ..
            })
        ));
        assert!(matches!(id1, Frame::BulkString(_)));
        let (_add2, id2) = state
            .execute_request(command(&[b"XADD", b"s", b"*", b"sensor", b"two"]))
            .unwrap();
        assert_ne!(id1, id2, "auto IDs must strictly increase");

        // Replay determinism: same operations on a fresh replica yield the
        // same IDs. The auto-ID inside apply uses the staged logical time,
        // so the replies must match exactly.
        let mut replay = StateMachine::default();
        for operation in [
            Operation::StreamAdd {
                key: Bytes::from_static(b"s"),
                id: None,
                fields: vec![(Bytes::from_static(b"sensor"), Bytes::from_static(b"one"))],
            },
            Operation::StreamAdd {
                key: Bytes::from_static(b"s"),
                id: None,
                fields: vec![(Bytes::from_static(b"sensor"), Bytes::from_static(b"two"))],
            },
        ] {
            replay.advance_logical_time(1_000);
            replay.apply(operation);
        }
        assert_eq!(
            replay.execute_request(command(&[b"XLEN", b"s"])).unwrap().1,
            Frame::Integer(2)
        );

        // Explicit IDs must exceed the last ID.
        assert!(
            state
                .execute_request(command(&[b"XADD", b"s", b"1-1", b"sensor", b"old"]))
                .is_err()
        );
        let (_, explicit_reply) = state
            .execute_request(command(&[b"XADD", b"s", b"2000-5", b"sensor", b"three"]))
            .unwrap();
        assert_eq!(explicit_reply, Frame::bulk_string("2000-5"));

        // XRANGE returns entries in ID order; each entry is
        // [id, field, value, ...] flattened, so two field pairs make 6
        // elements across two entries.
        let (_, range_frame) = state
            .execute_request(command(&[b"XRANGE", b"s", b"-", b"+"]))
            .unwrap();
        let Frame::Array(range) = range_frame else {
            panic!("XRANGE must return an array");
        };
        // Two entries: [id, [f, v]] each, so the top-level array holds two
        // entry arrays; the flattened element count is 2 ids + 4 fields = 6.
        assert_eq!(range.len(), 3);
        assert!(matches!(&range[0], Frame::Array(_)));

        // XDEL on an ID that is not in the stream reports 0.
        let (_, deleted) = state
            .execute_request(command(&[b"XDEL", b"s", b"999999-999999"]))
            .unwrap();
        assert_eq!(deleted, Frame::Integer(0));

        // XTRIM keeps the newest MAXLEN entries.
        state
            .execute_request(command(&[b"XADD", b"s", b"3000-0", b"sensor", b"four"]))
            .unwrap();
        state
            .execute_request(command(&[b"XTRIM", b"s", b"MAXLEN", b"1"]))
            .unwrap();
        assert_eq!(
            state.execute_request(command(&[b"XLEN", b"s"])).unwrap().1,
            Frame::Integer(1)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"XRANGE", b"s", b"-", b"+"]))
                .unwrap()
                .1,
            Frame::Array(vec![Frame::Array(vec![
                Frame::bulk_string("3000-0"),
                Frame::Array(vec![
                    Frame::bulk_string("sensor"),
                    Frame::bulk_string("four")
                ]),
            ])])
        );

        // TYPE and wrong-type boundaries.
        assert_eq!(
            state.execute_request(command(&[b"TYPE", b"s"])).unwrap().1,
            Frame::simple_string("stream")
        );
        state
            .execute_request(command(&[b"SET", b"text", b"plain"]))
            .unwrap();
        let wrong_type = state
            .execute_request(command(&[b"XADD", b"text", b"*", b"a", b"b"]))
            .unwrap_err()
            .to_string();
        assert!(wrong_type.contains("WRONGTYPE"));
        let cases: &[&[&[u8]]] = &[
            &[b"XLEN", b"text"],
            &[b"XRANGE", b"text", b"-", b"+"],
            &[b"XREAD", b"STREAMS", b"text", b"0"],
            &[b"XDEL", b"text", b"1-1"],
            &[b"XTRIM", b"text", b"MAXLEN", b"1"],
        ];
        for parts in cases {
            let error = state
                .execute_request(command(parts))
                .expect_err("a stream command on a string must fail")
                .to_string();
            assert!(error.contains("WRONGTYPE"), "{parts:?}: {error}");
        }
    }

    /// The IDs of each entry in an XRANGE-style reply.
    fn stream_ids(frame: &Frame) -> Vec<String> {
        let Frame::Array(entries) = frame else {
            panic!("expected an array of entries, got {frame:?}");
        };
        entries
            .iter()
            .map(|entry| {
                let Frame::Array(pair) = entry else {
                    panic!("expected [id, fields], got {entry:?}");
                };
                let Frame::BulkString(id) = &pair[0] else {
                    panic!("expected a bulk string ID, got {pair:?}");
                };
                String::from_utf8(id.to_vec()).unwrap()
            })
            .collect()
    }

    fn reply(state: &mut StateMachine, parts: &[&[u8]]) -> Frame {
        state.execute_request(command(parts)).unwrap().1
    }

    fn error_text(state: &mut StateMachine, parts: &[&[u8]]) -> String {
        state
            .execute_request(command(parts))
            .expect_err("command must fail")
            .to_string()
    }

    #[test]
    fn stream_entries_keep_duplicate_fields_and_emptied_streams_keep_their_last_id() {
        let mut state = StateMachine::default();
        state.advance_logical_time(1_000);
        // Duplicate field names survive, in the order XADD gave them.
        assert_eq!(
            reply(
                &mut state,
                &[b"XADD", b"s", b"*", b"b", b"1", b"a", b"2", b"a", b"3"]
            ),
            Frame::bulk_string("1000-0")
        );
        assert_eq!(
            reply(&mut state, &[b"XRANGE", b"s", b"-", b"+"]),
            Frame::Array(vec![Frame::Array(vec![
                Frame::bulk_string("1000-0"),
                Frame::Array(vec![
                    Frame::bulk_string("b"),
                    Frame::bulk_string("1"),
                    Frame::bulk_string("a"),
                    Frame::bulk_string("2"),
                    Frame::bulk_string("a"),
                    Frame::bulk_string("3"),
                ]),
            ])])
        );

        // Draining a stream leaves an empty stream key behind, exactly like
        // Redis: its last ID has to outlive its entries.
        assert_eq!(
            reply(&mut state, &[b"XDEL", b"s", b"1000-0"]),
            Frame::Integer(1)
        );
        let cases: &[(&[&[u8]], Frame)] = &[
            (&[b"TYPE", b"s"], Frame::simple_string("stream")),
            (&[b"EXISTS", b"s"], Frame::Integer(1)),
            (&[b"XLEN", b"s"], Frame::Integer(0)),
            (&[b"XRANGE", b"s", b"-", b"+"], Frame::Array(Vec::new())),
            (&[b"XREAD", b"STREAMS", b"s", b"0"], Frame::NullArray),
        ];
        for (parts, expected) in cases {
            assert_eq!(reply(&mut state, parts), *expected, "{parts:?}");
        }
        // The next auto ID continues past the deleted one instead of
        // handing 1000-0 out a second time, and a drained stream still
        // refuses an ID at or below its top.
        assert_eq!(
            reply(&mut state, &[b"XADD", b"s", b"*", b"c", b"4"]),
            Frame::bulk_string("1000-1")
        );
        assert_eq!(
            reply(&mut state, &[b"XTRIM", b"s", b"MAXLEN", b"0"]),
            Frame::Integer(1)
        );
        assert_eq!(reply(&mut state, &[b"EXISTS", b"s"]), Frame::Integer(1));
        assert_eq!(
            error_text(&mut state, &[b"XADD", b"s", b"1000-1", b"x", b"y"]),
            "ERR The ID specified in XADD is equal or smaller than the target stream top item"
        );

        // XDEL and XTRIM answers count what apply will remove, so a
        // transaction gets the same numbers.
        assert_eq!(
            reply(&mut state, &[b"XDEL", b"s", b"1000-1", b"9-9", b"1000-1"]),
            Frame::Integer(0)
        );
        reply(&mut state, &[b"XADD", b"s", b"2000-0", b"f", b"v"]);
        reply(&mut state, &[b"XADD", b"s", b"3000-0", b"f", b"v"]);
        assert_eq!(
            reply(&mut state, &[b"XTRIM", b"s", b"MINID", b"2000-1"]),
            Frame::Integer(1)
        );
        assert_eq!(
            stream_ids(&reply(&mut state, &[b"XRANGE", b"s", b"-", b"+"])),
            ["3000-0"]
        );
    }

    #[test]
    fn xadd_options_match_redis() {
        let mut state = StateMachine::default();
        state.advance_logical_time(1_000);

        // NOMKSTREAM answers nil and creates nothing...
        assert_eq!(
            reply(
                &mut state,
                &[b"XADD", b"n", b"NOMKSTREAM", b"*", b"a", b"b"]
            ),
            Frame::Null
        );
        assert_eq!(reply(&mut state, &[b"EXISTS", b"n"]), Frame::Integer(0));
        // ...but appends to a stream that is already there.
        reply(&mut state, &[b"XADD", b"n", b"1-0", b"a", b"b"]);
        assert_eq!(
            reply(
                &mut state,
                &[
                    b"XADD",
                    b"n",
                    b"nomkstream",
                    b"maxlen",
                    b"=",
                    b"2",
                    b"*",
                    b"c",
                    b"d"
                ]
            ),
            Frame::bulk_string("1000-0")
        );
        assert_eq!(reply(&mut state, &[b"XLEN", b"n"]), Frame::Integer(2));

        // MAXLEN keeps the newest entries.
        for id in ["1-0", "2-0", "3-0"] {
            reply(
                &mut state,
                &[b"XADD", b"m", b"MAXLEN", b"2", id.as_bytes(), b"a", b"b"],
            );
        }
        assert_eq!(
            stream_ids(&reply(&mut state, &[b"XRANGE", b"m", b"-", b"+"])),
            ["2-0", "3-0"]
        );
        // MAXLEN 0 empties the stream and keeps the key.
        reply(
            &mut state,
            &[b"XADD", b"m", b"MAXLEN", b"0", b"4-0", b"a", b"b"],
        );
        assert_eq!(reply(&mut state, &[b"XLEN", b"m"]), Frame::Integer(0));
        assert_eq!(reply(&mut state, &[b"EXISTS", b"m"]), Frame::Integer(1));
        // The top of the stream is still 4-0.
        assert_eq!(
            error_text(&mut state, &[b"XADD", b"m", b"4-0", b"a", b"b"]),
            "ERR The ID specified in XADD is equal or smaller than the target stream top item"
        );

        // MINID drops everything older than the ID.
        reply(&mut state, &[b"XADD", b"m", b"10-0", b"a", b"b"]);
        reply(
            &mut state,
            &[b"XADD", b"m", b"MINID", b"11-1", b"12-0", b"a", b"b"],
        );
        assert_eq!(
            stream_ids(&reply(&mut state, &[b"XRANGE", b"m", b"-", b"+"])),
            ["12-0"]
        );

        // `~` only looks at LIMIT entries from the oldest end; LIMIT 0
        // looks at all of them.
        for id in ["20-0", "21-0", "22-0"] {
            reply(&mut state, &[b"XADD", b"t", id.as_bytes(), b"a", b"b"]);
        }
        reply(
            &mut state,
            &[
                b"XADD", b"t", b"MAXLEN", b"~", b"1", b"LIMIT", b"1", b"23-0", b"a", b"b",
            ],
        );
        assert_eq!(
            stream_ids(&reply(&mut state, &[b"XRANGE", b"t", b"-", b"+"])),
            ["21-0", "22-0", "23-0"]
        );
        reply(
            &mut state,
            &[
                b"XADD", b"t", b"LIMIT", b"0", b"MAXLEN", b"~", b"1", b"24-0", b"a", b"b",
            ],
        );
        assert_eq!(
            stream_ids(&reply(&mut state, &[b"XRANGE", b"t", b"-", b"+"])),
            ["24-0"]
        );

        // XTRIM takes the same two strategies.
        for id in ["30-0", "31-0", "32-0"] {
            reply(&mut state, &[b"XADD", b"x", id.as_bytes(), b"a", b"b"]);
        }
        assert_eq!(
            reply(&mut state, &[b"XTRIM", b"x", b"MAXLEN", b"1"]),
            Frame::Integer(2)
        );
        for id in ["40-0", "41-0", "42-0"] {
            reply(&mut state, &[b"XADD", b"x", id.as_bytes(), b"a", b"b"]);
        }
        assert_eq!(
            reply(&mut state, &[b"XTRIM", b"x", b"MINID", b"41-0"]),
            Frame::Integer(2)
        );
        assert_eq!(
            reply(
                &mut state,
                &[b"XTRIM", b"x", b"MAXLEN", b"~", b"1", b"LIMIT", b"1"]
            ),
            Frame::Integer(1)
        );
        assert_eq!(
            stream_ids(&reply(&mut state, &[b"XRANGE", b"x", b"-", b"+"])),
            ["42-0"]
        );
        assert_eq!(
            reply(&mut state, &[b"XTRIM", b"x", b"MAXLEN", b"0"]),
            Frame::Integer(1)
        );
        assert_eq!(reply(&mut state, &[b"EXISTS", b"x"]), Frame::Integer(1));
        assert_eq!(
            reply(&mut state, &[b"XTRIM", b"x", b"MAXLEN", b"0"]),
            Frame::Integer(0)
        );

        // `ms-*` takes the next free sequence of that millisecond, and a
        // bare millisecond is `ms-0`.
        assert_eq!(
            reply(&mut state, &[b"XADD", b"q", b"100-*", b"a", b"b"]),
            Frame::bulk_string("100-0")
        );
        assert_eq!(
            reply(&mut state, &[b"XADD", b"q", b"100-*", b"a", b"b"]),
            Frame::bulk_string("100-1")
        );
        assert_eq!(
            reply(&mut state, &[b"XADD", b"q", b"200-*", b"a", b"b"]),
            Frame::bulk_string("200-0")
        );
        assert_eq!(
            error_text(&mut state, &[b"XADD", b"q", b"50-*", b"a", b"b"]),
            "ERR The ID specified in XADD is equal or smaller than the target stream top item"
        );
        assert_eq!(
            reply(&mut state, &[b"XADD", b"q", b"300", b"a", b"b"]),
            Frame::bulk_string("300-0")
        );

        // Rejections, each with the text Redis answers with.
        let limit_without_tilde =
            "ERR syntax error, LIMIT cannot be used without the special ~ option";
        let wrong_number = "ERR wrong number of arguments for 'xadd' command";
        let cases: &[(&[&[u8]], &str)] = &[
            (
                &[
                    b"XADD", b"m", b"MAXLEN", b"1", b"LIMIT", b"2", b"*", b"a", b"b",
                ],
                limit_without_tilde,
            ),
            (
                &[
                    b"XADD", b"m", b"MINID", b"1-1", b"LIMIT", b"2", b"*", b"a", b"b",
                ],
                limit_without_tilde,
            ),
            (
                &[b"XADD", b"m", b"LIMIT", b"2", b"*", b"a", b"b"],
                limit_without_tilde,
            ),
            (
                &[b"XTRIM", b"m", b"MAXLEN", b"1", b"LIMIT", b"5"],
                limit_without_tilde,
            ),
            (
                &[b"XADD", b"m", b"MAXLEN", b"-1", b"*", b"a", b"b"],
                "ERR The MAXLEN argument must be >= 0.",
            ),
            (
                &[b"XADD", b"m", b"MAXLEN", b"x", b"*", b"a", b"b"],
                "ERR value is not an integer or out of range",
            ),
            (
                &[
                    b"XADD", b"m", b"MAXLEN", b"~", b"1", b"LIMIT", b"x", b"*", b"a", b"b",
                ],
                "ERR value is not an integer or out of range",
            ),
            (
                &[
                    b"XADD", b"m", b"MAXLEN", b"~", b"1", b"LIMIT", b"-1", b"*", b"a", b"b",
                ],
                "ERR The LIMIT argument must be >= 0.",
            ),
            (
                &[b"XADD", b"m", b"MINID", b"x", b"*", b"a", b"b"],
                "ERR Invalid stream ID specified as stream command argument",
            ),
            (
                &[b"XTRIM", b"m", b"MINID", b"x"],
                "ERR Invalid stream ID specified as stream command argument",
            ),
            (
                &[b"XDEL", b"m", b"*"],
                "ERR Invalid stream ID specified as stream command argument",
            ),
            (
                &[
                    b"XADD", b"m", b"MAXLEN", b"1", b"MINID", b"1-1", b"*", b"a", b"b",
                ],
                "ERR syntax error, MAXLEN and MINID cannot be specified at the same time",
            ),
            (&[b"XADD", b"m", b"MAXLEN", b"1", b"*"], wrong_number),
            (&[b"XADD", b"m", b"MAXLEN", b"1", b"*", b"a"], wrong_number),
            (
                &[b"XADD", b"m", b"*", b"a", b"b", b"NOMKSTREAM"],
                wrong_number,
            ),
            (
                &[b"XADD", b"m", b"MAXLEN", b"1"],
                "ERR wrong number of arguments for 'xadd' command",
            ),
            (
                &[b"XADD", b"m", b"0-0", b"a", b"b"],
                "ERR The ID specified in XADD must be greater than 0-0",
            ),
            (
                &[b"XADD", b"m", b"+1-0", b"a", b"b"],
                "ERR Invalid stream ID specified as stream command argument",
            ),
            (
                &[b"XADD", b"m", b"5-", b"a", b"b"],
                "ERR Invalid stream ID specified as stream command argument",
            ),
            (
                &[b"XADD", b"m", b"-", b"a", b"b"],
                "ERR Invalid stream ID specified as stream command argument",
            ),
            (
                &[b"XADD", b"m", b"1.5-0", b"a", b"b"],
                "ERR Invalid stream ID specified as stream command argument",
            ),
            (
                &[b"XADD", b"m", b"18446744073709551616-0", b"a", b"b"],
                "ERR Invalid stream ID specified as stream command argument",
            ),
            (&[b"XTRIM", b"m", b"FOO", b"1"], "ERR syntax error"),
            (&[b"XTRIM", b"m", b"MAXLEN", b"1", b"2"], "ERR syntax error"),
        ];
        for (parts, expected) in cases {
            assert_eq!(error_text(&mut state, parts), *expected, "{parts:?}");
        }
        // None of the rejected commands touched a stream.
        assert_eq!(reply(&mut state, &[b"XLEN", b"m"]), Frame::Integer(1));
        assert_eq!(reply(&mut state, &[b"XLEN", b"q"]), Frame::Integer(4));
    }

    #[test]
    fn stream_ranges_take_exclusive_bounds_counts_and_reverse_order() {
        let mut state = StateMachine::default();
        for (id, value) in [("1-0", "a"), ("5-10", "b"), ("5-11", "c"), ("10-0", "d")] {
            reply(
                &mut state,
                &[b"XADD", b"r", id.as_bytes(), value.as_bytes(), b"v"],
            );
        }
        reply(&mut state, &[b"SET", b"str", b"v"]);
        let cases: &[(&[&[u8]], Vec<&str>)] = &[
            (
                &[b"XRANGE", b"r", b"-", b"+"],
                vec!["1-0", "5-10", "5-11", "10-0"],
            ),
            (
                &[b"XRANGE", b"r", b"(1-0", b"+"],
                vec!["5-10", "5-11", "10-0"],
            ),
            (&[b"XRANGE", b"r", b"-", b"(5-10"], vec!["1-0"]),
            (&[b"XRANGE", b"r", b"5", b"+"], vec!["5-10", "5-11", "10-0"]),
            (&[b"XRANGE", b"r", b"-", b"5"], vec!["1-0", "5-10", "5-11"]),
            (&[b"XRANGE", b"r", b"5", b"5"], vec!["5-10", "5-11"]),
            (&[b"XRANGE", b"r", b"+", b"-"], vec![]),
            (
                &[b"XRANGE", b"r", b"-", b"+", b"COUNT", b"2"],
                vec!["1-0", "5-10"],
            ),
            (
                &[b"XREVRANGE", b"r", b"+", b"-"],
                vec!["10-0", "5-11", "5-10", "1-0"],
            ),
            (
                &[b"XREVRANGE", b"r", b"5", b"-"],
                vec!["5-11", "5-10", "1-0"],
            ),
            (
                &[b"XREVRANGE", b"r", b"+", b"-", b"COUNT", b"2"],
                vec!["10-0", "5-11"],
            ),
            (&[b"XREVRANGE", b"r", b"-", b"+"], vec![]),
            (&[b"XRANGE", b"missing", b"-", b"+"], vec![]),
        ];
        for (parts, expected) in cases {
            assert_eq!(
                stream_ids(&reply(&mut state, parts)),
                expected.as_slice(),
                "{parts:?}"
            );
        }
        let cases: &[&[&[u8]]] = &[
            &[b"XRANGE", b"r", b"-", b"+", b"COUNT", b"0"],
            &[b"XRANGE", b"r", b"-", b"+", b"COUNT", b"-1"],
        ];
        for parts in cases {
            assert_eq!(reply(&mut state, parts), Frame::NullArray, "{parts:?}");
        }
        let cases: &[(&[&[u8]], &str)] = &[
            (
                &[b"XRANGE", b"r", b"-", b"+", b"COUNT", b"x"],
                "ERR value is not an integer or out of range",
            ),
            (
                &[b"XRANGE", b"r", b"-", b"+", b"COUNT", b"2", b"extra"],
                "ERR syntax error",
            ),
            (
                &[b"XRANGE", b"r", b"-", b"+", b"LIMIT", b"2"],
                "ERR syntax error",
            ),
            (
                &[b"XRANGE", b"r", b"bad", b"+"],
                "ERR Invalid stream ID specified as stream command argument",
            ),
            (
                &[b"XRANGE", b"r", b"18446744073709551616-0", b"+"],
                "ERR Invalid stream ID specified as stream command argument",
            ),
            (
                &[b"XRANGE", b"str", b"-", b"+"],
                "WRONGTYPE Operation against a key holding the wrong kind of value",
            ),
            (
                &[b"XLEN", b"str"],
                "WRONGTYPE Operation against a key holding the wrong kind of value",
            ),
            (
                &[b"XRANGE", b"r", b"-"],
                "ERR wrong number of arguments for 'xrange' command",
            ),
            (
                &[b"XREVRANGE", b"r"],
                "ERR wrong number of arguments for 'xrevrange' command",
            ),
            (
                &[b"XLEN"],
                "ERR wrong number of arguments for 'xlen' command",
            ),
        ];
        for (parts, expected) in cases {
            assert_eq!(error_text(&mut state, parts), *expected, "{parts:?}");
        }
    }

    #[test]
    fn xread_returns_what_is_past_each_cursor() {
        let mut state = StateMachine::default();
        for (id, value) in [("1-0", "a"), ("5-10", "b")] {
            reply(
                &mut state,
                &[b"XADD", b"r", id.as_bytes(), b"f", value.as_bytes()],
            );
        }
        reply(&mut state, &[b"XADD", b"s", b"2-0", b"f", b"c"]);
        reply(&mut state, &[b"SET", b"str", b"v"]);
        fn entry(id: &'static str, value: &'static str) -> Frame {
            Frame::Array(vec![
                Frame::bulk_string(id),
                Frame::Array(vec![Frame::bulk_string("f"), Frame::bulk_string(value)]),
            ])
        }
        fn streams(streams: Vec<(&'static str, Vec<Frame>)>) -> Frame {
            Frame::MapWithResp2 {
                pairs: streams
                    .into_iter()
                    .map(|(key, entries)| (Frame::bulk_string(key), Frame::Array(entries)))
                    .collect(),
                resp2: Resp2MapEncoding::Pairs,
            }
        }
        fn both(streams_in_r: Vec<Frame>, streams_in_s: Vec<Frame>) -> Frame {
            streams(vec![("r", streams_in_r), ("s", streams_in_s)])
        }
        let cases: &[(&[&[u8]], Frame)] = &[
            (
                &[b"XREAD", b"STREAMS", b"r", b"0"],
                streams(vec![("r", vec![entry("1-0", "a"), entry("5-10", "b")])]),
            ),
            (
                &[b"XREAD", b"STREAMS", b"r", b"s", b"0", b"0"],
                both(
                    vec![entry("1-0", "a"), entry("5-10", "b")],
                    vec![entry("2-0", "c")],
                ),
            ),
            (
                &[b"XREAD", b"COUNT", b"1", b"STREAMS", b"r", b"s", b"0", b"0"],
                both(vec![entry("1-0", "a")], vec![entry("2-0", "c")]),
            ),
            (
                &[b"XREAD", b"STREAMS", b"r", b"s", b"$", b"0"],
                streams(vec![("s", vec![entry("2-0", "c")])]),
            ),
            (
                &[b"XREAD", b"STREAMS", b"r", b"1-0"],
                streams(vec![("r", vec![entry("5-10", "b")])]),
            ),
            (
                &[b"XREAD", b"STREAMS", b"r", b"1"],
                streams(vec![("r", vec![entry("5-10", "b")])]),
            ),
            (
                &[b"XREAD", b"STREAMS", b"r", b"+"],
                streams(vec![("r", vec![entry("5-10", "b")])]),
            ),
        ];
        for (parts, expected) in cases {
            assert_eq!(reply(&mut state, parts), *expected, "{parts:?}");
        }
        let cases: &[&[&[u8]]] = &[
            &[b"XREAD", b"STREAMS", b"r", b"$"],
            &[b"XREAD", b"STREAMS", b"r", b"s", b"$", b"$"],
            &[b"XREAD", b"STREAMS", b"missing", b"0"],
            &[b"XREAD", b"BLOCK", b"10", b"STREAMS", b"r", b"5-10"],
        ];
        for parts in cases {
            assert_eq!(reply(&mut state, parts), Frame::NullArray, "{parts:?}");
        }
        let cases: &[(&[&[u8]], &str)] = &[
            (
                &[b"XREAD", b"STREAMS", b"str", b"0"],
                "WRONGTYPE Operation against a key holding the wrong kind of value",
            ),
            (
                &[b"XREAD", b"STREAMS", b"missing", b"str", b"0", b"0"],
                "WRONGTYPE Operation against a key holding the wrong kind of value",
            ),
            (
                &[b"XREAD", b"COUNT", b"1", b"STREAMS", b"r", b"0", b"s"],
                "ERR Unbalanced XREAD list of streams: for each stream key an ID or '$' must be specified.",
            ),
            (
                &[b"XREAD", b"STREAMS", b"r"],
                "ERR wrong number of arguments for 'xread' command",
            ),
            (
                &[b"XREAD", b"FOO", b"1", b"STREAMS", b"r", b"0"],
                "ERR syntax error",
            ),
            (
                &[b"XREAD", b"STREAMS", b"r", b"*"],
                "ERR Invalid stream ID specified as stream command argument",
            ),
            (
                &[b"XREAD", b"STREAMS", b"r", b"(1-0"],
                "ERR Invalid stream ID specified as stream command argument",
            ),
            (
                &[b"XREAD", b"BLOCK", b"x", b"STREAMS", b"r", b"0"],
                "ERR timeout is not an integer or out of range",
            ),
            (
                &[b"XREAD", b"BLOCK", b"-1", b"STREAMS", b"r", b"0"],
                "ERR timeout is negative",
            ),
            (
                &[b"XREAD", b"COUNT", b"x", b"STREAMS", b"r", b"0"],
                "ERR value is not an integer or out of range",
            ),
            (
                &[b"XREAD", b"COUNT", b"1"],
                "ERR wrong number of arguments for 'xread' command",
            ),
        ];
        for (parts, expected) in cases {
            assert_eq!(error_text(&mut state, parts), *expected, "{parts:?}");
        }

        // The connection layer waits on exactly the streams and timeout a
        // blocking XREAD names.
        assert_eq!(
            StateMachine::xread_block(&command(&[
                b"XREAD", b"BLOCK", b"250", b"STREAMS", b"r", b"s", b"$", b"$"
            ])),
            Some((
                250,
                vec![Bytes::from_static(b"r"), Bytes::from_static(b"s")]
            ))
        );
        assert_eq!(
            StateMachine::xread_block(&command(&[b"XREAD", b"STREAMS", b"r", b"0"])),
            None
        );
    }

    #[test]
    fn transactions_run_stream_commands_at_commit_time() {
        let mut state = StateMachine::default();
        let requests = vec![
            command(&[b"XADD", b"t", b"1-0", b"a", b"1"]),
            command(&[b"XLEN", b"t"]),
            command(&[b"XREAD", b"STREAMS", b"t", b"0"]),
            command(&[b"XDEL", b"t", b"1-0"]),
            command(&[b"XLEN", b"t"]),
            command(&[b"XDEL", b"t", b"1-0"]),
            command(&[b"XADD", b"t", b"1-0", b"a", b"1"]),
        ];
        let (operation, _) = state.prepare_transaction(&requests, 1_000).unwrap();
        assert_eq!(
            state.apply(operation),
            ApplyResult::Response(Frame::Array(vec![
                Frame::bulk_string("1-0"),
                Frame::Integer(1),
                Frame::MapWithResp2 {
                    pairs: vec![(
                        Frame::bulk_string("t"),
                        Frame::Array(vec![Frame::Array(vec![
                            Frame::bulk_string("1-0"),
                            Frame::Array(vec![Frame::bulk_string("a"), Frame::bulk_string("1"),]),
                        ])]),
                    )],
                    resp2: Resp2MapEncoding::Pairs,
                },
                Frame::Integer(1),
                Frame::Integer(0),
                Frame::Integer(0),
                Frame::error(
                    "ERR The ID specified in XADD is equal or smaller than the target stream top item"
                ),
            ]))
        );
        assert_eq!(reply(&mut state, &[b"EXISTS", b"t"]), Frame::Integer(1));
    }

    #[test]
    fn getrange_and_lpos_answer_like_redis() {
        let mut state = StateMachine::default();
        let bulk = |text: &'static str| Frame::bulk_string(text);
        let seeds: &[&[&[u8]]] = &[
            &[b"SET", b"s", b"Hello, World!"],
            &[b"RPUSH", b"l", b"a", b"b", b"c", b"a", b"d", b"a"],
            &[b"INCR", b"n"],
        ];
        for request in seeds {
            reply(&mut state, request);
        }
        reply(&mut state, &[b"SET", b"empty", b""]);
        let cases: &[(&[&[u8]], Frame)] = &[
            (&[b"GETRANGE", b"s", b"0", b"4"], bulk("Hello")),
            (&[b"GETRANGE", b"s", b"-6", b"-1"], bulk("World!")),
            (&[b"GETRANGE", b"s", b"7", b"100"], bulk("World!")),
            (&[b"GETRANGE", b"s", b"-100", b"-90"], bulk("H")),
            (&[b"GETRANGE", b"s", b"5", b"2"], bulk("")),
            (&[b"GETRANGE", b"nope", b"0", b"1"], bulk("")),
            (&[b"getrange", b"s", b"-1", b"-1"], bulk("!")),
            (&[b"SUBSTR", b"s", b"0", b"4"], bulk("Hello")),
            (&[b"GETRANGE", b"n", b"0", b"0"], bulk("1")),
            (&[b"LPOS", b"l", b"a"], Frame::Integer(0)),
            (&[b"LPOS", b"l", b"x"], Frame::Null),
            (&[b"LPOS", b"nope", b"a"], Frame::Null),
            (&[b"LPOS", b"l", b"a", b"RANK", b"2"], Frame::Integer(3)),
            (&[b"LPOS", b"l", b"a", b"RANK", b"-1"], Frame::Integer(5)),
            (&[b"LPOS", b"l", b"a", b"RANK", b"-2"], Frame::Integer(3)),
            (&[b"LPOS", b"l", b"z", b"RANK", b"-1"], Frame::Null),
            (
                &[b"LPOS", b"l", b"a", b"COUNT", b"2"],
                Frame::Array(vec![Frame::Integer(0), Frame::Integer(3)]),
            ),
            (
                &[b"LPOS", b"l", b"a", b"COUNT", b"0"],
                Frame::Array(vec![
                    Frame::Integer(0),
                    Frame::Integer(3),
                    Frame::Integer(5),
                ]),
            ),
            (
                &[b"LPOS", b"l", b"a", b"COUNT", b"10"],
                Frame::Array(vec![
                    Frame::Integer(0),
                    Frame::Integer(3),
                    Frame::Integer(5),
                ]),
            ),
            (
                &[b"LPOS", b"l", b"x", b"COUNT", b"2"],
                Frame::Array(Vec::new()),
            ),
            (&[b"LPOS", b"l", b"a", b"MAXLEN", b"2"], Frame::Integer(0)),
            (
                &[b"LPOS", b"l", b"a", b"RANK", b"2", b"COUNT", b"2"],
                Frame::Array(vec![Frame::Integer(3), Frame::Integer(5)]),
            ),
            (
                &[b"LPOS", b"l", b"a", b"COUNT", b"2", b"RANK", b"2"],
                Frame::Array(vec![Frame::Integer(3), Frame::Integer(5)]),
            ),
            (
                &[b"LPOS", b"l", b"a", b"RANK", b"2", b"COUNT", b"0"],
                Frame::Array(vec![Frame::Integer(3), Frame::Integer(5)]),
            ),
            (
                &[b"LPOS", b"l", b"a", b"MAXLEN", b"1", b"COUNT", b"2"],
                Frame::Array(vec![Frame::Integer(0)]),
            ),
            (
                &[b"LPOS", b"l", b"a", b"RANK", b"-2", b"COUNT", b"2"],
                Frame::Array(vec![Frame::Integer(3), Frame::Integer(0)]),
            ),
            (
                &[b"LPOS", b"l", b"a", b"RANK", b"-1", b"COUNT", b"0"],
                Frame::Array(vec![
                    Frame::Integer(5),
                    Frame::Integer(3),
                    Frame::Integer(0),
                ]),
            ),
            (
                &[b"LPOS", b"l", b"a", b"MAXLEN", b"0", b"COUNT", b"2"],
                Frame::Array(vec![Frame::Integer(0), Frame::Integer(3)]),
            ),
            (
                &[
                    b"LPOS", b"l", b"a", b"RANK", b"2", b"COUNT", b"2", b"MAXLEN", b"4",
                ],
                Frame::Array(vec![Frame::Integer(3)]),
            ),
            (
                &[b"LPOS", b"l", b"a", b"MAXLEN", b"2", b"RANK", b"2"],
                Frame::Null,
            ),
            (&[b"GETRANGE", b"s", b"-5", b"-2"], bulk("orld")),
            (&[b"GETRANGE", b"s", b"-2", b"-5"], bulk("")),
            (
                &[b"GETRANGE", b"s", b"0", b"9223372036854775807"],
                bulk("Hello, World!"),
            ),
            (
                &[
                    b"GETRANGE",
                    b"s",
                    b"-9223372036854775808",
                    b"-9223372036854775808",
                ],
                bulk("H"),
            ),
            (&[b"GETRANGE", b"empty", b"-1", b"-1"], bulk("")),
            (
                &[
                    b"GETRANGE",
                    b"s",
                    b"9223372036854775807",
                    b"9223372036854775807",
                ],
                bulk(""),
            ),
            (&[b"GETRANGE", b"empty", b"0", b"3"], bulk("")),
            (
                &[b"LPOS", b"l", b"a", b"RANK", b"2", b"RANK", b"3"],
                Frame::Integer(5),
            ),
        ];
        for (request, expected) in cases {
            assert_eq!(reply(&mut state, request), *expected, "{request:?}");
        }
        let errors: &[(&[&[u8]], &str)] = &[
            (
                &[b"GETRANGE", b"s", b"x", b"2"],
                "ERR value is not an integer or out of range",
            ),
            (
                &[b"GETRANGE", b"s", b"0"],
                "ERR wrong number of arguments for 'getrange' command",
            ),
            (
                &[b"GETRANGE", b"s", b"0", b"1", b"2"],
                "ERR wrong number of arguments for 'getrange' command",
            ),
            (
                &[b"SUBSTR", b"s"],
                "ERR wrong number of arguments for 'substr' command",
            ),
            (
                &[b"GETRANGE", b"s", b"9223372036854775808", b"2"],
                "ERR value is not an integer or out of range",
            ),
            (
                &[b"GETRANGE", b"s", b"-9223372036854775809", b"2"],
                "ERR value is not an integer or out of range",
            ),
            (
                &[b"GETRANGE", b"s", b"1.5", b"2"],
                "ERR value is not an integer or out of range",
            ),
            (
                &[b"GETRANGE", b"l", b"0", b"1"],
                "WRONGTYPE Operation against a key holding the wrong kind of value",
            ),
            (
                &[b"LPOS", b"l"],
                "ERR wrong number of arguments for 'lpos' command",
            ),
            (&[b"LPOS", b"l", b"a", b"BOGUS", b"1"], "ERR syntax error"),
            (&[b"LPOS", b"l", b"a", b"RANK"], "ERR syntax error"),
            (&[b"LPOS", b"l", b"a", b"COUNT"], "ERR syntax error"),
            (
                &[b"LPOS", b"l", b"a", b"RANK", b"0"],
                "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second, ...",
            ),
            (
                &[b"LPOS", b"l", b"a", b"RANK", b"x"],
                "ERR value is not an integer or out of range",
            ),
            (
                &[b"LPOS", b"l", b"a", b"COUNT", b"-1"],
                "ERR COUNT can't be negative",
            ),
            (
                &[b"LPOS", b"l", b"a", b"COUNT", b"x"],
                "ERR COUNT can't be negative",
            ),
            (
                &[b"LPOS", b"l", b"a", b"MAXLEN", b"-1"],
                "ERR MAXLEN can't be negative",
            ),
            (
                &[b"LPOS", b"s", b"a"],
                "WRONGTYPE Operation against a key holding the wrong kind of value",
            ),
        ];
        for (request, expected) in errors {
            assert_eq!(
                state
                    .execute_request(command(request))
                    .unwrap_err()
                    .to_string(),
                *expected,
                "{request:?}"
            );
        }
    }

    #[test]
    fn bitmap_commands_are_deterministic_across_replay_and_ranges() {
        let mut state = StateMachine::default();
        // SETBIT returns the previous bit; offsets extend the string with
        // zero bytes, MSB-first within each byte.
        assert_eq!(
            state
                .execute_request(command(&[b"SETBIT", b"bm", b"0", b"1"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"SETBIT", b"bm", b"15", b"1"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
        assert_eq!(
            state.execute_request(command(&[b"GET", b"bm"])).unwrap().1,
            Frame::bulk_string(Bytes::from_static(b"\x80\x01")),
            "bit 0 is the MSB of byte 0, bit 15 the LSB of byte 1"
        );
        assert_eq!(
            state
                .execute_request(command(&[b"SETBIT", b"bm", b"0", b"0"]))
                .unwrap()
                .1,
            Frame::Integer(1),
            "clearing a set bit reports 1"
        );
        assert_eq!(
            state
                .execute_request(command(&[b"GETBIT", b"bm", b"0"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"GETBIT", b"bm", b"15"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"GETBIT", b"bm", b"999"]))
                .unwrap()
                .1,
            Frame::Integer(0),
            "out-of-range reads return 0"
        );

        // BITCOUNT with and without a byte range (negative indexes count
        // from the end). Only bit 15 is set at this point.
        assert_eq!(
            state
                .execute_request(command(&[b"BITCOUNT", b"bm"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"BITCOUNT", b"bm", b"0", b"0"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"BITCOUNT", b"bm", b"-1", b"-1"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );

        // BITPOS finds the first set bit; searching 0 in an all-ones byte
        // reports the first out-of-range position like Redis.
        assert_eq!(
            state
                .execute_request(command(&[b"BITPOS", b"bm", b"1"]))
                .unwrap()
                .1,
            Frame::Integer(15)
        );
        state
            .execute_request(command(&[b"SETBIT", b"allones", b"0", b"1"]))
            .unwrap();
        for bit in 1..8_u64 {
            state
                .execute_request(command(&[
                    b"SETBIT",
                    b"allones",
                    bit.to_string().as_bytes(),
                    b"1",
                ]))
                .unwrap();
        }
        assert_eq!(
            state
                .execute_request(command(&[b"BITPOS", b"allones", b"0"]))
                .unwrap()
                .1,
            Frame::Integer(8),
            "first clear bit after a full first byte"
        );

        // Replay: prepared operations produce identical state on a fresh
        // replica.
        let (operation, _) = state
            .prepare_request(command(&[b"SETBIT", b"bm", b"3", b"1"]))
            .unwrap();
        let mut replay = StateMachine::default();
        replay
            .execute_request(command(&[b"SETBIT", b"bm", b"0", b"1"]))
            .unwrap();
        replay
            .execute_request(command(&[b"SETBIT", b"bm", b"15", b"1"]))
            .unwrap();
        replay.apply(operation.expect("SETBIT must replicate"));
        assert_eq!(
            replay
                .execute_request(command(&[b"GETBIT", b"bm", b"3"]))
                .unwrap()
                .1,
            Frame::Integer(1),
            "replayed SETBIT sets the same bit as the leader's prepare"
        );

        // Boundaries: non-integer offset and non-0/1 bit are protocol
        // errors; a wrong-type key is WRONGTYPE.
        assert!(
            state
                .execute_request(command(&[b"SETBIT", b"bm", b"abc", b"1"]))
                .is_err()
        );
        assert!(
            state
                .execute_request(command(&[b"SETBIT", b"bm", b"0", b"2"]))
                .is_err()
        );
        state
            .execute_request(command(&[b"SET", b"text", b"plain"]))
            .unwrap();
        // Strings are bit-addressable in Redis: 'p' = 0x70, whose bit 0 is 0.
        assert_eq!(
            state
                .execute_request(command(&[b"GETBIT", b"text", b"0"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
        // List/Hash/Set/Sorted Set keys are WRONGTYPE for every bitmap
        // command.
        state
            .execute_request(command(&[b"HSET", b"hashed", b"field", b"value"]))
            .unwrap();
        let wrong_type = state
            .execute_request(command(&[b"GETBIT", b"hashed", b"0"]))
            .unwrap_err()
            .to_string();
        assert!(wrong_type.contains("WRONGTYPE"));
    }

    #[test]
    fn bitop_follows_redis_on_sources_zero_results_and_shared_keys() {
        let mut state = StateMachine::default();
        // a has bits {0, 1}, b has bits {0, 2}.
        for (key, bits) in [(b"a".as_slice(), [0_u64, 1]), (b"b", [0, 2])] {
            for bit in bits {
                reply(
                    &mut state,
                    &[b"SETBIT", key, bit.to_string().as_bytes(), b"1"],
                );
            }
        }
        // AND={0}, OR={0,1,2}, XOR={1,2}.
        for (op, expected_bits) in [
            ("AND", vec![0_u64]),
            ("OR", vec![0, 1, 2]),
            ("XOR", vec![1, 2]),
        ] {
            assert_eq!(
                reply(&mut state, &[b"BITOP", op.as_bytes(), b"dest", b"a", b"b"]),
                Frame::Integer(1),
                "{op}"
            );
            for bit in 0..8_u64 {
                let expected = i64::from(expected_bits.contains(&bit));
                assert_eq!(
                    reply(
                        &mut state,
                        &[b"GETBIT", b"dest", bit.to_string().as_bytes()]
                    ),
                    Frame::Integer(expected),
                    "{op} bit {bit}"
                );
            }
        }

        // One source is enough, the name is case-insensitive, and the
        // destination may be one of the sources.
        assert_eq!(
            reply(&mut state, &[b"BITOP", b"and", b"copy", b"a"]),
            Frame::Integer(1)
        );
        // a = a XOR b = {1, 2}, then a = NOT a = {0, 3, 4, 5, 6, 7}.
        assert_eq!(
            reply(&mut state, &[b"BITOP", b"Xor", b"a", b"a", b"b"]),
            Frame::Integer(1)
        );
        assert_eq!(
            reply(&mut state, &[b"GETBIT", b"a", b"0"]),
            Frame::Integer(0)
        );
        assert_eq!(
            reply(&mut state, &[b"GETBIT", b"a", b"1"]),
            Frame::Integer(1)
        );
        assert_eq!(
            reply(&mut state, &[b"BITOP", b"NOT", b"a", b"a"]),
            Frame::Integer(1)
        );
        assert_eq!(
            reply(&mut state, &[b"GETBIT", b"a", b"1"]),
            Frame::Integer(0)
        );
        assert_eq!(
            reply(&mut state, &[b"GETBIT", b"a", b"0"]),
            Frame::Integer(1)
        );

        // An all-zero result is still a result: the key stays.
        assert_eq!(
            reply(&mut state, &[b"BITOP", b"AND", b"zero", b"b", b"missing"]),
            Frame::Integer(1)
        );
        assert_eq!(reply(&mut state, &[b"STRLEN", b"zero"]), Frame::Integer(1));
        assert_eq!(
            reply(&mut state, &[b"BITCOUNT", b"zero"]),
            Frame::Integer(0)
        );
        // Only when every source is missing is the destination dropped.
        reply(&mut state, &[b"SET", b"gone", b"value"]);
        assert_eq!(
            reply(&mut state, &[b"BITOP", b"OR", b"gone", b"missing"]),
            Frame::Integer(0)
        );
        assert_eq!(reply(&mut state, &[b"EXISTS", b"gone"]), Frame::Integer(0));
        assert_eq!(
            reply(&mut state, &[b"BITOP", b"NOT", b"gone", b"missing"]),
            Frame::Integer(0)
        );
        assert_eq!(reply(&mut state, &[b"EXISTS", b"gone"]), Frame::Integer(0));

        // The set-style operations of Redis 8: the first source against
        // the union of the rest.
        let reseeds: &[(&[u8], &[u64])] = &[(b"a", &[0, 1]), (b"c", &[2])];
        for (key, bits) in reseeds {
            reply(&mut state, &[b"DEL", key]);
            for bit in *bits {
                reply(
                    &mut state,
                    &[b"SETBIT", key, bit.to_string().as_bytes(), b"1"],
                );
            }
        }
        for (op, sources, expected_bits) in [
            ("DIFF", vec![b"a".as_slice(), b"b", b"c"], vec![1_u64]),
            ("DIFF1", vec![b"a", b"b", b"c"], vec![2]),
            ("ANDOR", vec![b"a", b"b"], vec![0]),
            ("ONE", vec![b"a", b"b", b"c"], vec![1]),
            ("DIFF", vec![b"a"], vec![0, 1]),
            ("DIFF1", vec![b"a"], vec![]),
            ("ANDOR", vec![b"a"], vec![]),
            ("ONE", vec![b"a", b"copy"], vec![]),
        ] {
            let mut parts = vec![b"BITOP".as_slice(), op.as_bytes(), b"out"];
            parts.extend(sources);
            assert_eq!(reply(&mut state, &parts), Frame::Integer(1), "{op}");
            for bit in 0..8_u64 {
                let expected = i64::from(expected_bits.contains(&bit));
                assert_eq!(
                    reply(&mut state, &[b"GETBIT", b"out", bit.to_string().as_bytes()]),
                    Frame::Integer(expected),
                    "{op} bit {bit}"
                );
            }
        }

        // A source or destination of another type fails the whole
        // operation and leaves everything as it was.
        reply(&mut state, &[b"HSET", b"hash", b"f", b"v"]);
        let mixed_types: &[&[&[u8]]] = &[
            &[b"BITOP", b"AND", b"d", b"hash"],
            &[b"BITOP", b"NOT", b"d", b"hash"],
            &[b"BITOP", b"AND", b"hash", b"a"],
            &[b"BITOP", b"NOT", b"hash", b"a"],
        ];
        for parts in mixed_types {
            assert_eq!(error_text(&mut state, parts), WRONG_TYPE, "{parts:?}");
        }
        assert_eq!(
            reply(&mut state, &[b"HGET", b"hash", b"f"]),
            Frame::bulk_string("v")
        );
        assert_eq!(reply(&mut state, &[b"EXISTS", b"d"]), Frame::Integer(0));

        // Rejections, with Redis's own text.
        let invalid: &[(&[&[u8]], &str)] = &[
            (&[b"BITOP", b"NAND", b"d", b"a"], "ERR syntax error"),
            (
                &[b"BITOP", b"NOT", b"d", b"a", b"b"],
                "ERR BITOP NOT must be called with a single source key.",
            ),
            (
                &[b"BITOP", b"NOT", b"d"],
                "ERR wrong number of arguments for 'bitop' command",
            ),
        ];
        for (parts, expected) in invalid {
            assert_eq!(error_text(&mut state, parts), *expected, "{parts:?}");
        }

        // Replay determinism.
        let (operation, _) = state
            .prepare_request(command(&[b"BITOP", b"AND", b"replay", b"a", b"b"]))
            .unwrap();
        let mut replay = StateMachine::default();
        for (key, bits) in [(b"a".as_slice(), [0_u64, 1]), (b"b", [0, 2])] {
            for bit in bits {
                reply(
                    &mut replay,
                    &[b"SETBIT", key, bit.to_string().as_bytes(), b"1"],
                );
            }
        }
        replay.apply(operation.expect("BITOP must replicate"));
        assert_eq!(
            reply(&mut replay, &[b"GETBIT", b"replay", b"0"]),
            Frame::Integer(1)
        );
        assert_eq!(
            reply(&mut replay, &[b"GETBIT", b"replay", b"1"]),
            Frame::Integer(0)
        );
    }

    #[test]
    fn bitcount_and_bitpos_follow_redis_range_rules() {
        let mut state = StateMachine::default();
        // b = 1111 0001 1010 0100: bits {0, 1, 2, 3, 7, 8, 10, 13}; ones
        // is all ones.
        for bit in [0_u64, 1, 2, 3, 7, 8, 10, 13] {
            reply(
                &mut state,
                &[b"SETBIT", b"b", bit.to_string().as_bytes(), b"1"],
            );
        }
        for bit in 0..16_u64 {
            reply(
                &mut state,
                &[b"SETBIT", b"ones", bit.to_string().as_bytes(), b"1"],
            );
        }
        let int = Frame::Integer;
        let cases: &[(&[&[u8]], Frame)] = &[
            (&[b"BITCOUNT", b"b"], int(8)),
            (&[b"BITCOUNT", b"b", b"0", b"-1"], int(8)),
            (&[b"BITCOUNT", b"b", b"0", b"0"], int(5)),
            (&[b"BITCOUNT", b"b", b"1", b"1"], int(3)),
            (&[b"BITCOUNT", b"b", b"2", b"1"], int(0)),
            (&[b"BITCOUNT", b"b", b"5", b"10"], int(0)),
            (&[b"BITCOUNT", b"b", b"-2", b"-2"], int(5)),
            (&[b"BITCOUNT", b"b", b"-1", b"-2"], int(0)),
            (&[b"BITCOUNT", b"missing", b"0", b"-1"], int(0)),
            (&[b"BITCOUNT", b"b", b"0", b"-1", b"BYTE"], int(8)),
            (&[b"BITCOUNT", b"b", b"0", b"7", b"BIT"], int(5)),
            (&[b"BITCOUNT", b"b", b"0", b"8", b"BIT"], int(6)),
            (&[b"BITCOUNT", b"b", b"-8", b"-1", b"BIT"], int(3)),
            (&[b"BITPOS", b"b", b"1"], int(0)),
            (&[b"BITPOS", b"b", b"0"], int(4)),
            (&[b"BITPOS", b"b", b"1", b"1"], int(8)),
            (&[b"BITPOS", b"b", b"0", b"1"], int(9)),
            (&[b"BITPOS", b"b", b"0", b"1", b"1"], int(9)),
            (&[b"BITPOS", b"b", b"1", b"1", b"1"], int(8)),
            (&[b"BITPOS", b"b", b"1", b"100", b"200"], int(-1)),
            (&[b"BITPOS", b"b", b"1", b"1", b"0"], int(-1)),
            (&[b"BITPOS", b"b", b"1", b"5"], int(-1)),
            (&[b"BITPOS", b"b", b"1", b"-100", b"-50"], int(0)),
            (&[b"BITPOS", b"b", b"1", b"0", b"8", b"BIT"], int(0)),
            (&[b"BITPOS", b"b", b"1", b"1", b"7", b"BIT"], int(1)),
            (&[b"BITPOS", b"b", b"0", b"1", b"3", b"BIT"], int(-1)),
            (&[b"BITPOS", b"b", b"1", b"4", b"13", b"BIT"], int(7)),
            (&[b"BITPOS", b"ones", b"0"], int(16)),
            (&[b"BITPOS", b"ones", b"0", b"1"], int(16)),
            (&[b"BITPOS", b"ones", b"0", b"0", b"-1"], int(-1)),
            (&[b"BITPOS", b"ones", b"0", b"0", b"1"], int(-1)),
            (&[b"BITPOS", b"ones", b"0", b"0", b"0"], int(-1)),
            (&[b"BITPOS", b"ones", b"0", b"16"], int(-1)),
            (&[b"BITPOS", b"ones", b"1", b"1", b"1"], int(8)),
            (&[b"BITPOS", b"ones", b"1", b"8", b"15", b"BIT"], int(8)),
            (&[b"BITPOS", b"missing", b"0"], int(0)),
            (&[b"BITPOS", b"missing", b"1"], int(-1)),
            (&[b"BITPOS", b"missing", b"0", b"5", b"10"], int(0)),
        ];
        for (parts, expected) in cases {
            match state.execute_request(command(parts)) {
                Ok((_, actual)) => assert_eq!(actual, *expected, "{parts:?}"),
                Err(error) => panic!("{parts:?}: {error}"),
            }
        }
        let invalid: &[(&[&[u8]], &str)] = &[
            (&[b"BITCOUNT", b"b", b"0"], "ERR syntax error"),
            (&[b"BITCOUNT", b"b", b"0", b"0", b"0"], "ERR syntax error"),
            (
                &[b"BITCOUNT", b"b", b"0", b"0", b"BYTES"],
                "ERR syntax error",
            ),
            (
                &[b"BITCOUNT", b"b", b"x", b"0"],
                "ERR value is not an integer or out of range",
            ),
            (
                &[b"BITCOUNT", b"b", b"0", b"x"],
                "ERR value is not an integer or out of range",
            ),
            (
                &[b"BITCOUNT"],
                "ERR wrong number of arguments for 'bitcount' command",
            ),
            (
                &[b"BITPOS", b"b", b"2"],
                "ERR The bit argument must be 1 or 0.",
            ),
            (
                &[b"BITPOS", b"b", b"x"],
                "ERR value is not an integer or out of range",
            ),
            (
                &[b"BITPOS", b"b", b"1", b"0", b"0", b"BITS"],
                "ERR syntax error",
            ),
            (
                &[b"BITPOS", b"b"],
                "ERR wrong number of arguments for 'bitpos' command",
            ),
            (
                &[b"GETBIT", b"b", b"+1"],
                "ERR bit offset is not an integer or out of range",
            ),
            (
                &[b"GETBIT", b"b", b"4294967296"],
                "ERR bit offset is not an integer or out of range",
            ),
            (
                &[b"SETBIT", b"b", b"0", b"2"],
                "ERR bit is not an integer or out of range",
            ),
        ];
        for (parts, expected) in invalid {
            assert_eq!(error_text(&mut state, parts), *expected, "{parts:?}");
        }

        // Bitmap commands read and write plain strings, and nothing else.
        reply(&mut state, &[b"HSET", b"hash", b"f", b"v"]);
        let not_strings: &[&[&[u8]]] = &[
            &[b"BITCOUNT", b"hash"],
            &[b"BITPOS", b"hash", b"0"],
            &[b"GETBIT", b"hash", b"0"],
            &[b"SETBIT", b"hash", b"0", b"1"],
        ];
        for parts in not_strings {
            assert_eq!(error_text(&mut state, parts), WRONG_TYPE, "{parts:?}");
        }
        // ...while a plain string is a perfectly good bitmap.
        reply(&mut state, &[b"SET", b"plain", b"1"]);
        assert_eq!(
            reply(&mut state, &[b"BITCOUNT", b"plain"]),
            Frame::Integer(3)
        );

        // A bitmap that turns all zero stays a key, as in Redis.
        reply(&mut state, &[b"SETBIT", b"k", b"0", b"1"]);
        assert_eq!(
            reply(&mut state, &[b"SETBIT", b"k", b"0", b"0"]),
            Frame::Integer(1)
        );
        assert_eq!(reply(&mut state, &[b"EXISTS", b"k"]), Frame::Integer(1));
        assert_eq!(reply(&mut state, &[b"STRLEN", b"k"]), Frame::Integer(1));
    }

    /// Compatibility matrix for every SET option combination and the
    /// EXPIRE/PEXPIRE protocol boundary, driven by an explicit table so the
    /// supported surface is readable in one place.

    #[test]
    fn set_option_matrix_and_expire_boundaries() {
        // (arguments, the whole error) — every rejected combination must
        // fail before any state changes, with the text Redis answers with.
        let syntax = "ERR syntax error";
        let invalid_expire = "ERR invalid expire time in 'set' command";
        let not_integer = "ERR value is not an integer or out of range";
        let invalid: &[(&[&[u8]], &str)] = &[
            (&[b"NX", b"XX"], syntax),
            (&[b"XX", b"NX"], syntax),
            (&[b"NX", b"NX"], syntax),
            (&[b"PX", b"100", b"EX", b"100"], syntax),
            (&[b"EX", b"100", b"PX", b"100"], syntax),
            (&[b"EX", b"100", b"EXAT", b"200"], syntax),
            (&[b"PXAT", b"200", b"KEEPTTL"], syntax),
            (&[b"EX", b"100", b"PXAT", b"200"], syntax),
            (&[b"KEEPTTL", b"KEEPTTL"], syntax),
            (&[b"EX"], syntax),
            (&[b"PX"], syntax),
            (&[b"FOO"], syntax),
            (&[b"EX", b"0"], invalid_expire),
            (&[b"PX", b"-5"], invalid_expire),
            (&[b"PXAT", b"-1"], invalid_expire),
            (&[b"EXAT", b"0"], invalid_expire),
            (&[b"EXAT", b"9999999999999999"], invalid_expire),
            (&[b"EX", b"9223372036854775807"], invalid_expire),
            (&[b"PX", b"99999999999999999999"], not_integer),
            (&[b"EX", b"abc"], not_integer),
            (&[b"EXAT", b"abc"], not_integer),
            (&[b"EX", b"+5"], not_integer),
            (&[b"PX", b"05"], not_integer),
        ];
        for (options, fragment) in invalid {
            let mut state = StateMachine::default();
            let mut arguments = vec![b"SET".to_vec(), b"key".to_vec(), b"value".to_vec()];
            for option in *options {
                arguments.push((*option).to_vec());
            }
            let error = state
                .execute_request(Request::Command(
                    arguments
                        .iter()
                        .map(|part| Bytes::copy_from_slice(part))
                        .collect(),
                ))
                .unwrap_err()
                .to_string();
            assert_eq!(
                error, *fragment,
                "SET {options:?} must fail with {fragment:?}"
            );
            assert_eq!(
                state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
                Frame::Null,
                "failed SET must leave no trace for {options:?}"
            );
        }

        // Legal combinations: (arguments, preexisting_key, expect_reply,
        // expect_pttl_after — None means no TTL, Some means PTTL returns a
        // value in that range).
        let mut state = StateMachine::default();
        state
            .execute_request(command(&[b"SET", b"present", b"old"]))
            .unwrap();

        struct Case {
            name: &'static str,
            arguments: Vec<Vec<u8>>,
            key: &'static [u8],
            reply: Frame,
            get_after: Option<Vec<u8>>,
        }
        let ok = |name, arguments, key, reply, get_after| Case {
            name,
            arguments,
            key,
            reply,
            get_after,
        };
        let cases = vec![
            ok(
                "plain",
                vec![b"SET".to_vec(), b"plain".to_vec(), b"v".to_vec()],
                b"plain",
                Frame::simple_string("OK"),
                Some(b"v".to_vec()),
            ),
            ok(
                "nx-new",
                vec![
                    b"SET".to_vec(),
                    b"nx-new".to_vec(),
                    b"v".to_vec(),
                    b"NX".to_vec(),
                ],
                b"nx-new",
                Frame::simple_string("OK"),
                Some(b"v".to_vec()),
            ),
            ok(
                "nx-existing-null",
                vec![
                    b"SET".to_vec(),
                    b"present".to_vec(),
                    b"v".to_vec(),
                    b"NX".to_vec(),
                ],
                b"present",
                Frame::Null,
                Some(b"old".to_vec()),
            ),
            ok(
                "xx-existing",
                vec![
                    b"SET".to_vec(),
                    b"present".to_vec(),
                    b"new".to_vec(),
                    b"XX".to_vec(),
                ],
                b"present",
                Frame::simple_string("OK"),
                Some(b"new".to_vec()),
            ),
            ok(
                "xx-missing-null",
                vec![
                    b"SET".to_vec(),
                    b"xx-missing".to_vec(),
                    b"v".to_vec(),
                    b"XX".to_vec(),
                ],
                b"xx-missing",
                Frame::Null,
                None,
            ),
            ok(
                "ex",
                vec![
                    b"SET".to_vec(),
                    b"ex".to_vec(),
                    b"v".to_vec(),
                    b"EX".to_vec(),
                    b"10".to_vec(),
                ],
                b"ex",
                Frame::simple_string("OK"),
                Some(b"v".to_vec()),
            ),
            ok(
                "px",
                vec![
                    b"SET".to_vec(),
                    b"px".to_vec(),
                    b"v".to_vec(),
                    b"PX".to_vec(),
                    b"10000".to_vec(),
                ],
                b"px",
                Frame::simple_string("OK"),
                Some(b"v".to_vec()),
            ),
            ok(
                "exat",
                vec![
                    b"SET".to_vec(),
                    b"exat".to_vec(),
                    b"v".to_vec(),
                    b"EXAT".to_vec(),
                    b"11000".to_vec(),
                ],
                b"exat",
                Frame::simple_string("OK"),
                Some(b"v".to_vec()),
            ),
            ok(
                "pxat",
                vec![
                    b"SET".to_vec(),
                    b"pxat".to_vec(),
                    b"v".to_vec(),
                    b"PXAT".to_vec(),
                    b"11000000".to_vec(),
                ],
                b"pxat",
                Frame::simple_string("OK"),
                Some(b"v".to_vec()),
            ),
            ok(
                "nx-px",
                vec![
                    b"SET".to_vec(),
                    b"nx-px".to_vec(),
                    b"v".to_vec(),
                    b"NX".to_vec(),
                    b"PX".to_vec(),
                    b"5000".to_vec(),
                ],
                b"nx-px",
                Frame::simple_string("OK"),
                Some(b"v".to_vec()),
            ),
            ok(
                "xx-keppttl",
                vec![
                    b"SET".to_vec(),
                    b"present".to_vec(),
                    b"kept".to_vec(),
                    b"XX".to_vec(),
                    b"KEEPTTL".to_vec(),
                ],
                b"present",
                Frame::simple_string("OK"),
                Some(b"kept".to_vec()),
            ),
            ok(
                "get-overwrite",
                vec![
                    b"SET".to_vec(),
                    b"present".to_vec(),
                    b"newer".to_vec(),
                    b"GET".to_vec(),
                ],
                b"present",
                // "present" holds "kept" at this point in the shared state.
                Frame::bulk_string("kept"),
                Some(b"newer".to_vec()),
            ),
            ok(
                "get-missing-null",
                vec![
                    b"SET".to_vec(),
                    b"get-missing".to_vec(),
                    b"v".to_vec(),
                    b"GET".to_vec(),
                ],
                b"get-missing",
                Frame::Null,
                Some(b"v".to_vec()),
            ),
            ok(
                "nx-px-get",
                vec![
                    b"SET".to_vec(),
                    b"nx-px-get".to_vec(),
                    b"v".to_vec(),
                    b"NX".to_vec(),
                    b"PX".to_vec(),
                    b"5000".to_vec(),
                    b"GET".to_vec(),
                ],
                b"nx-px-get",
                Frame::Null,
                Some(b"v".to_vec()),
            ),
        ];
        for case in &cases {
            let reply = state
                .execute_request(Request::Command(
                    case.arguments
                        .iter()
                        .map(|part| Bytes::copy_from_slice(part))
                        .collect(),
                ))
                .unwrap()
                .1;
            assert_eq!(reply, case.reply, "case {}", case.name);
            let get = state
                .execute_request(command(&[b"GET", case.key]))
                .unwrap()
                .1;
            match &case.get_after {
                Some(value) => {
                    assert_eq!(get, Frame::bulk_string(value.clone()), "case {}", case.name)
                }
                None => assert_eq!(get, Frame::Null, "case {}", case.name),
            }
        }

        // KEEPTTL inherits a live TTL; a plain overwrite clears it.
        state
            .execute_request(command(&[b"SET", b"ttl", b"v", b"PX", b"8000"]))
            .unwrap();
        state
            .execute_request(command(&[b"SET", b"ttl", b"kept", b"KEEPTTL"]))
            .unwrap();
        let pttl = state
            .execute_request(command(&[b"PTTL", b"ttl"]))
            .unwrap()
            .1;
        assert!(
            matches!(pttl, Frame::Integer(ms) if ms > 0 && ms <= 8000),
            "KEEPTTL must preserve the TTL, got {pttl:?}"
        );
        state
            .execute_request(command(&[b"SET", b"ttl", b"cleared"]))
            .unwrap();
        assert_eq!(
            state
                .execute_request(command(&[b"PTTL", b"ttl"]))
                .unwrap()
                .1,
            Frame::Integer(-1),
            "a plain overwrite clears the TTL"
        );

        // EXPIRE/PEXPIRE boundary: missing key, already-expired key, zero,
        // negative, non-integer, and second-level rounding of PTTL.
        assert_eq!(
            state
                .execute_request(command(&[b"EXPIRE", b"missing", b"10"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
        state
            .execute_request(command(&[b"SET", b"gone", b"v", b"PX", b"1"]))
            .unwrap();
        state.advance_logical_time(1_000);
        assert_eq!(
            state
                .execute_request(command(&[b"EXPIRE", b"gone", b"10"]))
                .unwrap()
                .1,
            Frame::Integer(0),
            "an already-expired key reports 0"
        );
        state
            .execute_request(command(&[b"SET", b"e", b"v"]))
            .unwrap();
        assert_eq!(
            state
                .execute_request(command(&[b"EXPIRE", b"e", b"0"]))
                .unwrap()
                .1,
            Frame::Integer(1),
            "non-positive expiry is accepted and expires immediately"
        );
        assert_eq!(
            state.execute_request(command(&[b"GET", b"e"])).unwrap().1,
            Frame::Null
        );
        state
            .execute_request(command(&[b"SET", b"e2", b"v"]))
            .unwrap();
        assert!(
            state
                .execute_request(command(&[b"PEXPIRE", b"e2", b"abc"]))
                .is_err(),
            "non-integer TTL must be a protocol error"
        );
        state
            .execute_request(command(&[b"SET", b"e3", b"v"]))
            .unwrap();
        state
            .execute_request(command(&[b"EXPIRE", b"e3", b"1"]))
            .unwrap();
        assert_eq!(
            state.execute_request(command(&[b"PTTL", b"e3"])).unwrap().1,
            Frame::Integer(1000),
            "EXPIRE converts seconds to milliseconds exactly"
        );
    }

    #[test]
    fn scan_holds_its_place_while_keys_come_and_go() {
        // What one page said, as names.
        fn page(state: &mut StateMachine, request: &[&[u8]]) -> (usize, Vec<Vec<u8>>) {
            let (next, elements) = scan_parts(state.execute_request(command(request)).unwrap().1);
            let names = elements
                .into_iter()
                .map(|frame| match frame {
                    Frame::BulkString(name) => name.to_vec(),
                    other => panic!("scan answers bulk strings, got {other:?}"),
                })
                .collect();
            (next, names)
        }
        // A walk from cursor 0 to cursor 0 with COUNT and the options in
        // `tail`, `after` running between pages on what the page returned
        // and its number.
        fn walk(
            state: &mut StateMachine,
            head: &[&[u8]],
            tail: &[&[u8]],
            mut after: impl FnMut(&mut StateMachine, &[Vec<u8>], usize),
        ) -> (Vec<Vec<u8>>, usize) {
            let (mut cursor, mut pages, mut all) = (0_usize, 0_usize, Vec::new());
            loop {
                let cursor_text = cursor.to_string();
                let mut request: Vec<&[u8]> = head.to_vec();
                request.extend_from_slice(&[cursor_text.as_bytes()]);
                request.extend_from_slice(tail);
                let (next, names) = page(state, &request);
                pages += 1;
                assert!(pages < 10_000, "the cursor goes round in circles");
                assert!(
                    next <= i64::MAX as usize,
                    "a cursor is an integer a client can hold"
                );
                all.extend(names.iter().cloned());
                after(state, &names, pages);
                if next == 0 {
                    return (all, pages);
                }
                assert_ne!(
                    next, cursor,
                    "a page that is not the last one moves the cursor"
                );
                cursor = next;
            }
        }
        let names = |raw: &[Vec<u8>]| -> Vec<String> {
            let mut names = raw
                .iter()
                .map(|name| String::from_utf8_lossy(name).into_owned())
                .collect::<Vec<_>>();
            names.sort();
            names
        };

        // The oldest pattern there is: scan, delete what came back, go on.
        // Nothing may slip past, and nothing may come back twice.
        let mut state = StateMachine::default();
        for step in 0..200 {
            let name = format!("key:{step:04}");
            state
                .execute_request(command(&[b"SET", name.as_bytes(), b"v"]))
                .unwrap();
        }
        let (returned, pages) = walk(
            &mut state,
            &[b"SCAN"],
            &[b"COUNT", b"10"],
            |state, names, _| {
                for name in names {
                    assert_eq!(
                        state.execute_request(command(&[b"DEL", name])).unwrap().1,
                        Frame::Integer(1),
                        "{} was gone already",
                        String::from_utf8_lossy(name)
                    );
                }
            },
        );
        assert_eq!(
            returned.len(),
            200,
            "every key came back before it was deleted"
        );
        assert_eq!(names(&returned).len(), 200, "none came back twice");
        assert!(pages >= 20, "{pages} pages");
        assert_eq!(
            state.execute_request(command(&[b"DBSIZE"])).unwrap().1,
            Frame::Integer(0)
        );

        // Between pages, keys that were not reached yet leave and others
        // arrive: every key that stayed is still reached, and a walk over
        // an unchanging keyspace sees exactly what is there.
        let mut state = StateMachine::default();
        let mut live = std::collections::BTreeSet::new();
        for step in 0..300 {
            let name = format!("key:{step:04}");
            state
                .execute_request(command(&[b"SET", name.as_bytes(), b"v"]))
                .unwrap();
            assert!(live.insert(name));
        }
        let mut reached = std::collections::BTreeSet::new();
        let (first, _) = walk(
            &mut state,
            &[b"SCAN"],
            &[b"COUNT", b"7"],
            |state, names, number| {
                for name in names {
                    assert!(
                        reached.insert(String::from_utf8_lossy(name).into_owned()),
                        "a key came back twice"
                    );
                }
                let leaving = live
                    .difference(&reached)
                    .take(number % 4)
                    .cloned()
                    .collect::<Vec<_>>();
                for name in &leaving {
                    state
                        .execute_request(command(&[b"DEL", name.as_bytes()]))
                        .unwrap();
                    assert!(live.remove(name));
                }
                for step in 0..number % 3 {
                    let name = format!("new:{number}:{step}");
                    state
                        .execute_request(command(&[b"SET", name.as_bytes(), b"v"]))
                        .unwrap();
                    assert!(live.insert(name));
                }
            },
        );
        let missed: Vec<String> = live
            .iter()
            .filter(|name| name.starts_with("key:") && !reached.contains(*name))
            .cloned()
            .collect();
        assert!(
            missed.is_empty(),
            "keys that stayed and were never reached: {missed:?}"
        );
        assert_eq!(first.len(), reached.len());
        let (again, _) = walk(&mut state, &[b"SCAN"], &[b"COUNT", b"5"], |_, _, _| {});
        assert_eq!(names(&again), live.into_iter().collect::<Vec<_>>());

        // MATCH and TYPE keep what fits out of what a page examined, so
        // the cursor moves on and a page may be empty before the end.
        let mut state = StateMachine::default();
        let seeds: &[&[&[u8]]] = &[
            &[b"SET", b"beta", b"1"],
            &[b"SET", b"alpha", b"1"],
            &[b"RPUSH", b"alist", b"a"],
            &[b"SADD", b"aset", b"a"],
            &[b"ZADD", b"azset", b"1", b"a"],
            &[b"HSET", b"ahash", b"f", b"v"],
            &[b"XADD", b"astream", b"1-0", b"f", b"v"],
        ];
        for seed in seeds {
            state.execute_request(command(seed)).unwrap();
        }
        let (matched, _) = walk(
            &mut state,
            &[b"SCAN"],
            &[b"MATCH", b"a*", b"COUNT", b"1"],
            |_, _, _| {},
        );
        assert_eq!(
            names(&matched),
            ["ahash", "alist", "alpha", "aset", "astream", "azset"]
        );
        let (lists, _) = walk(
            &mut state,
            &[b"SCAN"],
            &[b"TYPE", b"list", b"COUNT", b"1"],
            |_, _, _| {},
        );
        assert_eq!(names(&lists), ["alist"]);
        let (everything, _) = walk(
            &mut state,
            &[b"SCAN"],
            &[b"TYPE", b"nosuchtype", b"COUNT", b"2"],
            |_, _, _| {},
        );
        assert_eq!(
            everything.len(),
            7,
            "a name that is no type filters nothing"
        );

        // Expired keys never appear.
        state
            .execute_request(command(&[b"SET", b"ephemeral", b"v", b"PX", b"1"]))
            .unwrap();
        state.advance_logical_time(1_000);
        let (visible, _) = walk(&mut state, &[b"SCAN"], &[], |_, _, _| {});
        assert!(!visible.iter().any(|name| name == b"ephemeral"));

        // HSCAN answers field and value, and deleting what a page returned
        // loses nothing there either.
        for step in 0..60 {
            let (field, value, member) = (
                format!("f{step:03}"),
                format!("v{step}"),
                format!("m{step:03}"),
            );
            state
                .execute_request(command(&[
                    b"HSET",
                    b"h",
                    field.as_bytes(),
                    value.as_bytes(),
                ]))
                .unwrap();
            state
                .execute_request(command(&[b"SADD", b"s", member.as_bytes()]))
                .unwrap();
            let (score, sorted_member) = (step.to_string(), format!("zm{step:03}"));
            state
                .execute_request(command(&[
                    b"ZADD",
                    b"z",
                    score.as_bytes(),
                    sorted_member.as_bytes(),
                ]))
                .unwrap();
        }
        let (pairs, _) = walk(
            &mut state,
            &[b"HSCAN", b"h"],
            &[b"COUNT", b"9"],
            |state, names, _| {
                for pair in names.chunks(2) {
                    assert_eq!(pair.len(), 2, "a field always brings its value");
                    assert_eq!(
                        state
                            .execute_request(command(&[b"HDEL", b"h", &pair[0]]))
                            .unwrap()
                            .1,
                        Frame::Integer(1)
                    );
                }
            },
        );
        let mut fields = Vec::new();
        for pair in pairs.chunks(2) {
            assert_eq!(pair.len(), 2, "a field always brings its value");
            let field = String::from_utf8_lossy(&pair[0]).into_owned();
            let number: usize = field[1..].parse().unwrap();
            assert_eq!(pair[1].as_slice(), format!("v{number}").as_bytes());
            fields.push(field);
        }
        fields.sort();
        assert_eq!(
            fields,
            (0..60)
                .map(|step| format!("f{step:03}"))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            state
                .execute_request(command(&[b"EXISTS", b"h"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
        let (members, _) = walk(
            &mut state,
            &[b"SSCAN", b"s"],
            &[b"COUNT", b"7"],
            |_, _, _| {},
        );
        assert_eq!(
            names(&members),
            (0..60)
                .map(|step| format!("m{step:03}"))
                .collect::<Vec<_>>()
        );
        let (pairs, _) = walk(
            &mut state,
            &[b"ZSCAN", b"z"],
            &[b"COUNT", b"7"],
            |_, _, _| {},
        );
        let mut scored: Vec<(String, String)> = pairs
            .chunks(2)
            .map(|pair| {
                (
                    String::from_utf8_lossy(&pair[0]).into_owned(),
                    String::from_utf8_lossy(&pair[1]).into_owned(),
                )
            })
            .collect();
        scored.sort();
        assert_eq!(
            scored,
            (0..60)
                .map(|step| (format!("zm{step:03}"), step.to_string()))
                .collect::<Vec<_>>()
        );

        // The answers Redis gives to what it will not take.
        let invalid: &[(&[&[u8]], &str)] = &[
            (
                &[b"SCAN"],
                "ERR wrong number of arguments for 'scan' command",
            ),
            (&[b"SCAN", b"x"], "ERR invalid cursor"),
            (&[b"SCAN", b"-1"], "ERR invalid cursor"),
            (&[b"SCAN", b""], "ERR invalid cursor"),
            (&[b"SCAN", b"1 "], "ERR invalid cursor"),
            (&[b"SCAN", b"0", b"1"], "ERR syntax error"),
            (&[b"SCAN", b"0", b"FOO"], "ERR syntax error"),
            (&[b"SCAN", b"0", b"NOVALUES"], "ERR syntax error"),
            (&[b"SCAN", b"0", b"COUNT"], "ERR syntax error"),
            (
                &[b"SCAN", b"0", b"COUNT", b"x"],
                "ERR value is not an integer or out of range",
            ),
            (&[b"SCAN", b"0", b"COUNT", b"0"], "ERR syntax error"),
            (&[b"SCAN", b"0", b"COUNT", b"-1"], "ERR syntax error"),
            (&[b"SCAN", b"0", b"MATCH"], "ERR syntax error"),
            (&[b"SCAN", b"0", b"TYPE"], "ERR syntax error"),
            (
                &[b"HSCAN", b"h"],
                "ERR wrong number of arguments for 'hscan' command",
            ),
            (&[b"HSCAN", b"h", b"x"], "ERR invalid cursor"),
            (&[b"HSCAN", b"h", b"0", b"FOO"], "ERR syntax error"),
            (
                &[b"HSCAN", b"h", b"0", b"COUNT", b"x"],
                "ERR value is not an integer or out of range",
            ),
            (&[b"HSCAN", b"h", b"0", b"NOVALUES"], "ERR syntax error"),
            (
                &[b"HSCAN", b"h", b"0", b"TYPE", b"hash"],
                "ERR syntax error",
            ),
            (&[b"SSCAN", b"s", b"x"], "ERR invalid cursor"),
            (&[b"ZSCAN", b"z", b"x"], "ERR invalid cursor"),
        ];
        for (request, expected) in invalid {
            assert_eq!(
                state
                    .execute_request(command(request))
                    .unwrap_err()
                    .to_string(),
                *expected,
                "{request:?}"
            );
        }
        // A scan of the wrong shape is a WRONGTYPE, and of a missing key
        // an empty page.
        let wrong_shape: &[&[&[u8]]] = &[
            &[b"HSCAN", b"s", b"0"],
            &[b"SSCAN", b"z", b"0"],
            &[b"ZSCAN", b"s", b"0"],
            &[b"HSCAN", b"alpha", b"0"],
        ];
        for request in wrong_shape {
            assert!(
                state
                    .execute_request(command(request))
                    .unwrap_err()
                    .to_string()
                    .starts_with("WRONGTYPE"),
                "{request:?}"
            );
        }
        assert_eq!(
            state
                .execute_request(command(&[b"HSCAN", b"missing", b"0", b"COUNT", b"3"]))
                .unwrap()
                .1,
            Frame::Array(vec![Frame::bulk_string("0"), Frame::Array(Vec::new())])
        );
    }

    #[test]
    fn keys_rename_unlink_and_flush_answer_like_redis() {
        let mut state = StateMachine::default();
        let int = Frame::Integer;
        let ok = Frame::simple_string("OK");
        let bulk = Frame::bulk_string;
        let no_such_key = "ERR no such key";
        let arity = |name: &str| format!("ERR wrong number of arguments for '{name}' command");
        committed(
            &mut state,
            &[
                b"MSET", b"a", b"1", b"ab", b"2", b"abc", b"3", b"b", b"4", b"h:llo", b"5", b"a?c",
                b"6", b"a[c", b"7", b"a-b", b"8",
            ],
        );
        committed(&mut state, &[b"RPUSH", b"list", b"x"]);
        // Every live key, in byte order.
        assert_eq!(
            committed(&mut state, &[b"KEYS", b"*"]),
            Frame::Array(vec![
                bulk("a"),
                bulk("a-b"),
                bulk("a?c"),
                bulk("a[c"),
                bulk("ab"),
                bulk("abc"),
                bulk("b"),
                bulk("h:llo"),
                bulk("list"),
            ])
        );
        // The pattern rules, with what Redis answers for each.
        let cases: &[(&[&[u8]], Vec<Frame>)] = &[
            (
                &[b"KEYS", b"a*"],
                vec![
                    bulk("a"),
                    bulk("a-b"),
                    bulk("a?c"),
                    bulk("a[c"),
                    bulk("ab"),
                    bulk("abc"),
                ],
            ),
            (
                &[b"KEYS", b"a?c"],
                vec![bulk("a?c"), bulk("a[c"), bulk("abc")],
            ),
            (&[b"KEYS", b"a[bc]"], vec![bulk("ab")]),
            (&[b"KEYS", b"a[^b]"], vec![]),
            (&[b"KEYS", b"a[a-c]"], vec![bulk("ab")]),
            (&[b"KEYS", b"a[a-c-e]"], vec![bulk("ab")]),
            (&[b"KEYS", b"a[b-a]"], vec![bulk("ab")]),
            (&[b"KEYS", b"a[]"], vec![]),
            (&[b"KEYS", b"a[]c"], vec![]),
            (&[b"KEYS", b"a["], vec![]),
            (&[b"KEYS", b"*[*"], vec![]),
            (&[b"KEYS", b"h?:llo"], vec![]),
            (&[b"KEYS", b"h\\:llo"], vec![bulk("h:llo")]),
            (&[b"KEYS", b"a\\?c"], vec![bulk("a?c")]),
            (&[b"KEYS", b"a\\x"], vec![]),
            (&[b"KEYS", b"[a-"], vec![bulk("a")]),
            (&[b"KEYS", b"[bc"], vec![bulk("b")]),
            (&[b"KEYS", b"ab["], vec![]),
            (&[b"KEYS", b"ab[c"], vec![bulk("abc")]),
            (&[b"KEYS", b"a-b"], vec![bulk("a-b")]),
            (&[b"KEYS", b"a[b"], vec![bulk("ab")]),
            (
                &[b"KEYS", b"a??"],
                vec![bulk("a-b"), bulk("a?c"), bulk("a[c"), bulk("abc")],
            ),
            (&[b"KEYS", b"*-b"], vec![bulk("a-b")]),
            (&[b"KEYS", b"a[^]"], vec![bulk("ab")]),
            (&[b"KEYS", b""], vec![]),
            (&[b"KEYS", b"a"], vec![bulk("a")]),
            (
                &[b"KEYS", b"**"],
                vec![
                    bulk("a"),
                    bulk("a-b"),
                    bulk("a?c"),
                    bulk("a[c"),
                    bulk("ab"),
                    bulk("abc"),
                    bulk("b"),
                    bulk("h:llo"),
                    bulk("list"),
                ],
            ),
        ];
        for (parts, expected) in cases {
            assert_eq!(
                committed(&mut state, parts),
                Frame::Array(expected.clone()),
                "{parts:?}"
            );
        }
        assert_eq!(committed_error(&mut state, &[b"KEYS"]), arity("keys"));
        assert_eq!(
            committed_error(&mut state, &[b"KEYS", b"*", b"*"]),
            arity("keys")
        );
        // An expired key is not listed, though it is still in the store.
        committed(&mut state, &[b"SET", b"gone", b"v", b"PXAT", b"1"]);
        state.advance_logical_time(2);
        assert_eq!(
            committed(&mut state, &[b"KEYS", b"g*"]),
            Frame::Array(vec![])
        );

        // RENAME moves the value with its TTL, and the reply says so.
        committed(&mut state, &[b"SET", b"t", b"1", b"EX", b"100"]);
        assert_eq!(committed(&mut state, &[b"RENAME", b"t", b"u"]), ok);
        assert_eq!(committed(&mut state, &[b"GET", b"u"]), bulk("1"));
        assert_eq!(committed(&mut state, &[b"TTL", b"u"]), int(100));
        assert_eq!(committed(&mut state, &[b"EXISTS", b"t"]), int(0));
        assert_eq!(committed(&mut state, &[b"RENAME", b"list", b"u"]), ok);
        assert_eq!(
            committed(&mut state, &[b"TYPE", b"u"]),
            Frame::simple_string("list")
        );
        // Renaming a key to itself changes nothing.
        assert_eq!(committed(&mut state, &[b"RENAME", b"u", b"u"]), ok);
        assert_eq!(committed(&mut state, &[b"RENAMENX", b"u", b"u"]), int(0));
        assert_eq!(
            committed(&mut state, &[b"TYPE", b"u"]),
            Frame::simple_string("list")
        );
        // RENAMENX only moves into a free name.
        assert_eq!(committed(&mut state, &[b"RENAMENX", b"u", b"z"]), int(1));
        assert_eq!(committed(&mut state, &[b"EXISTS", b"u"]), int(0));
        assert_eq!(committed(&mut state, &[b"RENAMENX", b"z", b"a"]), int(0));
        assert_eq!(
            committed(&mut state, &[b"TYPE", b"z"]),
            Frame::simple_string("list")
        );
        assert_eq!(
            committed(&mut state, &[b"TYPE", b"a"]),
            Frame::simple_string("string")
        );
        // A missing source is the error, whatever the destination.
        let missing_source: &[&[&[u8]]] = &[
            &[b"RENAME", b"nope", b"y"],
            &[b"RENAMENX", b"nope", b"y"],
            &[b"RENAMENX", b"nope", b"a"],
        ];
        for parts in missing_source {
            assert_eq!(committed_error(&mut state, parts), no_such_key, "{parts:?}");
        }
        assert_eq!(
            committed_error(&mut state, &[b"RENAME", b"a"]),
            arity("rename")
        );
        assert_eq!(
            committed_error(&mut state, &[b"RENAMENX", b"a"]),
            arity("renamenx")
        );
        // A WATCH on either name sees a rename.
        let watched = state.key_versions(&[Bytes::from_static(b"a"), Bytes::from_static(b"free")]);
        committed(&mut state, &[b"RENAME", b"a", b"free"]);
        assert_ne!(
            state.key_versions(&[Bytes::from_static(b"a"), Bytes::from_static(b"free")]),
            watched
        );

        // UNLINK counts the keys it removed, each once.
        committed(&mut state, &[b"SET", b"x", b"1"]);
        assert_eq!(
            committed(&mut state, &[b"UNLINK", b"x", b"ab", b"x"]),
            int(2)
        );
        assert_eq!(committed(&mut state, &[b"UNLINK", b"nope"]), int(0));
        assert_eq!(committed_error(&mut state, &[b"UNLINK"]), arity("unlink"));
        assert_eq!(committed(&mut state, &[b"EXISTS", b"ab"]), int(0));

        // FLUSHALL and FLUSHDB drop everything, with its TTLs and its size.
        assert!(state.memory_usage() > 0);
        let flushes: &[&[&[u8]]] = &[
            &[b"FLUSHALL"],
            &[b"FLUSHALL", b"ASYNC"],
            &[b"FLUSHALL", b"SYNC"],
            &[b"FLUSHDB"],
            &[b"FLUSHDB", b"async"],
        ];
        for parts in flushes {
            committed(&mut state, &[b"SET", b"k", b"v", b"EX", b"10"]);
            assert_eq!(committed(&mut state, parts), ok, "{parts:?}");
            assert_eq!(committed(&mut state, &[b"DBSIZE"]), int(0));
            assert_eq!(state.memory_usage(), 0);
            assert!(!state.expiration_due());
        }
        assert_eq!(
            committed_error(&mut state, &[b"FLUSHALL", b"FOO"]),
            "ERR syntax error"
        );
        assert_eq!(
            committed_error(&mut state, &[b"FLUSHDB", b"FOO"]),
            "ERR syntax error"
        );
        // Naming both modes is a syntax error; naming one twice is not.
        assert_eq!(
            committed_error(&mut state, &[b"FLUSHALL", b"ASYNC", b"SYNC"]),
            "ERR syntax error"
        );
        assert_eq!(committed(&mut state, &[b"FLUSHDB", b"SYNC", b"sync"]), ok);
        // The store works on after a flush, and the counter still matches a recount.
        committed(&mut state, &[b"SET", b"after", b"v", b"PX", b"60000"]);
        assert_eq!(committed(&mut state, &[b"DBSIZE"]), int(1));
        let mut recount = state.clone();
        recount.recompute_memory();
        assert_eq!(recount.memory_usage(), state.memory_usage());
    }

    #[test]
    fn sorted_sets_answer_like_redis() {
        let mut state = StateMachine::default();
        let int = Frame::Integer;
        let bulk = Frame::bulk_string;
        fn members(names: &[&str]) -> Frame {
            Frame::Array(
                names
                    .iter()
                    .map(|name| Frame::bulk_string((*name).to_string()))
                    .collect(),
            )
        }
        fn scored(pairs: &[(&str, &str)]) -> Frame {
            Frame::Array(
                pairs
                    .iter()
                    .flat_map(|(member, score)| {
                        [
                            Frame::bulk_string((*member).to_string()),
                            Frame::bulk_string((*score).to_string()),
                        ]
                    })
                    .collect(),
            )
        }
        let empty = Frame::Array(Vec::new());
        let not_a_float = "ERR value is not a valid float";
        let not_an_integer = "ERR value is not an integer or out of range";

        // The flags: NX leaves a member it has alone, XX leaves out one it
        // does not have, GT and LT only move a score one way (and still add
        // what is missing), and CH counts the moves.
        assert_eq!(
            committed(
                &mut state,
                &[b"ZADD", b"z", b"1", b"a", b"2", b"b", b"3", b"c"]
            ),
            int(3)
        );
        assert_eq!(
            committed(&mut state, &[b"ZADD", b"z", b"NX", b"9", b"a", b"7", b"d"]),
            int(1)
        );
        assert_eq!(committed(&mut state, &[b"ZSCORE", b"z", b"a"]), bulk("1"));
        assert_eq!(
            committed(&mut state, &[b"ZADD", b"z", b"XX", b"9", b"a", b"7", b"e"]),
            int(0)
        );
        assert_eq!(committed(&mut state, &[b"ZSCORE", b"z", b"a"]), bulk("9"));
        assert_eq!(committed(&mut state, &[b"ZSCORE", b"z", b"e"]), Frame::Null);
        assert_eq!(
            committed(
                &mut state,
                &[
                    b"ZADD", b"z", b"CH", b"GT", b"8", b"a", b"1", b"b", b"2", b"c"
                ]
            ),
            int(0)
        );
        assert_eq!(
            committed(
                &mut state,
                &[
                    b"ZADD", b"z", b"CH", b"LT", b"1", b"b", b"5", b"c", b"5", b"new"
                ]
            ),
            int(2)
        );
        assert_eq!(committed(&mut state, &[b"ZSCORE", b"z", b"b"]), bulk("1"));
        assert_eq!(committed(&mut state, &[b"ZSCORE", b"z", b"c"]), bulk("3"));
        assert_eq!(committed(&mut state, &[b"ZSCORE", b"z", b"new"]), bulk("5"));
        // A member named twice is judged in order, and XX never brings a
        // key into being.
        assert_eq!(
            committed(&mut state, &[b"ZADD", b"z", b"CH", b"3", b"a", b"4", b"a"]),
            int(2)
        );
        assert_eq!(committed(&mut state, &[b"ZSCORE", b"z", b"a"]), bulk("4"));
        assert_eq!(
            committed(&mut state, &[b"ZADD", b"z", b"XX", b"GT", b"1", b"x"]),
            int(0)
        );
        assert_eq!(committed(&mut state, &[b"ZSCORE", b"z", b"x"]), Frame::Null);
        assert_eq!(
            committed(&mut state, &[b"ZADD", b"fresh", b"XX", b"1", b"x"]),
            int(0)
        );
        assert_eq!(committed(&mut state, &[b"EXISTS", b"fresh"]), int(0));
        let incompatible = "ERR GT, LT, and/or NX options at the same time are not compatible";
        let invalid: &[(&[&[u8]], &str)] = &[
            (
                &[b"ZADD", b"z", b"NX", b"XX", b"1", b"x"],
                "ERR XX and NX options at the same time are not compatible",
            ),
            (&[b"ZADD", b"z", b"NX", b"GT", b"1", b"x"], incompatible),
            (&[b"ZADD", b"z", b"NX", b"LT", b"1", b"x"], incompatible),
            (&[b"ZADD", b"z", b"GT", b"LT", b"1", b"x"], incompatible),
            (
                &[b"ZADD", b"z", b"NX"],
                "ERR wrong number of arguments for 'zadd' command",
            ),
            (
                &[b"ZADD", b"z", b"1"],
                "ERR wrong number of arguments for 'zadd' command",
            ),
            (&[b"ZADD", b"z", b"1", b"a", b"2"], "ERR syntax error"),
            (&[b"ZADD", b"z", b"abc", b"m"], not_a_float),
            (&[b"ZADD", b"z", b"nan", b"m"], not_a_float),
            (&[b"ZINCRBY", b"z", b"nan", b"m"], not_a_float),
            (
                &[b"ZRANGE", b"z", b"0", b"1", b"LIMIT", b"0", b"5"],
                "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
            ),
            (
                &[b"ZRANGE", b"z", b"0", b"1", b"BYSCORE", b"BYLEX"],
                "ERR syntax error",
            ),
            (
                &[b"ZRANGE", b"z", b"0", b"1", b"BYLEX", b"WITHSCORES"],
                "ERR syntax error, WITHSCORES not supported in combination with BYLEX",
            ),
            (
                &[b"ZRANGE", b"z", b"0", b"1", b"REV", b"REV"],
                "ERR syntax error",
            ),
            (&[b"ZRANGE", b"z", b"0", b"1", b"FOO"], "ERR syntax error"),
            (
                &[b"ZRANGE", b"z", b"0", b"1", b"BYSCORE", b"LIMIT", b"1"],
                "ERR syntax error",
            ),
            (
                &[
                    b"ZRANGE", b"z", b"0", b"1", b"BYSCORE", b"LIMIT", b"x", b"1",
                ],
                not_an_integer,
            ),
            (
                &[b"ZRANGE", b"z"],
                "ERR wrong number of arguments for 'zrange' command",
            ),
            (
                &[b"ZRANGE", b"z", b"x", b"1", b"BYSCORE"],
                "ERR min or max is not a float",
            ),
            (
                &[
                    b"ZRANGE",
                    b"z",
                    b"1",
                    b"2",
                    b"BYSCORE",
                    b"WITHSCORES",
                    b"LIMIT",
                    b"1",
                ],
                "ERR syntax error",
            ),
            (
                &[b"ZRANGE", b"z", b"1", b"2", b"BYLEX"],
                "ERR min or max is not a valid string range item",
            ),
            (
                &[b"ZRANGE", b"z", b"-", b"", b"BYLEX"],
                "ERR min or max is not a valid string range item",
            ),
            (
                &[b"ZRANGE", b"z", b"[a", b"+", b"BYLEX", b"LIMIT", b"x"],
                "ERR syntax error",
            ),
            (
                &[b"ZREVRANGE", b"z", b"0", b"1", b"FOO"],
                "ERR syntax error",
            ),
            (
                &[b"ZRANGEBYSCORE", b"z", b"1"],
                "ERR wrong number of arguments for 'zrangebyscore' command",
            ),
            (
                &[b"ZRANGEBYSCORE", b"z", b"1", b"2", b"FOO"],
                "ERR syntax error",
            ),
            (
                &[b"ZRANGEBYSCORE", b"z", b"1", b"2", b"LIMIT", b"0"],
                "ERR syntax error",
            ),
            (
                &[b"ZCOUNT", b"z", b"x", b"3"],
                "ERR min or max is not a float",
            ),
            (
                &[b"ZCOUNT", b"z", b"1"],
                "ERR wrong number of arguments for 'zcount' command",
            ),
            (&[b"ZPOPMIN", b"z", b"x"], not_an_integer),
            (&[b"ZPOPMIN", b"z", b"-1"], not_an_integer),
            (
                &[b"ZPOPMIN"],
                "ERR wrong number of arguments for 'zpopmin' command",
            ),
        ];
        for (parts, expected) in invalid {
            assert_eq!(committed_error(&mut state, parts), *expected, "{parts:?}");
        }

        // Scores: the infinities are values, and the two zeros are one
        // score, so they sort by name.
        for (text, printed, added) in [
            ("inf", "inf", 1),
            ("-inf", "-inf", 0),
            ("+inf", "inf", 0),
            ("Infinity", "inf", 0),
        ] {
            assert_eq!(
                committed(&mut state, &[b"ZADD", b"z", text.as_bytes(), b"s"]),
                int(added)
            );
            assert_eq!(
                committed(&mut state, &[b"ZSCORE", b"z", b"s"]),
                bulk(printed)
            );
        }
        committed(&mut state, &[b"ZADD", b"z", b"100", b"s"]);
        for (member, score) in [("n", "-inf"), ("i", "inf"), ("z1", "-0"), ("z0", "0")] {
            committed(
                &mut state,
                &[b"ZADD", b"z", score.as_bytes(), member.as_bytes()],
            );
        }
        let ranges: &[(&[&[u8]], Frame)] = &[
            (
                &[b"ZRANGE", b"z", b"0", b"-1"],
                members(&["n", "z0", "z1", "b", "c", "a", "new", "d", "s", "i"]),
            ),
            (
                &[b"ZREVRANGE", b"z", b"0", b"-1"],
                members(&["i", "s", "d", "new", "a", "c", "b", "z1", "z0", "n"]),
            ),
            (
                &[b"ZRANGE", b"z", b"0", b"3", b"WITHSCORES"],
                scored(&[("n", "-inf"), ("z0", "0"), ("z1", "-0"), ("b", "1")]),
            ),
            (
                &[b"ZRANGE", b"z", b"0", b"3", b"REV"],
                members(&["i", "s", "d", "new"]),
            ),
            (
                &[b"ZRANGE", b"z", b"7", b"9", b"REV"],
                members(&["z1", "z0", "n"]),
            ),
            (&[b"ZRANGE", b"z", b"3", b"0", b"REV"], empty.clone()),
            (&[b"ZRANGE", b"z", b"0", b"1", b"REV"], members(&["i", "s"])),
            (&[b"ZRANGE", b"z", b"0", b"-1", b"BYSCORE"], empty.clone()),
            (
                &[
                    b"ZRANGE", b"z", b"-inf", b"+inf", b"BYSCORE", b"LIMIT", b"0", b"3",
                ],
                members(&["n", "z0", "z1"]),
            ),
            (
                &[
                    b"ZRANGE", b"z", b"-inf", b"+inf", b"BYSCORE", b"LIMIT", b"2", b"3",
                ],
                members(&["z1", "b", "c"]),
            ),
            (
                &[
                    b"ZRANGE", b"z", b"+inf", b"-inf", b"BYSCORE", b"REV", b"LIMIT", b"0", b"3",
                ],
                members(&["i", "s", "d"]),
            ),
            (
                &[b"ZRANGE", b"z", b"0", b"1", b"BYSCORE", b"REV"],
                empty.clone(),
            ),
            (
                &[b"ZRANGE", b"z", b"0", b"1", b"LIMIT", b"0", b"-1"],
                members(&["n", "z0"]),
            ),
            // LIMIT with a count of -1 is taken in rank mode and does nothing.
            (
                &[b"ZRANGE", b"z", b"0", b"1", b"LIMIT", b"-1", b"-1"],
                members(&["n", "z0"]),
            ),
            (
                &[
                    b"ZRANGE", b"z", b"0", b"1", b"BYSCORE", b"LIMIT", b"0", b"-2",
                ],
                members(&["z0", "z1", "b"]),
            ),
            (
                &[
                    b"ZRANGE", b"z", b"-inf", b"+inf", b"BYSCORE", b"LIMIT", b"1", b"-2",
                ],
                members(&["z0", "z1", "b", "c", "a", "new", "d", "s", "i"]),
            ),
            (
                &[
                    b"ZRANGE", b"z", b"0", b"1", b"BYSCORE", b"LIMIT", b"-2", b"1",
                ],
                empty.clone(),
            ),
            (
                &[
                    b"ZRANGE", b"z", b"-inf", b"+inf", b"BYSCORE", b"LIMIT", b"-1", b"2",
                ],
                empty.clone(),
            ),
            (&[b"ZRANGE", b"z", b"(1", b"3", b"BYSCORE"], members(&["c"])),
            (&[b"ZRANGE", b"z", b"(1", b"(3", b"BYSCORE"], empty.clone()),
            // REV reads the high bound first, so a low one before a high
            // one is an empty range.
            (
                &[
                    b"ZRANGE",
                    b"z",
                    b"1",
                    b"+inf",
                    b"BYSCORE",
                    b"REV",
                    b"WITHSCORES",
                    b"LIMIT",
                    b"1",
                    b"2",
                ],
                empty.clone(),
            ),
            (
                &[
                    b"ZRANGE",
                    b"z",
                    b"+inf",
                    b"1",
                    b"BYSCORE",
                    b"REV",
                    b"WITHSCORES",
                    b"LIMIT",
                    b"1",
                    b"2",
                ],
                scored(&[("s", "100"), ("d", "7")]),
            ),
            (
                &[
                    b"ZRANGEBYSCORE",
                    b"z",
                    b"-inf",
                    b"+inf",
                    b"LIMIT",
                    b"0",
                    b"3",
                    b"WITHSCORES",
                ],
                scored(&[("n", "-inf"), ("z0", "0"), ("z1", "-0")]),
            ),
            (&[b"ZRANGEBYSCORE", b"z", b"1", b"3"], members(&["b", "c"])),
            (&[b"ZRANGEBYSCORE", b"z", b"(1", b"3"], members(&["c"])),
            (&[b"ZRANGEBYSCORE", b"z", b"3", b"1"], empty.clone()),
            (
                &[b"ZREVRANGEBYSCORE", b"z", b"3", b"1"],
                members(&["c", "b"]),
            ),
            (
                &[
                    b"ZREVRANGEBYSCORE",
                    b"z",
                    b"+inf",
                    b"(1",
                    b"WITHSCORES",
                    b"LIMIT",
                    b"0",
                    b"2",
                ],
                scored(&[("i", "inf"), ("s", "100")]),
            ),
            (&[b"ZREVRANGEBYSCORE", b"z", b"1", b"3"], empty.clone()),
            (&[b"ZCOUNT", b"z", b"-inf", b"+inf"], int(10)),
            (&[b"ZCOUNT", b"z", b"1", b"3"], int(2)),
            (&[b"ZCOUNT", b"z", b"(1", b"3"], int(1)),
            (&[b"ZCOUNT", b"z", b"+inf", b"-inf"], int(0)),
            (&[b"ZCOUNT", b"missing", b"0", b"1"], int(0)),
            (&[b"ZRANGEBYSCORE", b"missing", b"0", b"1"], empty.clone()),
            (&[b"ZRANGE", b"missing", b"0", b"-1"], empty.clone()),
        ];
        for (parts, expected) in ranges {
            assert_eq!(committed(&mut state, parts), expected.clone(), "{parts:?}");
        }
        committed(&mut state, &[b"SET", b"str", b"1"]);
        let not_a_set: &[&[&[u8]]] = &[
            &[b"ZRANGE", b"str", b"0", b"-1"],
            &[b"ZRANGEBYSCORE", b"str", b"0", b"1"],
            &[b"ZCOUNT", b"str", b"0", b"1"],
            &[b"ZPOPMAX", b"str"],
            &[b"ZADD", b"str", b"1", b"m"],
            &[b"ZINCRBY", b"str", b"1", b"m"],
        ];
        for parts in not_a_set {
            assert_eq!(committed_error(&mut state, parts), WRONG_TYPE, "{parts:?}");
        }

        // BYLEX walks by name over members that share a score. The bounds
        // cross over on REV, and a range that crosses over is empty rather
        // than a panic.
        committed(
            &mut state,
            &[
                b"ZADD", b"lex", b"0", b"a", b"0", b"b", b"0", b"c", b"0", b"d",
            ],
        );
        committed(
            &mut state,
            &[
                b"ZADD", b"mix", b"1", b"b", b"0", b"a", b"1", b"d", b"0", b"c",
            ],
        );
        let by_lex: &[(&[&[u8]], Frame)] = &[
            (
                &[b"ZRANGE", b"lex", b"-", b"+", b"BYLEX"],
                members(&["a", "b", "c", "d"]),
            ),
            (
                &[b"ZRANGE", b"lex", b"[b", b"+", b"BYLEX"],
                members(&["b", "c", "d"]),
            ),
            (
                &[b"ZRANGE", b"lex", b"(b", b"+", b"BYLEX"],
                members(&["c", "d"]),
            ),
            (
                &[b"ZRANGE", b"lex", b"-", b"(c", b"BYLEX"],
                members(&["a", "b"]),
            ),
            (
                &[b"ZRANGE", b"lex", b"+", b"-", b"BYLEX", b"REV"],
                members(&["d", "c", "b", "a"]),
            ),
            (
                &[b"ZRANGE", b"lex", b"(c", b"-", b"BYLEX", b"REV"],
                members(&["b", "a"]),
            ),
            (
                &[b"ZRANGE", b"lex", b"[c", b"[a", b"BYLEX", b"REV"],
                members(&["c", "b", "a"]),
            ),
            (
                &[
                    b"ZRANGE", b"lex", b"-", b"+", b"BYLEX", b"LIMIT", b"1", b"2",
                ],
                members(&["b", "c"]),
            ),
            (
                &[
                    b"ZRANGE", b"lex", b"+", b"-", b"BYLEX", b"REV", b"LIMIT", b"1", b"2",
                ],
                members(&["c", "b"]),
            ),
            (&[b"ZRANGE", b"lex", b"[a", b"(a", b"BYLEX"], empty.clone()),
            (&[b"ZRANGE", b"lex", b"[b", b"[a", b"BYLEX"], empty.clone()),
            (&[b"ZRANGE", b"lex", b"(c", b"(a", b"BYLEX"], empty.clone()),
            (&[b"ZRANGE", b"lex", b"(b", b"(b", b"BYLEX"], empty.clone()),
            (&[b"ZRANGE", b"lex", b"[b", b"(b", b"BYLEX"], empty.clone()),
            (&[b"ZRANGE", b"lex", b"+", b"-", b"BYLEX"], empty.clone()),
            (
                &[b"ZRANGE", b"lex", b"-", b"+", b"BYLEX", b"REV"],
                empty.clone(),
            ),
            (
                &[
                    b"ZRANGE", b"lex", b"-", b"+", b"BYLEX", b"REV", b"LIMIT", b"1", b"2",
                ],
                empty.clone(),
            ),
            (
                &[b"ZRANGE", b"lex", b"[a", b"+", b"BYLEX", b"REV"],
                empty.clone(),
            ),
            (
                &[b"ZRANGE", b"lex", b"+", b"(a", b"BYLEX", b"REV"],
                members(&["d", "c", "b"]),
            ),
            (&[b"ZRANGE", b"lex", b"(d", b"[a", b"BYLEX"], empty.clone()),
            // Over scores that differ the walk is in score order, as in Redis.
            (
                &[b"ZRANGE", b"mix", b"-", b"+", b"BYLEX"],
                members(&["a", "c", "b", "d"]),
            ),
            (
                &[b"ZRANGE", b"mix", b"(a", b"+", b"BYLEX"],
                members(&["c", "b", "d"]),
            ),
            (
                &[b"ZRANGE", b"mix", b"[b", b"+", b"BYLEX"],
                members(&["c", "b", "d"]),
            ),
            (&[b"ZRANGE", b"mix", b"-", b"[b", b"BYLEX"], members(&["a"])),
            (
                &[b"ZRANGE", b"mix", b"+", b"-", b"BYLEX", b"REV"],
                members(&["d", "b", "c", "a"]),
            ),
            (
                &[b"ZRANGE", b"mix", b"[b", b"-", b"BYLEX", b"REV"],
                members(&["b", "c", "a"]),
            ),
            (
                &[b"ZRANGE", b"mix", b"(b", b"+", b"BYLEX", b"REV"],
                empty.clone(),
            ),
            (
                &[b"ZRANGE", b"mix", b"-", b"+", b"BYLEX", b"REV"],
                empty.clone(),
            ),
            (&[b"ZRANGE", b"mix", b"(d", b"-", b"BYLEX"], empty.clone()),
            (
                &[b"ZRANGE", b"mix", b"[c", b"(c", b"BYLEX", b"REV"],
                empty.clone(),
            ),
        ];
        for (parts, expected) in by_lex {
            assert_eq!(committed(&mut state, parts), expected.clone(), "{parts:?}");
        }
        assert_eq!(
            committed_error(&mut state, &[b"ZRANGE", b"lex", b"-", b"+", b"BYSCORE"]),
            "ERR min or max is not a float"
        );

        // ZPOPMIN and ZPOPMAX hand back member and score, as many as asked.
        assert_eq!(
            committed(&mut state, &[b"ZPOPMIN", b"missing"]),
            empty.clone()
        );
        assert_eq!(
            committed(&mut state, &[b"ZPOPMIN", b"missing", b"2"]),
            empty.clone()
        );
        assert_eq!(
            committed(&mut state, &[b"ZPOPMIN", b"z"]),
            scored(&[("n", "-inf")])
        );
        assert_eq!(
            committed(&mut state, &[b"ZPOPMIN", b"z", b"2"]),
            scored(&[("z0", "0"), ("z1", "-0")])
        );
        assert_eq!(
            committed(&mut state, &[b"ZPOPMAX", b"z"]),
            scored(&[("i", "inf")])
        );
        assert_eq!(
            committed(&mut state, &[b"ZPOPMAX", b"z", b"0"]),
            empty.clone()
        );
        assert_eq!(committed(&mut state, &[b"ZCARD", b"z"]), int(6));
        // Taking everything drops the key.
        assert_eq!(
            committed(&mut state, &[b"ZPOPMIN", b"z", b"99"]),
            scored(&[
                ("b", "1"),
                ("c", "3"),
                ("a", "4"),
                ("new", "5"),
                ("d", "7"),
                ("s", "100")
            ])
        );
        assert_eq!(committed(&mut state, &[b"EXISTS", b"z"]), int(0));

        // ZINCRBY prints the way Redis does, reaches the infinities, and
        // stops only where they meet.
        let before = state.memory_usage();
        assert_eq!(
            committed(&mut state, &[b"ZINCRBY", b"k", b"1", b"a"]),
            bulk("1")
        );
        assert_eq!(
            committed(&mut state, &[b"ZINCRBY", b"k", b"0.1", b"a"]),
            bulk("1.1000000000000001")
        );
        assert_eq!(
            committed(&mut state, &[b"ZINCRBY", b"k", b"1e308", b"a"]),
            bulk("1e+308")
        );
        assert_eq!(
            committed(&mut state, &[b"ZINCRBY", b"k", b"1e308", b"a"]),
            bulk("inf")
        );
        assert_eq!(
            committed_error(&mut state, &[b"ZINCRBY", b"k", b"-inf", b"a"]),
            "ERR resulting score is not a number (NaN)"
        );
        // A member added by ZINCRBY is paid for; a score never is.
        assert_eq!(state.memory_usage(), before + 10);
        assert_eq!(
            committed(&mut state, &[b"ZINCRBY", b"k", b"1", b"bb"]),
            bulk("1")
        );
        assert_eq!(state.memory_usage(), before + 20);
        committed(&mut state, &[b"ZPOPMIN", b"k"]);
        assert_eq!(state.memory_usage(), before + 10);
        let mut recount = state.clone();
        recount.recompute_memory();
        assert_eq!(recount.memory_usage(), state.memory_usage());
        // A replica applying the same pop answers the same.
        let (operation, reply) = state.prepare_request(command(&[b"ZPOPMIN", b"k"])).unwrap();
        let mut replica = state.clone();
        assert_eq!(
            replica.apply(operation.expect("ZPOPMIN replicates")),
            ApplyResult::Response(reply)
        );

        // The set stores read every source first, so a destination can be
        // its own source and an empty result drops the key.
        let sources: &[&[&[u8]]] = &[
            &[b"SADD", b"s1", b"a", b"b", b"c"],
            &[b"SADD", b"s2", b"b", b"c", b"d"],
            &[b"SADD", b"s3", b"c", b"d", b"e"],
        ];
        for parts in sources {
            assert_eq!(committed(&mut state, parts), int(3), "{parts:?}");
        }
        assert_eq!(
            committed(&mut state, &[b"SINTERSTORE", b"d1", b"s1", b"s2"]),
            int(2)
        );
        assert_eq!(committed(&mut state, &[b"SCARD", b"d1"]), int(2));
        assert_eq!(committed(&mut state, &[b"SISMEMBER", b"d1", b"b"]), int(1));
        assert_eq!(committed(&mut state, &[b"SISMEMBER", b"d1", b"a"]), int(0));
        assert_eq!(
            committed(&mut state, &[b"SUNIONSTORE", b"d2", b"s1", b"s2", b"s3"]),
            int(5)
        );
        assert_eq!(
            committed(&mut state, &[b"SDIFFSTORE", b"d3", b"s1", b"s2", b"s3"]),
            int(1)
        );
        assert_eq!(committed(&mut state, &[b"SISMEMBER", b"d3", b"a"]), int(1));
        assert_eq!(
            committed(&mut state, &[b"SINTERSTORE", b"d4", b"s1", b"missing"]),
            int(0)
        );
        assert_eq!(committed(&mut state, &[b"EXISTS", b"d4"]), int(0));
        assert_eq!(
            committed(&mut state, &[b"SDIFFSTORE", b"d5", b"missing", b"s1"]),
            int(0)
        );
        assert_eq!(committed(&mut state, &[b"EXISTS", b"d5"]), int(0));
        assert_eq!(
            committed(
                &mut state,
                &[b"SUNIONSTORE", b"d6", b"missing", b"missing2"]
            ),
            int(0)
        );
        assert_eq!(
            committed(&mut state, &[b"SUNIONSTORE", b"s1", b"s1", b"s3"]),
            int(5)
        );
        assert_eq!(
            committed(&mut state, &[b"SINTERSTORE", b"s1", b"s1", b"s2", b"s3"]),
            int(2)
        );
        assert_eq!(committed(&mut state, &[b"SCARD", b"s1"]), int(2));
        assert_eq!(
            committed_error(&mut state, &[b"SINTERSTORE", b"d7", b"s1", b"str"]),
            WRONG_TYPE
        );
        assert_eq!(committed(&mut state, &[b"EXISTS", b"d7"]), int(0));
        assert_eq!(
            committed_error(&mut state, &[b"SUNIONSTORE", b"d8", b"str"]),
            WRONG_TYPE
        );
        assert_eq!(
            committed_error(&mut state, &[b"SDIFFSTORE", b"d9", b"str", b"s1"]),
            WRONG_TYPE
        );
        assert_eq!(
            committed_error(&mut state, &[b"SUNIONSTORE"]),
            "ERR wrong number of arguments for 'sunionstore' command"
        );
        assert_eq!(committed(&mut state, &[b"SDIFFSTORE", b"a", b"b"]), int(0));
        // The result replaces whatever was there, TTL included.
        committed(&mut state, &[b"SET", b"t", b"1", b"EX", b"100"]);
        assert_eq!(
            committed(&mut state, &[b"SUNIONSTORE", b"t", b"s1"]),
            int(2)
        );
        assert_eq!(
            committed(&mut state, &[b"TYPE", b"t"]),
            Frame::simple_string("set")
        );
        assert_eq!(committed(&mut state, &[b"TTL", b"t"]), int(-1));
        committed(&mut state, &[b"RPUSH", b"l", b"1"]);
        assert_eq!(
            committed(&mut state, &[b"SUNIONSTORE", b"l", b"missing"]),
            int(0)
        );
        assert_eq!(committed(&mut state, &[b"EXISTS", b"l"]), int(0));
        let mut recount = state.clone();
        recount.recompute_memory();
        assert_eq!(recount.memory_usage(), state.memory_usage());
        let (operation, reply) = state
            .prepare_request(command(&[b"SDIFFSTORE", b"out", b"d2", b"s1"]))
            .unwrap();
        let mut replica = state.clone();
        assert_eq!(
            replica.apply(operation.expect("SDIFFSTORE replicates")),
            ApplyResult::Response(reply)
        );
    }

    #[test]
    fn too_much_is_a_syntax_error_and_one_key_is_a_set_operation() {
        let mut state = StateMachine::default();
        // A dangling half pair is an arity error, whatever came before it.
        let dangling: &[&[&[u8]]] = &[
            &[b"MSET", b"k"],
            &[b"MSET", b"k", b"v", b"k2"],
            &[b"HSET", b"h", b"f"],
            &[b"HSET", b"h", b"f", b"v", b"g"],
            &[b"HMSET", b"h", b"f"],
        ];
        for parts in dangling {
            let error = committed_error(&mut state, parts);
            assert!(
                error.starts_with("ERR wrong number of arguments for '")
                    && error.ends_with("' command"),
                "{parts:?}: {error}"
            );
        }
        assert_eq!(state.memory_usage(), 0);

        // What Redis lists as variadic turns anything past what it takes
        // into a syntax error.
        committed(&mut state, &[b"SADD", b"s", b"a"]);
        committed(&mut state, &[b"ZADD", b"z", b"1", b"a"]);
        committed(&mut state, &[b"HSET", b"h", b"f", b"v"]);
        let too_much: &[&[&[u8]]] = &[
            &[b"SPOP", b"s", b"1", b"2"],
            &[b"SRANDMEMBER", b"s", b"1", b"2"],
            &[b"HRANDFIELD", b"h", b"1", b"WITHVALUES", b"x"],
            &[b"HRANDFIELD", b"h", b"1", b"x"],
            &[b"ZPOPMIN", b"z", b"1", b"2"],
            &[b"ZPOPMIN", b"z", b"COUNT", b"1"],
            &[b"ZPOPMAX", b"z", b"1", b"x"],
            &[b"ZREVRANGE", b"z", b"0", b"-1", b"WITHSCORES", b"x"],
            &[b"ZREVRANGE", b"z", b"0", b"-1", b"x"],
        ];
        for parts in too_much {
            assert_eq!(
                committed_error(&mut state, parts),
                "ERR syntax error",
                "{parts:?}"
            );
        }
        // None of that moved anything.
        assert_eq!(committed(&mut state, &[b"SCARD", b"s"]), Frame::Integer(1));
        assert_eq!(committed(&mut state, &[b"ZCARD", b"z"]), Frame::Integer(1));
        assert_eq!(committed(&mut state, &[b"HLEN", b"h"]), Frame::Integer(1));

        // The range commands read their options before their bounds, so an
        // unknown one is a syntax error even over bad bounds, and a good one
        // leaves the bound error to show.
        let option_first: &[&[&[u8]]] = &[
            &[b"ZRANGEBYSCORE", b"z", b"x", b"2", b"FOO"],
            &[b"ZRANGEBYSCORE", b"z", b"x", b"2", b"REV"],
            &[b"ZREVRANGEBYSCORE", b"z", b"x", b"2", b"REV"],
        ];
        for parts in option_first {
            assert_eq!(
                committed_error(&mut state, parts),
                "ERR syntax error",
                "{parts:?}"
            );
        }
        assert_eq!(
            committed_error(
                &mut state,
                &[b"ZRANGEBYSCORE", b"z", b"x", b"2", b"WITHSCORES"]
            ),
            "ERR min or max is not a float"
        );

        // One key is a whole set operation: the set itself, or nothing.
        committed(&mut state, &[b"SADD", b"s", b"b", b"c"]);
        let names = |frame: &Frame| {
            let (Frame::Set(items) | Frame::Array(items)) = frame else {
                panic!("{frame:?}")
            };
            let mut names = items
                .iter()
                .map(|item| match item {
                    Frame::BulkString(value) => String::from_utf8_lossy(value).into_owned(),
                    other => panic!("{other:?}"),
                })
                .collect::<Vec<_>>();
            names.sort();
            names
        };
        let alone: &[&[&[u8]]] = &[&[b"SDIFF", b"s"], &[b"SINTER", b"s"], &[b"SUNION", b"s"]];
        for parts in alone {
            assert_eq!(
                names(&committed(&mut state, parts)),
                ["a", "b", "c"],
                "{parts:?}"
            );
        }
        let missing: &[&[&[u8]]] = &[
            &[b"SDIFF", b"missing"],
            &[b"SINTER", b"missing"],
            &[b"SUNION", b"missing"],
        ];
        for parts in missing {
            assert_eq!(
                committed(&mut state, parts),
                Frame::Set(Vec::new()),
                "{parts:?}"
            );
        }
        assert_eq!(committed_error(&mut state, &[b"SUNION", b"h"]), WRONG_TYPE);
        assert_eq!(
            committed_error(&mut state, &[b"SINTER", b"s", b"h"]),
            WRONG_TYPE
        );
        assert_eq!(
            committed_error(&mut state, &[b"SINTER"]),
            "ERR wrong number of arguments for 'sinter' command"
        );
        assert_eq!(
            committed_error(&mut state, &[b"SUNIONSTORE", b"dest"]),
            "ERR wrong number of arguments for 'sunionstore' command"
        );
    }

    #[test]
    fn glob_matcher_supports_star_question_and_classes() {
        assert!(glob_match(b"*", b"anything"));
        assert!(glob_match(b"ben*", b"benchmark-key-1"));
        assert!(!glob_match(b"ben*", b"other"));
        assert!(glob_match(b"key-?", b"key-1"));
        assert!(!glob_match(b"key-?", b"key-12"));
        assert!(glob_match(b"[abc]at", b"bat"));
        assert!(!glob_match(b"[abc]at", b"dat"));
        assert!(glob_match(b"[a-c]at", b"cat"));
        assert!(glob_match(b"[^a-c]at", b"dat"));
        assert!(!glob_match(b"[^a-c]at", b"bat"));
        assert!(glob_match(b"\\*", b"*"));
        assert!(!glob_match(b"\\*", b"x"));
        // Every rule above holds for a pattern after a star too.
        assert!(glob_match(b"*[a-c]?", b"xxb1"));
        assert!(!glob_match(b"*[a-c]?", b"xxd1"));
        // A trailing backslash is a backslash, as in Redis.
        assert!(glob_match(b"a\\\\", b"a\\"));
        assert!(glob_match(b"a\\", b"a\\"));
        assert!(!glob_match(b"a\\", b"a"));
        // Many stars against text that does not match stay quick.
        let needles = b"*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*b";
        assert!(!glob_match(needles, &[b'a'; 64]));
        let mut ending = vec![b'a'; 15];
        ending.push(b'b');
        assert!(glob_match(needles, &ending));
        assert!(!glob_match(needles, b""));
        assert!(glob_match(b"****************", b"anything at all"));
    }

    #[test]
    fn integer_arguments_are_read_the_way_redis_reads_them() {
        let mut state = StateMachine::default();
        let not_integer = "ERR value is not an integer or out of range";
        let out_of_range = "ERR value is out of range, must be positive";
        let invalid: &[(&[&[u8]], &str)] = &[
            (&[b"EXPIRE", b"k", b"+5"], not_integer),
            (&[b"EXPIRE", b"k", b"05"], not_integer),
            (&[b"PEXPIRE", b"k", b"-0"], not_integer),
            (&[b"EXPIREAT", b"k", b"1.5"], not_integer),
            (&[b"LINDEX", b"k", b"+1"], not_integer),
            (&[b"LINDEX", b"k", b"01"], not_integer),
            (&[b"LRANGE", b"k", b"0", b"+2"], not_integer),
            (&[b"LREM", b"k", b"+1", b"a"], not_integer),
            (&[b"LSET", b"k", b"-0", b"a"], not_integer),
            (&[b"LTRIM", b"k", b"01", b"-1"], not_integer),
            (&[b"LPOP", b"k", b"-1"], out_of_range),
            (&[b"LPOP", b"k", b"+1"], out_of_range),
            (&[b"LPOP", b"k", b"01"], out_of_range),
            (&[b"LPOP", b"k", b"x"], out_of_range),
            (&[b"RPOP", b"k", b"-5"], out_of_range),
            (&[b"SPOP", b"k", b"-1"], out_of_range),
            (&[b"SPOP", b"k", b"x"], out_of_range),
        ];
        for (parts, expected) in invalid {
            assert_eq!(committed_error(&mut state, parts), *expected, "{parts:?}");
        }
        // Zero is a count: an empty reply, not an error.
        committed(&mut state, &[b"RPUSH", b"k", b"a"]);
        committed(&mut state, &[b"SADD", b"s", b"a"]);
        assert_eq!(
            committed(&mut state, &[b"LPOP", b"k", b"0"]),
            Frame::Array(vec![])
        );
        assert_eq!(
            committed(&mut state, &[b"SPOP", b"s", b"0"]),
            Frame::Array(vec![])
        );
        // And an expiration in the past deletes the key, as EXPIRE goes.
        assert_eq!(
            committed(&mut state, &[b"EXPIRE", b"k", b"-1"]),
            Frame::Integer(1)
        );
        assert_eq!(committed(&mut state, &[b"EXISTS", b"k"]), Frame::Integer(0));
    }

    #[test]
    fn incr_family_counts_and_type_checks() {
        let mut state = StateMachine::default();
        assert_eq!(
            state.execute_request(command(&[b"INCR", b"c"])).unwrap().1,
            Frame::Integer(1)
        );
        assert_eq!(
            state.execute_request(command(&[b"INCR", b"c"])).unwrap().1,
            Frame::Integer(2)
        );
        assert_eq!(
            state.execute_request(command(&[b"DECR", b"c"])).unwrap().1,
            Frame::Integer(1)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"DECRBY", b"c", b"4"]))
                .unwrap()
                .1,
            Frame::Integer(-3)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"INCRBY", b"c", b"10"]))
                .unwrap()
                .1,
            Frame::Integer(7)
        );
        state
            .execute_request(command(&[b"SET", b"s", b"text"]))
            .unwrap();
        let wrong_type = state
            .execute_request(command(&[b"INCR", b"s"]))
            .unwrap_err()
            .to_string();
        assert!(wrong_type.contains("not an integer"));
        // INCR on an expired key restarts from zero.
        state
            .execute_request(command(&[b"SET", b"e", b"5", b"EX", b"1"]))
            .unwrap();
        // The logical clock starts at 0: expire_at 0 means already expired.
        state
            .values
            .entry(Bytes::from_static(b"e"))
            .and_modify(|entry| entry.expire_at = Some(0));
        assert_eq!(
            state.execute_request(command(&[b"INCR", b"e"])).unwrap().1,
            Frame::Integer(1)
        );
    }

    #[test]
    fn setnx_setex_psetex_and_getset_answer_like_redis() {
        let mut state = StateMachine::default();
        let int = Frame::Integer;
        let ok = Frame::simple_string("OK");
        let bulk = Frame::bulk_string;
        // SETNX answers 1 or 0. It used to answer OK or nil, like SET NX.
        assert_eq!(committed(&mut state, &[b"SETNX", b"a", b"1"]), int(1));
        assert_eq!(committed(&mut state, &[b"SETNX", b"a", b"2"]), int(0));
        assert_eq!(committed(&mut state, &[b"GET", b"a"]), bulk("1"));
        committed(&mut state, &[b"RPUSH", b"l", b"1"]);
        assert_eq!(committed(&mut state, &[b"SETNX", b"l", b"2"]), int(0));
        assert_eq!(
            committed(&mut state, &[b"TYPE", b"l"]),
            Frame::simple_string("list")
        );

        // SET GET hands back the old value, or nil, and reads it before
        // anything else: a key of another type fails there, NX or not.
        assert_eq!(
            committed(&mut state, &[b"SET", b"a", b"3", b"GET"]),
            bulk("1")
        );
        assert_eq!(
            committed(&mut state, &[b"SET", b"fresh", b"3", b"GET"]),
            Frame::Null
        );
        assert_eq!(
            committed_error(&mut state, &[b"SET", b"l", b"9", b"GET"]),
            WRONG_TYPE
        );
        assert_eq!(
            committed_error(&mut state, &[b"SET", b"l", b"9", b"GET", b"NX"]),
            WRONG_TYPE
        );
        assert_eq!(
            committed(&mut state, &[b"TYPE", b"l"]),
            Frame::simple_string("list")
        );
        assert_eq!(
            committed(&mut state, &[b"SET", b"a", b"9", b"GET", b"NX"]),
            bulk("3")
        );
        assert_eq!(committed(&mut state, &[b"GET", b"a"]), bulk("3"));
        // Without GET another type is simply replaced.
        assert_eq!(committed(&mut state, &[b"SET", b"l", b"9", b"XX"]), ok);
        assert_eq!(
            committed(&mut state, &[b"TYPE", b"l"]),
            Frame::simple_string("string")
        );
        assert_eq!(
            committed(&mut state, &[b"SET", b"a", b"4", b"GET", b"GET"]),
            bulk("3")
        );

        // A deadline in the past sets the key, and it is gone at once.
        assert_eq!(
            committed(&mut state, &[b"SET", b"gone", b"v", b"PXAT", b"1"]),
            ok
        );
        state.advance_logical_time(2);
        assert_eq!(committed(&mut state, &[b"EXISTS", b"gone"]), int(0));
        assert_eq!(
            committed(&mut state, &[b"SET", b"gone", b"v", b"EXAT", b"1"]),
            ok
        );
        state.advance_logical_time(1_001);
        assert_eq!(committed(&mut state, &[b"EXISTS", b"gone"]), int(0));
        assert_eq!(
            committed(
                &mut state,
                &[b"SET", b"kept", b"v", b"PXAT", b"9223372036854775807"]
            ),
            ok
        );
        assert_eq!(committed(&mut state, &[b"EXISTS", b"kept"]), int(1));

        // SETEX and PSETEX name themselves in the expire error.
        assert_eq!(committed(&mut state, &[b"SETEX", b"s", b"10", b"v"]), ok);
        assert_eq!(committed(&mut state, &[b"TTL", b"s"]), int(10));
        assert_eq!(committed(&mut state, &[b"PSETEX", b"p", b"5000", b"v"]), ok);
        assert_eq!(committed(&mut state, &[b"PTTL", b"p"]), int(5000));
        let invalid: &[(&[&[u8]], &str)] = &[
            (
                &[b"SETEX", b"s", b"0", b"v"],
                "ERR invalid expire time in 'setex' command",
            ),
            (
                &[b"SETEX", b"s", b"-1", b"v"],
                "ERR invalid expire time in 'setex' command",
            ),
            (
                &[b"SETEX", b"s", b"x", b"v"],
                "ERR value is not an integer or out of range",
            ),
            (
                &[b"SETEX", b"s", b"+5", b"v"],
                "ERR value is not an integer or out of range",
            ),
            (
                &[b"SETEX", b"s", b"9223372036854775807", b"v"],
                "ERR invalid expire time in 'setex' command",
            ),
            (
                &[b"SETEX", b"s", b"1"],
                "ERR wrong number of arguments for 'setex' command",
            ),
            (
                &[b"PSETEX", b"p", b"0", b"v"],
                "ERR invalid expire time in 'psetex' command",
            ),
            (
                &[b"PSETEX", b"p", b"x", b"v"],
                "ERR value is not an integer or out of range",
            ),
            (
                &[b"PSETEX", b"p", b"v"],
                "ERR wrong number of arguments for 'psetex' command",
            ),
            (
                &[b"SETNX", b"a"],
                "ERR wrong number of arguments for 'setnx' command",
            ),
            (
                &[b"SETNX", b"a", b"b", b"c"],
                "ERR wrong number of arguments for 'setnx' command",
            ),
            (
                &[b"GETSET", b"a"],
                "ERR wrong number of arguments for 'getset' command",
            ),
        ];
        for (parts, expected) in invalid {
            assert_eq!(committed_error(&mut state, parts), *expected, "{parts:?}");
        }
        assert_eq!(committed(&mut state, &[b"TTL", b"s"]), int(10));
        // SETEX replaces a key of another type, like SET does.
        committed(&mut state, &[b"RPUSH", b"l2", b"1"]);
        assert_eq!(committed(&mut state, &[b"SETEX", b"l2", b"10", b"v"]), ok);
        assert_eq!(
            committed(&mut state, &[b"TYPE", b"l2"]),
            Frame::simple_string("string")
        );

        // GETSET hands back the old value and drops the TTL.
        assert_eq!(
            committed(&mut state, &[b"GETSET", b"g", b"hello"]),
            Frame::Null
        );
        assert_eq!(committed(&mut state, &[b"APPEND", b"g", b"world"]), int(10));
        assert_eq!(
            committed(&mut state, &[b"GETSET", b"g", b"bye"]),
            bulk("helloworld")
        );
        assert_eq!(committed(&mut state, &[b"GET", b"g"]), bulk("bye"));
        committed(&mut state, &[b"SET", b"g", b"1", b"EX", b"100"]);
        assert_eq!(committed(&mut state, &[b"GETSET", b"g", b"2"]), bulk("1"));
        assert_eq!(committed(&mut state, &[b"TTL", b"g"]), int(-1));
        assert_eq!(committed(&mut state, &[b"GET", b"l2"]), bulk("v"));
        committed(&mut state, &[b"RPUSH", b"m", b"1"]);
        assert_eq!(
            committed_error(&mut state, &[b"GETSET", b"m", b"3"]),
            WRONG_TYPE
        );

        // MGET reads a key of another type as missing.
        assert_eq!(
            committed(&mut state, &[b"MGET", b"g", b"m", b"missing"]),
            Frame::Array(vec![bulk("2"), Frame::Null, Frame::Null])
        );

        // A replica applying the same operations answers the same.
        let (operation, _) = state
            .prepare_request(command(&[b"GETSET", b"g", b"3"]))
            .unwrap();
        let mut replica = state.clone();
        assert_eq!(
            replica.apply(operation.expect("GETSET replicates")),
            ApplyResult::Response(bulk("2"))
        );
        let (operation, _) = state
            .prepare_request(command(&[b"SETNX", b"g", b"x"]))
            .unwrap();
        assert!(
            operation.is_none(),
            "a key that is there leaves nothing to replicate"
        );
        let (operation, _) = state
            .prepare_request(command(&[b"SETNX", b"new", b"x"]))
            .unwrap();
        assert_eq!(
            replica.apply(operation.expect("SETNX replicates")),
            ApplyResult::Response(int(1))
        );
    }

    #[test]
    fn append_grows_strings_and_strlen_reports_length() {
        let mut state = StateMachine::default();
        assert_eq!(
            state
                .execute_request(command(&[b"APPEND", b"k", b"hello"]))
                .unwrap()
                .1,
            Frame::Integer(5)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"APPEND", b"k", b" world"]))
                .unwrap()
                .1,
            Frame::Integer(11)
        );
        assert_eq!(
            state.execute_request(command(&[b"GET", b"k"])).unwrap().1,
            Frame::bulk_string("hello world")
        );
        assert_eq!(
            state
                .execute_request(command(&[b"STRLEN", b"k"]))
                .unwrap()
                .1,
            Frame::Integer(11)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"STRLEN", b"missing"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
        state
            .execute_request(command(&[b"RPUSH", b"l", b"x"]))
            .unwrap();
        let wrong_type = state
            .execute_request(command(&[b"APPEND", b"l", b"x"]))
            .unwrap_err()
            .to_string();
        assert!(wrong_type.contains("WRONGTYPE"));
    }

    /// Split a scan reply into (cursor, elements).
    fn scan_parts(reply: Frame) -> (usize, Vec<Frame>) {
        let Frame::Array(elements) = reply else {
            panic!("scan reply must be an array");
        };
        let Frame::BulkString(cursor) = &elements[0] else {
            panic!("scan cursor must be a bulk string");
        };
        let cursor: usize = std::str::from_utf8(cursor).unwrap().parse().unwrap();
        let Frame::Array(items) = elements[1].clone() else {
            panic!("scan elements must be an array");
        };
        (cursor, items)
    }

    #[test]
    fn zincrby_creates_members_replays_and_stops_at_nan() {
        let mut state = StateMachine::default();
        // ZINCRBY replies with the new score as a bulk string, like Redis.
        assert_eq!(
            state
                .execute_request(command(&[b"ZINCRBY", b"z", b"5", b"a"]))
                .unwrap()
                .1,
            Frame::bulk_string("5")
        );
        assert_eq!(
            state
                .execute_request(command(&[b"ZINCRBY", b"z", b"2", b"a"]))
                .unwrap()
                .1,
            Frame::bulk_string("7")
        );
        assert_eq!(
            state
                .execute_request(command(&[b"ZINCRBY", b"z", b"1", b"b"]))
                .unwrap()
                .1,
            Frame::bulk_string("1")
        );
        // Rank follows the updated scores.
        assert_eq!(
            state
                .execute_request(command(&[b"ZRANGE", b"z", b"0", b"-1"]))
                .unwrap()
                .1,
            Frame::Array(vec![Frame::bulk_string("b"), Frame::bulk_string("a"),])
        );

        let (operation, response) = state
            .prepare_request(command(&[b"ZINCRBY", b"z", b"1", b"a"]))
            .unwrap();
        let mut replay = StateMachine::default();
        replay
            .execute_request(command(&[b"ZADD", b"z", b"7", b"a"]))
            .unwrap();
        replay
            .execute_request(command(&[b"ZADD", b"z", b"1", b"b"]))
            .unwrap();
        assert_eq!(
            replay.apply(operation.expect("ZINCRBY must replicate")),
            ApplyResult::Response(response.clone())
        );
        assert_eq!(response, Frame::bulk_string("8"));

        // Scores are floats: they do not overflow, they turn into infinity.
        state
            .execute_request(command(&[b"ZINCRBY", b"z", b"1e308", b"c"]))
            .unwrap();
        assert_eq!(
            state
                .execute_request(command(&[b"ZINCRBY", b"z", b"1e308", b"c"]))
                .unwrap()
                .1,
            Frame::bulk_string("inf")
        );
        // The two infinities do not add up to a score.
        let not_a_number = state
            .execute_request(command(&[b"ZINCRBY", b"z", b"-inf", b"c"]))
            .unwrap_err()
            .to_string();
        assert_eq!(not_a_number, "ERR resulting score is not a number (NaN)");
        state
            .execute_request(command(&[b"SET", b"str", b"x"]))
            .unwrap();
        let wrong_type = state
            .execute_request(command(&[b"ZINCRBY", b"str", b"1", b"a"]))
            .unwrap_err()
            .to_string();
        assert!(wrong_type.contains("WRONGTYPE"));
    }

    #[test]
    fn hash_commands_are_deterministic_and_preserve_field_order() {
        let mut state = StateMachine::default();
        // HSET returns the number of newly created fields; the repeated "b"
        // pair only updates an existing field and must not be counted.
        assert_eq!(
            state
                .execute_request(command(&[
                    b"HSET", b"h", b"b", b"two", b"a", b"one", b"b", b"updated"
                ]))
                .unwrap()
                .1,
            Frame::Integer(2)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"HGET", b"h", b"b"]))
                .unwrap()
                .1,
            Frame::bulk_string("updated")
        );
        assert_eq!(
            state
                .execute_request(command(&[b"HMGET", b"h", b"a", b"missing", b"b"]))
                .unwrap()
                .1,
            Frame::Array(vec![
                Frame::bulk_string("one"),
                Frame::Null,
                Frame::bulk_string("updated")
            ])
        );
        assert_eq!(
            state
                .execute_request(command(&[b"HGETALL", b"h"]))
                .unwrap()
                .1,
            Frame::Map(vec![
                (Frame::bulk_string("b"), Frame::bulk_string("updated")),
                (Frame::bulk_string("a"), Frame::bulk_string("one"))
            ])
        );
        assert_eq!(
            state.execute_request(command(&[b"HKEYS", b"h"])).unwrap().1,
            Frame::Array(vec![Frame::bulk_string("b"), Frame::bulk_string("a")])
        );
        assert_eq!(
            state.execute_request(command(&[b"HVALS", b"h"])).unwrap().1,
            Frame::Array(vec![
                Frame::bulk_string("updated"),
                Frame::bulk_string("one")
            ])
        );
        assert_eq!(
            state.execute_request(command(&[b"HLEN", b"h"])).unwrap().1,
            Frame::Integer(2)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"HEXISTS", b"h", b"a"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );
        assert_eq!(
            state.execute_request(command(&[b"TYPE", b"h"])).unwrap().1,
            Frame::simple_string("hash")
        );
        assert_eq!(
            state
                .execute_request(command(&[b"HMSET", b"h", b"c", b"three"]))
                .unwrap()
                .1,
            Frame::simple_string("OK")
        );
    }

    #[test]
    fn hash_mutations_replay_and_keep_ttl() {
        let mut first = StateMachine::default();
        first.advance_logical_time(1_000);
        first
            .execute_request(command(&[b"HSET", b"h", b"field", b"value"]))
            .unwrap();
        first
            .execute_request(command(&[b"PEXPIRE", b"h", b"500"]))
            .unwrap();
        let (operation, response) = first
            .prepare_request(command(&[b"HSET", b"h", b"next", b"value2"]))
            .unwrap();
        assert_eq!(response, Frame::Integer(1));
        let operation = operation.unwrap();
        let encoded = bincode::serialize(&operation).unwrap();
        let decoded: Operation = bincode::deserialize(&encoded).unwrap();
        let mut second = first.clone();
        assert_eq!(
            second.apply(decoded),
            ApplyResult::Response(Frame::Integer(1))
        );
        assert_eq!(
            first.execute_request(command(&[b"PTTL", b"h"])).unwrap().1,
            Frame::Integer(500)
        );
        assert_eq!(
            second.execute_request(command(&[b"PTTL", b"h"])).unwrap().1,
            Frame::Integer(500)
        );
        assert_eq!(
            second
                .execute_request(command(&[b"HDEL", b"h", b"field", b"field"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );
        assert_eq!(
            second.execute_request(command(&[b"HLEN", b"h"])).unwrap().1,
            Frame::Integer(1)
        );
    }

    #[test]
    fn hash_commands_enforce_wrong_type_and_hsetnx_semantics() {
        let mut state = StateMachine::default();
        state
            .execute_request(command(&[b"SET", b"key", b"value"]))
            .unwrap();
        assert!(
            state
                .execute_request(command(&[b"HGET", b"key", b"field"]))
                .unwrap_err()
                .to_string()
                .contains("WRONGTYPE")
        );

        assert_eq!(
            state
                .execute_request(command(&[b"HSETNX", b"h", b"field", b"first"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"HSETNX", b"h", b"field", b"second"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"HGET", b"h", b"field"]))
                .unwrap()
                .1,
            Frame::bulk_string("first")
        );
    }

    #[test]
    fn list_commands_preserve_order_and_support_negative_indexes() {
        let mut state = StateMachine::default();
        assert_eq!(
            state
                .execute_request(command(&[b"LPUSH", b"list", b"a", b"b", b"c"]))
                .unwrap()
                .1,
            Frame::Integer(3)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"LRANGE", b"list", b"0", b"-1"]))
                .unwrap()
                .1,
            Frame::Array(vec![
                Frame::bulk_string("c"),
                Frame::bulk_string("b"),
                Frame::bulk_string("a"),
            ])
        );
        assert_eq!(
            state
                .execute_request(command(&[b"RPUSH", b"list", b"d", b"e"]))
                .unwrap()
                .1,
            Frame::Integer(5)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"LINDEX", b"list", b"-1"]))
                .unwrap()
                .1,
            Frame::bulk_string("e")
        );
        assert_eq!(
            state
                .execute_request(command(&[b"LLEN", b"list"]))
                .unwrap()
                .1,
            Frame::Integer(5)
        );
    }

    #[test]
    fn list_mutations_replay_keep_ttl_and_remove_empty_keys() {
        let mut first = StateMachine::default();
        first.advance_logical_time(1_000);
        first
            .execute_request(command(&[b"RPUSH", b"list", b"a", b"b", b"c"]))
            .unwrap();
        first
            .execute_request(command(&[b"PEXPIRE", b"list", b"500"]))
            .unwrap();

        let (operation, response) = first
            .prepare_request(command(&[b"LPOP", b"list", b"2"]))
            .unwrap();
        assert_eq!(
            response,
            Frame::Array(vec![Frame::bulk_string("a"), Frame::bulk_string("b")])
        );
        let encoded = bincode::serialize(&operation.clone().unwrap()).unwrap();
        let decoded: Operation = bincode::deserialize(&encoded).unwrap();
        let mut second = first.clone();
        assert_eq!(
            second.apply(decoded),
            ApplyResult::Response(Frame::Array(vec![
                Frame::bulk_string("a"),
                Frame::bulk_string("b")
            ]))
        );
        assert_eq!(
            second
                .execute_request(command(&[b"PTTL", b"list"]))
                .unwrap()
                .1,
            Frame::Integer(500)
        );

        assert_eq!(
            second
                .execute_request(command(&[b"RPOP", b"list"]))
                .unwrap()
                .1,
            Frame::bulk_string("c")
        );
        assert_eq!(
            second
                .execute_request(command(&[b"EXISTS", b"list"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
    }

    #[test]
    fn list_remove_set_trim_and_wrong_type_are_deterministic() {
        let mut state = StateMachine::default();
        state
            .execute_request(command(&[b"RPUSH", b"list", b"a", b"b", b"a", b"c", b"a"]))
            .unwrap();
        assert_eq!(
            state
                .execute_request(command(&[b"LREM", b"list", b"2", b"a"]))
                .unwrap()
                .1,
            Frame::Integer(2)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"LSET", b"list", b"-1", b"z"]))
                .unwrap()
                .1,
            Frame::simple_string("OK")
        );
        assert_eq!(
            state
                .execute_request(command(&[b"LTRIM", b"list", b"0", b"0"]))
                .unwrap()
                .1,
            Frame::simple_string("OK")
        );
        assert_eq!(
            state
                .execute_request(command(&[b"LRANGE", b"list", b"0", b"-1"]))
                .unwrap()
                .1,
            Frame::Array(vec![Frame::bulk_string("b")])
        );

        state
            .execute_request(command(&[b"SET", b"string", b"value"]))
            .unwrap();
        assert!(
            state
                .execute_request(command(&[b"LLEN", b"string"]))
                .unwrap_err()
                .to_string()
                .contains("WRONGTYPE")
        );
    }

    #[test]
    fn set_commands_are_deduplicated_and_keep_insertion_order() {
        let mut state = StateMachine::default();
        assert_eq!(
            state
                .execute_request(command(&[b"SADD", b"one", b"b", b"a", b"b"]))
                .unwrap()
                .1,
            Frame::Integer(2)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"SMEMBERS", b"one"]))
                .unwrap()
                .1,
            Frame::Set(vec![Frame::bulk_string("b"), Frame::bulk_string("a")])
        );
        assert_eq!(
            state
                .execute_request(command(&[b"SISMEMBER", b"one", b"a"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"SCARD", b"one"]))
                .unwrap()
                .1,
            Frame::Integer(2)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"SREM", b"one", b"b", b"b"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"SCARD", b"one"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );
    }

    #[test]
    fn spop_is_deterministic_across_replicas_and_matches_the_seed() {
        use crate::collections::{ArraySet, DeterministicRng};

        let build = || {
            let mut state = StateMachine::default();
            state
                .execute_request(command(&[b"SADD", b"s", b"a", b"b", b"c", b"d", b"e"]))
                .unwrap();
            state
        };
        let mut first = build();
        let mut second = build();

        // Both replicas resolve identical pops from the identical member
        // array plus the replicated (key, write_time) seed.
        for command_parts in [
            &[b"SPOP".as_slice(), b"s".as_slice()][..],
            &[b"SPOP".as_slice(), b"s".as_slice(), b"2".as_slice()][..],
        ] {
            let (left_operation, left) = first.execute_request(command(command_parts)).unwrap();
            let (right_operation, right) = second.execute_request(command(command_parts)).unwrap();
            assert_eq!(left, right);
            assert_eq!(left_operation, right_operation);
        }
        assert_eq!(
            first.execute_request(command(&[b"SCARD", b"s"])).unwrap().1,
            Frame::Integer(2)
        );

        // The choice is the documented seed applied to the live array. Each
        // SPOP reseeds from (key, write_time); nothing advanced the logical
        // clock here, so both commands draw with time 0.
        let mut replay = ArraySet::new();
        for member in [b"a", b"b", b"c", b"d", b"e"] {
            replay.insert(Bytes::copy_from_slice(member));
        }
        let mut rng = DeterministicRng::new(b"s", 0);
        let one = replay.swap_remove_at(rng.next_index(replay.len()));
        let mut rng = DeterministicRng::new(b"s", 0);
        let pop_two: Vec<Bytes> = (0..2)
            .map(|_| replay.swap_remove_at(rng.next_index(replay.len())))
            .collect();
        let mut third = build();
        assert_eq!(
            third.execute_request(command(&[b"SPOP", b"s"])).unwrap().1,
            Frame::BulkString(one)
        );
        assert_eq!(
            third
                .execute_request(command(&[b"SPOP", b"s", b"2"]))
                .unwrap()
                .1,
            Frame::Array(pop_two.clone().into_iter().map(Frame::BulkString).collect())
        );
        // In-place bookkeeping must stay exact: the incremental memory
        // delta has to equal a full recount.
        let mut recomputed = third.clone();
        recomputed.recompute_memory();
        assert_eq!(third.memory_usage(), recomputed.memory_usage());
        let remaining = replay.into_entries();
        assert_eq!(remaining.len(), 2);

        // SPOP beyond the set size drains it and deletes the key.
        assert_eq!(
            third
                .execute_request(command(&[b"SPOP", b"s", b"99"]))
                .unwrap()
                .1,
            Frame::Array(remaining.into_iter().map(Frame::BulkString).collect())
        );
        assert_eq!(
            third
                .execute_request(command(&[b"EXISTS", b"s"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
    }

    #[test]
    fn spop_handles_missing_keys_zero_counts_and_wrong_types() {
        let mut state = StateMachine::default();
        assert_eq!(
            state
                .execute_request(command(&[b"SPOP", b"missing"]))
                .unwrap()
                .1,
            Frame::Null
        );
        assert_eq!(
            state
                .execute_request(command(&[b"SPOP", b"missing", b"3"]))
                .unwrap()
                .1,
            Frame::Array(Vec::new())
        );
        state
            .execute_request(command(&[b"SADD", b"s", b"only"]))
            .unwrap();
        assert_eq!(
            state
                .execute_request(command(&[b"SPOP", b"s", b"0"]))
                .unwrap()
                .1,
            Frame::Array(Vec::new())
        );
        assert_eq!(
            state.execute_request(command(&[b"SCARD", b"s"])).unwrap().1,
            Frame::Integer(1)
        );
        state
            .execute_request(command(&[b"SET", b"str", b"v"]))
            .unwrap();
        let error = state
            .execute_request(command(&[b"SPOP", b"str"]))
            .unwrap_err();
        assert!(error.to_string().contains("WRONGTYPE"));
    }

    /// Every set/hash write now books memory incrementally in place; after
    /// each command the running counter must equal a full recount. Covers
    /// adds, overwrites, no-ops, removals, drains, INCRBY growth/shrink and
    /// TTL'd keys.
    #[test]
    fn set_and_hash_in_place_bookkeeping_matches_recounts() {
        let mut state = StateMachine::default();
        let check = |state: &mut StateMachine| {
            let mut recomputed = state.clone();
            recomputed.recompute_memory();
            assert_eq!(
                state.memory_usage(),
                recomputed.memory_usage(),
                "incremental memory drifted"
            );
        };
        let commands: [&[&[u8]]; 16] = [
            &[b"SADD", b"s", b"alpha", b"beta", b"gamma"],
            &[b"SADD", b"s", b"alpha", b"delta"],
            &[b"SADD", b"s", b"alpha"],
            &[b"SPOP", b"s"],
            &[b"SPOP", b"s", b"2"],
            &[b"SADD", b"s", b"epsilon", b"zeta"],
            &[b"SREM", b"s", b"missing", b"epsilon"],
            &[b"SADD", b"ttlset", b"x", b"y"],
            &[b"EXPIRE", b"ttlset", b"1000"],
            &[b"SADD", b"ttlset", b"z"],
            &[b"HSET", b"h", b"f1", b"one", b"f2", b"two"],
            &[b"HSET", b"h", b"f1", b"a-much-longer-value"],
            &[b"HSET", b"h", b"f1", b"x"],
            &[b"HSETNX", b"h", b"f1", b"ignored"],
            &[b"HINCRBY", b"h", b"counter", b"1000000"],
            &[b"HDEL", b"h", b"f1", b"counter"],
        ];
        for parts in commands {
            state.execute_request(command(parts)).unwrap();
            check(&mut state);
        }
        // Draining removes the entry entirely; memory must land back on the
        // remaining keys only.
        state
            .execute_request(command(&[b"SREM", b"s", b"beta", b"delta", b"zeta"]))
            .unwrap();
        check(&mut state);
        state
            .execute_request(command(&[b"HDEL", b"h", b"f2"]))
            .unwrap();
        check(&mut state);
        assert_eq!(
            state
                .execute_request(command(&[b"EXISTS", b"h"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
    }

    /// The in-place bookkeeping invariant for the remaining types: list,
    /// stream, sorted-set, bitmap and bloom writes must keep the
    /// incremental counter equal to a full recount.
    #[test]
    fn other_types_in_place_bookkeeping_matches_recounts() {
        let mut state = StateMachine::default();
        let check = |state: &mut StateMachine| {
            let mut recomputed = state.clone();
            recomputed.recompute_memory();
            assert_eq!(
                state.memory_usage(),
                recomputed.memory_usage(),
                "incremental memory drifted"
            );
        };
        let commands: [&[&[u8]]; 24] = [
            &[b"LPUSH", b"l", b"one", b"two", b"three"],
            &[b"RPUSH", b"l", b"four"],
            &[b"LPUSH", b"l", b"zero"],
            &[b"LPOP", b"l"],
            &[b"RPOP", b"l", b"2"],
            &[b"LREM", b"l", b"1", b"two"],
            &[b"LSET", b"l", b"0", b"a-much-longer-element"],
            &[b"LTRIM", b"l", b"0", b"0"],
            &[b"RPUSH", b"l", b"tail"],
            &[b"LTRIM", b"l", b"5", b"10"],
            &[b"XADD", b"s", b"*", b"f", b"v"],
            &[b"XADD", b"s", b"*", b"f", b"longer-value"],
            &[b"XDEL", b"s", b"1-1"],
            &[b"XTRIM", b"s", b"MAXLEN", b"0"],
            &[
                b"ZADD", b"z", b"1.5", b"alpha", b"-2", b"beta", b"1.5", b"gamma",
            ],
            &[b"ZINCRBY", b"z", b"10", b"beta"],
            &[b"ZADD", b"z", b"99", b"delta"],
            &[b"ZREM", b"z", b"alpha", b"missing"],
            &[b"SETBIT", b"bm", b"100", b"1"],
            &[b"SETBIT", b"bm", b"7", b"1"],
            &[b"SETBIT", b"bm", b"100", b"0"],
            &[b"SETBIT", b"bm", b"7", b"0"],
            &[b"BF.RESERVE", b"bf", b"0.01", b"1000"],
            &[b"BF.ADD", b"bf", b"item-one"],
        ];
        for parts in commands {
            state.execute_request(command(parts)).unwrap();
            check(&mut state);
        }
        // SETBIT cleared every bit: the key is still there, 13 zero
        // bytes long, and only its growth was ever charged.
        assert_eq!(
            state
                .execute_request(command(&[b"EXISTS", b"bm"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"STRLEN", b"bm"]))
                .unwrap()
                .1,
            Frame::Integer(13)
        );
        check(&mut state);
        state.execute_request(command(&[b"DEL", b"bm"])).unwrap();
        check(&mut state);
        // ZREM everything: zset drained
        state
            .execute_request(command(&[b"ZREM", b"z", b"beta", b"gamma", b"delta"]))
            .unwrap();
        assert_eq!(
            state
                .execute_request(command(&[b"EXISTS", b"z"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
        check(&mut state);
    }

    /// The failure mode that motivated the array-backed layout: a node that
    /// recovers from a snapshot must make the same deterministic sampling
    /// decisions as a node that replayed the whole log. If the serialized
    /// form forgot the member order (or the restore reordered it), the two
    /// replicas' arrays would diverge and SPOP would pop different members.
    #[test]
    fn snapshot_recovery_preserves_deterministic_sampling() {
        let mut live = StateMachine::default();
        live.advance_logical_time(10_000);
        for id in 0..40 {
            live.execute_request(command(&[b"SADD", b"s", format!("m{id}").as_bytes()]))
                .unwrap();
        }
        live.execute_request(command(&[b"SPOP", b"s", b"3"]))
            .unwrap();
        live.execute_request(command(&[b"SADD", b"s", b"forty-one"]))
            .unwrap();

        // Restore through the same serde path a snapshot recovery takes.
        let encoded = bincode::serialize(&live).unwrap();
        let mut restored: StateMachine = bincode::deserialize(&encoded).unwrap();
        restored.recompute_memory();
        restored.rebuild_expiry_wheel();
        let mut twin = live.clone();
        assert_eq!(restored, twin);

        let continuation = |state: &mut StateMachine| -> Vec<Frame> {
            let mut frames = Vec::new();
            let script: [&[&[u8]]; 5] = [
                &[b"SPOP", b"s", b"7"],
                &[b"SADD", b"s", b"forty-two"],
                &[b"SPOP", b"s"],
                &[b"SMEMBERS", b"s"],
                &[b"SPOP", b"s", b"99"],
            ];
            for parts in script {
                let parts: Vec<Bytes> = parts
                    .iter()
                    .map(|part| Bytes::copy_from_slice(part))
                    .collect();
                frames.push(state.execute_request(Request::Command(parts)).unwrap().1);
            }
            frames
        };
        let from_restored = continuation(&mut restored);
        let from_replayed = continuation(&mut twin);
        assert_eq!(
            from_restored, from_replayed,
            "snapshot recovery must not change any sampling decision"
        );
        assert_eq!(restored, twin);
        // The set is drained by the final SPOP 99; both agree the key is gone.
        assert_eq!(
            restored
                .execute_request(command(&[b"EXISTS", b"s"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
    }

    #[test]
    fn srandmember_samples_without_mutating() {
        let mut state = StateMachine::default();
        for member in ["a", "b", "c", "d"] {
            state
                .execute_request(command(&[b"SADD", b"s", member.as_bytes()]))
                .unwrap();
        }
        let Frame::BulkString(member) = state
            .execute_request(command(&[b"SRANDMEMBER", b"s"]))
            .unwrap()
            .1
        else {
            panic!("SRANDMEMBER without count must return one member");
        };
        assert!(matches!(member.as_ref(), b"a" | b"b" | b"c" | b"d"));
        assert_eq!(
            state.execute_request(command(&[b"SCARD", b"s"])).unwrap().1,
            Frame::Integer(4),
            "SRANDMEMBER must not mutate"
        );

        let (_, distinct) = state
            .execute_request(command(&[b"SRANDMEMBER", b"s", b"3"]))
            .unwrap();
        let Frame::Array(distinct) = distinct else {
            panic!("count form must reply with an array");
        };
        assert_eq!(distinct.len(), 3);
        let mut seen = std::collections::HashSet::new();
        for frame in distinct {
            let Frame::BulkString(member) = frame else {
                panic!("members must be bulk strings");
            };
            assert!(matches!(member.as_ref(), b"a" | b"b" | b"c" | b"d"));
            assert!(seen.insert(member), "positive count must be distinct");
        }

        let Frame::Array(with_repeats) = state
            .execute_request(command(&[b"SRANDMEMBER", b"s", b"-7"]))
            .unwrap()
            .1
        else {
            panic!("negative count must reply with an array");
        };
        assert_eq!(with_repeats.len(), 7);

        assert_eq!(
            state
                .execute_request(command(&[b"SRANDMEMBER", b"s", b"0"]))
                .unwrap()
                .1,
            Frame::Array(Vec::new())
        );
        assert_eq!(
            state
                .execute_request(command(&[b"SRANDMEMBER", b"missing"]))
                .unwrap()
                .1,
            Frame::Null
        );
        assert_eq!(
            state
                .execute_request(command(&[b"SRANDMEMBER", b"missing", b"3"]))
                .unwrap()
                .1,
            Frame::Array(Vec::new())
        );
        assert_eq!(
            state.execute_request(command(&[b"SCARD", b"s"])).unwrap().1,
            Frame::Integer(4)
        );
    }

    #[test]
    fn hrandfield_covers_count_forms_and_withvalues() {
        let mut state = StateMachine::default();
        state
            .execute_request(command(&[
                b"HSET", b"h", b"f1", b"v1", b"f2", b"v2", b"f3", b"v3",
            ]))
            .unwrap();
        let Frame::BulkString(field) = state
            .execute_request(command(&[b"HRANDFIELD", b"h"]))
            .unwrap()
            .1
        else {
            panic!("HRANDFIELD without count must return one field");
        };
        assert!(matches!(field.as_ref(), b"f1" | b"f2" | b"f3"));

        let Frame::Array(distinct) = state
            .execute_request(command(&[b"HRANDFIELD", b"h", b"2"]))
            .unwrap()
            .1
        else {
            panic!("count form must reply with an array");
        };
        assert_eq!(distinct.len(), 2);

        let Frame::Array(with_values) = state
            .execute_request(command(&[b"HRANDFIELD", b"h", b"-5", b"WITHVALUES"]))
            .unwrap()
            .1
        else {
            panic!("WITHVALUES must reply with an array");
        };
        assert_eq!(with_values.len(), 10, "flat field/value pairs");
        for pair in with_values.chunks_exact(2) {
            let (Frame::BulkString(field), Frame::BulkString(value)) = (&pair[0], &pair[1]) else {
                panic!("WITHVALUES pairs must be bulk strings");
            };
            let expected = match field.as_ref() {
                b"f1" => b"v1",
                b"f2" => b"v2",
                b"f3" => b"v3",
                _ => panic!("unknown field {field:?}"),
            };
            assert_eq!(value.as_ref(), expected);
        }

        assert_eq!(
            state
                .execute_request(command(&[b"HRANDFIELD", b"h", b"0"]))
                .unwrap()
                .1,
            Frame::Array(Vec::new())
        );
        assert_eq!(
            state
                .execute_request(command(&[b"HRANDFIELD", b"missing"]))
                .unwrap()
                .1,
            Frame::Null
        );
        assert_eq!(
            state
                .execute_request(command(&[b"HRANDFIELD", b"missing", b"3"]))
                .unwrap()
                .1,
            Frame::Array(Vec::new())
        );
        assert!(
            state
                .execute_request(command(&[b"HRANDFIELD", b"h", b"WITHVALUES"]))
                .is_err(),
            "WITHVALUES without a count is a syntax error"
        );
        assert_eq!(
            state.execute_request(command(&[b"HLEN", b"h"])).unwrap().1,
            Frame::Integer(3),
            "HRANDFIELD must not mutate"
        );
    }

    #[test]
    fn set_operations_replay_keep_ttl_and_compute_cross_key_results() {
        let mut first = StateMachine::default();
        first.advance_logical_time(1_000);
        first
            .execute_request(command(&[b"SADD", b"left", b"a", b"b", b"c"]))
            .unwrap();
        first
            .execute_request(command(&[b"SADD", b"right", b"b", b"c", b"d"]))
            .unwrap();
        first
            .execute_request(command(&[b"PEXPIRE", b"left", b"500"]))
            .unwrap();

        assert_eq!(
            first
                .execute_request(command(&[b"SDIFF", b"left", b"right"]))
                .unwrap()
                .1,
            Frame::Set(vec![Frame::bulk_string("a")])
        );
        assert_eq!(
            first
                .execute_request(command(&[b"SINTER", b"left", b"right"]))
                .unwrap()
                .1,
            Frame::Set(vec![Frame::bulk_string("b"), Frame::bulk_string("c")])
        );
        assert_eq!(
            first
                .execute_request(command(&[b"SUNION", b"left", b"right"]))
                .unwrap()
                .1,
            Frame::Set(vec![
                Frame::bulk_string("a"),
                Frame::bulk_string("b"),
                Frame::bulk_string("c"),
                Frame::bulk_string("d")
            ])
        );

        let (operation, response) = first
            .prepare_request(command(&[b"SADD", b"left", b"d"]))
            .unwrap();
        assert_eq!(response, Frame::Integer(1));
        let encoded = bincode::serialize(&operation.clone().unwrap()).unwrap();
        let decoded: Operation = bincode::deserialize(&encoded).unwrap();
        let mut second = first.clone();
        assert_eq!(
            second.apply(decoded),
            ApplyResult::Response(Frame::Integer(1))
        );
        assert_eq!(
            second
                .execute_request(command(&[b"PTTL", b"left"]))
                .unwrap()
                .1,
            Frame::Integer(500)
        );
    }

    #[test]
    fn set_commands_enforce_wrong_type_and_remove_empty_keys() {
        let mut state = StateMachine::default();
        state
            .execute_request(command(&[b"SET", b"string", b"value"]))
            .unwrap();
        assert!(
            state
                .execute_request(command(&[b"SADD", b"string", b"member"]))
                .unwrap_err()
                .to_string()
                .contains("WRONGTYPE")
        );

        state
            .execute_request(command(&[b"SADD", b"set", b"member"]))
            .unwrap();
        assert_eq!(
            state
                .execute_request(command(&[b"SREM", b"set", b"member"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"TYPE", b"set"]))
                .unwrap()
                .1,
            Frame::simple_string("none")
        );
    }

    #[test]
    fn sorted_set_commands_sort_by_score_then_member() {
        let mut state = StateMachine::default();
        // All three score/member pairs introduce new members, so ZADD must
        // report three additions even though alpha and updated share a score.
        assert_eq!(
            state
                .execute_request(command(&[
                    b"ZADD", b"ranking", b"2", b"beta", b"1", b"alpha", b"1", b"updated"
                ]))
                .unwrap()
                .1,
            Frame::Integer(3)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"ZRANGE", b"ranking", b"0", b"-1"]))
                .unwrap()
                .1,
            Frame::Array(vec![
                Frame::bulk_string("alpha"),
                Frame::bulk_string("updated"),
                Frame::bulk_string("beta"),
            ])
        );
        assert_eq!(
            state
                .execute_request(command(&[
                    b"ZRANGE",
                    b"ranking",
                    b"0",
                    b"-1",
                    b"WITHSCORES"
                ]))
                .unwrap()
                .1,
            Frame::Array(vec![
                Frame::bulk_string("alpha"),
                Frame::bulk_string("1"),
                Frame::bulk_string("updated"),
                Frame::bulk_string("1"),
                Frame::bulk_string("beta"),
                Frame::bulk_string("2"),
            ])
        );
        assert_eq!(
            state
                .execute_request(command(&[b"ZREVRANGE", b"ranking", b"0", b"1"]))
                .unwrap()
                .1,
            Frame::Array(vec![
                Frame::bulk_string("beta"),
                Frame::bulk_string("updated"),
            ])
        );
        assert_eq!(
            state
                .execute_request(command(&[b"ZRANK", b"ranking", b"updated"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"ZREVRANK", b"ranking", b"updated"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"ZSCORE", b"ranking", b"beta"]))
                .unwrap()
                .1,
            Frame::bulk_string("2")
        );
    }

    #[test]
    fn sorted_set_mutations_replay_keep_ttl_and_remove_empty_keys() {
        let mut first = StateMachine::default();
        first.advance_logical_time(1_000);
        first
            .execute_request(command(&[b"ZADD", b"ranking", b"1.5", b"member"]))
            .unwrap();
        first
            .execute_request(command(&[b"PEXPIRE", b"ranking", b"500"]))
            .unwrap();
        let (operation, response) = first
            .prepare_request(command(&[b"ZADD", b"ranking", b"3", b"other"]))
            .unwrap();
        assert_eq!(response, Frame::Integer(1));
        let encoded = bincode::serialize(&operation.clone().unwrap()).unwrap();
        let decoded: Operation = bincode::deserialize(&encoded).unwrap();
        let mut second = first.clone();
        assert_eq!(
            second.apply(decoded),
            ApplyResult::Response(Frame::Integer(1))
        );
        assert_eq!(
            second
                .execute_request(command(&[b"PTTL", b"ranking"]))
                .unwrap()
                .1,
            Frame::Integer(500)
        );
        assert_eq!(
            second
                .execute_request(command(&[b"ZREM", b"ranking", b"member", b"other"]))
                .unwrap()
                .1,
            Frame::Integer(2)
        );
        assert_eq!(
            second
                .execute_request(command(&[b"TYPE", b"ranking"]))
                .unwrap()
                .1,
            Frame::simple_string("none")
        );
    }

    #[test]
    fn sorted_set_commands_reject_invalid_scores_and_wrong_types() {
        let mut state = StateMachine::default();
        assert!(
            state
                .execute_request(command(&[b"ZADD", b"ranking", b"NaN", b"member"]))
                .is_err()
        );
        state
            .execute_request(command(&[b"SET", b"string", b"value"]))
            .unwrap();
        assert!(
            state
                .execute_request(command(&[b"ZCARD", b"string"]))
                .unwrap_err()
                .to_string()
                .contains("WRONGTYPE")
        );
    }

    #[test]
    fn prepare_request_does_not_mutate_state() {
        let mut state = StateMachine::default();
        state
            .execute_request(command(&[b"SET", b"a", b"one"]))
            .unwrap();
        let before = state.clone();

        let (operation, response) = state
            .prepare_request(command(&[b"DEL", b"a", b"a"]))
            .unwrap();

        assert_eq!(
            operation,
            Some(Operation::Delete {
                keys: vec![Bytes::from_static(b"a")],
            })
        );
        assert_eq!(response, Frame::Integer(1));
        assert_eq!(state, before);
    }

    #[test]
    fn client_request_id_replays_response_without_reapplying_operation() {
        let mut state = StateMachine::default();
        let first_request = command(&[b"SET", b"key", b"first"]);
        let (operation, response) = state
            .prepare_request_at_with_id_mut(first_request, 1_000, Some(7))
            .unwrap();
        assert_eq!(response, Frame::simple_string("OK"));
        state.apply(operation.expect("first request should produce an operation"));

        let (duplicate_operation, duplicate_response) = state
            .prepare_request_at_with_id_mut(command(&[b"SET", b"key", b"second"]), 2_000, Some(7))
            .unwrap();
        assert_eq!(duplicate_operation, None);
        assert_eq!(duplicate_response, Frame::simple_string("OK"));
        assert_eq!(
            state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
            Frame::bulk_string("first")
        );
    }

    #[test]
    fn client_request_results_survive_state_serialization() {
        let mut state = StateMachine::default();
        let (operation, _) = state
            .prepare_request_at_with_id_mut(command(&[b"SET", b"key", b"value"]), 1_000, Some(11))
            .unwrap();
        state.apply(operation.expect("request should produce an operation"));

        let encoded = bincode::serialize(&state).unwrap();
        let restored: StateMachine = bincode::deserialize(&encoded).unwrap();
        let mut restored = restored;
        let (operation, response) = restored
            .prepare_request_at_with_id_mut(command(&[b"SET", b"key", b"changed"]), 2_000, Some(11))
            .unwrap();
        assert_eq!(operation, None);
        assert_eq!(response, Frame::simple_string("OK"));
    }

    #[test]
    fn client_batch_preserves_order_errors_and_retry_responses() {
        let state = StateMachine::default();
        let ids = [1, 2, 3, 4, 5];
        let requests = [
            command(&[b"SET", b"counter", b"10"]),
            command(&[b"INCRBY", b"counter", b"2"]),
            command(&[b"INCRBY", b"counter", b"invalid"]),
            command(&[b"INCRBY", b"counter", b"3"]),
            command(&[b"SET", b"counter", b"ignored", b"NX"]),
        ];
        // Prepare is pure validation + wrapping: the live state stays
        // untouched, and the real responses come from apply.
        let live_before = state.clone();
        let operations = state
            .prepare_client_batch_with_ids(&ids, &requests, 1_000)
            .unwrap();
        assert_eq!(state, live_before);

        let mut replayed = StateMachine::default();
        let responses: Vec<_> = operations
            .iter()
            .cloned()
            .map(|operation| match replayed.apply(operation) {
                ApplyResult::Response(response) => response,
                ApplyResult::NoResponse => panic!("client batch item must have a response"),
            })
            .collect();
        assert_eq!(
            responses,
            vec![
                Frame::simple_string("OK"),
                Frame::Integer(12),
                Frame::error("ERR value is not an integer or out of range"),
                Frame::Integer(15),
                Frame::Null,
            ]
        );
        assert_eq!(
            replayed
                .prepare_request(command(&[b"GET", b"counter"]))
                .unwrap()
                .1,
            Frame::bulk_string("15")
        );

        // Idempotent retry with the same request IDs: the per-item response
        // cache must replay the original responses without re-executing.
        let retry_operations = replayed
            .prepare_client_batch_with_ids(&ids, &requests, 2_000)
            .unwrap();
        let retried: Vec<_> = retry_operations
            .into_iter()
            .map(|operation| match replayed.apply(operation) {
                ApplyResult::Response(response) => response,
                ApplyResult::NoResponse => panic!("client batch retry must have a response"),
            })
            .collect();
        assert_eq!(retried, responses, "cached responses replay identically");
        assert_eq!(
            replayed
                .prepare_request(command(&[b"GET", b"counter"]))
                .unwrap()
                .1,
            Frame::bulk_string("15"),
            "the retried batch must not re-execute"
        );
    }

    #[test]
    fn client_batch_preserves_set_get_previous_value() {
        let mut state = StateMachine::default();
        state
            .execute_request(command(&[b"SET", b"key", b"before"]))
            .unwrap();
        let operations = state
            .prepare_client_batch_with_ids(
                &[71],
                &[command(&[b"SET", b"key", b"after", b"GET"])],
                2_000,
            )
            .unwrap();
        let actual: Vec<_> = operations
            .into_iter()
            .map(|operation| match state.apply(operation) {
                ApplyResult::Response(response) => response,
                ApplyResult::NoResponse => panic!("SET GET batch item must respond"),
            })
            .collect();
        assert_eq!(actual, vec![Frame::bulk_string("before")]);
        assert_eq!(
            state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
            Frame::bulk_string("after")
        );
    }

    #[test]
    fn client_batch_evaluates_commands_at_their_actual_log_position() {
        let mut state = StateMachine::default();
        let (external_operation, _) = state
            .prepare_request_at_with_id_mut(command(&[b"SET", b"counter", b"5"]), 500, None)
            .unwrap();
        let external_operation = external_operation.expect("external SET must be logged");
        state.apply(external_operation.clone());

        // The batch's INCRBY responses are produced when the operations are
        // applied at their log position -- after the external write -- so
        // NX fails and INCRBY builds on the external value.
        let operations = state
            .prepare_client_batch_with_ids(
                &[21, 22],
                &[
                    command(&[b"SET", b"counter", b"one", b"NX"]),
                    command(&[b"INCRBY", b"counter", b"1"]),
                ],
                1_000,
            )
            .unwrap();

        let mut replayed = StateMachine::default();
        replayed.apply(external_operation);
        let responses: Vec<_> = operations
            .iter()
            .cloned()
            .map(|operation| match replayed.apply(operation) {
                ApplyResult::Response(response) => response,
                ApplyResult::NoResponse => panic!("client batch item must have a response"),
            })
            .collect();
        assert_eq!(responses, vec![Frame::Null, Frame::Integer(6)]);
        assert_eq!(
            replayed
                .prepare_request(command(&[b"GET", b"counter"]))
                .unwrap()
                .1,
            Frame::bulk_string("6")
        );

        for operation in &operations {
            assert!(matches!(
                replayed.apply(operation.clone()),
                ApplyResult::Response(_)
            ));
        }
        assert_eq!(
            replayed
                .prepare_request(command(&[b"GET", b"counter"]))
                .unwrap()
                .1,
            Frame::bulk_string("6")
        );
    }

    #[test]
    fn client_batch_oom_rejection_happens_at_apply_with_captured_limit() {
        let mut leader = StateMachine::default();
        leader.set_max_memory(Some(4));
        let operations = leader
            .prepare_client_batch_with_ids(
                &[10, 11, 12],
                &[
                    command(&[b"SET", b"a", b"x"]),
                    command(&[b"SET", b"b", b"y"]),
                    command(&[b"SET", b"c", b"z"]),
                ],
                1_000,
            )
            .unwrap();

        // The operation carries the leader's limit, so a follower without a
        // local limit still enforces the captured admission decision.
        let mut follower = StateMachine::default();
        follower.set_max_memory(None);
        let responses: Vec<_> = operations
            .iter()
            .map(|operation| match follower.apply(operation.clone()) {
                ApplyResult::Response(response) => response,
                ApplyResult::NoResponse => panic!("batch item must produce a response"),
            })
            .collect();
        assert_eq!(
            responses,
            vec![
                Frame::simple_string("OK"),
                Frame::simple_string("OK"),
                Frame::error("OOM command not allowed when used memory > 'maxmemory'"),
            ]
        );
        assert_eq!(follower.memory_usage(), 4);
        assert_eq!(follower.snapshot().len(), 2);
    }

    #[test]
    fn client_batch_uses_captured_admission_limits_on_each_replica() {
        let mut leader = StateMachine::default();
        leader.set_max_memory(Some(4));
        let request_parts: Vec<Vec<Vec<u8>>> = vec![
            vec![b"SET".to_vec(), b"a".to_vec(), b"x".to_vec()],
            vec![b"SET".to_vec(), b"b".to_vec(), b"y".to_vec()],
            vec![b"SET".to_vec(), b"c".to_vec(), b"z".to_vec()],
        ];
        let operations = leader
            .prepare_client_batch_with_ids(
                &[31, 32, 33],
                &request_parts
                    .iter()
                    .map(|parts| {
                        Request::Command(
                            parts
                                .iter()
                                .map(|part| Bytes::copy_from_slice(part))
                                .collect(),
                        )
                    })
                    .collect::<Vec<_>>(),
                1_000,
            )
            .unwrap();

        let mut follower = StateMachine::default();
        follower.set_max_memory(None);
        // The captured limit is enforced deterministically on every replica:
        // the third SET exceeds the leader's captured budget (2+2 bytes used,
        // 2 more would exceed 4) and is rejected with the OOM error even
        // though this replica has no local limit configured.
        let mut follower = StateMachine::default();
        follower.set_max_memory(None);
        let follower_responses: Vec<Frame> = operations
            .iter()
            .map(|operation| match follower.apply(operation.clone()) {
                ApplyResult::Response(response) => response,
                ApplyResult::NoResponse => panic!("batch item must produce a response"),
            })
            .collect();
        assert_eq!(
            follower_responses,
            vec![
                Frame::simple_string("OK"),
                Frame::simple_string("OK"),
                Frame::error("OOM command not allowed when used memory > 'maxmemory'"),
            ]
        );
        assert_eq!(follower.memory_usage(), 4);
    }

    #[test]
    fn client_batch_rejects_oversized_command_deterministically() {
        let oversized = command(&[b"SET", b"key", &vec![b'x'; 1_025]]);
        let requests = [oversized];
        let operations = StateMachine::default()
            .prepare_client_batch_with_limits(&[41], &requests, 1_000, None, 1_024)
            .unwrap();
        let mut replayed = StateMachine::default();
        assert_eq!(
            replayed.apply(operations.into_iter().next().unwrap()),
            ApplyResult::Response(Frame::error(
                "ERR client batch command exceeds the memory admission limit"
            ))
        );
        assert_eq!(replayed.memory_usage(), 0);
    }

    #[test]
    fn operations_round_trip_through_serialization() {
        let operations = [
            Operation::MultiSet {
                pairs: vec![
                    (Bytes::from_static(b"a"), Bytes::from_static(b"one")),
                    (Bytes::from_static(b"b"), Bytes::from_static(b"two")),
                ],
            },
            Operation::ClientBatch {
                request_id: 42,
                request: command(&[b"SET", b"c", b"three"]),
                write_time: 1_000,
                max_memory: Some(256),
                max_batch_memory: 1 + 1_024 * 4_096,
            },
        ];

        for operation in operations {
            let encoded = bincode::serialize(&operation).unwrap();
            let decoded: Operation = bincode::deserialize(&encoded).unwrap();
            assert_eq!(decoded, operation);

            let mut first = StateMachine::default();
            let mut second = StateMachine::default();
            first.apply(operation.clone());
            second.apply(decoded);
            assert_eq!(first, second);
        }
    }

    #[test]
    fn pexpire_and_pttl_use_replicated_logical_time() {
        let mut state = StateMachine::default();
        state.advance_logical_time(1_000);
        state
            .execute_request(command(&[b"SET", b"key", b"value", b"PX", b"500"]))
            .unwrap();

        assert_eq!(
            state
                .execute_request(command(&[b"PTTL", b"key"]))
                .unwrap()
                .1,
            Frame::Integer(500)
        );
        state.advance_logical_time(1_500);
        assert_eq!(
            state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
            Frame::Null
        );
        assert_eq!(
            state
                .execute_request(command(&[b"PTTL", b"key"]))
                .unwrap()
                .1,
            Frame::Integer(-2)
        );
    }

    #[test]
    fn persist_and_expire_return_redis_compatible_existence_results() {
        let mut state = StateMachine::default();
        assert_eq!(
            state
                .execute_request(command(&[b"PEXPIRE", b"missing", b"10"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
        state
            .execute_request(command(&[b"SET", b"key", b"value"]))
            .unwrap();
        assert_eq!(
            state
                .execute_request(command(&[b"PEXPIRE", b"key", b"100"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"PERSIST", b"key"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );
        assert_eq!(
            state
                .execute_request(command(&[b"PTTL", b"key"]))
                .unwrap()
                .1,
            Frame::Integer(-1)
        );
    }

    #[test]
    fn expired_keys_are_not_counted_or_deleted() {
        let mut state = StateMachine::default();
        state.advance_logical_time(10);
        state
            .execute_request(command(&[b"SET", b"key", b"value", b"PX", b"1"]))
            .unwrap();
        state.advance_logical_time(11);
        assert_eq!(
            state
                .execute_request(command(&[b"EXISTS", b"key"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
        assert_eq!(
            state.execute_request(command(&[b"DEL", b"key"])).unwrap().1,
            Frame::Integer(0)
        );
        assert_eq!(state.snapshot().len(), 0);
    }

    #[test]
    fn expire_and_ttl_follow_second_rounding_rules() {
        let mut state = StateMachine::default();
        state.advance_logical_time(1_000);
        state
            .execute_request(command(&[b"SET", b"key", b"value"]))
            .unwrap();
        assert_eq!(
            state
                .execute_request(command(&[b"EXPIRE", b"key", b"2"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );
        state.advance_logical_time(1_501);
        assert_eq!(
            state.execute_request(command(&[b"TTL", b"key"])).unwrap().1,
            Frame::Integer(1)
        );
        state.advance_logical_time(2_501);
        assert_eq!(
            state.execute_request(command(&[b"TTL", b"key"])).unwrap().1,
            Frame::Integer(0)
        );
    }

    #[test]
    fn non_positive_expire_ttl_expires_existing_key_immediately() {
        let mut state = StateMachine::default();
        state
            .execute_request(command(&[b"SET", b"key", b"value"]))
            .unwrap();
        let (operation, response) = state
            .execute_request(command(&[b"PEXPIRE", b"key", b"-1"]))
            .unwrap();
        assert_eq!(response, Frame::Integer(1));
        state.apply(operation.expect("PEXPIRE should produce an operation"));
        assert_eq!(
            state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
            Frame::Null
        );

        state
            .execute_request(command(&[b"SET", b"key", b"value"]))
            .unwrap();
        let (operation, response) = state
            .execute_request(command(&[b"EXPIRE", b"key", b"0"]))
            .unwrap();
        assert_eq!(response, Frame::Integer(1));
        state.apply(operation.expect("EXPIRE should produce an operation"));
        assert_eq!(
            state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
            Frame::Null
        );
    }

    #[test]
    fn stale_expiration_cleanup_cannot_delete_replaced_or_persisted_value() {
        let mut state = StateMachine::default();
        state.apply(Operation::SetWithExpiration {
            key: Bytes::from_static(b"key"),
            value: Bytes::from_static(b"old"),
            expire_at: Some(10),
            write_time: 0,
            only_if_exists: false,
            only_if_missing: false,
            keep_ttl: false,
            return_previous: false,
        });
        state.advance_logical_time(10);
        state.apply(Operation::Set {
            key: Bytes::from_static(b"key"),
            value: Bytes::from_static(b"new"),
        });
        // The wheel's stale timer (expire_at 10) must not unlink the
        // replaced value: the sweep's fire-time guard compares the entry's
        // current expire_at and drops the timer instead.
        state.apply(Operation::ExpireSweep { write_time: 10 });
        assert_eq!(
            state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
            Frame::BulkString(Bytes::from_static(b"new"))
        );

        state.apply(Operation::SetWithExpiration {
            key: Bytes::from_static(b"key"),
            value: Bytes::from_static(b"persistent"),
            expire_at: Some(20),
            write_time: 10,
            only_if_exists: false,
            only_if_missing: false,
            keep_ttl: false,
            return_previous: false,
        });
        state.apply(Operation::Persist {
            key: Bytes::from_static(b"key"),
            write_time: 10,
        });
        state.advance_logical_time(20);
        state.apply(Operation::ExpireSweep { write_time: 20 });
        assert_eq!(
            state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
            Frame::BulkString(Bytes::from_static(b"persistent"))
        );
        // Both stale timers are gone from the wheel, not just ignored.
        assert_eq!(state.expiry_timers(), 0);
        assert!(!state.expiration_due());
    }

    #[test]
    fn expiry_wheel_sweep_unlinks_due_keys_in_one_operation() {
        let mut state = StateMachine::default();
        // Ten keys sharing one TTL: a mass-expiration burst.
        for index in 0..10_u8 {
            let key = Bytes::from(format!("burst-{index}"));
            state.apply(Operation::SetWithExpiration {
                key,
                value: Bytes::from_static(b"v"),
                expire_at: Some(100),
                write_time: 0,
                only_if_exists: false,
                only_if_missing: false,
                keep_ttl: false,
                return_previous: false,
            });
        }
        state
            .execute_request(command(&[b"SET", b"survivor", b"v"]))
            .unwrap();
        assert!(!state.expiration_due(), "nothing due yet");
        state.advance_logical_time(100);
        assert!(state.expiration_due());
        // ONE replicated operation reclaims every due key.
        state.apply(Operation::ExpireSweep { write_time: 100 });
        for index in 0..10_u8 {
            let key = Bytes::from(format!("burst-{index}"));
            assert!(
                !state.values.contains_key(&key),
                "{key:?} should be unlinked"
            );
        }
        assert!(state.values.contains_key(&Bytes::from_static(b"survivor")));
        assert!(!state.expiration_due());
    }

    #[test]
    fn a_mass_expiry_is_reclaimed_a_slice_at_a_time() {
        let mut state = StateMachine::default();
        // Two slices and a bit, all due at the same instant.
        let keys = EXPIRY_SWEEP_SLICE * 2 + 500;
        for index in 0..keys {
            state.apply(Operation::SetWithExpiration {
                key: Bytes::from(format!("burst-{index}")),
                value: Bytes::from_static(b"v"),
                expire_at: Some(10),
                write_time: 0,
                only_if_exists: false,
                only_if_missing: false,
                keep_ttl: false,
                return_previous: false,
            });
        }
        state.advance_logical_time(20);
        // An apply holds the state machine, so one sweep takes only a slice:
        // what it looked at is gone afterwards and the rest stays due.
        state.apply(Operation::ExpireSweep { write_time: 20 });
        assert_eq!(state.values.len(), keys - EXPIRY_SWEEP_SLICE);
        assert!(state.expiration_due(), "the rest is still waiting");
        state.apply(Operation::ExpireSweep { write_time: 20 });
        assert_eq!(state.values.len(), 500);
        assert!(state.expiration_due());
        // The last slice empties the wheel and lets the clock arrive.
        state.apply(Operation::ExpireSweep { write_time: 20 });
        assert_eq!(state.values.len(), 0);
        assert_eq!(state.memory_usage(), 0);
        assert!(!state.expiration_due());
    }

    #[test]
    fn a_burst_on_the_last_tick_of_a_window_is_reclaimed_like_any_other() {
        let mut state = StateMachine::default();
        // All due on the last tick of a 256-tick window, and more than a
        // slice of them. They come down a level at the window's start,
        // which is also where the wheel's own slot is the one they land in.
        let window_start = 256_000;
        let keys = EXPIRY_SWEEP_SLICE + 500;
        for index in 0..keys {
            state.apply(Operation::SetWithExpiration {
                key: Bytes::from(format!("burst-{index}")),
                value: Bytes::from_static(b"v"),
                expire_at: Some(window_start + 255),
                write_time: window_start - 1,
                only_if_exists: false,
                only_if_missing: false,
                keep_ttl: false,
                return_previous: false,
            });
        }
        assert_eq!(state.expiry_timers(), keys);
        state.advance_logical_time(window_start + 300);
        // The worker sweeps again for as long as the wheel says something
        // is due.
        let mut sweeps = 0;
        while state.expiration_due() {
            state.apply(Operation::ExpireSweep {
                write_time: window_start + 300,
            });
            sweeps += 1;
            assert!(
                sweeps < 10,
                "{} keys left after {sweeps} sweeps",
                state.values.len()
            );
        }
        assert_eq!(state.values.len(), 0);
        assert_eq!(state.memory_usage(), 0);
        assert_eq!(state.expiry_timers(), 0);
    }

    #[test]
    fn set_conditions_and_keep_ttl_are_deterministic() {
        let mut state = StateMachine::default();
        state.advance_logical_time(1_000);
        assert_eq!(
            state
                .execute_request(command(&[b"SET", b"key", b"one", b"NX"]))
                .unwrap()
                .1,
            Frame::simple_string("OK")
        );
        assert_eq!(
            state
                .execute_request(command(&[b"SET", b"key", b"two", b"NX"]))
                .unwrap()
                .1,
            Frame::Null
        );
        state
            .execute_request(command(&[b"SET", b"key", b"two", b"PX", b"1000"]))
            .unwrap();
        state
            .execute_request(command(&[b"SET", b"key", b"three", b"KEEPTTL"]))
            .unwrap();
        assert_eq!(
            state
                .execute_request(command(&[b"PTTL", b"key"]))
                .unwrap()
                .1,
            Frame::Integer(1_000)
        );
    }

    #[test]
    fn set_rejects_zero_and_conflicting_options() {
        let mut state = StateMachine::default();
        assert!(
            state
                .execute_request(command(&[b"SET", b"key", b"value", b"PX", b"0"]))
                .is_err()
        );
        assert!(
            state
                .execute_request(command(&[b"SET", b"key", b"value", b"NX", b"XX"]))
                .is_err()
        );
        assert!(
            state
                .execute_request(command(&[b"SET", b"key", b"value", b"EX", b"0"]))
                .is_err()
        );
        assert!(
            state
                .execute_request(command(&[
                    b"SET", b"key", b"value", b"PX", b"100", b"EXAT", b"200"
                ]))
                .is_err()
        );
    }

    #[test]
    fn transaction_queues_commands_and_runs_them_in_order_at_apply() {
        let state = StateMachine::default();
        let requests = vec![
            command(&[b"SET", b"key", b"value", b"PX", b"1000"]),
            command(&[b"PERSIST", b"key"]),
        ];
        let (operation, _) = state.prepare_transaction(&requests, 1_000).unwrap();
        // Preparing wraps and orders the commands; nothing has run yet.
        assert!(matches!(
            operation,
            Operation::Transaction {
                ref operations,
                write_time: 1_000,
                ..
            } if operations.len() == 2
                && matches!(&operations[0], Operation::Request { request }
                    if request == &requests[0])
                && matches!(&operations[1], Operation::Request { request }
                    if request == &requests[1])
        ));
        assert_eq!(state.logical_time(), 0);

        // Every replica executes the queue at the entry's log position, so
        // the second command sees the first one's effect.
        let mut replica = StateMachine::default();
        assert_eq!(
            replica.apply(operation),
            ApplyResult::Response(Frame::Array(vec![
                Frame::simple_string("OK"),
                Frame::Integer(1),
            ]))
        );
        assert_eq!(replica.logical_time(), 1_000);
        assert_eq!(
            replica
                .execute_request(command(&[b"PTTL", b"key"]))
                .unwrap()
                .1,
            Frame::Integer(-1)
        );
    }

    #[test]
    fn transaction_runs_reads_and_no_ops_and_collects_errors_per_element() {
        let mut state = StateMachine::default();
        let _ = state
            .execute_request(command(&[b"RPUSH", b"queue", b"job"]))
            .unwrap();
        // A read, a pop that empties the list, a failing command and two
        // more writes: the error is one element, the rest still run.
        let requests = vec![
            command(&[b"LLEN", b"queue"]),
            command(&[b"LPOP", b"queue"]),
            command(&[b"LPOP", b"queue"]),
            command(&[b"INCR", b"counter"]),
            command(&[b"HSET", b"counter", b"f", b"v"]),
            command(&[b"RPUSH", b"done", b"1"]),
            command(&[b"GET", b"counter"]),
            command(&[b"PING"]),
        ];
        let (operation, _) = state.prepare_transaction(&requests, 1_000).unwrap();
        assert_eq!(
            state.apply(operation),
            ApplyResult::Response(Frame::Array(vec![
                Frame::Integer(1),
                Frame::bulk_string("job"),
                Frame::Null,
                Frame::Integer(1),
                Frame::error("WRONGTYPE Operation against a key holding the wrong kind of value"),
                Frame::Integer(1),
                Frame::bulk_string("1"),
                Frame::simple_string("PONG"),
            ]))
        );
        assert_eq!(
            state
                .execute_request(command(&[b"EXISTS", b"queue"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
    }

    #[test]
    fn transaction_operation_round_trips_through_serialization() {
        let operation = Operation::Transaction {
            operations: vec![
                Operation::Set {
                    key: Bytes::from_static(b"key"),
                    value: Bytes::from_static(b"value"),
                },
                Operation::Persist {
                    key: Bytes::from_static(b"key"),
                    write_time: 1_000,
                },
            ],
            write_time: 1_000,
            watch_expectations: Vec::new(),
        };
        let encoded = bincode::serialize(&operation).unwrap();
        let decoded: Operation = bincode::deserialize(&encoded).unwrap();
        assert_eq!(decoded, operation);
    }

    #[test]
    fn set_get_returns_previous_value_and_absolute_expiration_is_deterministic() {
        let mut state = StateMachine::default();
        state.advance_logical_time(1_000_000);
        assert_eq!(
            state
                .execute_request(command(&[b"SET", b"key", b"one", b"PXAT", b"1000500"]))
                .unwrap()
                .1,
            Frame::simple_string("OK")
        );
        let (operation, response) = state
            .execute_request(command(&[b"SET", b"key", b"two", b"GET"]))
            .unwrap();
        assert_eq!(response, Frame::BulkString(Bytes::from_static(b"one")));
        state.apply(operation.expect("SET GET should produce an operation"));
        assert_eq!(
            state.execute_request(command(&[b"GET", b"key"])).unwrap().1,
            Frame::BulkString(Bytes::from_static(b"two"))
        );
        assert_eq!(
            state
                .execute_request(command(&[b"PTTL", b"key"]))
                .unwrap()
                .1,
            Frame::Integer(-1)
        );

        state
            .execute_request(command(&[b"SET", b"key", b"three", b"EXAT", b"1002"]))
            .unwrap();
        assert_eq!(
            state
                .execute_request(command(&[b"PTTL", b"key"]))
                .unwrap()
                .1,
            Frame::Integer(2_000)
        );
    }

    #[tokio::test]
    async fn apply_throughput_microbenchmark_400k_hot_state() {
        let mut state = StateMachine::default();
        // Hot state: 400k keys, matching the cluster benchmark working set.
        for index in 0..400_000u64 {
            let _ = state.apply(Operation::Set {
                key: Bytes::from(format!("preload-key-{index}")),
                value: Bytes::from(format!("value-{index}")),
            });
        }
        let rounds = 100_000u64;
        let started = std::time::Instant::now();
        for index in 0..rounds {
            let _ = state.apply(Operation::Set {
                key: Bytes::from(format!("benchmark-key-{}", index % 400_000)),
                value: Bytes::from_static(b"xxxxxxxxxxxxxxxx"),
            });
        }
        let elapsed = started.elapsed();
        println!(
            "APPLY-BENCH: {rounds} sets on 400k-key state in {elapsed:?} ({:.0} ops/s, {:.1}us/op)",
            rounds as f64 / elapsed.as_secs_f64(),
            elapsed.as_micros() as f64 / rounds as f64
        );
    }

    #[test]
    fn malformed_commands_are_rejected_before_they_can_panic_apply() {
        // A short SET used to index past its arguments inside apply, on
        // every replica, because the batch path re-prepares at apply.
        let mut state = StateMachine::default();
        let short = command(&[b"SET", b"key"]);
        assert_eq!(
            state
                .prepare_request_inner(short.clone())
                .unwrap_err()
                .to_string(),
            "ERR wrong number of arguments for 'set' command"
        );
        let response = state.apply(Operation::ClientBatch {
            request_id: 7,
            request: short,
            write_time: 1,
            max_memory: None,
            max_batch_memory: u64::MAX,
        });
        assert_eq!(
            response,
            ApplyResult::Response(Frame::error(
                "ERR wrong number of arguments for 'set' command"
            ))
        );
        assert_eq!(
            state
                .prepare_request_inner(command(&[b"GET", b"a", b"b"]))
                .unwrap_err()
                .to_string(),
            "ERR wrong number of arguments for 'get' command"
        );
        assert_eq!(
            state
                .prepare_request_inner(command(&[b"NOPE"]))
                .unwrap_err()
                .to_string(),
            "ERR unknown command 'NOPE'"
        );
    }

    #[test]
    fn allocations_sized_by_client_arguments_are_bounded() {
        let mut state = StateMachine::default();
        // One command must not be able to ask for gigabytes at apply.
        for request in [
            command(&[b"SETBIT", b"k", b"4294967296", b"1"]),
            command(&[b"GETBIT", b"k", b"18446744073709551615"]),
        ] {
            assert_eq!(
                state
                    .prepare_request_inner(request)
                    .unwrap_err()
                    .to_string(),
                "ERR bit offset is not an integer or out of range"
            );
        }
        assert_eq!(
            state
                .prepare_request_inner(command(&[b"BF.RESERVE", b"k", b"0.01", b"1073741825"]))
                .unwrap_err()
                .to_string(),
            "ERR capacity must be in the range [1, 1073741824]"
        );
        assert!(
            state
                .prepare_request_inner(command(&[b"BF.RESERVE", b"k", b"0.01", b"1073741824"]))
                .is_ok()
        );
        for request in [
            command(&[b"SRANDMEMBER", b"k", b"-1000001"]),
            command(&[b"HRANDFIELD", b"k", b"-9223372036854775808"]),
        ] {
            state
                .execute_request(command(&[b"SET", b"k", b"v"]))
                .unwrap();
            assert_eq!(
                state
                    .prepare_request_inner(request)
                    .unwrap_err()
                    .to_string(),
                "WRONGTYPE Operation against a key holding the wrong kind of value"
            );
        }
        state
            .execute_request(command(&[b"DEL", b"k", b"s", b"h"]))
            .unwrap();
        state
            .execute_request(command(&[b"SADD", b"s", b"a"]))
            .unwrap();
        state
            .execute_request(command(&[b"HSET", b"h", b"f", b"v"]))
            .unwrap();
        for request in [
            command(&[b"SRANDMEMBER", b"s", b"-1000001"]),
            command(&[b"HRANDFIELD", b"h", b"-9223372036854775808"]),
        ] {
            assert_eq!(
                state
                    .prepare_request_inner(request)
                    .unwrap_err()
                    .to_string(),
                "ERR value is out of range, must be positive"
            );
        }
        // BITCOUNT with a range on a missing key is zero, not a slice panic.
        assert_eq!(
            state
                .prepare_request_inner(command(&[b"BITCOUNT", b"missing", b"0", b"1"]))
                .unwrap()
                .1,
            Frame::Integer(0)
        );
    }

    #[test]
    fn xadd_reports_an_exhausted_sequence_instead_of_overflowing() {
        let mut state = StateMachine::default();
        state.apply(Operation::AdvanceTime { write_time: 5 });
        state
            .execute_request(command(&[
                b"XADD",
                b"s",
                b"5-18446744073709551615",
                b"f",
                b"v",
            ]))
            .unwrap();
        let exhausted = command(&[b"XADD", b"s", b"*", b"f", b"v"]);
        assert_eq!(
            state
                .prepare_request_inner(exhausted.clone())
                .unwrap_err()
                .to_string(),
            "ERR The stream has exhausted the last possible ID for the current millisecond"
        );
        assert_eq!(
            state.apply(Operation::ClientBatch {
                request_id: 9,
                request: exhausted,
                write_time: 5,
                max_memory: None,
                max_batch_memory: u64::MAX,
            }),
            ApplyResult::Response(Frame::error(
                "ERR The stream has exhausted the last possible ID for the current millisecond"
            ))
        );
        // One millisecond later the sequence starts over.
        state.apply(Operation::AdvanceTime { write_time: 6 });
        assert_eq!(
            state
                .execute_request(command(&[b"XADD", b"s", b"*", b"f", b"v"]))
                .unwrap()
                .1,
            Frame::bulk_string("6-0")
        );
    }

    #[test]
    fn apply_sees_only_the_replicated_clock() {
        let mut leader = StateMachine::default();
        let mut follower = StateMachine::default();
        for state in [&mut leader, &mut follower] {
            state.apply(Operation::AdvanceTime { write_time: 1_000 });
            let _ = state.execute_request(command(&[b"SADD", b"s", b"a", b"b", b"c", b"d"]));
        }
        // The leader kept preparing after this entry was proposed, so its
        // own clock has moved on while the replicated clock has not.
        leader.advance_local_clock(1_500);
        let batch = |request_id, request| Operation::ClientBatch {
            request_id,
            request,
            write_time: 1_000,
            max_memory: None,
            max_batch_memory: u64::MAX,
        };
        // Every result below is derived from the clock: a relative TTL, the
        // SPOP seed, an XADD auto-ID and a relative EXPIRE.
        for (request_id, request) in [
            (1, command(&[b"SET", b"k", b"v", b"EX", b"10"])),
            (2, command(&[b"SPOP", b"s", b"2"])),
            (3, command(&[b"XADD", b"stream", b"*", b"f", b"v"])),
            (4, command(&[b"EXPIRE", b"s", b"5"])),
        ] {
            assert_eq!(
                leader.apply(batch(request_id, request.clone())),
                follower.apply(batch(request_id, request)),
                "replicas computed different results"
            );
        }
        assert_eq!(follower.logical_time, 1_000);
        // Same stored data, TTLs and versions on both.
        let mut normalized = leader.clone();
        normalized.logical_time = follower.logical_time;
        assert_eq!(normalized, follower);
        // The leader's own clock survives the apply.
        assert_eq!(leader.logical_time, 1_500);
        assert_eq!(leader.replicated_time, 1_000);
    }

    #[test]
    fn apply_time_expiry_checks_use_the_replicated_clock() {
        let mut leader = StateMachine::default();
        let mut follower = StateMachine::default();
        for state in [&mut leader, &mut follower] {
            state.apply(Operation::AdvanceTime { write_time: 1_000 });
            let _ = state.execute_request(command(&[b"SET", b"k", b"v", b"EX", b"1"]));
        }
        // The leader alone believes the key has expired. An operation with
        // no clock of its own must not resurrect the key on one replica and
        // append to it on another.
        leader.advance_local_clock(2_500);
        let append = || Operation::Append {
            key: Bytes::from_static(b"k"),
            suffix: Bytes::from_static(b"-more"),
        };
        assert_eq!(leader.apply(append()), follower.apply(append()));
        assert_eq!(
            leader
                .prepare_request_inner(command(&[b"GET", b"k"]))
                .unwrap()
                .1,
            Frame::Null,
            "the leader's own clock still hides the expired key from reads"
        );
        let mut normalized = leader.clone();
        normalized.logical_time = follower.logical_time;
        assert_eq!(normalized, follower);
    }

    fn memory_of(key: &[u8]) -> u64 {
        // Size the state charges for one plain string key of this name.
        let mut probe = StateMachine::default();
        let _ = probe.execute_request(command(&[b"SET", key, b"v"]));
        probe.memory_usage()
    }

    #[test]
    fn expire_arms_the_wheel_and_reclaims_the_key() {
        let mut state = StateMachine::default();
        for request in [
            command(&[b"SET", b"k", b"v"]),
            command(&[b"SET", b"plain", b"v"]),
            command(&[b"EXPIRE", b"k", b"1"]),
        ] {
            let _ = state.execute_request(request).unwrap();
        }
        // The deadline moved from "never" to a second out, so the wheel
        // must know about it or the key is never reclaimed.
        state.advance_logical_time(1_500);
        assert!(
            state.expiration_due(),
            "EXPIRE never armed the expiry wheel"
        );
        state.apply(Operation::ExpireSweep {
            write_time: state.logical_time,
        });
        assert!(!state.expiration_due());
        assert_eq!(state.memory_usage(), memory_of(b"plain"));
        assert_eq!(
            state
                .execute_request(command(&[b"GET", b"plain"]))
                .unwrap()
                .1,
            Frame::bulk_string("v")
        );

        // PERSIST leaves the key's timer in the wheel. The sweep that comes
        // across it drops the timer and leaves the key alone.
        let _ = state
            .execute_request(command(&[b"SET", b"later", b"v", b"EX", b"100"]))
            .unwrap();
        let _ = state
            .execute_request(command(&[b"PERSIST", b"later"]))
            .unwrap();
        assert_eq!(state.expiry_timers(), 1);
        state.advance_logical_time(1_000_000);
        assert!(
            state.expiration_due(),
            "the stale timer still asks for a sweep"
        );
        state.apply(Operation::ExpireSweep {
            write_time: state.logical_time,
        });
        assert!(!state.expiration_due());
        assert_eq!(state.expiry_timers(), 0);
        assert_eq!(
            state.memory_usage(),
            memory_of(b"plain") + memory_of(b"later")
        );
        assert_eq!(
            state
                .execute_request(command(&[b"GET", b"later"]))
                .unwrap()
                .1,
            Frame::bulk_string("v")
        );
    }

    #[test]
    fn a_refreshed_key_leaves_a_stale_timer_that_a_sweep_takes_out() {
        let mut state = StateMachine::default();
        state.apply(Operation::AdvanceTime { write_time: 1_000 });
        let set = |state: &mut StateMachine, seconds: &str| {
            let _ = state
                .execute_request(command(&[b"SET", b"k", b"v", b"EX", seconds.as_bytes()]))
                .unwrap();
        };
        set(&mut state, "10");
        set(&mut state, "3600");
        // Two timers for one key, and only the second is still the key's.
        assert_eq!(state.expiry_timers(), 2);

        // The first timer's time arrives. Nothing expires because of it, but
        // it is at the clock, so a sweep comes and takes it out.
        state.advance_logical_time(11_000);
        assert!(state.expiration_due());
        state.apply(Operation::ExpireSweep { write_time: 11_000 });
        assert_eq!(state.expiry_timers(), 1);
        assert!(!state.expiration_due());
        assert_eq!(
            state.execute_request(command(&[b"GET", b"k"])).unwrap().1,
            Frame::bulk_string("v")
        );
        assert_eq!(
            state.execute_request(command(&[b"PTTL", b"k"])).unwrap().1,
            Frame::Integer(3_590_000)
        );

        // The deadline the key still has fires as usual.
        state.advance_logical_time(3_601_000);
        assert!(state.expiration_due());
        state.apply(Operation::ExpireSweep {
            write_time: 3_601_000,
        });
        assert_eq!(state.expiry_timers(), 0);
        assert_eq!(
            state.execute_request(command(&[b"GET", b"k"])).unwrap().1,
            Frame::Null
        );
    }

    #[test]
    fn expire_flags_match_redis() {
        let mut state = StateMachine::default();
        let run = |state: &mut StateMachine, parts: &[&[u8]]| {
            state
                .execute_request(command(parts))
                .map(|(_, frame)| frame)
        };
        let _ = run(&mut state, &[b"SET", b"a", b"1"]).unwrap();
        let _ = run(&mut state, &[b"SET", b"b", b"1"]).unwrap();
        let _ = run(&mut state, &[b"SET", b"c", b"1"]).unwrap();
        let _ = run(&mut state, &[b"EXPIRE", b"b", b"100"]).unwrap();
        let _ = run(&mut state, &[b"EXPIRE", b"c", b"100"]).unwrap();

        // NX only arms a key without a TTL, XX only one with a TTL.
        assert_eq!(
            run(&mut state, &[b"EXPIRE", b"a", b"50", b"NX"]).unwrap(),
            Frame::Integer(1)
        );
        assert_eq!(
            run(&mut state, &[b"EXPIRE", b"a", b"50", b"NX"]).unwrap(),
            Frame::Integer(0)
        );
        assert_eq!(
            run(&mut state, &[b"EXPIRE", b"b", b"50", b"XX"]).unwrap(),
            Frame::Integer(1)
        );
        assert_eq!(
            run(&mut state, &[b"EXPIRE", b"a", b"5", b"XX"]).unwrap(),
            Frame::Integer(1)
        );

        // GT raises a deadline, LT lowers one.
        assert_eq!(
            run(&mut state, &[b"EXPIRE", b"c", b"50", b"GT"]).unwrap(),
            Frame::Integer(0)
        );
        assert_eq!(
            run(&mut state, &[b"EXPIRE", b"c", b"500", b"GT"]).unwrap(),
            Frame::Integer(1)
        );
        assert_eq!(
            run(&mut state, &[b"EXPIRE", b"c", b"500", b"LT"]).unwrap(),
            Frame::Integer(0)
        );
        assert_eq!(
            run(&mut state, &[b"EXPIRE", b"c", b"50", b"LT"]).unwrap(),
            Frame::Integer(1)
        );
        assert_eq!(
            run(&mut state, &[b"PTTL", b"c"]).unwrap(),
            Frame::Integer(50_000)
        );
        for (parts, message) in [
            (
                vec![
                    b"EXPIRE".to_vec(),
                    b"a".to_vec(),
                    b"5".to_vec(),
                    b"NX".to_vec(),
                    b"XX".to_vec(),
                ],
                "ERR NX and XX options at the same time are not compatible",
            ),
            (
                vec![
                    b"EXPIRE".to_vec(),
                    b"a".to_vec(),
                    b"5".to_vec(),
                    b"GT".to_vec(),
                    b"LT".to_vec(),
                ],
                "ERR GT and LT options at the same time are not compatible",
            ),
            (
                vec![
                    b"EXPIRE".to_vec(),
                    b"a".to_vec(),
                    b"5".to_vec(),
                    b"GT".to_vec(),
                    b"NX".to_vec(),
                ],
                "ERR GT, LT, and/or NX options at the same time are not compatible",
            ),
            (
                vec![
                    b"EXPIRE".to_vec(),
                    b"a".to_vec(),
                    b"5".to_vec(),
                    b"WAT".to_vec(),
                ],
                "ERR wrong number of arguments for 'expire' command",
            ),
            (
                vec![
                    b"EXPIRE".to_vec(),
                    b"a".to_vec(),
                    b"9223372036854775807".to_vec(),
                ],
                "ERR invalid expire time in 'expire' command",
            ),
        ] {
            let request =
                Request::Command(parts.iter().map(|p| Bytes::copy_from_slice(p)).collect());
            assert_eq!(
                state
                    .prepare_request_inner(request)
                    .unwrap_err()
                    .to_string(),
                message
            );
        }

        // A non-positive timeout, or an absolute one in the past, deletes.
        let _ = run(&mut state, &[b"SET", b"gone", b"v"]).unwrap();
        assert_eq!(
            run(&mut state, &[b"EXPIRE", b"gone", b"0"]).unwrap(),
            Frame::Integer(1)
        );
        assert_eq!(run(&mut state, &[b"GET", b"gone"]).unwrap(), Frame::Null);
        let _ = run(&mut state, &[b"SET", b"old", b"v"]).unwrap();
        // The state's clock sits at zero here, so 0 is already the past.
        assert_eq!(
            run(&mut state, &[b"EXPIREAT", b"old", b"0"]).unwrap(),
            Frame::Integer(1)
        );
        assert_eq!(run(&mut state, &[b"GET", b"old"]).unwrap(), Frame::Null);
        assert_eq!(
            run(&mut state, &[b"EXPIREAT", b"missing", b"1"]).unwrap(),
            Frame::Integer(0)
        );
    }

    #[test]
    fn expireat_takes_seconds_pexpireat_milliseconds() {
        // A real clock, not zero: 1,700,000 seconds after the epoch. With the
        // clock at zero a timestamp in seconds passes for a deadline in
        // milliseconds too, which is how EXPIREAT deleting every key it was
        // asked to keep got past the tests.
        let now = 1_700_000_000_000_u64;
        let mut state = StateMachine::default();
        state.apply(Operation::AdvanceTime { write_time: now });
        let run = |state: &mut StateMachine, parts: &[&[u8]]| {
            state
                .execute_request(command(parts))
                .map(|(_, frame)| frame)
        };

        // EXPIREAT: ten seconds out, written the way a client writes it.
        let _ = run(&mut state, &[b"SET", b"seconds", b"v"]).unwrap();
        assert_eq!(
            run(&mut state, &[b"EXPIREAT", b"seconds", b"1700000010"]).unwrap(),
            Frame::Integer(1)
        );
        assert_eq!(
            run(&mut state, &[b"TTL", b"seconds"]).unwrap(),
            Frame::Integer(10)
        );
        assert_eq!(
            run(&mut state, &[b"PTTL", b"seconds"]).unwrap(),
            Frame::Integer(10_000)
        );
        assert_eq!(
            run(&mut state, &[b"GET", b"seconds"]).unwrap(),
            Frame::bulk_string("v")
        );

        // PEXPIREAT: the same instant, in milliseconds.
        let _ = run(&mut state, &[b"SET", b"millis", b"v"]).unwrap();
        assert_eq!(
            run(&mut state, &[b"PEXPIREAT", b"millis", b"1700000010000"]).unwrap(),
            Frame::Integer(1)
        );
        assert_eq!(
            run(&mut state, &[b"TTL", b"millis"]).unwrap(),
            Frame::Integer(10)
        );

        // It moves a deadline that is already there.
        let _ = run(&mut state, &[b"SET", b"moved", b"v", b"EX", b"5"]).unwrap();
        assert_eq!(
            run(&mut state, &[b"EXPIREAT", b"moved", b"1700000060"]).unwrap(),
            Frame::Integer(1)
        );
        assert_eq!(
            run(&mut state, &[b"TTL", b"moved"]).unwrap(),
            Frame::Integer(60)
        );

        // GT and LT compare the new deadline with the old one.
        assert_eq!(
            run(&mut state, &[b"EXPIREAT", b"moved", b"1700000030", b"GT"]).unwrap(),
            Frame::Integer(0)
        );
        assert_eq!(
            run(&mut state, &[b"EXPIREAT", b"moved", b"1700000120", b"GT"]).unwrap(),
            Frame::Integer(1)
        );
        assert_eq!(
            run(&mut state, &[b"EXPIREAT", b"moved", b"1700000600", b"LT"]).unwrap(),
            Frame::Integer(0)
        );
        assert_eq!(
            run(&mut state, &[b"TTL", b"moved"]).unwrap(),
            Frame::Integer(120)
        );

        // A deadline in the past still deletes.
        let _ = run(&mut state, &[b"SET", b"gone", b"v"]).unwrap();
        assert_eq!(
            run(&mut state, &[b"EXPIREAT", b"gone", b"1699999995"]).unwrap(),
            Frame::Integer(1)
        );
        assert_eq!(run(&mut state, &[b"GET", b"gone"]).unwrap(), Frame::Null);

        // Too far out to be a deadline at all leaves the key alone.
        let request = Request::Command(vec![
            Bytes::copy_from_slice(b"EXPIREAT"),
            Bytes::copy_from_slice(b"seconds"),
            Bytes::copy_from_slice(b"9223372036854775807"),
        ]);
        assert_eq!(
            state
                .prepare_request_inner(request)
                .unwrap_err()
                .to_string(),
            "ERR invalid expire time in 'expireat' command"
        );
        assert_eq!(
            run(&mut state, &[b"TTL", b"seconds"]).unwrap(),
            Frame::Integer(10)
        );
    }

    #[test]
    fn watch_versions_never_repeat_and_expiry_counts_as_absent() {
        let mut state = StateMachine::default();
        let token = |state: &StateMachine, key: &[u8]| {
            state.key_versions(&[Bytes::copy_from_slice(key)])[0].1
        };
        let _ = state
            .execute_request(command(&[b"SET", b"k", b"a"]))
            .unwrap();
        let observed = token(&state, b"k");
        // Delete and recreate: a per-key counter restarting at 1 would hand
        // back the very version the client watched.
        let _ = state.execute_request(command(&[b"DEL", b"k"])).unwrap();
        assert_eq!(token(&state, b"k"), None);
        let _ = state
            .execute_request(command(&[b"SET", b"k", b"b"]))
            .unwrap();
        assert_ne!(token(&state, b"k"), observed);
        let stale = vec![(Bytes::from_static(b"k"), observed)];
        let (transaction, _) = state
            .prepare_transaction_with_id(
                &[command(&[b"SET", b"k", b"c"])],
                state.logical_time,
                None,
                stale.clone(),
            )
            .unwrap();
        assert_eq!(
            state.apply(transaction),
            ApplyResult::Response(Frame::NullArray)
        );

        // A TTL change is a modification too.
        let live = token(&state, b"k");
        let _ = state
            .execute_request(command(&[b"EXPIRE", b"k", b"100"]))
            .unwrap();
        assert_ne!(token(&state, b"k"), live);

        // An expired-but-unswept key is absent for WATCH, on both sides of
        // the check: a stale "present" token aborts, "absent" commits.
        let expired = token(&state, b"k");
        state.advance_logical_time(1_000_000);
        assert_eq!(token(&state, b"k"), None);
        let mut commit = |expectations: Vec<(Bytes, Option<u64>)>| {
            let (transaction, _) = state
                .prepare_transaction_with_id(
                    &[command(&[b"SET", b"fresh", b"v"])],
                    state.logical_time,
                    None,
                    expectations,
                )
                .unwrap();
            state.apply(transaction)
        };
        assert_eq!(
            commit(vec![(Bytes::from_static(b"k"), expired)]),
            ApplyResult::Response(Frame::NullArray)
        );
        assert_eq!(
            commit(vec![(Bytes::from_static(b"k"), None)]),
            ApplyResult::Response(Frame::Array(vec![Frame::simple_string("OK")]))
        );
    }

    #[test]
    fn reads_hide_expired_keys_on_the_wall_clock() {
        let mut state = StateMachine::default();
        state.apply(Operation::AdvanceTime { write_time: 1_000 });
        let _ = state
            .execute_request(command(&[b"SET", b"k", b"v", b"PX", b"100"]))
            .unwrap();
        // No replicated entry has carried a later time; the wall clock has
        // moved on anyway.
        state.observe_now(1_200);
        assert_eq!(state.logical_time, 1_000);
        assert_eq!(
            state.execute_request(command(&[b"GET", b"k"])).unwrap().1,
            Frame::Null,
            "an expired key must vanish from reads at once"
        );
        assert_eq!(
            state
                .prepare_request_inner(command(&[b"PTTL", b"k"]))
                .unwrap()
                .1,
            Frame::Integer(-2)
        );
        // Apply still judges by the replicated clock alone: at 1000 the
        // key has a second left, so the append lands on it.
        state.apply(Operation::Append {
            key: Bytes::from_static(b"k"),
            suffix: Bytes::from_static(b"x"),
        });
        let stored = state
            .values
            .get(Bytes::from_static(b"k").as_ref())
            .map(|entry| entry.value.clone());
        assert_eq!(stored, Some(Value::String(Bytes::from_static(b"vx"))));
    }
}
