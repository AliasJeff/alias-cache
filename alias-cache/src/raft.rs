//! OpenRaft type configuration and an in-memory storage vertical slice.

use crate::error::{Error, Result as CacheResult};
use crate::fsync::sync_parent;
use crate::protocol::{Frame, Request};
use crate::state_machine::{
    ApplyResult, ClientRequestId, Operation, StateMachine, batchable_write_has_bounded_response,
    is_replicated_write,
};
use crate::tasks::CriticalTasks;
use crate::tls::{PeerAcceptor, PeerConnector, PeerStream};
use bytes::{Buf, Bytes};
use futures_util::StreamExt;
use openraft::entry::RaftEntry;
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{Backoff, RPCOption};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, SnapshotResponse, StreamAppendResult, VoteRequest,
    VoteResponse,
};
use openraft::storage::{
    EntryResponder, IOFlushed, LogState, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine,
};
use openraft::{
    EntryPayload, OptionalSend, RaftLogReader, RaftNetworkFactory, RaftNetworkV2, RaftTypeConfig,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Debug;
use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::io;
use std::io::{Read, Write};
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, RwLock, Semaphore, watch};
use tokio::time::interval;
use tokio::time::timeout;

pub type NodeId = u64;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Node {
    pub addr: String,
}

impl Default for Node {
    fn default() -> Self {
        Self {
            addr: "mem://default".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum RaftRequest {
    Apply(Operation),
}

impl std::fmt::Display for RaftRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum RaftResponse {
    Applied(Frame),
    Noop,
}

static NEXT_CLIENT_REQUEST_ID: AtomicU64 = AtomicU64::new(1);

/// Admission control for client writes. Unbounded in-flight writes starve
/// the followers' heartbeat acknowledgements once they exceed apply/fsync
/// capacity: the leader's lease expires, leadership flaps, and every
/// redirected batch opens a fresh connection until the port space is
/// exhausted. The permit cap keeps the write queue bounded so the control
/// plane stays alive; clients beyond it simply wait (TCP backpressure)
/// instead of melting the cluster.
const CLIENT_WRITE_PERMIT_LIMIT: u32 = 16_384;
static CLIENT_WRITE_PERMITS: Semaphore = Semaphore::const_new(CLIENT_WRITE_PERMIT_LIMIT as usize);

/// How long a write waits for admission permits before shedding with an
/// explicit error. Overload must degrade to visible errors, not a silent
/// control-plane collapse.
const CLIENT_WRITE_ADMISSION_TIMEOUT: Duration = Duration::from_secs(5);

#[cfg(test)]
static NEXT_SNAPSHOT_ID: AtomicU64 = AtomicU64::new(1);

/// Node tag folded into every client request id. Ids are minted per
/// process from a timestamp and a counter, so without the tag two nodes
/// forwarding in the same millisecond could mint the same id and the
/// leader would answer the second request with the first one's cached
/// reply, never applying it.
static REQUEST_ID_NODE: AtomicU64 = AtomicU64::new(0);

/// Bits of request counter available per millisecond; the node tag takes
/// the rest of the low 64 bits.
const REQUEST_ID_COUNTER_BITS: u32 = 40;

pub fn set_request_id_node(node_id: NodeId) {
    REQUEST_ID_NODE.store(
        node_id & ((1 << (64 - REQUEST_ID_COUNTER_BITS)) - 1),
        Ordering::SeqCst,
    );
}

pub fn new_client_request_id() -> ClientRequestId {
    (u128::from(current_time_millis()) << 64)
        | (u128::from(REQUEST_ID_NODE.load(Ordering::Relaxed)) << REQUEST_ID_COUNTER_BITS)
        | u128::from(
            NEXT_CLIENT_REQUEST_ID.fetch_add(1, Ordering::Relaxed)
                & ((1_u64 << REQUEST_ID_COUNTER_BITS) - 1),
        )
}

/// Streams a blocked XREAD is waiting on, one generation counter per key.
/// Apply bumps the counter after an append and the waiting connection reads
/// again when it moves. Empty unless somebody is blocked.
static STREAM_WATCHERS: std::sync::Mutex<Option<HashMap<Bytes, watch::Sender<u64>>>> =
    std::sync::Mutex::new(None);

fn lock_stream_watchers()
-> std::sync::MutexGuard<'static, Option<HashMap<Bytes, watch::Sender<u64>>>> {
    STREAM_WATCHERS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Start watching a stream for appends. The receiver marks the counter
/// seen before the read that decides to wait, so an append landing
/// between that read and the wait is not lost.
pub(crate) fn watch_stream(key: &Bytes) -> watch::Receiver<u64> {
    lock_stream_watchers()
        .get_or_insert_with(HashMap::new)
        .entry(key.clone())
        .or_insert_with(|| watch::channel(0).0)
        .subscribe()
}

/// Wake every XREAD blocked on the stream. Runs on the raft core thread
/// right after apply: one lock and a hash lookup, nothing that can block.
fn wake_stream_waiters(key: &Bytes) {
    let mut watchers = lock_stream_watchers();
    let Some(sender) = watchers.as_mut().and_then(|watchers| watchers.get(key)) else {
        return;
    };
    if sender.receiver_count() > 0 {
        sender.send_modify(|generation| *generation = generation.wrapping_add(1));
    }
}

/// Forget the counter of a stream once nobody waits on it, so the registry
/// never outgrows the set of streams with a blocked reader.
pub(crate) fn unwatch_stream(key: &Bytes) {
    let mut watchers = lock_stream_watchers();
    let idle = watchers
        .as_ref()
        .and_then(|watchers| watchers.get(key))
        .is_some_and(|sender| sender.is_closed());
    if idle && let Some(watchers) = watchers.as_mut() {
        watchers.remove(key);
    }
}

openraft::declare_raft_types!(
    pub TypeConfig:
        D = RaftRequest,
        R = RaftResponse,
        NodeId = NodeId,
        Node = Node,
);

pub type Entry = <TypeConfig as RaftTypeConfig>::Entry;
pub type LogId = openraft::alias::LogIdOf<TypeConfig>;
pub type Vote = openraft::alias::VoteOf<TypeConfig>;
pub type StoredMembership = openraft::alias::StoredMembershipOf<TypeConfig>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum NetworkRequest {
    Append(AppendEntriesRequest<TypeConfig>),
    Vote(VoteRequest<TypeConfig>),
    PreVote(VoteRequest<TypeConfig>),
    Client {
        request_id: ClientRequestId,
        request: Request,
    },
    Transaction {
        request_id: ClientRequestId,
        requests: Vec<Request>,
        /// WATCH expectations observed where the client is connected. The
        /// leader checks them inside apply, so they must travel with the
        /// transaction: dropped here, a follower's EXEC would commit blind.
        watch_expectations: Vec<(Bytes, Option<u64>)>,
    },
    Snapshot {
        vote: Vote,
        snapshot: Vec<u8>,
        meta: openraft::SnapshotMeta<<TypeConfig as RaftTypeConfig>::LeaderId, NodeId, Node>,
    },
    SnapshotStart {
        vote: Vote,
        total_len: u64,
        checksum: u64,
        offset: u64,
        meta: openraft::SnapshotMeta<<TypeConfig as RaftTypeConfig>::LeaderId, NodeId, Node>,
    },
    ClientBatch {
        items: Vec<(ClientRequestId, Request)>,
    },
    /// A script, or a MULTI with scripts in it, for the leader to run: a
    /// follower has the script's reply and its effects both decided by the
    /// one node that can line them up with the log.
    Script(Box<crate::lua::ScriptPlan>),
    /// A run of reads a follower hands to the leader, which alone holds the
    /// lease a linearizable read stands on. The whole run goes in one
    /// request: one barrier and one round trip for all of them. Kept last,
    /// since the variants ride the wire as their position.
    Reads(Vec<Request>),
    /// Published messages in the order they were published on the sender,
    /// for the subscribers on the node they are sent to. What queued up while
    /// the last lot was on its way goes together. Kept last for the same
    /// reason.
    Publish(Vec<(Bytes, Bytes)>),
}

#[derive(Debug, Serialize, Deserialize)]
pub enum NetworkResponse {
    Append(Result<AppendEntriesResponse<TypeConfig>, String>),
    Vote(Result<VoteResponse<TypeConfig>, String>),
    Snapshot(Result<SnapshotResponse<TypeConfig>, String>),
    SnapshotResume(Result<u64, String>),
    Client(Result<Frame, String>),
    ClientBatch(Result<ClientBatchOutcome, String>),
    /// The replies to [`NetworkRequest::Reads`], in order; or why there are
    /// none, `MOVED <address>` first among them. Last for the same reason.
    Reads(Result<Vec<Frame>, String>),
    /// A published message was delivered to this node's subscribers.
    Published,
}

pub const NETWORK_MAX_FRAME: usize = 64 * 1024 * 1024;
pub const CLIENT_BATCH_MAX_ITEMS: usize = 1_024;

/// Idle ceiling for one streaming replication read/write. Deliberately
/// generous: a pipelined follower may legitimately take longer than openraft's
/// RPC budget (soft_ttl, 3/4 of the heartbeat interval) to answer a batch
/// under load, and a per-response timeout at that budget killed replication
/// streams in a loop on slow runners. Liveness is still bounded — a dead
/// follower fails the writer on TCP backpressure and the reader here.
const STREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(10);

/// How many AppendEntries RPCs one replication stream may have in flight.
/// Four covers ~4 round trips of flight; the sequential fallback this
/// replaces allowed exactly one.
const APPEND_PIPELINE_DEPTH: usize = 4;
pub const CLIENT_BATCH_MAX_BYTES: usize = 4 * 1024 * 1024;
const SNAPSHOT_CHUNK_SIZE: usize = 256 * 1024;
const NETWORK_MAX_SNAPSHOT_SIZE: u64 = 512 * 1024 * 1024;
const SNAPSHOT_CHECKSUM_OFFSET: u64 = 0xcbf29ce484222325;
const SNAPSHOT_CHECKSUM_PRIME: u64 = 0x100000001b3;
const RAFT_SNAPSHOT_PAYLOAD_VERSION: u16 = 4;
const RAFT_SNAPSHOT_FILE_MAGIC: [u8; 4] = *b"ARSS";
const RAFT_SNAPSHOT_FILE_VERSION: u16 = 1;
const RAFT_SNAPSHOT_FILE_HEADER_LEN: usize = 4 + 2 + 8;
const RAFT_SNAPSHOT_FILE_CHECKSUM_LEN: usize = 8;

fn snapshot_checksum(data: &[u8]) -> u64 {
    data.iter()
        .fold(SNAPSHOT_CHECKSUM_OFFSET, |checksum, byte| {
            (checksum ^ u64::from(*byte)).wrapping_mul(SNAPSHOT_CHECKSUM_PRIME)
        })
}

fn persist_raft_snapshot(path: &Path, snapshot: &StoredSnapshot) -> io::Result<()> {
    stage_raft_snapshot(path, snapshot)?;
    commit_raft_snapshot(path)
}

/// Write and fsync a snapshot's temporary file, whatever `temporary` names
/// it; nothing is visible until [`commit_raft_snapshot`].
fn write_snapshot_file(temporary: &Path, snapshot: &StoredSnapshot) -> io::Result<()> {
    let payload = bincode::serialize(snapshot).map_err(io::Error::other)?;
    let payload_len = u64::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "snapshot length overflows u64"))?;
    let mut record = Vec::with_capacity(
        RAFT_SNAPSHOT_FILE_HEADER_LEN + payload.len() + RAFT_SNAPSHOT_FILE_CHECKSUM_LEN,
    );
    record.extend_from_slice(&RAFT_SNAPSHOT_FILE_MAGIC);
    record.extend_from_slice(&RAFT_SNAPSHOT_FILE_VERSION.to_le_bytes());
    record.extend_from_slice(&payload_len.to_le_bytes());
    record.extend_from_slice(&payload);
    record.extend_from_slice(&snapshot_checksum(&record).to_le_bytes());

    if let Some(parent) = temporary.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(temporary)?;
    file.write_all(&record)?;
    file.sync_all()?;
    Ok(())
}

/// Stage a snapshot where [`commit_raft_snapshot`] will find it.
fn stage_raft_snapshot(path: &Path, snapshot: &StoredSnapshot) -> io::Result<()> {
    write_snapshot_file(&path.with_extension("tmp"), snapshot)
}

/// Make the staged snapshot the base, in one rename, and make the rename
/// itself durable.
fn commit_raft_snapshot(path: &Path) -> io::Result<()> {
    fs::rename(path.with_extension("tmp"), path)?;
    sync_parent(path)
}

/// Read and validate one persisted snapshot file, returning its raw bincode
/// payload without the framing header/checksum. Envelope builders reuse these
/// bytes directly so an incremental build never re-serializes the base.
fn read_snapshot_payload(mut file: File) -> io::Result<Vec<u8>> {
    let mut record = Vec::new();
    file.read_to_end(&mut record)?;
    if record.len() < RAFT_SNAPSHOT_FILE_HEADER_LEN + RAFT_SNAPSHOT_FILE_CHECKSUM_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "raft snapshot file is truncated",
        ));
    }
    if record[..4] != RAFT_SNAPSHOT_FILE_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "raft snapshot file magic is invalid",
        ));
    }
    if u16::from_le_bytes([record[4], record[5]]) != RAFT_SNAPSHOT_FILE_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "raft snapshot file version is unsupported",
        ));
    }
    let payload_len = u64::from_le_bytes(
        record[6..14]
            .try_into()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid snapshot length"))?,
    );
    let payload_len = usize::try_from(payload_len).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot length overflows usize",
        )
    })?;
    let expected_len = RAFT_SNAPSHOT_FILE_HEADER_LEN
        .checked_add(payload_len)
        .and_then(|length| length.checked_add(RAFT_SNAPSHOT_FILE_CHECKSUM_LEN))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "snapshot length overflows"))?;
    if record.len() != expected_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "raft snapshot file length does not match header",
        ));
    }
    let checksum_offset = RAFT_SNAPSHOT_FILE_HEADER_LEN + payload_len;
    let expected_checksum =
        u64::from_le_bytes(record[checksum_offset..].try_into().map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "invalid snapshot checksum")
        })?);
    if snapshot_checksum(&record[..checksum_offset]) != expected_checksum {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "raft snapshot file checksum mismatch",
        ));
    }
    Ok(record[RAFT_SNAPSHOT_FILE_HEADER_LEN..checksum_offset].to_vec())
}

#[derive(Debug, Serialize, Deserialize)]
struct RaftSnapshotPayload {
    version: u16,
    state: StateMachine,
    pending_operations: Vec<Operation>,
}

fn encode_raft_snapshot(
    state: &StateMachine,
    pending_operations: Vec<Operation>,
) -> io::Result<Vec<u8>> {
    bincode::serialize(&RaftSnapshotPayload {
        version: RAFT_SNAPSHOT_PAYLOAD_VERSION,
        state: state.clone(),
        pending_operations,
    })
    .map_err(io::Error::other)
}

fn decode_raft_snapshot(data: &[u8]) -> io::Result<(StateMachine, Vec<Operation>)> {
    let payload: RaftSnapshotPayload = bincode::deserialize(data).map_err(io::Error::other)?;
    if payload.version != RAFT_SNAPSHOT_PAYLOAD_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "unsupported raft snapshot payload version {}",
                payload.version
            ),
        ));
    }
    Ok((payload.state, payload.pending_operations))
}

/// Put back what a full build had taken off the next delta's way: in front
/// of everything applied since it took the mark, behind everything applied
/// before.
fn put_back_unwritten(inner: &mut MemState, taken: Vec<Operation>, settled: usize) {
    let at = settled.min(inner.pending_deltas.len());
    inner.pending_deltas.splice(at..at, taken);
}

/// Undo a full build that came to nothing: its entries go back, and the
/// state machine is free again.
fn release_failed_build(inner: &mut MemState, taken: Vec<Operation>, settled: usize) {
    put_back_unwritten(inner, taken, settled);
    inner.snapshot_state = SnapshotState::End;
}

fn delta_file_path(snapshot_path: &Path) -> PathBuf {
    snapshot_path.with_extension("deltas")
}

/// When this node last wrote its snapshot, the base or a delta record, in
/// Unix seconds; zero if it never has.
pub fn last_snapshot_seconds(data_dir: &Path) -> i64 {
    let base = data_dir.join("raft").join("snapshot");
    [base.clone(), delta_file_path(&base)]
        .into_iter()
        .filter_map(|path| std::fs::metadata(path).ok())
        .filter_map(|metadata| metadata.modified().ok())
        .max()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |passed| passed.as_secs() as i64)
}

fn remove_delta_file(snapshot_path: &Path) {
    let path = delta_file_path(snapshot_path);
    let _ = fs::remove_file(path);
}

fn encode_delta_record(segment: &DeltaSegment) -> io::Result<Vec<u8>> {
    let payload = bincode::serialize(segment).map_err(io::Error::other)?;
    let payload_len = u64::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "delta length overflows u64"))?;
    let mut record =
        Vec::with_capacity(RAFT_DELTA_HEADER_LEN + payload.len() + RAFT_DELTA_CHECKSUM_LEN);
    record.extend_from_slice(&RAFT_DELTA_FILE_MAGIC);
    record.extend_from_slice(&RAFT_DELTA_FILE_VERSION.to_le_bytes());
    record.extend_from_slice(&payload_len.to_le_bytes());
    record.extend_from_slice(&payload);
    record.extend_from_slice(&snapshot_checksum(&record).to_le_bytes());
    Ok(record)
}

/// Append one delta record and fsync it. The snapshot coverage point may only
/// advance after this returns, so a crash can never lose claimed coverage.
fn append_delta_record(path: &Path, segment: &DeltaSegment) -> io::Result<u64> {
    let record = encode_delta_record(segment)?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    file.write_all(&record)?;
    file.sync_all()?;
    Ok(record.len() as u64)
}

/// Scan delta records from the start of the file, stopping at the first
/// invalid magic, unsupported version, checksum mismatch, or truncated tail —
/// a torn append can only damage the tail, and everything before the last
/// valid record is durable. Records after a damaged one are unreachable by
/// construction (append-only), so stopping is lossless for covered state.
fn read_delta_records(mut file: File) -> io::Result<Vec<(DeltaSegment, u64)>> {
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let mut segments = Vec::new();
    let mut offset = 0usize;
    while bytes.len() - offset >= RAFT_DELTA_HEADER_LEN + RAFT_DELTA_CHECKSUM_LEN {
        if bytes[offset..offset + 4] != RAFT_DELTA_FILE_MAGIC {
            break;
        }
        if u16::from_le_bytes([bytes[offset + 4], bytes[offset + 5]]) != RAFT_DELTA_FILE_VERSION {
            break;
        }
        let payload_len = u64::from_le_bytes(
            bytes[offset + 6..offset + RAFT_DELTA_HEADER_LEN]
                .try_into()
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid delta length"))?,
        );
        let payload_len = usize::try_from(payload_len).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "delta length overflows usize")
        })?;
        let expected_len = RAFT_DELTA_HEADER_LEN
            .checked_add(payload_len)
            .and_then(|length| length.checked_add(RAFT_DELTA_CHECKSUM_LEN))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "delta length overflows"))?;
        if bytes.len() - offset < expected_len {
            break;
        }
        let checksum_offset = offset + RAFT_DELTA_HEADER_LEN + payload_len;
        let stored_checksum = u64::from_le_bytes(
            bytes[checksum_offset..checksum_offset + RAFT_DELTA_CHECKSUM_LEN]
                .try_into()
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "invalid delta checksum")
                })?,
        );
        if snapshot_checksum(&bytes[offset..checksum_offset]) != stored_checksum {
            break;
        }
        let segment: DeltaSegment =
            bincode::deserialize(&bytes[offset + RAFT_DELTA_HEADER_LEN..checksum_offset])
                .map_err(io::Error::other)?;
        if segment.version != RAFT_DELTA_FILE_VERSION {
            break;
        }
        offset += expected_len;
        segments.push((segment, expected_len as u64));
    }
    Ok(segments)
}

/// The files of a snapshot, opened together: a base and the records that
/// came after it. An open file stays what it was when it is renamed over or
/// removed, so a compaction that lands while these are read cannot take a
/// record away from between them.
struct SnapshotFiles {
    base: Option<File>,
    deltas: Option<File>,
}

impl SnapshotFiles {
    /// Open both. The caller holds the state lock, or is alone with the
    /// files: a compaction swaps them under that lock.
    fn open(snapshot_path: &Path) -> io::Result<Self> {
        let open = |path: &Path| match File::open(path) {
            Ok(file) => Ok(Some(file)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        };
        Ok(Self {
            base: open(snapshot_path)?,
            deltas: open(&delta_file_path(snapshot_path))?,
        })
    }

    /// The base as it was stored, and the records it does not hold yet.
    ///
    /// A record at or before the base's last log id was folded into it: a
    /// compaction renames the new base in first and drops the records after,
    /// so a crash in between leaves them in the file, and replaying them
    /// would apply every operation in them twice.
    fn read(self) -> io::Result<Option<(Vec<u8>, StoredSnapshot, DeltaRecords)>> {
        let Some(base) = self.base else {
            return Ok(None);
        };
        let payload = read_snapshot_payload(base)?;
        let stored: StoredSnapshot = bincode::deserialize(&payload).map_err(io::Error::other)?;
        let mut records = match self.deltas {
            Some(deltas) => read_delta_records(deltas)?,
            None => Vec::new(),
        };
        records.retain(|(segment, _)| segment.last_log_id > stored.last_log_id);
        Ok(Some((payload, stored, records)))
    }
}

/// Delta records in the order they were written, each with its size on disk.
type DeltaRecords = Vec<(DeltaSegment, u64)>;

const RAFT_SNAPSHOT_ENVELOPE_MAGIC: [u8; 4] = *b"ARSE";
const RAFT_SNAPSHOT_ENVELOPE_VERSION: u16 = 1;
const RAFT_SNAPSHOT_ENVELOPE_HEADER_LEN: usize = 4 + 2 + 8;
const RAFT_SNAPSHOT_ENVELOPE_CHECKSUM_LEN: usize = 8;

/// Assemble the incremental snapshot blob without touching the state machine:
/// the validated base payload bytes followed by the delta records up to
/// `upto`, wrapped in a checksummed envelope. This runs only when a snapshot
/// blob is actually needed (follower catch-up, startup install), never on a
/// build, so the steady-state snapshot cost is one small append.
///
/// `upto` is what the blob will be said to cover. A build appends its record
/// before it moves the coverage, so the file may already hold more; whoever
/// installs the blob is sent the log from `upto` on, and would apply that
/// record's operations a second time.
fn build_snapshot_envelope(files: SnapshotFiles, upto: Option<LogId>) -> io::Result<Vec<u8>> {
    // The envelope embeds the base file's raw payload bytes (a StoredSnapshot
    // serialization), copied as they are: the state inside them is not
    // decoded here. The decoder unwraps the wrapper at install/read time.
    let (base_payload, _, records) = files
        .read()?
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "raft snapshot base is missing"))?;
    let base_len = u64::try_from(base_payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "base length overflows u64"))?;
    let mut delta_bytes = Vec::new();
    for (segment, _) in records {
        if segment.last_log_id <= upto {
            delta_bytes.extend_from_slice(&encode_delta_record(&segment)?);
        }
    }
    let mut blob = Vec::with_capacity(
        RAFT_SNAPSHOT_ENVELOPE_HEADER_LEN
            + base_payload.len()
            + delta_bytes.len()
            + RAFT_SNAPSHOT_ENVELOPE_CHECKSUM_LEN,
    );
    blob.extend_from_slice(&RAFT_SNAPSHOT_ENVELOPE_MAGIC);
    blob.extend_from_slice(&RAFT_SNAPSHOT_ENVELOPE_VERSION.to_le_bytes());
    blob.extend_from_slice(&base_len.to_le_bytes());
    blob.extend_from_slice(&base_payload);
    blob.extend_from_slice(&delta_bytes);
    let checksum = snapshot_checksum(&blob);
    blob.extend_from_slice(&checksum.to_le_bytes());
    Ok(blob)
}

/// Decode a snapshot blob into state. Accepts the incremental envelope and
/// the legacy single full payload so old snapshot files keep loading.
fn decode_snapshot_blob(data: &[u8]) -> io::Result<(StateMachine, Vec<Operation>)> {
    if data.len() < RAFT_SNAPSHOT_ENVELOPE_HEADER_LEN + RAFT_SNAPSHOT_ENVELOPE_CHECKSUM_LEN
        || data[..4] != RAFT_SNAPSHOT_ENVELOPE_MAGIC
    {
        return decode_raft_snapshot(data);
    }
    if u16::from_le_bytes([data[4], data[5]]) != RAFT_SNAPSHOT_ENVELOPE_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unsupported raft snapshot envelope version",
        ));
    }
    let checksum_offset = data.len() - RAFT_SNAPSHOT_ENVELOPE_CHECKSUM_LEN;
    let expected_checksum =
        u64::from_le_bytes(data[checksum_offset..].try_into().map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "invalid envelope checksum")
        })?);
    if snapshot_checksum(&data[..checksum_offset]) != expected_checksum {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "raft snapshot envelope checksum mismatch",
        ));
    }
    let base_len = u64::from_le_bytes(
        data[6..RAFT_SNAPSHOT_ENVELOPE_HEADER_LEN]
            .try_into()
            .map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "invalid envelope base length")
            })?,
    );
    let base_len = usize::try_from(base_len).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "envelope base length overflows usize",
        )
    })?;
    let base_end = RAFT_SNAPSHOT_ENVELOPE_HEADER_LEN
        .checked_add(base_len)
        .ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "envelope base length overflows")
        })?;
    if base_end > checksum_offset {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "raft snapshot envelope base exceeds blob",
        ));
    }
    // The embedded base payload is a StoredSnapshot serialization; unwrap it
    // (a straight copy of the inner data) and decode the inner payload.
    let stored: StoredSnapshot =
        bincode::deserialize(&data[RAFT_SNAPSHOT_ENVELOPE_HEADER_LEN..base_end])
            .map_err(io::Error::other)?;
    let (mut state, pending_operations) = decode_raft_snapshot(&stored.data)?;
    for operation in &pending_operations {
        state.advance_logical_time(operation.write_time());
        let _ = state.apply(operation.clone());
    }
    let mut offset = base_end;
    while offset < checksum_offset {
        if checksum_offset - offset < RAFT_DELTA_HEADER_LEN + RAFT_DELTA_CHECKSUM_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "raft snapshot envelope delta is truncated",
            ));
        }
        if data[offset..offset + 4] != RAFT_DELTA_FILE_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "raft snapshot envelope delta magic is invalid",
            ));
        }
        if u16::from_le_bytes([data[offset + 4], data[offset + 5]]) != RAFT_DELTA_FILE_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unsupported raft snapshot delta version",
            ));
        }
        let payload_len = u64::from_le_bytes(
            data[offset + 6..offset + RAFT_DELTA_HEADER_LEN]
                .try_into()
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid delta length"))?,
        );
        let payload_len = usize::try_from(payload_len).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "delta length overflows usize")
        })?;
        let expected_len = RAFT_DELTA_HEADER_LEN
            .checked_add(payload_len)
            .and_then(|length| length.checked_add(RAFT_DELTA_CHECKSUM_LEN))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "delta length overflows"))?;
        if checksum_offset - offset < expected_len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "raft snapshot envelope delta is truncated",
            ));
        }
        let record_checksum_offset = offset + RAFT_DELTA_HEADER_LEN + payload_len;
        let stored_checksum = u64::from_le_bytes(
            data[record_checksum_offset..record_checksum_offset + RAFT_DELTA_CHECKSUM_LEN]
                .try_into()
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "invalid delta checksum")
                })?,
        );
        if snapshot_checksum(&data[offset..record_checksum_offset]) != stored_checksum {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "raft snapshot envelope delta checksum mismatch",
            ));
        }
        let segment: DeltaSegment =
            bincode::deserialize(&data[offset + RAFT_DELTA_HEADER_LEN..record_checksum_offset])
                .map_err(io::Error::other)?;
        if segment.version != RAFT_DELTA_FILE_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unsupported raft snapshot delta version",
            ));
        }
        for operation in &segment.operations {
            state.advance_logical_time(operation.write_time());
            let _ = state.apply(operation.clone());
        }
        offset += expected_len;
    }
    state.recompute_memory();
    state.rebuild_expiry_wheel();
    state.finish_recovery();
    Ok((state, Vec::new()))
}

#[derive(Debug, Default)]
pub struct LogStoreMetrics {
    append_calls: AtomicU64,
    appended_entries: AtomicU64,
    append_batch_entries_max: AtomicU64,
    sync_data_calls: AtomicU64,
    sync_data_nanos: AtomicU64,
    sync_data_nanos_max: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LogStoreMetricsSnapshot {
    pub append_calls: u64,
    pub appended_entries: u64,
    pub append_batch_entries_max: u64,
    pub sync_data_calls: u64,
    pub sync_data_nanos: u64,
    pub sync_data_nanos_max: u64,
}

impl LogStoreMetrics {
    pub fn snapshot(&self) -> LogStoreMetricsSnapshot {
        LogStoreMetricsSnapshot {
            append_calls: self.append_calls.load(Ordering::Relaxed),
            appended_entries: self.appended_entries.load(Ordering::Relaxed),
            append_batch_entries_max: self.append_batch_entries_max.load(Ordering::Relaxed),
            sync_data_calls: self.sync_data_calls.load(Ordering::Relaxed),
            sync_data_nanos: self.sync_data_nanos.load(Ordering::Relaxed),
            sync_data_nanos_max: self.sync_data_nanos_max.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn record_append(&self, entries: usize) {
        if entries == 0 {
            return;
        }
        self.append_calls.fetch_add(1, Ordering::Relaxed);
        self.appended_entries
            .fetch_add(entries as u64, Ordering::Relaxed);
        self.append_batch_entries_max
            .fetch_max(entries as u64, Ordering::Relaxed);
    }

    pub(crate) fn record_sync_data(&self, elapsed: Duration) {
        let elapsed_nanos = elapsed.as_nanos().min(u64::MAX as u128) as u64;
        self.sync_data_calls.fetch_add(1, Ordering::Relaxed);
        self.sync_data_nanos
            .fetch_add(elapsed_nanos, Ordering::Relaxed);
        self.sync_data_nanos_max
            .fetch_max(elapsed_nanos, Ordering::Relaxed);
    }
}

#[derive(Debug, Default)]
pub struct MemLogStore {
    inner: Arc<Mutex<MemLog>>,
}

#[derive(Debug, Default)]
struct MemLog {
    entries: Vec<Entry>,
    vote: Option<Vote>,
    last_purged_log_id: Option<LogId>,
    committed: Option<LogId>,
}

#[derive(Debug, Clone)]
pub struct MemLogReader {
    inner: Arc<Mutex<MemLog>>,
}

impl MemLogStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl MemLog {
    fn first_index(&self) -> u64 {
        self.entries
            .first()
            .map(|entry| entry.log_id.index)
            .unwrap_or_else(|| {
                self.last_purged_log_id
                    .map(|log_id| log_id.index + 1)
                    .unwrap_or(0)
            })
    }

    fn last_log_id(&self) -> Option<LogId> {
        self.entries
            .last()
            .map(|entry| entry.log_id)
            .or(self.last_purged_log_id)
    }
}

impl RaftLogReader<TypeConfig> for MemLogReader {
    async fn try_get_log_entries<RB>(&mut self, range: RB) -> Result<Vec<Entry>, io::Error>
    where
        RB: RangeBounds<u64> + Clone + Debug + OptionalSend,
    {
        let start = match range.start_bound() {
            Bound::Included(index) => *index,
            Bound::Excluded(index) => index.saturating_add(1),
            Bound::Unbounded => self.inner.lock().await.first_index(),
        };
        let end = match range.end_bound() {
            Bound::Included(index) => index.saturating_add(1),
            Bound::Excluded(index) => *index,
            Bound::Unbounded => u64::MAX,
        };

        let inner = self.inner.lock().await;
        Ok(inner
            .entries
            .iter()
            .filter(|entry| entry.log_id.index >= start && entry.log_id.index < end)
            .cloned()
            .collect())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote>, io::Error> {
        Ok(self.inner.lock().await.vote)
    }
}

impl RaftLogStorage<TypeConfig> for MemLogStore {
    type LogReader = MemLogReader;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, io::Error> {
        let inner = self.inner.lock().await;
        Ok(LogState {
            last_purged_log_id: inner.last_purged_log_id,
            last_log_id: inner.last_log_id(),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        MemLogReader {
            inner: Arc::clone(&self.inner),
        }
    }

    async fn save_vote(&mut self, vote: &Vote) -> Result<(), io::Error> {
        self.inner.lock().await.vote = Some(*vote);
        Ok(())
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<TypeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = Entry> + Send,
    {
        self.inner.lock().await.entries.extend(entries);
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> Result<(), io::Error> {
        if let Some(last_log_id) = last_log_id {
            self.inner
                .lock()
                .await
                .entries
                .retain(|entry| entry.log_id.index <= last_log_id.index);
        } else {
            self.inner.lock().await.entries.clear();
        }
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId) -> Result<(), io::Error> {
        let mut inner = self.inner.lock().await;
        inner
            .entries
            .retain(|entry| entry.log_id.index > log_id.index);
        inner.last_purged_log_id = Some(log_id);
        Ok(())
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> Result<(), io::Error> {
        self.inner.lock().await.committed = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogId>, io::Error> {
        Ok(self.inner.lock().await.committed)
    }
}

#[derive(Debug, Clone, Default)]
pub struct MemStateMachine {
    // Reads dominate cache workloads: the state lock is a RwLock so lease
    // reads prepare concurrently (shared-read, exclusive-write) and
    // only apply/snapshot transitions take the write guard.
    inner: Arc<RwLock<MemState>>,
    snapshot_path: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
enum SnapshotState {
    #[default]
    End,
    Start,
    Tail,
    /// An install is on its way in. It sets this before it touches a file,
    /// and no build starts or lands until it is through.
    Installing,
}

/// Readers waiting for the state machine to apply up to a log index, each
/// woken the moment its index is applied and by nothing else.
///
/// Waiting the way openraft's `ensure_linearizable` does, on its metrics,
/// costs every waiter a clone of the whole metrics struct and a turn on the
/// runtime timer's lock each time the applied index moves, which under load
/// is many times a second for every reader at once. Most of the leader's
/// time in a mixed workload went to that one lock.
#[derive(Debug, Default)]
struct AppliedWaiters {
    /// Log index to the readers waiting for it.
    waiting: std::sync::Mutex<BTreeMap<u64, Vec<tokio::sync::oneshot::Sender<()>>>>,
    /// Whether anyone is waiting, so that applying an entry costs an atomic
    /// load and no lock while nobody does.
    any: std::sync::atomic::AtomicBool,
}

impl AppliedWaiters {
    fn lock(
        &self,
    ) -> std::sync::MutexGuard<'_, BTreeMap<u64, Vec<tokio::sync::oneshot::Sender<()>>>> {
        self.waiting
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Stand in line for `index`. Whether it is applied already is for the
    /// caller to see once it is in the queue, never before.
    fn register(&self, index: u64) -> tokio::sync::oneshot::Receiver<()> {
        let (ready, waiting) = tokio::sync::oneshot::channel();
        self.lock().entry(index).or_default().push(ready);
        self.any.store(true, std::sync::atomic::Ordering::Release);
        waiting
    }

    /// The state has applied everything up to `index`.
    fn applied(&self, index: u64) {
        if !self.any.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        let mut waiting = self.lock();
        while waiting
            .first_key_value()
            .is_some_and(|(waiting_for, _)| *waiting_for <= index)
        {
            let (_, readers) = waiting.pop_first().expect("an entry was just seen");
            for ready in readers {
                // A reader that went away is not waiting any more.
                let _ = ready.send(());
            }
        }
        self.any
            .store(!waiting.is_empty(), std::sync::atomic::Ordering::Release);
    }
}

/// A full build past its mark: what it took off the next delta's way, and
/// the coverage it will claim.
struct MarkedBase {
    taken: Vec<Operation>,
    /// How many entries were already waiting for the next delta when those
    /// were taken. They are in the clone; the rest came after the mark.
    settled: usize,
    last_log_id: Option<LogId>,
    membership: StoredMembership,
}

#[derive(Debug, Default)]
struct MemState {
    state: StateMachine,
    last_applied: Option<LogId>,
    membership: StoredMembership,
    /// Wall clock of the last compaction. It costs a decode, a replay and
    /// an encode of the whole base, so at high write rates it is
    /// rate-limited: deltas temporarily overshoot their bounds instead.
    last_full_build: Option<std::time::Instant>,
    /// Durable snapshot coverage: the base file plus the delta records
    /// applied on top. Data lives on disk; metadata lives here.
    snapshot: Option<SnapshotCoverage>,
    /// Snapshot payload for pathless (in-memory) instances only; durable
    /// instances materialize their payload from disk on demand.
    snapshot_data: Option<Vec<u8>>,
    snapshot_state: SnapshotState,
    /// Operations applied while a full base build is in flight; they are
    /// encoded into the new base payload.
    snapshot_queue: Vec<Operation>,
    /// Operations applied since the last durable delta record (or since the
    /// base, if no delta has been flushed yet).
    pending_deltas: Vec<Operation>,
    applied_waiters: AppliedWaiters,
}

/// Coverage metadata of the durable incremental snapshot.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
struct SnapshotCoverage {
    last_log_id: Option<LogId>,
    membership: StoredMembership,
    delta_bytes: u64,
    delta_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredSnapshot {
    data: Vec<u8>,
    last_log_id: Option<LogId>,
    membership: StoredMembership,
}

/// One durable delta record: operations applied on top of the previous
/// coverage point, plus the membership and log position they reached.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct DeltaSegment {
    version: u16,
    last_log_id: Option<LogId>,
    membership: StoredMembership,
    operations: Vec<Operation>,
}

const RAFT_DELTA_FILE_MAGIC: [u8; 4] = *b"ARSD";
const RAFT_DELTA_FILE_VERSION: u16 = 1;
const RAFT_DELTA_HEADER_LEN: usize = 4 + 2 + 8;
const RAFT_DELTA_CHECKSUM_LEN: usize = 8;
/// Rebuild the base once accumulated deltas reach either bound; both keep the
/// delta replay (and the follower-catch-up materialization) small.
const RAFT_DELTA_COMPACTION_BYTES: u64 = 16 * 1024 * 1024;
/// Minimum spacing between compactions: each decodes, replays and encodes
/// the whole base, off the live state but still a core's worth of work, so
/// under sustained writes the deltas overshoot their bounds for a while
/// rather than compacting every couple of seconds.
const RAFT_COMPACTION_MIN_INTERVAL: Duration = Duration::from_secs(30);
const RAFT_DELTA_COMPACTION_COUNT: u64 = 512;

impl MemStateMachine {
    fn persistent(path: impl Into<PathBuf>) -> io::Result<Self> {
        let path = path.into();
        let stored = SnapshotFiles::open(&path)?.read()?;
        // The state machine itself starts empty here: openraft's startup
        // reads this coverage through applied_state/get_current_snapshot and
        // installs the snapshot into us, then replays the log after it.
        let mut coverage = SnapshotCoverage::default();
        let mut covered = false;
        if let Some((_, base, records)) = stored {
            coverage.last_log_id = base.last_log_id;
            coverage.membership = base.membership;
            coverage.delta_count = records.len() as u64;
            for (segment, record_bytes) in records {
                coverage.last_log_id = segment.last_log_id;
                coverage.membership = segment.membership;
                coverage.delta_bytes += record_bytes;
            }
            covered = true;
        }
        Ok(Self {
            inner: Arc::new(RwLock::new(MemState {
                snapshot: covered.then_some(coverage),
                ..MemState::default()
            })),
            snapshot_path: Some(path),
        })
    }

    pub async fn state(&self) -> StateMachine {
        self.inner.read().await.state.clone()
    }

    /// Whether the expiry wheel has a timer at or before the clock. A peek
    /// through the wheel under the read guard: unlike `state()`, nothing is
    /// cloned.
    pub async fn expiration_due(&self) -> bool {
        self.inner.read().await.state.expiration_due()
    }

    /// Timers the expiry wheel is holding, stale ones included.
    pub async fn expiry_timers(&self) -> usize {
        self.inner.read().await.state.expiry_timers()
    }

    /// Current live payload size, without cloning the state.
    pub async fn memory_usage(&self) -> u64 {
        self.inner.read().await.state.memory_usage()
    }

    /// WATCH versions of the given keys, without cloning the state.
    pub async fn key_versions(&self, keys: &[Bytes]) -> Vec<(Bytes, Option<u64>)> {
        self.inner.read().await.state.key_versions(keys)
    }

    /// Record the wall clock for read paths.
    pub async fn observe_now(&self, now: u64) {
        self.inner.read().await.state.observe_now(now);
    }

    /// Clock carried by replicated entries so far.
    pub async fn replicated_clock(&self) -> u64 {
        self.inner.read().await.state.replicated_clock()
    }

    /// The configured memory limit, read without cloning the state.
    pub async fn max_memory_limit(&self) -> Option<u64> {
        self.inner.read().await.state.max_memory_limit()
    }

    /// Validate and wrap a client batch against the live state machine
    /// without cloning it: prepare is pure validation and operation
    /// generation, so it can run under the state lock directly.
    pub async fn prepare_client_batch_with_limits(
        &self,
        request_ids: Vec<ClientRequestId>,
        requests: Vec<Request>,
        write_time: u64,
        max_batch_memory: u64,
    ) -> CacheResult<Vec<Operation>> {
        let guard = self.inner.read().await;
        let max_memory = guard.state.max_memory_limit();
        guard.state.prepare_client_batch_with_limits(
            &request_ids,
            &requests,
            write_time,
            max_memory,
            max_batch_memory,
        )
    }

    /// Validate one client request against the live state machine without
    /// cloning it — the same prepare-on-live-state contract as the batch
    /// path: prepare is pure validation and operation generation (responses
    /// for reads execute read-only; writes only wrap an Operation), so it can
    /// run under the state lock directly. Writes advance the monotonic
    /// logical clock under the write guard; reads take only the read guard
    /// and scale concurrently.
    pub async fn prepare_request_live(
        &self,
        request: Request,
        write_time: u64,
        request_id: Option<ClientRequestId>,
    ) -> Result<(Option<Operation>, Frame), String> {
        if is_replicated_write(request.command_name()) {
            let mut guard = self.inner.write().await;
            // The leader's own clock: it stamps the entry, and apply on
            // every replica (this one included) sees only that stamp.
            guard.state.advance_local_clock(write_time);
            guard
                .state
                .prepare_request_with_id(request, request_id)
                .map_err(|error| error.to_string())
        } else {
            self.live().read(request, request_id).await
        }
    }

    /// The state as this node holds it, for reads to take where they run.
    fn live(&self) -> LiveState {
        LiveState {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Prepare one transaction against the live state machine; the
    /// transaction's own trial execution runs on its internal working copy.
    pub async fn prepare_transaction_live(
        &self,
        requests: &[Request],
        write_time: u64,
        request_id: ClientRequestId,
        watch_expectations: Vec<(Bytes, Option<u64>)>,
    ) -> Result<Operation, String> {
        let guard = self.inner.read().await;
        guard
            .state
            .prepare_transaction_with_id(requests, write_time, Some(request_id), watch_expectations)
            .map(|(operation, _)| operation)
            .map_err(|error| error.to_string())
    }

    /// Wrap a logical-time advance against the live state machine.
    pub async fn prepare_time_advance_live(&self, write_time: u64) -> Operation {
        let guard = self.inner.read().await;
        guard.state.prepare_time_advance(write_time)
    }

    pub async fn state_with_applied_index(&self) -> (StateMachine, Option<LogId>) {
        let inner = self.inner.read().await;
        (inner.state.clone(), inner.last_applied)
    }
}

/// The state as it stands on this node, for a read to take where it runs.
///
/// A read needs the state's lock and nothing else, so it takes that lock
/// on the connection's own task: the same lock `apply` takes per entry, so
/// a read sees a whole entry applied or none of it. Sent to the state
/// machine's worker instead (`with_state_machine`), every read queued on
/// that one task behind applies and snapshot work, and reads stopped
/// scaling with cores past a few dozen connections.
#[derive(Clone)]
pub struct LiveState {
    inner: Arc<RwLock<MemState>>,
}

/// How many reads of one run go under a single taking of the state lock.
///
/// The lock is fair, so a writer waits for whichever reader holds it. A
/// taking a read put a million reads a second on one lock's queue and cost
/// them most of their time waiting for it. One taking for a whole run would
/// let a long pipeline hold every write back for as long as it ran. This
/// many is a few microseconds of the common reads, and sixteen times fewer
/// takings for a sixteen-deep pipeline, which is where nearly all of the
/// difference is.
const READS_PER_LOCK: usize = 64;

impl LiveState {
    /// Hold until the state has applied `index`: what a read needs before it
    /// may look, once leadership is confirmed.
    async fn applied_up_to(&self, index: u64) {
        let (ready, applied) = {
            let inner = self.inner.read().await;
            let ready = inner.applied_waiters.register(index);
            let applied = inner.last_applied.map_or(0, |applied| applied.index);
            (ready, applied)
        };
        if applied < index {
            // An error is the state machine going away under the read; what
            // happens next is for the read to find out.
            let _ = ready.await;
        }
    }

    async fn read_locked(&self) -> tokio::sync::RwLockReadGuard<'_, MemState> {
        let guard = self.inner.read().await;
        guard.state.observe_now(current_time_millis());
        guard
    }

    /// Validate and answer one request against the state under its read
    /// lock, the way a read is answered on the worker: expiry is judged
    /// against the wall clock too, since replicated entries alone can lag
    /// it by a second.
    pub async fn read(
        &self,
        request: Request,
        request_id: Option<ClientRequestId>,
    ) -> Result<(Option<Operation>, Frame), String> {
        let guard = self.inner.read().await;
        guard.state.observe_now(current_time_millis());
        guard
            .state
            .prepare_request_with_id(request, request_id)
            .map_err(|error| error.to_string())
    }
}

/// The state of the node behind `raft`, for a connection to read through.
/// One trip to the state machine's worker per connection, not one per read;
/// `None` once that worker is gone, when the node is shutting down.
pub async fn live_state(raft: &RaftHandle) -> Option<LiveState> {
    raft.with_state_machine(|state_machine| Box::pin(async move { state_machine.live() }))
        .await
        .ok()
}

#[derive(Debug, PartialEq)]
pub enum ClientRequestOutcome {
    Applied(Frame),
    Redirect(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ClientBatchOutcome {
    Applied(Vec<Frame>),
    Redirect(String),
}

/// What a write gets when it left this node and no answer came back. It
/// may still be committed: another leader finishes what a quorum holds. Only
/// the one who asked knows whether doing it twice would hurt.
const LEADER_CHANGED_BEFORE_ANSWERED: &str = "raft leader changed before the write was answered";

/// The leader lease, `election_timeout_max` in the raft config: a leader
/// is one for this long after a quorum last answered it.
const LEADER_LEASE: Duration = Duration::from_millis(300);

/// Whether this node takes a write now: it leads on a vote a quorum
/// committed, and a quorum has answered it within the lease (a cluster of
/// one asks nobody). Openraft writes nothing for a leader whose lease ran
/// out, and says so with the same empty forward it gives once a write is
/// in the log and the leadership moved on. Asking first keeps the two
/// apart: the first never ran, the second is not known either way.
fn writable_leader(raft: &RaftHandle) -> Result<(), openraft::error::ForwardToLeader<TypeConfig>> {
    use openraft::rt::WatchReceiver;
    let leader = raft.as_leader()?;
    let answered_lately = leader
        .last_quorum_acked()
        .is_some_and(|acked| openraft::Instant::elapsed(&acked) < LEADER_LEASE);
    // A leader a quorum answered lately needs no more; only then is it
    // worth a look at the membership.
    if answered_lately {
        return Ok(());
    }
    let alone = raft
        .metrics()
        .borrow_watched()
        .membership_config
        .membership()
        .voter_ids()
        .count()
        == 1;
    if alone {
        return Ok(());
    }
    Err(openraft::error::ForwardToLeader::empty())
}

pub async fn execute_client_request(
    raft: &RaftHandle,
    request: Request,
) -> Result<ClientRequestOutcome, String> {
    execute_client_request_with_id(raft, new_client_request_id(), request).await
}

/// Linearizable-read barrier: the leader lease when it holds, otherwise a
/// quorum-confirmed ReadIndex round. `Ok(Err(..))` means the read must go
/// to the leader named in the outcome.
pub(crate) async fn linearizable_barrier(
    raft: &RaftHandle,
) -> Result<Result<(), ClientRequestOutcome>, String> {
    let live = live_state(raft).await;
    linearizable_barrier_with(raft, live.as_ref()).await
}

/// How long a confirmed read waits for the state to apply what was committed
/// by then. A live leader applies in milliseconds; one that stops for this
/// long is not coming back, and a read that hung on it would never answer.
const BARRIER_APPLY_TIMEOUT: Duration = Duration::from_secs(5);

/// [`linearizable_barrier`] for a caller that already holds the live state.
async fn linearizable_barrier_with(
    raft: &RaftHandle,
    live: Option<&LiveState>,
) -> Result<Result<(), ClientRequestOutcome>, String> {
    // The lease spans election_timeout_max and is renewed by follower
    // heartbeat acknowledgements, so a partitioned leader stops answering
    // reads within that window.
    //
    // When the lease TIMER has lapsed but this node still believes it leads
    // (bursty traffic leaves followers idle; their next ack renews the
    // lease), fall back to the quorum-confirmed ReadIndex barrier: live
    // leaders keep serving reads, and a partitioned leader fails the
    // probes — still never serving stale data.
    let confirmed = raft
        .get_read_linearizer(openraft::ReadPolicy::LeaseRead)
        .await;
    let confirmed = match confirmed {
        Ok(confirmed) => Ok(confirmed),
        Err(error) => {
            let lease_lapsed_no_leader = error
                .forward_to_leader()
                .is_some_and(|forward| forward.leader_node.is_none());
            if lease_lapsed_no_leader {
                raft.get_read_linearizer(openraft::ReadPolicy::ReadIndex)
                    .await
            } else {
                Err(error)
            }
        }
    };
    let linearizer = match confirmed {
        Ok(linearizer) => linearizer,
        Err(error) => {
            if let Some(forward) = error.forward_to_leader() {
                if let Some(node) = &forward.leader_node {
                    return Ok(Err(ClientRequestOutcome::Redirect(node.addr.clone())));
                }
                return Err("raft leader is not known".to_string());
            }
            return Err(format!("raft read barrier failed: {error}"));
        }
    };
    // Leadership is confirmed; what was committed by then has to be in the
    // state before a read may look. A leader that just took over can still
    // be applying writes the old one acknowledged.
    let Some(live) = live else {
        return Err("raft state machine is not running".to_string());
    };
    let committed = linearizer.read_log_id().log_id().index();
    if timeout(BARRIER_APPLY_TIMEOUT, live.applied_up_to(committed))
        .await
        .is_err()
    {
        return Err(format!(
            "raft read barrier timed out waiting for log index {committed}"
        ));
    }
    Ok(Ok(()))
}

/// Answer a run of reads where the lease is: one barrier for the run, then
/// the reads from the state, [`READS_PER_LOCK`] to a taking of its lock.
/// `Err("MOVED <address>")` when another node leads.
pub async fn read_run(
    raft: &RaftHandle,
    live: Option<&LiveState>,
    reads: &[Request],
) -> Result<Vec<Frame>, String> {
    if let Err(ClientRequestOutcome::Redirect(address)) =
        linearizable_barrier_with(raft, live).await?
    {
        return Err(format!("MOVED {address}"));
    }
    let Some(live) = live else {
        return Err("raft state machine is not running".to_string());
    };
    let mut frames = Vec::with_capacity(reads.len());
    for chunk in reads.chunks(READS_PER_LOCK) {
        let guard = live.read_locked().await;
        for request in chunk {
            let response = guard
                .state
                .prepare_request_with_id(request.clone(), Some(new_client_request_id()));
            frames.push(match response {
                Ok((_, response)) => response,
                Err(error) => crate::protocol::error_frame(error.to_string()),
            });
        }
    }
    Ok(frames)
}

/// Hand the leader a run of reads for a client connected here.
pub async fn send_read_request(
    address: &str,
    reads: &[Request],
    peer_connector: Option<PeerConnector>,
) -> CacheResult<Vec<Frame>> {
    let _turn = READ_FORWARDS
        .acquire()
        .await
        .map_err(|_| Error::server("read forwarding is closed"))?;
    let option = RPCOption::new(Duration::from_secs(1));
    let response = send_rpc(
        address,
        NetworkRequest::Reads(reads.to_vec()),
        &option,
        peer_connector,
    )
    .await
    .map_err(|error| Error::server(format!("send read request: {error}")))?;
    match response {
        NetworkResponse::Reads(Ok(frames)) => Ok(frames),
        NetworkResponse::Reads(Err(error)) => Err(Error::server(error)),
        _ => Err(Error::server("unexpected read rpc response")),
    }
}

/// Hand published messages to one node, in order, for the subscribers it
/// has. One round trip for the lot.
pub async fn send_publish(
    address: &str,
    messages: Vec<(Bytes, Bytes)>,
    peer_connector: Option<PeerConnector>,
) -> CacheResult<()> {
    let option = RPCOption::new(Duration::from_secs(1));
    match send_rpc(
        address,
        NetworkRequest::Publish(messages),
        &option,
        peer_connector,
    )
    .await
    {
        Ok(NetworkResponse::Published) => Ok(()),
        Ok(_) => Err(Error::server("unexpected publish rpc response")),
        Err(error) => Err(Error::server(format!("send publish request: {error}"))),
    }
}

/// The node a raft instance is.
pub fn node_id(raft: &RaftHandle) -> u64 {
    use openraft::rt::WatchReceiver;
    raft.metrics().borrow_watched().id
}

pub async fn execute_client_request_with_id(
    raft: &RaftHandle,
    request_id: ClientRequestId,
    request: Request,
) -> Result<ClientRequestOutcome, String> {
    if request.command_name() == WATCH_VERSIONS_COMMAND {
        // Peer-only WATCH read: linearizable like any read, then answered
        // from the state machine without cloning it.
        if let Err(redirect) = linearizable_barrier(raft).await? {
            return Ok(redirect);
        }
        let Request::Command(arguments) = &request;
        let keys: Vec<Bytes> = arguments[1..].to_vec();
        let versions = raft
            .with_state_machine(move |state_machine| {
                Box::pin(async move { state_machine.key_versions(&keys).await })
            })
            .await
            .map_err(|error| format!("raft state machine: {error}"))?;
        return Ok(ClientRequestOutcome::Applied(versions_frame(versions)));
    }
    let replicated_write = is_replicated_write(request.command_name());
    // Reads establish the leader-lease barrier BEFORE touching the state
    // machine: a valid lease proves this node still leads without a log
    // append or a quorum round.
    if !replicated_write && let Err(redirect) = linearizable_barrier(raft).await? {
        return Ok(redirect);
    }
    let write_time = current_time_millis();
    // The probe validates against live state; the original request is the
    // one that travels in the log entry.
    let probe = request.clone();
    let (operation, response, max_memory) = raft
        .with_state_machine(move |state_machine| {
            Box::pin(async move {
                let max_memory = state_machine.max_memory_limit().await;
                let (operation, response) = state_machine
                    .prepare_request_live(probe, write_time, Some(request_id))
                    .await?;
                Ok::<_, String>((operation, response, max_memory))
            })
        })
        .await
        .map_err(|error| format!("raft state machine: {error}"))??;
    let Some(_operation) = operation else {
        // A read, or a write that changes nothing. The reply comes from
        // local state either way, so it needs the same barrier a read gets:
        // a deposed leader must not answer a no-op SREM from stale state.
        if replicated_write {
            if let Err(redirect) = linearizable_barrier(raft).await? {
                return Ok(redirect);
            }
            let (_, response) = raft
                .with_state_machine(move |state_machine| {
                    Box::pin(async move {
                        state_machine
                            .prepare_request_live(request, write_time, Some(request_id))
                            .await
                    })
                })
                .await
                .map_err(|error| format!("raft state machine: {error}"))??;
            return Ok(ClientRequestOutcome::Applied(response));
        }
        return Ok(ClientRequestOutcome::Applied(response));
    };
    // The raw request travels with the leader's clock. Apply prepares it
    // again on every replica under that clock, so a timestamp-derived
    // result (XADD auto-ID, SPOP seed, relative TTL) cannot depend on
    // which node applies it or when.
    let operation = Operation::ClientBatch {
        request_id,
        request,
        write_time,
        max_memory,
        max_batch_memory: u64::MAX,
    };
    // Not the leader, or one a quorum has stopped answering: nothing is
    // sent, so nothing ran, and the one that leads takes it.
    if let Err(forward) = writable_leader(raft) {
        return match forward.leader_node {
            Some(node) => Ok(ClientRequestOutcome::Redirect(node.addr)),
            None => Err("raft leader is not known".to_string()),
        };
    }
    let result = raft.client_write(RaftRequest::Apply(operation)).await;
    match result {
        Ok(response) => match response.data {
            RaftResponse::Applied(response) => Ok(ClientRequestOutcome::Applied(response)),
            RaftResponse::Noop => Err("raft write produced no response".to_string()),
        },
        Err(error) => {
            if error.forward_to_leader().is_some() {
                // Sent. The leader that comes next finishes what a quorum
                // holds, so the write may be done already. A redirect would
                // say it is not: whoever follows one sends the write again.
                return Err(LEADER_CHANGED_BEFORE_ANSWERED.to_string());
            }
            Err(format!("raft write failed: {error}"))
        }
    }
}

/// Serialized size of one `(ClientRequestId, Request)` item inside a
/// `NetworkRequest::ClientBatch`, in closed form: u128 id (16) + Request
/// variant tag (4) + `Vec<Bytes>` length prefix (8) + per-argument
/// (u64 length prefix + bytes). bincode 1.3 fixed-width encoding; pinned
/// against `bincode::serialized_size` by `client_batch_wire_size_matches_bincode`.
fn client_batch_item_wire_size(request: &Request) -> u64 {
    let Request::Command(arguments) = request;
    28 + arguments
        .iter()
        .map(|argument| 8 + argument.len() as u64)
        .sum::<u64>()
}

/// Envelope size: `ClientBatch` variant tag (4) + `Vec` length prefix (8)
/// plus the items themselves.
fn client_batch_wire_size(item_wire_bytes: u64) -> u64 {
    12 + item_wire_bytes
}

/// Return whether a set of independent pipeline writes fits one batch RPC.
///
/// The limit is deliberately smaller than the generic Raft frame limit so a
/// client pipeline cannot consume the same memory budget as a snapshot.
pub fn client_batch_fits(items: &[(ClientRequestId, Request)]) -> bool {
    if items.is_empty() || items.len() > CLIENT_BATCH_MAX_ITEMS {
        return false;
    }
    let mut total_wire = 0u64;
    for (_, request) in items {
        if request.command_name().len() + request_memory_bytes(request) > CLIENT_BATCH_MAX_BYTES {
            return false;
        }
        total_wire += client_batch_item_wire_size(request);
    }
    client_batch_wire_size(total_wire) <= CLIENT_BATCH_MAX_BYTES as u64
}

fn request_memory_bytes(request: &Request) -> usize {
    match request {
        Request::Command(arguments) => arguments.iter().skip(1).map(Bytes::len).sum(),
    }
}

pub fn split_client_batch_requests(requests: Vec<Request>) -> Vec<Vec<Request>> {
    let base_size = 12u64;
    let mut chunks = Vec::new();
    let mut chunk = Vec::new();
    let mut chunk_size = base_size;

    for request in requests {
        let item_size = client_batch_item_wire_size(&request);
        if request.command_name().len() + request_memory_bytes(&request) > CLIENT_BATCH_MAX_BYTES {
            if !chunk.is_empty() {
                chunks.push(std::mem::take(&mut chunk));
                chunk_size = base_size;
            }
            chunks.push(vec![request]);
            continue;
        }
        if !chunk.is_empty()
            && (chunk.len() == CLIENT_BATCH_MAX_ITEMS
                || chunk_size.saturating_add(item_size) > CLIENT_BATCH_MAX_BYTES as u64)
        {
            chunks.push(std::mem::take(&mut chunk));
            chunk_size = base_size;
        }
        chunk_size = chunk_size.saturating_add(item_size);
        chunk.push(request);
    }
    if !chunk.is_empty() {
        chunks.push(chunk);
    }
    chunks
}

pub async fn execute_client_batch_request(
    raft: &RaftHandle,
    requests: Vec<Request>,
) -> Result<ClientBatchOutcome, String> {
    let items = requests
        .into_iter()
        .map(|request| (new_client_request_id(), request))
        .collect();
    execute_client_batch_request_with_ids(raft, items).await
}

/// One connection's batch waiting in the leader coalescing queue.
struct QueuedBatch {
    items: Vec<(ClientRequestId, Request)>,
    response: tokio::sync::oneshot::Sender<Result<ClientBatchOutcome, String>>,
    /// When `execute` handed the batch to the committer; the difference to
    /// group-formation time is the coalescing queue wait.
    enqueued_at: std::time::Instant,
}

/// Cumulative commit-round phase timers for the `INFO stats` surface.
///
/// One leader per process, so a static is the cheapest way to let the
/// committer task (writer) and the INFO handler (reader) share the numbers
/// without threading a handle through every constructor. All values are
/// RELAXED microsecond accumulators; averages are derived at read time.
pub struct CommitRoundMetrics {
    rounds: AtomicU64,
    entries: AtomicU64,
    /// Queue wait summed per entry (batch wait × its entry count).
    queue_wait_us: AtomicU64,
    prepare_us: AtomicU64,
    admit_us: AtomicU64,
    /// `client_write_many` completion per chunk (append→replicate→commit→apply).
    raft_us: AtomicU64,
    raft_us_max: AtomicU64,
    respond_us: AtomicU64,
}

impl CommitRoundMetrics {
    const fn new() -> Self {
        Self {
            rounds: AtomicU64::new(0),
            entries: AtomicU64::new(0),
            queue_wait_us: AtomicU64::new(0),
            prepare_us: AtomicU64::new(0),
            admit_us: AtomicU64::new(0),
            raft_us: AtomicU64::new(0),
            raft_us_max: AtomicU64::new(0),
            respond_us: AtomicU64::new(0),
        }
    }

    fn record_queue(&self, groups: usize, entries: u64, wait_us: u64) {
        self.rounds.fetch_add(groups as u64, Ordering::Relaxed);
        self.entries.fetch_add(entries, Ordering::Relaxed);
        self.queue_wait_us.fetch_add(wait_us, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> CommitRoundMetricsSnapshot {
        CommitRoundMetricsSnapshot {
            rounds: self.rounds.load(Ordering::Relaxed),
            entries: self.entries.load(Ordering::Relaxed),
            queue_wait_us: self.queue_wait_us.load(Ordering::Relaxed),
            prepare_us: self.prepare_us.load(Ordering::Relaxed),
            admit_us: self.admit_us.load(Ordering::Relaxed),
            raft_us: self.raft_us.load(Ordering::Relaxed),
            raft_us_max: self.raft_us_max.load(Ordering::Relaxed),
            respond_us: self.respond_us.load(Ordering::Relaxed),
        }
    }
}

/// One-shot read of the cumulative commit-round phase timers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CommitRoundMetricsSnapshot {
    pub rounds: u64,
    pub entries: u64,
    pub queue_wait_us: u64,
    pub prepare_us: u64,
    pub admit_us: u64,
    pub raft_us: u64,
    pub raft_us_max: u64,
    pub respond_us: u64,
}

pub static COMMIT_ROUND_METRICS: CommitRoundMetrics = CommitRoundMetrics::new();

/// Replication RPC probes: client-side (leader → follower `append_entries`
/// round trips) and follower-side (how long the follower's raft core takes
/// to handle one AppendEntries). These localize where a slow commit round
/// trip spends its time: a high over-soft-ttl count means the leader's RPCs
/// are timing out and triggering replication backoff; high follower times
/// mean the follower core (apply + append serial section) is the queue.
pub struct RaftRpcMetrics {
    calls: AtomicU64,
    total_us: AtomicU64,
    max_us: AtomicU64,
    over_soft_ttl: AtomicU64,
}

impl RaftRpcMetrics {
    const fn new() -> Self {
        Self {
            calls: AtomicU64::new(0),
            total_us: AtomicU64::new(0),
            max_us: AtomicU64::new(0),
            over_soft_ttl: AtomicU64::new(0),
        }
    }

    fn record(&self, elapsed_us: u64, soft_ttl_us: u64) {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.total_us.fetch_add(elapsed_us, Ordering::Relaxed);
        self.max_us.fetch_max(elapsed_us, Ordering::Relaxed);
        if elapsed_us > soft_ttl_us {
            self.over_soft_ttl.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn snapshot(&self) -> (u64, u64, u64, u64) {
        (
            self.calls.load(Ordering::Relaxed),
            self.total_us.load(Ordering::Relaxed),
            self.max_us.load(Ordering::Relaxed),
            self.over_soft_ttl.load(Ordering::Relaxed),
        )
    }
}

static LEADER_APPEND_RPC_METRICS: RaftRpcMetrics = RaftRpcMetrics::new();
static FOLLOWER_APPEND_METRICS: RaftRpcMetrics = RaftRpcMetrics::new();

/// Read-only handle for the `INFO stats` surface.
pub fn raft_rpc_metrics() -> (&'static RaftRpcMetrics, &'static RaftRpcMetrics) {
    (&LEADER_APPEND_RPC_METRICS, &FOLLOWER_APPEND_METRICS)
}

/// Handle to the leader-side write coalescer.
///
/// Connections hand their batches to one committer task, which drains
/// everything already queued (a zero-delay coalescing window: batches are
/// merged with whatever arrived while the previous commit was running, never
/// by sleeping) into a single `client_write_many`. Higher request arrival
/// rates therefore produce larger raft appends instead of more of them.
#[derive(Clone)]
pub struct BatchCommitterHandle {
    tx: Option<tokio::sync::mpsc::Sender<QueuedBatch>>,
}

impl BatchCommitterHandle {
    /// A handle that skips coalescing and commits directly. Tests and
    /// contexts without a spawned committer use this.
    pub fn direct() -> Self {
        Self { tx: None }
    }

    /// Spawn the committer loop for one raft node.
    pub fn spawn(raft: RaftHandle) -> Self {
        Self::spawn_watched(raft, &CriticalTasks::detached())
    }

    /// `spawn`, with the loop among the tasks the node watches. Every write
    /// goes through it, so a loop that has died leaves a node that can
    /// answer reads and nothing else.
    pub fn spawn_watched(raft: RaftHandle, critical: &CriticalTasks) -> Self {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<QueuedBatch>(256);
        critical.spawn("commit loop", async move {
            let mut group: Vec<QueuedBatch> = Vec::new();
            while let Some(queued) = rx.recv().await {
                // Group commit, no timer: the batch that wakes the loop
                // opens a group and everything already waiting behind it
                // joins, and the group commits at once. What arrives while
                // it commits is the next group, so under load the groups
                // grow by themselves, one fsync to a round, while a lone
                // write never waits for company it does not have. Waiting
                // even a few milliseconds for more made every quiet-period
                // write that much slower and bought no throughput: at
                // saturation the rounds are already back to back.
                let mut group_entries = queued.items.len();
                group.push(queued);
                while group_entries < RAFT_COMMIT_TARGET_ENTRIES {
                    let Ok(queued) = rx.try_recv() else {
                        break;
                    };
                    group_entries += queued.items.len();
                    group.push(queued);
                }

                // Split the backlog into chunks of at most
                // CLIENT_BATCH_MAX_ITEMS, then commit the chunks
                // concurrently: spawning each chunk lets openraft merge
                // concurrent appends into large batches, and responses reach
                // submitters via their oneshots when the chunk finishes.
                let formed_at = std::time::Instant::now();
                let mut wait_us = 0u64;
                for queued in &group {
                    wait_us += (formed_at - queued.enqueued_at).as_micros() as u64
                        * queued.items.len() as u64;
                }
                COMMIT_ROUND_METRICS.record_queue(1, group_entries as u64, wait_us);
                type CommitChunk = (Vec<(ClientRequestId, Request)>, Vec<(usize, QueuedBatch)>);

                let mut chunks: Vec<CommitChunk> = Vec::new();
                let mut current_items: Vec<(ClientRequestId, Request)> = Vec::new();
                let mut current_group: Vec<(usize, QueuedBatch)> = Vec::new();
                for queued in std::mem::take(&mut group) {
                    let item_count = queued.items.len();
                    if current_items.len() + item_count > CLIENT_BATCH_MAX_ITEMS
                        && !current_items.is_empty()
                    {
                        chunks.push((
                            std::mem::take(&mut current_items),
                            std::mem::take(&mut current_group),
                        ));
                    }
                    // Record where this submitter's requests land inside the
                    // merged chunk so its reply slice can be split back out.
                    let offset = current_items.len();
                    current_items.extend(queued.items.iter().cloned());
                    current_group.push((offset, queued));
                }
                if !current_items.is_empty() {
                    chunks.push((current_items, current_group));
                }

                for (chunk_items, chunk_group) in chunks {
                    let raft = raft.clone();
                    tokio::spawn(async move {
                        let outcome = commit_batch_items(&raft, chunk_items).await;
                        let respond_started = std::time::Instant::now();
                        for (offset, queued) in chunk_group {
                            // A merged chunk's replies must be partitioned
                            // back per submitter; only a whole-chunk failure
                            // or redirect is shared verbatim.
                            let sliced = match &outcome {
                                Ok(ClientBatchOutcome::Applied(responses)) => {
                                    let end = offset + queued.items.len();
                                    if end <= responses.len() {
                                        Ok(ClientBatchOutcome::Applied(
                                            responses[offset..end].to_vec(),
                                        ))
                                    } else {
                                        outcome.clone()
                                    }
                                }
                                _ => outcome.clone(),
                            };
                            let _ = queued.response.send(sliced);
                        }
                        COMMIT_ROUND_METRICS.respond_us.fetch_add(
                            respond_started.elapsed().as_micros() as u64,
                            Ordering::Relaxed,
                        );
                    });
                }
            }
        });
        Self { tx: Some(tx) }
    }

    pub async fn execute(
        &self,
        raft: &RaftHandle,
        items: Vec<(ClientRequestId, Request)>,
    ) -> Result<ClientBatchOutcome, String> {
        let Some(tx) = &self.tx else {
            return commit_batch_items(raft, items).await;
        };
        let (response_tx, response_rx) = tokio::sync::oneshot::channel();
        tx.send(QueuedBatch {
            items,
            response: response_tx,
            enqueued_at: std::time::Instant::now(),
        })
        .await
        .map_err(|_| "raft batch committer stopped".to_string())?;
        response_rx
            .await
            .map_err(|_| "raft batch committer dropped the batch".to_string())?
    }
}

/// A commit group takes at most this many operations; a longer backlog is
/// the next group, which starts as soon as this one is handed off.
const RAFT_COMMIT_TARGET_ENTRIES: usize = 65_536;

/// Commit one batch directly, without the leader coalescing queue.
///
/// The raft RPC handler uses this for follower-forwarded batches: the
/// remote connection already coalesced them, so they are their own unit.
pub async fn execute_client_batch_request_with_ids(
    raft: &RaftHandle,
    items: Vec<(ClientRequestId, Request)>,
) -> Result<ClientBatchOutcome, String> {
    commit_batch_items(raft, items).await
}

/// Leader-side commit of one batch: prepare on the current state machine
/// snapshot, submit via `client_write_many`, collect ordered responses.
async fn commit_batch_items(
    raft: &RaftHandle,
    items: Vec<(ClientRequestId, Request)>,
) -> Result<ClientBatchOutcome, String> {
    if !client_batch_fits(&items) {
        let max_bytes = CLIENT_BATCH_MAX_BYTES;
        return Err(format!("client batch exceeds {max_bytes} bytes"));
    }
    if items.iter().any(|(_, request)| {
        !is_replicated_write(request.command_name())
            || !batchable_write_has_bounded_response(request.command_name(), request)
            || request.command_name().len() + request_memory_bytes(request) > CLIENT_BATCH_MAX_BYTES
    }) {
        return Err("client batch accepts bounded replicated writes only".to_string());
    }
    let mut unique_ids = BTreeSet::new();
    if items
        .iter()
        .any(|(request_id, _)| !unique_ids.insert(*request_id))
    {
        return Err("client batch request IDs must be unique".to_string());
    }
    if let Err(forward) = writable_leader(raft) {
        return forward
            .leader_node
            .map(|node| ClientBatchOutcome::Redirect(node.addr))
            .ok_or_else(|| "raft leader is not known".to_string());
    }
    let request_ids: Vec<ClientRequestId> =
        items.iter().map(|(request_id, _)| *request_id).collect();
    let requests: Vec<Request> = items.into_iter().map(|(_, request)| request).collect();
    let write_time = current_time_millis();
    let max_batch_memory = (CLIENT_BATCH_MAX_BYTES.min(1 + CLIENT_BATCH_MAX_ITEMS * 4_096)) as u64;
    // Pure validation + wrapping executed under the live state lock (no
    // clone, no trial execution): the authoritative responses come from the
    // applied stream.
    let request_count = requests.len();
    let prepare_started = std::time::Instant::now();
    let operations: Vec<Operation> = raft
        .with_state_machine(move |state_machine| {
            Box::pin(async move {
                state_machine
                    .prepare_client_batch_with_limits(
                        request_ids,
                        requests,
                        write_time,
                        max_batch_memory,
                    )
                    .await
                    .map_err(|error| format!("prepare client batch: {error}"))
            })
        })
        .await
        .map_err(|error| format!("raft state machine: {error}"))??;
    COMMIT_ROUND_METRICS.prepare_us.fetch_add(
        prepare_started.elapsed().as_micros() as u64,
        Ordering::Relaxed,
    );

    let payloads: Vec<RaftRequest> = operations.into_iter().map(RaftRequest::Apply).collect();
    let admit_started = std::time::Instant::now();
    let admission = match timeout(
        CLIENT_WRITE_ADMISSION_TIMEOUT,
        CLIENT_WRITE_PERMITS.acquire_many(payloads.len().min(u32::MAX as usize) as u32),
    )
    .await
    {
        Ok(Ok(permits)) => permits,
        Ok(Err(_)) => return Err("raft is shutting down".to_string()),
        Err(_) => return Err("raft write overloaded: admission queue timed out".to_string()),
    };
    COMMIT_ROUND_METRICS.admit_us.fetch_add(
        admit_started.elapsed().as_micros() as u64,
        Ordering::Relaxed,
    );
    let raft_started = std::time::Instant::now();
    let mut stream = raft
        .client_write_many(payloads)
        .await
        .map_err(|error| format!("raft batch write failed: {error}"))?;
    let mut responses = Vec::with_capacity(request_count);
    while let Some(result) = tokio_stream::StreamExt::next(&mut stream).await {
        let result =
            match result.map_err(|error| format!("raft batch response stream failed: {error}"))? {
                Ok(result) => result,
                // Sent: see `execute_client_request_with_id`.
                Err(_) => return Err(LEADER_CHANGED_BEFORE_ANSWERED.to_string()),
            };
        match result.response {
            RaftResponse::Applied(response) => responses.push(response),
            RaftResponse::Noop => {
                return Err("raft batch item produced no response".to_string());
            }
        }
    }
    let raft_elapsed_us = raft_started.elapsed().as_micros() as u64;
    COMMIT_ROUND_METRICS
        .raft_us
        .fetch_add(raft_elapsed_us, Ordering::Relaxed);
    COMMIT_ROUND_METRICS
        .raft_us_max
        .fetch_max(raft_elapsed_us, Ordering::Relaxed);
    drop(admission);
    if responses.len() != request_count {
        return Err(format!(
            "raft batch returned {} responses for {} requests",
            responses.len(),
            request_count
        ));
    }
    Ok(ClientBatchOutcome::Applied(responses))
}

pub async fn execute_transaction_request(
    raft: &RaftHandle,
    requests: Vec<Request>,
) -> Result<ClientRequestOutcome, String> {
    execute_transaction_request_with_id(raft, new_client_request_id(), requests, Vec::new()).await
}

pub async fn execute_transaction_request_with_id(
    raft: &RaftHandle,
    request_id: ClientRequestId,
    requests: Vec<Request>,
    watch_expectations: Vec<(Bytes, Option<u64>)>,
) -> Result<ClientRequestOutcome, String> {
    // Not the leader a write goes to: nothing is sent, and the one that
    // leads takes it.
    if let Err(forward) = writable_leader(raft) {
        return match forward.leader_node {
            Some(node) => Ok(ClientRequestOutcome::Redirect(node.addr)),
            None => Err("raft leader is not known".to_string()),
        };
    }
    let write_time = current_time_millis();
    let operation = raft
        .with_state_machine(move |state_machine| {
            Box::pin(async move {
                state_machine
                    .prepare_transaction_live(&requests, write_time, request_id, watch_expectations)
                    .await
            })
        })
        .await
        .map_err(|error| format!("raft state machine: {error}"))??;
    match raft.client_write(RaftRequest::Apply(operation)).await {
        Ok(result) => match result.data {
            RaftResponse::Applied(response) => Ok(ClientRequestOutcome::Applied(response)),
            RaftResponse::Noop => Err("transaction produced no response".to_string()),
        },
        Err(error) => {
            if error.forward_to_leader().is_some() {
                // Sent: see `execute_client_request_with_id`.
                return Err(LEADER_CHANGED_BEFORE_ANSWERED.to_string());
            }
            Err(format!("transaction failed: {error}"))
        }
    }
}

/// A script's own view of the leader's state. It starts empty and takes
/// each key from the live state the moment a command first names it, so a
/// script's reads see its own writes and nothing else, and the live state
/// is never touched. What the script's commands did is kept as the concrete
/// operations they resolved to: they go into the log as one transaction
/// carrying `touched()`, and land only while every key taken still has the
/// version it had when the view took it, so a script that raced another
/// writer is run again rather than committed on what it no longer sees.
pub struct ScriptView {
    state: StateMachine,
    source: Arc<RwLock<MemState>>,
    /// Each key taken, with the version it had when it was taken.
    touched: BTreeMap<Bytes, Option<u64>>,
    /// The clock every command here runs under, the one the entry carries.
    write_time: u64,
    /// What the commands run here did, in the order they ran.
    operations: Vec<Operation>,
    /// Whether any of them wrote.
    wrote: bool,
}

/// How many keys an everything-command in a script still pins down one by
/// one. Past it the commands are replicated without those expectations: a
/// KEYS or FLUSHALL in a script is as of commit, not as of the snapshot.
const SCRIPT_WHOLE_KEYS_PINNED: usize = 1_000;

/// How a transaction built from a view's operations landed.
#[derive(Debug, Eq, PartialEq)]
pub enum ScriptCommit {
    Applied,
    /// A key the view took, or one the client WATCHed, is not what it was.
    Aborted,
    /// This node no longer leads: the leader has to run the script itself.
    NotLeader,
}

/// Put what ran on a view into the log as one transaction, under the
/// clock the view ran on and guarded by the keys it took. The operations
/// leave the view here, so a run that has to be repeated starts clean.
pub async fn commit_view(
    raft: &RaftHandle,
    view: &mut ScriptView,
    watch_expectations: Vec<(Bytes, Option<u64>)>,
) -> Result<ScriptCommit, String> {
    let mut watch_expectations = watch_expectations;
    watch_expectations.extend(view.touched());
    let operation = Operation::Transaction {
        operations: std::mem::take(&mut view.operations),
        write_time: view.write_time,
        watch_expectations,
    };
    // Not the leader a write goes to: nothing is sent, and the leader may
    // run the script.
    if let Err(forward) = writable_leader(raft) {
        return match forward.leader_node {
            Some(_) => Ok(ScriptCommit::NotLeader),
            None => Err("raft leader is not known".to_string()),
        };
    }
    let operation = Operation::Client {
        request_id: new_client_request_id(),
        operation: Box::new(operation),
    };
    match raft.client_write(RaftRequest::Apply(operation)).await {
        Ok(result) => match result.data {
            RaftResponse::Applied(Frame::NullArray) => Ok(ScriptCommit::Aborted),
            RaftResponse::Applied(_) => Ok(ScriptCommit::Applied),
            RaftResponse::Noop => Err("script transaction produced no response".to_string()),
        },
        Err(error) => {
            if error.forward_to_leader().is_some() {
                // Sent and not answered. The cluster may still commit it,
                // and a script run again would do its writes twice, so it is
                // not run again: the one who asked is told what happened.
                return Err(LEADER_CHANGED_BEFORE_ANSWERED.to_string());
            }
            Err(format!("script transaction failed: {error}"))
        }
    }
}

impl ScriptView {
    /// Open a view on this node's state. The caller has already taken the
    /// read barrier: what the view takes is everything committed by then.
    pub async fn open(raft: &RaftHandle, write_time: u64) -> Result<Self, String> {
        let (source, state) = raft
            .with_state_machine(move |state_machine| {
                Box::pin(async move {
                    let inner = state_machine.inner.read().await;
                    (Arc::clone(&state_machine.inner), inner.state.script_view())
                })
            })
            .await
            .map_err(|error| format!("raft state machine: {error}"))?;
        Ok(Self {
            state,
            source,
            touched: BTreeMap::new(),
            write_time,
            operations: Vec::new(),
            wrote: false,
        })
    }

    fn take(&mut self, source: &MemState, keys: &[Bytes]) {
        for key in keys {
            if self.touched.contains_key(key) {
                continue;
            }
            self.touched
                .insert(key.clone(), source.state.key_version(key));
            self.state.borrow_key_from(&source.state, key);
        }
    }

    /// Bring keys over, on a runtime thread.
    pub async fn load(&mut self, keys: &[Bytes]) {
        let source = Arc::clone(&self.source);
        let source = source.read().await;
        self.take(&source, keys);
    }

    /// The same, on the blocking thread a script runs on.
    pub fn load_blocking(&mut self, keys: &[Bytes]) {
        let source = Arc::clone(&self.source);
        let source = source.blocking_read();
        self.take(&source, keys);
    }

    fn take_everything(&mut self, source: &MemState) {
        // The keys the script already has keep what it has: a write made
        // before this command is not undone by a later look at everything.
        let mut whole = source.state.clone();
        for key in self.touched.keys() {
            whole.take_key_from(&self.state, key);
        }
        self.state = whole;
        let keys = source.state.key_names();
        if keys.len() <= SCRIPT_WHOLE_KEYS_PINNED {
            let mut taken: BTreeMap<Bytes, Option<u64>> =
                source.state.key_versions(&keys).into_iter().collect();
            for (key, version) in &self.touched {
                taken.insert(key.clone(), *version);
            }
            self.touched = taken;
        }
    }

    /// Bring the whole state over, for a command that reads or writes
    /// every key there is.
    pub async fn load_everything(&mut self) {
        let source = Arc::clone(&self.source);
        let source = source.read().await;
        self.take_everything(&source);
    }

    /// The same, on the blocking thread a script runs on.
    pub fn load_everything_blocking(&mut self) {
        let source = Arc::clone(&self.source);
        let source = source.blocking_read();
        self.take_everything(&source);
    }

    /// Run one command the way the entry will run it, on the clock the
    /// entry carries: the reply is the one the script is told, and what the
    /// command did is kept for the transaction. A command that fails here
    /// fails the same way when the entry lands, so its error is a plain
    /// reply and nothing is kept.
    pub fn execute(&mut self, request: &Request) -> std::result::Result<Frame, Frame> {
        if is_replicated_write(request.command_name()) {
            self.state.advance_local_clock(self.write_time);
        }
        self.state.observe_now(current_time_millis());
        let (operation, reply) = self
            .state
            .prepare_request(request.clone())
            .map_err(crate::protocol::error_frame)?;
        if let Some(operation) = operation.clone() {
            let applied = self.state.apply(operation.clone());
            debug_assert!(
                matches!(&applied, ApplyResult::Response(applied) if applied == &reply),
                "{request:?}: prepared {reply:?}, applied {applied:?}"
            );
            self.wrote |= is_replicated_write(request.command_name());
            self.operations.push(operation);
        }
        Ok(reply)
    }

    /// What has to still hold when the entry lands: every key taken, at
    /// the version it was taken at.
    pub fn touched(&self) -> Vec<(Bytes, Option<u64>)> {
        self.touched
            .iter()
            .map(|(key, version)| (key.clone(), *version))
            .collect()
    }

    /// What the commands run here did.
    pub fn operations(&self) -> &[Operation] {
        &self.operations
    }

    /// Whether any command run here wrote.
    pub fn wrote(&self) -> bool {
        self.wrote
    }
}

pub async fn advance_raft_time(raft: &RaftHandle) -> Result<(), String> {
    let write_time = current_time_millis();
    let operation = raft
        .with_state_machine(move |state_machine| {
            Box::pin(async move { state_machine.prepare_time_advance_live(write_time).await })
        })
        .await
        .map_err(|error| format!("raft state machine: {error}"))?;
    raft.client_write(RaftRequest::Apply(operation))
        .await
        .map_err(|error| format!("advance raft logical time: {error}"))?;
    Ok(())
}

/// Keep the node's view of the wall clock fresh. Reads compare expiry
/// against it directly; only an actual expiry sweep needs a consensus
/// entry, and it carries the clock itself. The old worker here wrote one
/// `AdvanceTime` entry per second forever, idle or not.
pub async fn run_clock_observer(
    raft: Arc<RaftHandle>,
    shutdown: watch::Receiver<bool>,
    period: Duration,
) {
    let mut ticker = interval(period);
    let mut shutdown = shutdown;
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let now = current_time_millis();
                let _ = raft
                    .with_state_machine(move |state_machine| {
                        Box::pin(async move { state_machine.observe_now(now).await })
                    })
                    .await;
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
            }
        }
    }
}

/// Stop the node when its raft core stops on its own. The core is a task of
/// its own inside openraft: a panic while applying an entry takes it down,
/// and the node would keep its port open and answer errors for ever. Four
/// times a second this asks the core for something; a core that is gone
/// answers with the error that took it. `closing` is set when the node shuts
/// its raft node down itself.
pub async fn run_core_watchdog(
    raft: Arc<RaftHandle>,
    closing: Arc<std::sync::atomic::AtomicBool>,
    critical: CriticalTasks,
) {
    let mut ticker = interval(Duration::from_millis(250));
    loop {
        ticker.tick().await;
        if closing.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        let probe = raft
            .with_state_machine(|_state_machine| {
                Box::pin(async { Ok::<(), openraft::error::Fatal<TypeConfig>>(()) })
            })
            .await;
        if let Err(stopped) = probe {
            critical.raise_unless_stopping("raft core", format_args!("stopped: {stopped}"));
            return;
        }
    }
}

/// Tell `say` when this node's place in the cluster changes: whether it
/// leads, and who does. A node campaigning without a quorum does so every
/// few hundred milliseconds, so the role on its own is not news. Ends when
/// the raft node is shut down.
pub async fn watch_cluster_place(
    raft: RaftHandle,
    node_id: NodeId,
    mut say: impl FnMut(bool, Option<NodeId>),
) {
    use openraft::rt::WatchReceiver;
    let mut metrics = raft.metrics();
    let mut said = None;
    loop {
        let now = {
            let metrics = metrics.borrow_and_update();
            (
                metrics.current_leader == Some(node_id),
                metrics.current_leader,
            )
        };
        if Some(now) != said {
            said = Some(now);
            say(now.0, now.1);
        }
        if metrics.changed().await.is_err() {
            return;
        }
    }
}

/// Sweeps the expiry worker will start in one tick before it waits for the
/// next one. A guard against a wheel that never comes clean, not a tuning
/// knob: ten thousand entries a second is far past any backlog.
const SWEEPS_PER_TICK: usize = 10_000;

pub async fn run_expiration_worker(
    raft: Arc<RaftHandle>,
    node_id: NodeId,
    shutdown: watch::Receiver<bool>,
    period: Duration,
) {
    let mut ticker = interval(period);
    let mut shutdown = shutdown;
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                if raft.current_leader().await != Some(node_id) {
                    continue;
                }
                // A due peek. It opens only the buckets that can hold a due
                // timer, so a wheel holding millions of timers costs no more
                // than an empty one. Timers no key is using any more count
                // as due too: the sweep is what takes them out. A sweep
                // looks at a bounded number of timers, and its apply unlinks
                // what it found on every replica.
                let now = current_time_millis();
                let due = raft
                    .with_state_machine(move |state_machine| {
                        Box::pin(async move {
                            state_machine.observe_now(now).await;
                            state_machine.expiration_due().await
                        })
                    })
                    .await
                    .unwrap_or(false);
                if !due {
                    continue;
                }
                // After a mass expiry the wheel still has work in it when a
                // sweep comes back: keep sweeping, one entry at a time, rather
                // than leaving the rest of it for the next tick.
                for _ in 0..SWEEPS_PER_TICK {
                    let operation = Operation::ExpireSweep {
                        write_time: current_time_millis(),
                    };
                    if let Err(error) = raft.client_write(RaftRequest::Apply(operation)).await {
                        tracing::debug!(node_id, %error, "expiration sweep skipped");
                        break;
                    }
                    let due = raft
                        .with_state_machine(move |state_machine| {
                            Box::pin(async move { state_machine.expiration_due().await })
                        })
                        .await
                        .unwrap_or(false);
                    if !due {
                        break;
                    }
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
            }
        }
    }
}

pub(crate) fn current_time_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u128::from(u64::MAX)) as u64
}

impl RaftStateMachine<TypeConfig> for MemStateMachine {
    type SnapshotData = std::io::Cursor<Vec<u8>>;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> Result<(Option<LogId>, StoredMembership), io::Error> {
        let inner = self.inner.read().await;
        Ok((inner.last_applied, inner.membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: tokio_stream::Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        // Streams the entry being applied appended to (see `take_stream_appends`).
        let mut stream_appends = Vec::new();
        while let Some((entry, responder)) = tokio_stream::StreamExt::try_next(&mut entries).await?
        {
            let mut inner = self.inner.write().await;
            let snapshot_operation = match &entry.payload {
                EntryPayload::Normal(RaftRequest::Apply(operation)) => Some(operation.clone()),
                EntryPayload::Blank | EntryPayload::Membership(_) => None,
            };
            // The entry's clock is applied inside `StateMachine::apply`,
            // where only the replicated clock is visible.
            inner.last_applied = Some(entry.log_id);
            stream_appends.clear();
            let response = match entry.payload {
                EntryPayload::Blank => RaftResponse::Noop,
                EntryPayload::Normal(RaftRequest::Apply(operation)) => {
                    let response = match inner.state.apply(operation) {
                        crate::state_machine::ApplyResult::Response(response) => response,
                        crate::state_machine::ApplyResult::NoResponse => Frame::Null,
                    };
                    stream_appends.extend(inner.state.take_stream_appends());
                    RaftResponse::Applied(response)
                }
                EntryPayload::Membership(membership) => {
                    inner.membership = StoredMembership::new(Some(entry.log_id), membership);
                    RaftResponse::Noop
                }
            };
            if inner.snapshot_state == SnapshotState::Start {
                // A base is being built or folded: operations applied after
                // it started are kept for it, and encoded into the base or
                // written as the next delta once it lands.
                if let Some(operation) = snapshot_operation {
                    inner.snapshot_queue.push(operation);
                }
            } else if let Some(operation) = snapshot_operation {
                // Everything applied on top of the durable coverage point is
                // the next delta record.
                inner.pending_deltas.push(operation);
            }
            // The entry is in the state under this lock, and so it is for
            // every reader the moment the lock lets go.
            inner.applied_waiters.applied(entry.log_id.index);
            drop(inner);
            // Outside the state lock: the waiters only reschedule a read.
            for key in &stream_appends {
                wake_stream_waiters(key);
            }
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn try_create_snapshot_builder(&mut self, force: bool) -> Option<Self::SnapshotBuilder> {
        let inner = self.inner.read().await;
        (force || inner.snapshot_state == SnapshotState::End).then(|| self.clone())
    }

    async fn install_snapshot(
        &mut self,
        meta: &openraft::SnapshotMeta<<TypeConfig as RaftTypeConfig>::LeaderId, NodeId, Node>,
        mut snapshot: Self::SnapshotData,
    ) -> Result<(), io::Error> {
        // Marked before a file is touched. A build in flight gives way as
        // soon as it sees the mark, and none starts: one landing now would
        // write a base of the state this replaces over the one about to be
        // installed, and leave the coverage claiming the installed one.
        let previous = {
            let mut inner = self.inner.write().await;
            std::mem::replace(&mut inner.snapshot_state, SnapshotState::Installing)
        };
        let result = self.replace_state_with_snapshot(meta, &mut snapshot).await;
        if result.is_err() {
            // Nothing landed: a build that was in flight goes on from where
            // it was.
            self.inner.write().await.snapshot_state = previous;
        }
        result
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<
        Option<
            openraft::Snapshot<
                <TypeConfig as RaftTypeConfig>::LeaderId,
                NodeId,
                Node,
                Self::SnapshotData,
            >,
        >,
        io::Error,
    > {
        // Coverage metadata comes from memory; durable instances materialize
        // the blob from disk (base + deltas merged) only when someone asks.
        // Pathless instances keep their payload in memory.
        //
        // The files are opened under the lock the coverage is read under,
        // and read after it: the two belong together, and nobody waits for
        // the disk.
        let (coverage, files, data) = {
            let inner = self.inner.read().await;
            let Some(coverage) = inner.snapshot.clone() else {
                return Ok(None);
            };
            let files = self
                .snapshot_path
                .as_deref()
                .map(SnapshotFiles::open)
                .transpose()?;
            (coverage, files, inner.snapshot_data.clone())
        };
        let data = match files {
            Some(files) => build_snapshot_envelope(files, coverage.last_log_id)?,
            None => data.ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "raft snapshot payload is missing")
            })?,
        };
        Ok(Some(openraft::Snapshot {
            meta: openraft::SnapshotMeta {
                last_log_id: coverage.last_log_id,
                last_membership: coverage.membership,
            },
            snapshot: std::io::Cursor::new(data),
        }))
    }
}

impl RaftSnapshotBuilder<TypeConfig> for MemStateMachine {
    type SnapshotData = std::io::Cursor<Vec<u8>>;

    async fn build_snapshot(
        &mut self,
    ) -> Result<
        openraft::Snapshot<
            <TypeConfig as RaftTypeConfig>::LeaderId,
            NodeId,
            Node,
            Self::SnapshotData,
        >,
        io::Error,
    > {
        // With a durable base and a snapshot directory, a build is one small
        // delta append. When the deltas have outgrown their bounds the base
        // is rebuilt first, from the files alone. A node's very first
        // snapshot, an in-memory instance's, and one made because the files
        // would not fold come off the live state.
        let (coverage, has_path, compaction_allowed) = {
            let inner = self.inner.read().await;
            let allowed = inner.snapshot_state == SnapshotState::End
                && inner
                    .last_full_build
                    .is_none_or(|built| built.elapsed() >= RAFT_COMPACTION_MIN_INTERVAL);
            (
                inner.snapshot.clone(),
                self.snapshot_path.is_some(),
                allowed,
            )
        };
        let compaction_due = coverage.as_ref().is_some_and(|coverage| {
            coverage.delta_bytes >= RAFT_DELTA_COMPACTION_BYTES
                || coverage.delta_count >= RAFT_DELTA_COMPACTION_COUNT
        });
        match coverage {
            Some(coverage) if has_path => {
                if compaction_due && compaction_allowed {
                    match self.compact_snapshot_files().await {
                        Ok(()) => {}
                        // Something else, a build or an install, took the
                        // state machine first: the coverage is its business.
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            return Ok(Self::built(coverage));
                        }
                        // A base that would not read back does not stay one:
                        // the new base comes off the live state, as every base
                        // used to, and reads and writes wait for that.
                        Err(_) => return self.build_full_snapshot().await,
                    }
                }
                self.build_incremental_snapshot().await
            }
            _ => self.build_full_snapshot().await,
        }
    }
}

/// The base with the delta records folded into it: the state at the
/// coverage point, read back from disk, replayed, encoded as a plain base,
/// and written where a compaction commits it from. Files only; the live
/// state is nowhere in it.
fn fold_delta_records_into_base(snapshot_path: &Path) -> io::Result<SnapshotCoverage> {
    let (_, stored, segments) = SnapshotFiles::open(snapshot_path)?
        .read()?
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "raft snapshot base is missing"))?;
    let (mut state, _) = decode_raft_snapshot(&stored.data)?;
    for (segment, _) in &segments {
        for operation in &segment.operations {
            state.advance_logical_time(operation.write_time());
            let _ = state.apply(operation.clone());
        }
    }
    // What an install does after a replay: the counter and the wheel are
    // skipped by serde.
    state.recompute_memory();
    state.rebuild_expiry_wheel();
    state.finish_recovery();
    let folded_at = SnapshotCoverage {
        last_log_id: stored.last_log_id,
        membership: stored.membership,
        delta_bytes: 0,
        delta_count: 0,
    };
    let folded_at = match segments.last() {
        Some((segment, _)) => SnapshotCoverage {
            last_log_id: segment.last_log_id,
            membership: segment.membership.clone(),
            ..folded_at
        },
        None => folded_at,
    };
    let data = encode_raft_snapshot(&state, Vec::new())?;
    // Its own temporary file: an install stages one of its own.
    write_snapshot_file(
        &snapshot_path.with_extension("folding"),
        &StoredSnapshot {
            data,
            last_log_id: folded_at.last_log_id,
            membership: folded_at.membership.clone(),
        },
    )?;
    Ok(folded_at)
}

impl MemStateMachine {
    /// Compaction, on the files alone: the base and the delta records on
    /// disk already are the state at the coverage point, so the new base is
    /// decoded, replayed and written back without the live state, and no
    /// read or write waits for it. Only the bookkeeping at either end and
    /// the rename take the state lock.
    ///
    /// Cloning the live state for this instead held the lock for the whole
    /// clone: 20 ms for 400,000 keys, on every node, as often as the deltas
    /// outgrew their bounds, and longer the more keys there were.
    ///
    /// `Err(WouldBlock)` when something else has the state machine.
    async fn compact_snapshot_files(&self) -> io::Result<()> {
        let snapshot_path = self
            .snapshot_path
            .clone()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "raft snapshot path unset"))?;
        {
            let mut inner = self.inner.write().await;
            if inner.snapshot_state != SnapshotState::End {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "raft snapshot is already in progress",
                ));
            }
            // To the end of this, what apply puts aside is the next delta:
            // the new base stops where the files on disk stop now.
            inner.snapshot_state = SnapshotState::Start;
        }
        let folded = tokio::task::spawn_blocking({
            let snapshot_path = snapshot_path.clone();
            move || fold_delta_records_into_base(&snapshot_path)
        })
        .await
        .unwrap_or_else(|error| Err(io::Error::other(error)));
        self.finish_compaction(&snapshot_path, folded).await
    }

    /// The end of a compaction, all of it under the lock: the folded base
    /// takes the old one's name, or is thrown away.
    async fn finish_compaction(
        &self,
        snapshot_path: &Path,
        folded: io::Result<SnapshotCoverage>,
    ) -> io::Result<()> {
        let folding = snapshot_path.with_extension("folding");
        let mut inner = self.inner.write().await;
        if inner.snapshot_state != SnapshotState::Start {
            // An install began meanwhile, and it ends any build in flight:
            // its base is newer than everything folded here, which goes
            // unused. What apply set aside for the fold still belongs to
            // the live state until the install lands on it.
            let queued = std::mem::take(&mut inner.snapshot_queue);
            inner.pending_deltas.extend(queued);
            drop(inner);
            let _ = fs::remove_file(&folding);
            return Ok(());
        }
        // The state is whole again before anything can fail past this point:
        // a fold that did not come through costs the size of the delta file,
        // and the next build tries again.
        inner.snapshot_state = SnapshotState::End;
        // What was applied meanwhile came after what was already waiting.
        let queued = std::mem::take(&mut inner.snapshot_queue);
        inner.pending_deltas.extend(queued);
        // From here a failure leaves the files as they were: the old base,
        // and the records it does not hold yet.
        let folded_at = folded.inspect_err(|_| {
            let _ = fs::remove_file(&folding);
        })?;
        fs::rename(&folding, snapshot_path)?;
        if inner
            .snapshot
            .as_ref()
            .is_some_and(|coverage| coverage.last_log_id == folded_at.last_log_id)
        {
            // Coverage stood still: the file holds nothing the base does
            // not. Records a forced build appended meanwhile are left where
            // they are; the base's log id tells every reader to skip the
            // rest.
            remove_delta_file(snapshot_path);
            inner.snapshot = Some(folded_at);
        }
        inner.last_full_build = Some(std::time::Instant::now());
        drop(inner);
        sync_parent(snapshot_path)
    }

    /// A node's first snapshot, an in-memory instance's, or one made because
    /// the files on disk would not fold: clone the live state and encode it,
    /// with the operations applied meanwhile, as the base.
    async fn build_full_snapshot(
        &mut self,
    ) -> Result<
        openraft::Snapshot<
            <TypeConfig as RaftTypeConfig>::LeaderId,
            NodeId,
            Node,
            std::io::Cursor<Vec<u8>>,
        >,
        io::Error,
    > {
        let base_state = {
            let mut inner = self.inner.write().await;
            if inner.snapshot_state != SnapshotState::End {
                // Taken, by a build or by an install on its way in. This one
                // answers with the coverage in place: a build that failed
                // here would take the whole node down with it.
                return Ok(Self::coverage_in_place(&inner));
            }
            // The clone already contains everything applied so far. The
            // pending delta operations are only retired once the new base
            // is durable; a failed build puts them back.
            inner.snapshot_state = SnapshotState::Start;
            inner.state.clone().for_snapshot()
        };

        self.build_snapshot_from_base(base_state).await
    }

    /// Incremental build: append one delta record with everything applied
    /// since the durable coverage point, fsync it, and only then advance the
    /// coverage openraft sees. No state clone, no full serialize.
    async fn build_incremental_snapshot(
        &self,
    ) -> Result<
        openraft::Snapshot<
            <TypeConfig as RaftTypeConfig>::LeaderId,
            NodeId,
            Node,
            std::io::Cursor<Vec<u8>>,
        >,
        io::Error,
    > {
        let snapshot_path = self
            .snapshot_path
            .clone()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "raft snapshot path unset"))?;
        let (mut operations, last_log_id, membership, prior_coverage) = {
            let mut inner = self.inner.write().await;
            let operations = std::mem::take(&mut inner.pending_deltas);
            (
                operations,
                inner.last_applied,
                inner.membership.clone(),
                inner.snapshot.clone(),
            )
        };
        let record_bytes = match append_delta_record(
            &delta_file_path(&snapshot_path),
            &DeltaSegment {
                version: RAFT_DELTA_FILE_VERSION,
                last_log_id,
                membership: membership.clone(),
                operations: operations.clone(),
            },
        ) {
            Ok(record_bytes) => record_bytes,
            Err(error) => {
                // Nothing reached the disk: the operations still belong to
                // the next delta, in front of anything applied since.
                let mut inner = self.inner.write().await;
                operations.extend(std::mem::take(&mut inner.pending_deltas));
                inner.pending_deltas = operations;
                return Err(error);
            }
        };
        let mut coverage = prior_coverage.clone().unwrap_or_default();
        {
            let mut inner = self.inner.write().await;
            // An install began while the record was being written. Its base
            // covers the record, and the coverage is its to move now.
            if inner.snapshot_state != SnapshotState::End || inner.snapshot != prior_coverage {
                return Ok(Self::coverage_in_place(&inner));
            }
            coverage.last_log_id = last_log_id;
            coverage.membership = membership;
            coverage.delta_bytes += record_bytes;
            coverage.delta_count += 1;
            inner.snapshot = Some(coverage.clone());
        }
        Ok(Self::built(coverage))
    }

    /// What a build hands back: the coverage it reached, and no blob.
    ///
    /// openraft keeps only the metadata of a snapshot it just built and
    /// asks `get_current_snapshot` for the bytes when a node really needs
    /// them, which is rare: a follower catching up, or a restart. A build
    /// that assembled the whole envelope here read, copied and checksummed
    /// the full base plus every delta on each policy trigger, a few times a
    /// second under load, only for it to be dropped.
    fn built(
        coverage: SnapshotCoverage,
    ) -> openraft::Snapshot<
        <TypeConfig as RaftTypeConfig>::LeaderId,
        NodeId,
        Node,
        std::io::Cursor<Vec<u8>>,
    > {
        openraft::Snapshot {
            meta: openraft::SnapshotMeta {
                last_log_id: coverage.last_log_id,
                last_membership: coverage.membership,
            },
            snapshot: std::io::Cursor::new(Vec::new()),
        }
    }
    async fn build_snapshot_from_base(
        &self,
        base_state: StateMachine,
    ) -> Result<
        openraft::Snapshot<
            <TypeConfig as RaftTypeConfig>::LeaderId,
            NodeId,
            Node,
            std::io::Cursor<Vec<u8>>,
        >,
        io::Error,
    > {
        let base = match self.mark_base().await {
            Ok(base) => base,
            Err(in_place) => return Ok(in_place),
        };
        // Coverage and the operation queues only move once everything
        // below succeeds: the delta file on top of the old base must stay
        // the complete record of these operations until then.
        let encoded = encode_raft_snapshot(&base_state, base.taken.clone());
        self.commit_base(base, encoded).await
    }

    /// The second step of a full build: from the mark on, what is applied
    /// is the next delta's and not the base's. `Err` is what a build gives
    /// way with, the coverage in place.
    async fn mark_base(
        &self,
    ) -> std::result::Result<
        MarkedBase,
        openraft::Snapshot<
            <TypeConfig as RaftTypeConfig>::LeaderId,
            NodeId,
            Node,
            std::io::Cursor<Vec<u8>>,
        >,
    > {
        let mut inner = self.inner.write().await;
        if inner.snapshot_state != SnapshotState::Start {
            // An install began since the clone was taken. What it set aside
            // for this build is the live state's until it lands.
            let queued = std::mem::take(&mut inner.snapshot_queue);
            inner.pending_deltas.extend(queued);
            return Err(Self::coverage_in_place(&inner));
        }
        inner.snapshot_state = SnapshotState::Tail;
        Ok(MarkedBase {
            taken: std::mem::take(&mut inner.snapshot_queue),
            settled: inner.pending_deltas.len(),
            last_log_id: inner.last_applied,
            membership: inner.membership.clone(),
        })
    }

    /// The last step of a full build, all of it under the lock: the encoded
    /// base becomes the file on disk, or the build gives way to an install.
    async fn commit_base(
        &self,
        base: MarkedBase,
        encoded: io::Result<Vec<u8>>,
    ) -> Result<
        openraft::Snapshot<
            <TypeConfig as RaftTypeConfig>::LeaderId,
            NodeId,
            Node,
            std::io::Cursor<Vec<u8>>,
        >,
        io::Error,
    > {
        let MarkedBase {
            taken,
            settled,
            last_log_id,
            membership,
        } = base;
        let mut inner = self.inner.write().await;
        if inner.snapshot_state != SnapshotState::Tail {
            // An install began while the base was encoded. Once it lands
            // the state holds everything this build took; until then the
            // live state still does, and gets it back.
            if inner.snapshot_state == SnapshotState::Installing {
                put_back_unwritten(&mut inner, taken, settled);
            }
            return Ok(Self::coverage_in_place(&inner));
        }
        let data = match encoded {
            Ok(data) => data,
            Err(error) => {
                release_failed_build(&mut inner, taken, settled);
                return Err(error);
            }
        };
        if let Some(path) = &self.snapshot_path {
            // The base goes to disk once; the bytes are not kept in memory
            // on a node that can read them back.
            let stored = StoredSnapshot {
                data,
                last_log_id,
                membership: membership.clone(),
            };
            if let Err(error) = persist_raft_snapshot(path, &stored) {
                release_failed_build(&mut inner, taken, settled);
                return Err(error);
            }
            // The new base covers every delta record.
            remove_delta_file(path);
            inner.snapshot_data = None;
        } else {
            // Pathless instances have nothing to read a blob back from.
            inner.snapshot_data = Some(data);
        }
        // What was waiting when the base was marked is in it now. What was
        // applied since came after the mark, and is the next delta's.
        let at = settled.min(inner.pending_deltas.len());
        inner.pending_deltas.drain(..at);
        inner.snapshot_state = SnapshotState::End;
        let coverage = SnapshotCoverage {
            last_log_id,
            membership,
            delta_bytes: 0,
            delta_count: 0,
        };
        inner.snapshot = Some(coverage.clone());
        inner.last_full_build = Some(std::time::Instant::now());
        drop(inner);
        Ok(Self::built(coverage))
    }

    /// The landing of an install: the file on disk first, then the state,
    /// the coverage and the queues, in one go under the lock.
    async fn replace_state_with_snapshot(
        &mut self,
        meta: &openraft::SnapshotMeta<<TypeConfig as RaftTypeConfig>::LeaderId, NodeId, Node>,
        snapshot: &mut std::io::Cursor<Vec<u8>>,
    ) -> io::Result<()> {
        let mut data = Vec::new();
        std::io::Read::read_to_end(snapshot, &mut data)?;
        let (mut state, pending_operations) = decode_snapshot_blob(&data)?;
        for operation in pending_operations {
            state.advance_logical_time(operation.write_time());
            let _ = state.apply(operation);
        }
        // The memory counter is skipped by serde and must be rebuilt from
        // the restored data before the node serves anything; so must the
        // expiry wheel (also serde-skipped).
        state.recompute_memory();
        state.rebuild_expiry_wheel();
        state.finish_recovery();
        // Normalize whatever arrived (envelope or legacy payload) into a
        // clean full base so later envelope builds embed plain payload bytes.
        data = encode_raft_snapshot(&state, Vec::new())?;
        if let Some(path) = &self.snapshot_path {
            persist_raft_snapshot(
                path,
                &StoredSnapshot {
                    data: data.clone(),
                    last_log_id: meta.last_log_id,
                    membership: meta.last_membership.clone(),
                },
            )?;
        }
        let mut inner = self.inner.write().await;
        // The limit is this node's own and not in any snapshot.
        state.set_max_memory(inner.state.max_memory_limit());
        inner.state = state;
        inner.last_applied = meta.last_log_id;
        inner.membership = meta.last_membership.clone();
        inner.snapshot_state = SnapshotState::End;
        if let Some(applied) = meta.last_log_id {
            inner.applied_waiters.applied(applied.index);
        }
        // Everything applied before is in the installed state, and whatever
        // a build in flight had set aside is of the state this replaces.
        inner.snapshot_queue.clear();
        inner.pending_deltas.clear();
        // The installed snapshot covers everything; delta records are stale.
        if let Some(path) = &self.snapshot_path {
            remove_delta_file(path);
            inner.snapshot_data = None;
        } else {
            inner.snapshot_data = Some(data);
        }
        inner.snapshot = Some(SnapshotCoverage {
            last_log_id: meta.last_log_id,
            membership: meta.last_membership.clone(),
            delta_bytes: 0,
            delta_count: 0,
        });
        Ok(())
    }

    /// What a build that found the state machine taken answers with: the
    /// coverage in place. Nothing of what it made may reach a file, it is
    /// of a state an install is replacing or has replaced.
    fn coverage_in_place(
        inner: &MemState,
    ) -> openraft::Snapshot<
        <TypeConfig as RaftTypeConfig>::LeaderId,
        NodeId,
        Node,
        std::io::Cursor<Vec<u8>>,
    > {
        Self::built(inner.snapshot.clone().unwrap_or_default())
    }
}

pub type SharedMemStateMachine = Arc<Mutex<MemStateMachine>>;

pub type RaftHandle = openraft::Raft<TypeConfig, MemStateMachine>;
pub type PeerMap = Arc<Mutex<BTreeMap<NodeId, RaftHandle>>>;

#[derive(Clone)]
pub struct MemNetworkFactory {
    peers: PeerMap,
}

#[derive(Clone)]
pub struct MemNetwork {
    target: NodeId,
    peers: PeerMap,
}

impl MemNetworkFactory {
    fn new(peers: PeerMap) -> Self {
        Self { peers }
    }
}

impl RaftNetworkFactory<TypeConfig> for MemNetworkFactory {
    type Network = MemNetwork;

    async fn new_client(&mut self, target: NodeId, _node: &Node) -> Self::Network {
        MemNetwork {
            target,
            peers: Arc::clone(&self.peers),
        }
    }
}

impl MemNetwork {
    async fn target(&self) -> Result<RaftHandle, RPCError<TypeConfig>> {
        self.peers
            .lock()
            .await
            .get(&self.target)
            .cloned()
            .ok_or_else(|| {
                RPCError::Unreachable(Unreachable::from_string(format!(
                    "raft node {} is not registered",
                    self.target
                )))
            })
    }
}

#[derive(Clone)]
pub struct TcpNetworkControl {
    blocked_links: Arc<Mutex<BTreeSet<(NodeId, NodeId)>>>,
}

impl TcpNetworkControl {
    pub async fn block_link(&self, from: NodeId, to: NodeId) {
        self.blocked_links.lock().await.insert((from, to));
    }

    pub async fn unblock_link(&self, from: NodeId, to: NodeId) {
        self.blocked_links.lock().await.remove(&(from, to));
    }

    pub async fn block_bidirectional(&self, first: NodeId, second: NodeId) {
        let mut blocked_links = self.blocked_links.lock().await;
        blocked_links.insert((first, second));
        blocked_links.insert((second, first));
    }

    pub async fn unblock_bidirectional(&self, first: NodeId, second: NodeId) {
        let mut blocked_links = self.blocked_links.lock().await;
        blocked_links.remove(&(first, second));
        blocked_links.remove(&(second, first));
    }

    async fn is_blocked(&self, from: NodeId, to: NodeId) -> bool {
        self.blocked_links.lock().await.contains(&(from, to))
    }
}

impl Default for TcpNetworkControl {
    fn default() -> Self {
        Self {
            blocked_links: Arc::new(Mutex::new(BTreeSet::new())),
        }
    }
}

#[derive(Clone)]
pub struct TcpNetworkFactory {
    source: NodeId,
    control: TcpNetworkControl,
    peer_connector: Option<PeerConnector>,
}

#[derive(Clone)]
pub struct TcpNetwork {
    source: NodeId,
    target: NodeId,
    address: String,
    control: TcpNetworkControl,
    peer_connector: Option<PeerConnector>,
}

impl TcpNetworkFactory {
    fn new(
        source: NodeId,
        control: TcpNetworkControl,
        peer_connector: Option<PeerConnector>,
    ) -> Self {
        Self {
            source,
            control,
            peer_connector,
        }
    }
}

impl RaftNetworkFactory<TypeConfig> for TcpNetworkFactory {
    type Network = TcpNetwork;

    async fn new_client(&mut self, target: NodeId, node: &Node) -> Self::Network {
        TcpNetwork {
            source: self.source,
            target,
            address: node.addr.clone(),
            control: self.control.clone(),
            peer_connector: self.peer_connector.clone(),
        }
    }
}

impl TcpNetwork {
    async fn send(
        &self,
        request: NetworkRequest,
        option: &RPCOption,
    ) -> Result<NetworkResponse, RPCError<TypeConfig>> {
        if self.control.is_blocked(self.source, self.target).await {
            return Err(RPCError::Unreachable(Unreachable::from_string(format!(
                "raft network link {} -> {} is blocked",
                self.source, self.target
            ))));
        }
        send_rpc(&self.address, request, option, self.peer_connector.clone()).await
    }
}

type NetworkStream = PeerStream;

async fn connect(
    address: &str,
    option: &RPCOption,
    peer_connector: Option<PeerConnector>,
) -> Result<NetworkStream, RPCError<TypeConfig>> {
    let stream = timeout(option.soft_ttl(), TcpStream::connect(address))
        .await
        .map_err(|error| RPCError::Unreachable(Unreachable::from_string(error.to_string())))?
        .map_err(|error| RPCError::Unreachable(Unreachable::from_string(error.to_string())))?;
    // Nagle off on this end too; the accepting end already asks for it. A
    // request goes out as a length and then a payload, and with Nagle on the
    // second of two small writes waits for the first one's acknowledgement,
    // which the peer holds back: tens of milliseconds on every exchange, on
    // a persistent connection most of all.
    stream.set_nodelay(true).map_err(|error| {
        RPCError::Network(openraft::error::NetworkError::from_string(format!(
            "enable TCP_NODELAY on raft rpc connection: {error}"
        )))
    })?;
    let Some(connector) = peer_connector else {
        return Ok(Box::pin(stream));
    };
    let socket_addr = address.parse::<std::net::SocketAddr>().map_err(|error| {
        RPCError::Network(openraft::error::NetworkError::from_string(format!(
            "raft peer address is invalid: {error}"
        )))
    })?;
    timeout(option.soft_ttl(), connector.connect(socket_addr, stream))
        .await
        .map_err(|error| {
            RPCError::Unreachable(Unreachable::from_string(format!(
                "raft peer handshake timed out: {error}"
            )))
        })?
        .map_err(|error| {
            RPCError::Unreachable(Unreachable::from_string(format!(
                "raft peer handshake failed: {error}"
            )))
        })
}

/// Connections to peers that finished an exchange and wait for the next one.
///
/// openraft asks for an exchange of its own per heartbeat, vote and forwarded
/// client request, and each of those used to open a connection first: a TCP
/// handshake on every idle heartbeat, and a TLS one as well where replication
/// is encrypted. A connection that came through an exchange whole goes back
/// here, and the next request to the same address takes it.
#[derive(Default)]
struct PeerConnections {
    plain: std::sync::Mutex<HashMap<String, Vec<NetworkStream>>>,
    tls: std::sync::Mutex<HashMap<String, Vec<NetworkStream>>>,
}

/// Idle connections kept per peer. A kept one costs a parked task and a
/// socket; a dropped one costs a handshake for the request after it, and a
/// port held for half a minute in TIME_WAIT. So the number is well above
/// the concurrency a peer normally sees: with too few, requests that arrive
/// together each open their own connection and find the pool full when they
/// return, which under thousands of forwarded reads a second drained every
/// ephemeral port on the machine and took the cluster down.
const PEER_IDLE_CONNECTIONS: usize = 64;

/// Read runs in flight from here to leaders at once. A run that would be
/// the next waits its turn instead of opening another connection: the
/// leader answers them far faster than a connection can be made.
static READ_FORWARDS: Semaphore = Semaphore::const_new(PEER_IDLE_CONNECTIONS);

static PEER_CONNECTIONS: LazyLock<PeerConnections> = LazyLock::new(PeerConnections::default);

fn idle_connections(tls: bool) -> &'static std::sync::Mutex<HashMap<String, Vec<NetworkStream>>> {
    if tls {
        &PEER_CONNECTIONS.tls
    } else {
        &PEER_CONNECTIONS.plain
    }
}

/// The connection a request to `address` reuses, if one is waiting.
fn take_connection(address: &str, tls: bool) -> Option<NetworkStream> {
    let mut idle = idle_connections(tls)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let waiting = idle.get_mut(address)?;
    let stream = waiting.pop();
    if waiting.is_empty() {
        idle.remove(address);
    }
    stream
}

fn keep_connection(address: &str, tls: bool, stream: NetworkStream) {
    let mut idle = idle_connections(tls)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let waiting = idle.entry(address.to_owned()).or_default();
    if waiting.len() < PEER_IDLE_CONNECTIONS {
        waiting.push(stream);
    }
}

/// How an exchange ended when the peer gave no response.
enum Answered {
    Response(NetworkResponse),
    /// The request did not leave whole: a part of it is nothing to the
    /// peer, so it never ran.
    Unsent,
    /// The request left whole and the peer closed the connection without
    /// answering: one that went stale while it waited, or a peer that did
    /// the work and died before it could say so. Either nothing ran, or
    /// what ran was a raft rpc, which says the same thing twice, or a
    /// client request, which is answered again from its request id. So the
    /// same bytes may go out once more on another connection, unless they
    /// are a script.
    Unanswered,
}

fn rpc_timed_out(what: &'static str) -> RPCError<TypeConfig> {
    RPCError::Unreachable(Unreachable::from_string(what))
}

/// One request on one open connection, and its response. The length and the
/// payload leave in a single write.
async fn exchange(
    stream: &mut NetworkStream,
    payload: &[u8],
    option: &RPCOption,
) -> Result<Answered, RPCError<TypeConfig>> {
    let unreachable =
        |error: std::io::Error| RPCError::Unreachable(Unreachable::from_string(error.to_string()));
    let header = u32::try_from(payload.len())
        .map_err(|_| {
            RPCError::Network(openraft::error::NetworkError::from_string(
                "raft rpc request length overflows u32",
            ))
        })?
        .to_be_bytes();
    let mut frame = Buf::chain(&header[..], payload);
    let written = timeout(option.soft_ttl(), async {
        stream.write_all_buf(&mut frame).await?;
        stream.flush().await
    })
    .await;
    match written {
        Ok(Ok(_)) => {}
        Ok(Err(_)) => return Ok(Answered::Unsent),
        Err(_) => {
            return Err(rpc_timed_out("raft rpc request write timed out"));
        }
    }

    let mut header = [0_u8; 4];
    let read = timeout(option.soft_ttl(), stream.read_exact(&mut header)).await;
    match read {
        Ok(Ok(_)) => {}
        // The peer shut the connection without a word: one that went stale
        // while it waited here.
        Ok(Err(_)) => return Ok(Answered::Unanswered),
        Err(_) => return Err(rpc_timed_out("raft rpc response timed out")),
    }
    let length = u32::from_be_bytes(header) as usize;
    if length > NETWORK_MAX_FRAME {
        return Err(RPCError::Network(
            openraft::error::NetworkError::from_string(
                "raft rpc response exceeds maximum frame size",
            ),
        ));
    }
    let mut payload = vec![0_u8; length];
    timeout(option.soft_ttl(), stream.read_exact(&mut payload))
        .await
        .map_err(|_| rpc_timed_out("raft rpc response timed out"))?
        .map_err(unreachable)?;
    bincode::deserialize(&payload)
        .map(Answered::Response)
        .map_err(|error| {
            RPCError::Network(openraft::error::NetworkError::from_string(
                error.to_string(),
            ))
        })
}

async fn send_rpc(
    address: &str,
    request: NetworkRequest,
    option: &RPCOption,
    peer_connector: Option<PeerConnector>,
) -> Result<NetworkResponse, RPCError<TypeConfig>> {
    let payload = bincode::serialize(&request).map_err(|error| {
        RPCError::Network(openraft::error::NetworkError::from_string(
            error.to_string(),
        ))
    })?;
    if payload.len() > NETWORK_MAX_FRAME {
        return Err(RPCError::Network(
            openraft::error::NetworkError::from_string(
                "raft rpc request exceeds maximum frame size",
            ),
        ));
    }
    let tls = peer_connector.is_some();
    let mut waiting = take_connection(address, tls);
    // A connection that waited here may have gone stale while it did, so
    // its request gets a second try on a new one. A connection opened for
    // this request that closes without a word says the peer is down, and
    // asking again at once says it twice.
    let closed_without_an_answer = || {
        RPCError::Unreachable(Unreachable::from_string(
            "raft rpc connection closed before a response",
        ))
    };
    let mut second_try = waiting.is_some();
    let runs_once = matches!(request, NetworkRequest::Script(_));
    // Whether the request already left whole once. A second try that cannot
    // connect then says nothing about the first: the peer may have done the
    // work and died before it could answer, so the caller is told that, and
    // never that the request was refused.
    let mut left_whole = false;
    loop {
        let mut stream = match waiting.take() {
            Some(waiting) => waiting,
            None => match connect(address, option, peer_connector.clone()).await {
                Ok(stream) => stream,
                Err(_) if left_whole => return Err(closed_without_an_answer()),
                Err(error) => return Err(error),
            },
        };
        match exchange(&mut stream, &payload, option).await? {
            Answered::Response(response) => {
                keep_connection(address, tls, stream);
                return Ok(response);
            }
            // A script is known by no request id once it runs: sent again it
            // would do its writes again.
            Answered::Unanswered if runs_once => return Err(closed_without_an_answer()),
            Answered::Unanswered => left_whole = true,
            Answered::Unsent => {}
        }
        if !second_try {
            return Err(closed_without_an_answer());
        }
        second_try = false;
    }
}

async fn send_snapshot_rpc(
    address: &str,
    vote: Vote,
    meta: openraft::SnapshotMeta<<TypeConfig as RaftTypeConfig>::LeaderId, NodeId, Node>,
    data: Vec<u8>,
    cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
    option: &RPCOption,
    peer_connector: Option<PeerConnector>,
) -> Result<NetworkResponse, StreamingError<TypeConfig>> {
    tokio::pin!(cancel);
    let mut stream = connect(address, option, peer_connector)
        .await
        .map_err(StreamingError::from)?;
    let total_len = u64::try_from(data.len()).map_err(|_| {
        StreamingError::Network(openraft::error::NetworkError::from_string(
            "raft snapshot length overflows u64",
        ))
    })?;
    if total_len > NETWORK_MAX_SNAPSHOT_SIZE {
        return Err(StreamingError::Network(
            openraft::error::NetworkError::from_string("raft snapshot exceeds maximum size"),
        ));
    }

    let start_request = NetworkRequest::SnapshotStart {
        vote,
        total_len,
        checksum: snapshot_checksum(&data),
        offset: 0,
        meta,
    };

    tokio::select! {
        closed = &mut cancel => return Err(StreamingError::Closed(closed)),
        result = write_network_message(&mut stream, &start_request) => result.map_err(|error| StreamingError::Network(
            openraft::error::NetworkError::from_string(error.to_string())
        ))?,
    }
    let offset_response = tokio::select! {
        closed = &mut cancel => return Err(StreamingError::Closed(closed)),
        result = read_network_response(&mut stream, option) => result.map_err(StreamingError::Network)?,
    };
    let offset = match offset_response {
        NetworkResponse::SnapshotResume(Ok(offset)) => offset,
        NetworkResponse::SnapshotResume(Err(error)) => {
            return Err(StreamingError::Network(
                openraft::error::NetworkError::from_string(error),
            ));
        }
        _ => {
            return Err(StreamingError::Network(
                openraft::error::NetworkError::from_string(
                    "unexpected raft snapshot resume response",
                ),
            ));
        }
    };
    let offset = usize::try_from(offset).map_err(|_| {
        StreamingError::Network(openraft::error::NetworkError::from_string(
            "raft snapshot resume offset overflows usize",
        ))
    })?;
    if offset > data.len() {
        return Err(StreamingError::Network(
            openraft::error::NetworkError::from_string(
                "raft snapshot resume offset exceeds snapshot length",
            ),
        ));
    }

    for chunk in data[offset..].chunks(SNAPSHOT_CHUNK_SIZE) {
        tokio::select! {
            closed = &mut cancel => return Err(StreamingError::Closed(closed)),
            result = write_raw_frame(&mut stream, chunk) => {
                result.map_err(|error| StreamingError::Network(
                    openraft::error::NetworkError::from_string(error.to_string())
                ))?;
            }
        }
    }
    stream.flush().await.map_err(|error| {
        StreamingError::Network(openraft::error::NetworkError::from_string(
            error.to_string(),
        ))
    })?;

    read_network_response(&mut stream, option)
        .await
        .map_err(StreamingError::Network)
}

async fn read_network_response(
    stream: &mut (impl AsyncRead + Unpin),
    option: &RPCOption,
) -> Result<NetworkResponse, openraft::error::NetworkError<TypeConfig>> {
    let mut header = [0_u8; 4];
    timeout(option.soft_ttl(), stream.read_exact(&mut header))
        .await
        .map_err(|error| openraft::error::NetworkError::from_string(error.to_string()))?
        .map_err(|error| openraft::error::NetworkError::from_string(error.to_string()))?;
    let length = u32::from_be_bytes(header) as usize;
    if length > NETWORK_MAX_FRAME {
        return Err(openraft::error::NetworkError::from_string(
            "raft rpc response exceeds maximum frame size",
        ));
    }
    let mut payload = vec![0_u8; length];
    timeout(option.soft_ttl(), stream.read_exact(&mut payload))
        .await
        .map_err(|error| openraft::error::NetworkError::from_string(error.to_string()))?
        .map_err(|error| openraft::error::NetworkError::from_string(error.to_string()))?;
    bincode::deserialize(&payload)
        .map_err(|error| openraft::error::NetworkError::from_string(error.to_string()))
}

pub async fn send_client_request(
    address: &str,
    request: Request,
    option: &RPCOption,
) -> CacheResult<Frame> {
    send_client_request_with_id(address, new_client_request_id(), request, option, None).await
}

pub async fn send_client_request_with_id(
    address: &str,
    request_id: ClientRequestId,
    request: Request,
    option: &RPCOption,
    peer_connector: Option<PeerConnector>,
) -> CacheResult<Frame> {
    let response = send_rpc(
        address,
        NetworkRequest::Client {
            request_id,
            request,
        },
        option,
        peer_connector,
    )
    .await
    .map_err(|error| Error::server(format!("send client request: {error}")))?;
    match response {
        NetworkResponse::Client(Ok(frame)) => Ok(frame),
        NetworkResponse::Client(Err(error)) => Err(Error::server(error)),
        _ => Err(Error::server("unexpected client rpc response")),
    }
}

pub async fn send_transaction_request(
    address: &str,
    requests: Vec<Request>,
    option: &RPCOption,
) -> CacheResult<Frame> {
    send_transaction_request_with_id(
        address,
        new_client_request_id(),
        requests,
        Vec::new(),
        option,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn send_transaction_request_with_id(
    address: &str,
    request_id: ClientRequestId,
    requests: Vec<Request>,
    watch_expectations: Vec<(Bytes, Option<u64>)>,
    option: &RPCOption,
    peer_connector: Option<PeerConnector>,
) -> CacheResult<Frame> {
    let response = send_rpc(
        address,
        NetworkRequest::Transaction {
            request_id,
            requests,
            watch_expectations,
        },
        option,
        peer_connector,
    )
    .await
    .map_err(|error| Error::server(format!("send transaction request: {error}")))?;
    match response {
        NetworkResponse::Client(Ok(frame)) => Ok(frame),
        NetworkResponse::Client(Err(error)) => Err(Error::server(error)),
        _ => Err(Error::server("unexpected transaction rpc response")),
    }
}

/// Hand the leader a script to run for a client connected here. Scripts
/// take up to their whole time budget, so this RPC waits longer than the
/// ones that only carry plain commands.
pub async fn send_script_request(
    address: &str,
    plan: crate::lua::ScriptPlan,
    peer_connector: Option<PeerConnector>,
) -> CacheResult<Frame> {
    let option = RPCOption::new(crate::lua::script_rpc_timeout(&plan));
    let response = send_rpc(
        address,
        NetworkRequest::Script(Box::new(plan)),
        &option,
        peer_connector,
    )
    .await
    .map_err(|error| Error::server(format!("send script request: {error}")))?;
    match response {
        NetworkResponse::Client(Ok(frame)) => Ok(frame),
        NetworkResponse::Client(Err(error)) => Err(Error::server(error)),
        _ => Err(Error::server("unexpected script rpc response")),
    }
}

pub async fn send_client_batch_request(
    address: &str,
    requests: Vec<Request>,
    option: &RPCOption,
) -> CacheResult<ClientBatchOutcome> {
    let items = requests
        .into_iter()
        .map(|request| (new_client_request_id(), request))
        .collect();
    send_client_batch_request_with_ids(address, items, option, None).await
}

pub async fn send_client_batch_request_with_ids(
    address: &str,
    items: Vec<(ClientRequestId, Request)>,
    option: &RPCOption,
    peer_connector: Option<PeerConnector>,
) -> CacheResult<ClientBatchOutcome> {
    if !client_batch_fits(&items) {
        return Err(Error::protocol("client batch exceeds configured limits"));
    }
    let response = send_rpc(
        address,
        NetworkRequest::ClientBatch { items },
        option,
        peer_connector,
    )
    .await
    .map_err(|error| Error::server(format!("send client batch request: {error}")))?;
    match response {
        NetworkResponse::ClientBatch(Ok(outcome)) => Ok(outcome),
        NetworkResponse::ClientBatch(Err(error)) => Err(Error::server(error)),
        _ => Err(Error::server("unexpected client batch rpc response")),
    }
}

fn rpc_response_error(error: String) -> RPCError<TypeConfig> {
    RPCError::Network(openraft::error::NetworkError::from_string(error))
}

impl RaftNetworkV2<TypeConfig> for TcpNetwork {
    type SnapshotData = std::io::Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<TypeConfig>, RPCError<TypeConfig>> {
        let started = std::time::Instant::now();
        let result = match self.send(NetworkRequest::Append(rpc), &option).await? {
            NetworkResponse::Append(response) => response.map_err(rpc_response_error),
            _ => Err(rpc_response_error(
                "unexpected raft rpc response".to_string(),
            )),
        };
        LEADER_APPEND_RPC_METRICS.record(
            started.elapsed().as_micros() as u64,
            option.soft_ttl().as_micros() as u64,
        );
        result
    }

    /// Pipelined replication over one persistent connection.
    ///
    /// The default `stream_append_sequential` sends one AppendEntries and
    /// waits for its response before the next, so every batch pays a full
    /// round trip plus a fresh TCP handshake (our `send` connects per
    /// call), and the follower's WAL syncs never coalesce across batches.
    /// This implementation opens one connection per replication stream,
    /// forwards requests as they arrive (bounded in-flight), and reads
    /// responses in request order — the follower's session loop processes
    /// frames sequentially, so responses come back ordered.
    fn stream_append<'s, S>(
        &'s mut self,
        input: S,
        option: RPCOption,
    ) -> openraft::base::BoxFuture<
        's,
        Result<
            openraft::base::BoxStream<
                's,
                Result<StreamAppendResult<TypeConfig>, RPCError<TypeConfig>>,
            >,
            RPCError<TypeConfig>,
        >,
    >
    where
        S: futures_util::Stream<Item = AppendEntriesRequest<TypeConfig>>
            + OptionalSend
            + Unpin
            + 'static,
    {
        let source = self.source;
        let target = self.target;
        let address = self.address.clone();
        let control = self.control.clone();
        let peer_connector = self.peer_connector.clone();

        Box::pin(async move {
            if control.is_blocked(source, target).await {
                return Err(RPCError::Unreachable(Unreachable::from_string(format!(
                    "raft network link {source} -> {target} is blocked"
                ))));
            }
            let idle_timeout = STREAM_IDLE_TIMEOUT;
            let stream = connect(&address, &option, peer_connector).await?;
            let (reader, mut writer) = tokio::io::split(stream);

            // (prev, last] per sent request, consumed by the reader in send
            // order. The bounded channel caps in-flight RPCs so a stalled
            // follower cannot grow the queue without bound.
            let (range_tx, range_rx) =
                tokio::sync::mpsc::channel::<(Option<LogId>, Option<LogId>)>(APPEND_PIPELINE_DEPTH);

            tokio::spawn(async move {
                let mut input = input;
                while let Some(request) = input.next().await {
                    // Partition control stays per-request: an established
                    // stream must stop the moment its link is blocked.
                    if control.is_blocked(source, target).await {
                        break;
                    }
                    let prev = request.prev_log_id;
                    let last = request
                        .entries
                        .last()
                        .map(|entry| entry.log_id())
                        .or(request.prev_log_id);
                    let payload = match bincode::serialize(&NetworkRequest::Append(request)) {
                        Ok(payload) => payload,
                        Err(_) => break,
                    };
                    if payload.len() > NETWORK_MAX_FRAME {
                        break;
                    }
                    let header = (payload.len() as u32).to_be_bytes();
                    let mut frame = Buf::chain(&header[..], &payload[..]);
                    let write = async {
                        writer.write_all_buf(&mut frame).await?;
                        writer.flush().await
                    };
                    if timeout(idle_timeout, write).await.is_err() {
                        break;
                    }
                    if range_tx.send((prev, last)).await.is_err() {
                        break;
                    }
                }
                // Dropping range_tx tells the reader the stream is done
                // once every outstanding response has been consumed.
            });

            let stream_option = RPCOption::new(STREAM_IDLE_TIMEOUT);
            let output = futures_util::stream::unfold(
                (reader, range_rx, false, stream_option),
                |(mut reader, mut range_rx, stopped, stream_option)| async move {
                    if stopped {
                        return None;
                    }
                    // Safe to wait on the queue first: a response cannot
                    // arrive before its request (and range) was sent, and a
                    // closed empty queue means the writer is done.
                    let (prev, last) = range_rx.recv().await?;
                    let started = std::time::Instant::now();
                    let response = match read_network_response(&mut reader, &stream_option).await {
                        Ok(response) => response,
                        Err(_) => {
                            LEADER_APPEND_RPC_METRICS.record(
                                started.elapsed().as_micros() as u64,
                                stream_option.soft_ttl().as_micros() as u64,
                            );
                            return None;
                        }
                    };
                    LEADER_APPEND_RPC_METRICS.record(
                        started.elapsed().as_micros() as u64,
                        stream_option.soft_ttl().as_micros() as u64,
                    );
                    let NetworkResponse::Append(append) = response else {
                        return None;
                    };
                    match append {
                        Ok(resp) => {
                            let stop = match &resp {
                                AppendEntriesResponse::Success => false,
                                AppendEntriesResponse::PartialSuccess(matched) => {
                                    matched.as_ref() != last.as_ref()
                                }
                                _ => true,
                            };
                            let item = Ok(resp.into_stream_result(prev, last));
                            Some((item, (reader, range_rx, stop, stream_option)))
                        }
                        Err(error) => {
                            let item = Err(rpc_response_error(error));
                            Some((item, (reader, range_rx, true, stream_option)))
                        }
                    }
                },
            );

            Ok(Box::pin(output) as openraft::base::BoxStream<'s, _>)
        })
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        match self.send(NetworkRequest::Vote(rpc), &option).await? {
            NetworkResponse::Vote(response) => response.map_err(rpc_response_error),
            _ => Err(rpc_response_error(
                "unexpected raft rpc response".to_string(),
            )),
        }
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        match self.send(NetworkRequest::PreVote(rpc), &option).await? {
            NetworkResponse::Vote(response) => response.map_err(rpc_response_error),
            _ => Err(rpc_response_error(
                "unexpected raft rpc response".to_string(),
            )),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        mut snapshot: openraft::alias::SnapshotOf<TypeConfig, Self::SnapshotData>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let mut data = Vec::new();
        std::io::Read::read_to_end(&mut snapshot.snapshot, &mut data).map_err(|error| {
            StreamingError::Network(openraft::error::NetworkError::from_string(
                error.to_string(),
            ))
        })?;
        let response = send_snapshot_rpc(
            &self.address,
            vote,
            snapshot.meta,
            data,
            cancel,
            &option,
            self.peer_connector.clone(),
        )
        .await?;
        match response {
            NetworkResponse::Snapshot(response) => response.map_err(|error| {
                StreamingError::Network(openraft::error::NetworkError::from_string(error))
            }),
            _ => Err(StreamingError::Network(
                openraft::error::NetworkError::from_string("unexpected raft rpc response"),
            )),
        }
    }

    fn backoff(&self) -> Option<Backoff> {
        Some(Backoff::new(std::iter::repeat(Duration::from_millis(25))))
    }
}

pub async fn serve_raft_rpc(
    listener: TcpListener,
    raft: RaftHandle,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> CacheResult<()> {
    serve_raft_rpc_with_peers(listener, raft, shutdown, None).await
}

/// How long a peer has to say who it is.
const PEER_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a listener that could not accept waits before trying again.
pub(crate) const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(50);

/// Whether an `accept` that failed says nothing about the listener: the
/// connection was reset before it could be accepted, or the process ran out
/// of file descriptors or buffers. The next `accept` may well work, so the
/// listener goes on. Any other error is the listener's own, and ends it.
pub(crate) fn accept_failure_passes(error: &io::Error) -> bool {
    use std::io::ErrorKind;
    matches!(
        error.kind(),
        ErrorKind::ConnectionAborted
            | ErrorKind::Interrupted
            | ErrorKind::OutOfMemory
            | ErrorKind::WouldBlock
    ) || matches!(
        error.raw_os_error(),
        Some(libc::ECONNABORTED | libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM)
    )
}

pub async fn serve_raft_rpc_with_peers(
    listener: TcpListener,
    raft: RaftHandle,
    shutdown: tokio::sync::watch::Receiver<bool>,
    peer_acceptor: Option<PeerAcceptor>,
) -> CacheResult<()> {
    let shutdown = Arc::new(shutdown);
    loop {
        tokio::select! {
            result = listener.accept() => {
                let (stream, peer) = match result {
                    Ok(accepted) => accepted,
                    Err(error) if accept_failure_passes(&error) => {
                        tracing::warn!(%error, "accepting a raft connection failed, going on");
                        tokio::time::sleep(ACCEPT_RETRY_DELAY).await;
                        continue;
                    }
                    Err(source) => return Err(Error::io("accept raft rpc connection", source)),
                };
                // Raft RPC traffic is many small messages (votes, appends,
                // heartbeats): Nagle + delayed-ACK would add tens of ms to
                // every replication round.
                if let Err(error) = stream.set_nodelay(true) {
                    tracing::warn!(%error, "a raft connection could not skip Nagle, dropping it");
                    continue;
                }
                let raft = raft.clone();
                let shutdown = shutdown.clone();
                let peer_acceptor = peer_acceptor.clone();
                tokio::spawn(async move {
                    let result = match peer_acceptor {
                        Some(acceptor) => {
                            match timeout(PEER_HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                                Ok(Ok(stream)) => handle_raft_rpc(stream, raft, shutdown).await,
                                Ok(Err(error)) => {
                                    tracing::warn!(%peer, %error, "a raft peer was turned away");
                                    return;
                                }
                                Err(_) => Err(Error::server("raft peer handshake timed out")),
                            }
                        }
                        None => handle_raft_rpc(stream, raft, shutdown).await,
                    };
                    if let Err(error) = result {
                        tracing::debug!(%error, "raft rpc connection failed");
                    }
                });
            }
            result = wait_for_raft_shutdown(shutdown.clone()) => {
                result?;
                return Ok(());
            }
        }
    }
}

async fn wait_for_raft_shutdown(
    shutdown: Arc<tokio::sync::watch::Receiver<bool>>,
) -> CacheResult<()> {
    let mut receiver = shutdown.as_ref().clone();
    receiver
        .wait_for(|value| *value)
        .await
        .map(|_| ())
        .map_err(|_| Error::server("raft shutdown signal was closed"))
}

async fn handle_raft_rpc(
    mut stream: impl AsyncRead + tokio::io::AsyncWrite + Unpin + Send,
    raft: RaftHandle,
    shutdown: Arc<tokio::sync::watch::Receiver<bool>>,
) -> CacheResult<()> {
    // Persistent session: one connection serves many raft RPCs. Clean client
    // EOF (no bytes) ends the session; partial frames surface as errors.
    loop {
        let shutdown = Arc::clone(&shutdown);
        let request = tokio::select! {
            result = read_network_message(&mut stream) => match result {
                Ok(Some(request)) => request,
                Ok(None) => {
                    return Ok(());
                }
                Err(error) => {
                    return Err(error);
                }
            },
            result = wait_for_raft_shutdown(shutdown) => {
                result?;
                return Ok(());
            }
        };
        let response = match request {
            NetworkRequest::Append(request) => {
                let append_started = std::time::Instant::now();
                let append_result = raft
                    .append_entries(request)
                    .await
                    .map_err(|error| error.to_string());
                FOLLOWER_APPEND_METRICS
                    .record(append_started.elapsed().as_micros() as u64, u64::MAX);
                NetworkResponse::Append(append_result)
            }
            NetworkRequest::Vote(request) => {
                NetworkResponse::Vote(raft.vote(request).await.map_err(|error| error.to_string()))
            }
            NetworkRequest::PreVote(request) => NetworkResponse::Vote(
                raft.pre_vote(request)
                    .await
                    .map_err(|error| error.to_string()),
            ),
            NetworkRequest::Client {
                request_id,
                request,
            } => {
                let response = execute_client_request_with_id(&raft, request_id, request)
                    .await
                    .map(|outcome| match outcome {
                        ClientRequestOutcome::Applied(frame) => frame,
                        ClientRequestOutcome::Redirect(address) => {
                            // Client forwarding is intentionally one hop. The edge server
                            // resolves the next leader and owns the retry boundary.
                            Frame::error(format!("MOVED {address}"))
                        }
                    });
                NetworkResponse::Client(response)
            }
            NetworkRequest::Transaction {
                request_id,
                requests,
                watch_expectations,
            } => {
                let response = execute_transaction_request_with_id(
                    &raft,
                    request_id,
                    requests,
                    watch_expectations,
                )
                .await
                .map(|outcome| match outcome {
                    ClientRequestOutcome::Applied(frame) => frame,
                    ClientRequestOutcome::Redirect(address) => {
                        Frame::error(format!("MOVED {address}"))
                    }
                });
                NetworkResponse::Client(response)
            }
            NetworkRequest::ClientBatch { items } => NetworkResponse::ClientBatch(
                execute_client_batch_request_with_ids(&raft, items).await,
            ),
            NetworkRequest::Reads(requests) => {
                let live = live_state(&raft).await;
                NetworkResponse::Reads(read_run(&raft, live.as_ref(), &requests).await)
            }
            NetworkRequest::Publish(messages) => {
                let registry = crate::pubsub::registry(node_id(&raft));
                for (channel, message) in messages {
                    registry.publish(&channel, &message, false);
                }
                NetworkResponse::Published
            }
            NetworkRequest::Script(plan) => {
                let response =
                    crate::lua::run(&raft, None, *plan)
                        .await
                        .map(|outcome| match outcome {
                            crate::lua::ScriptOutcome::Applied(frame) => frame,
                            crate::lua::ScriptOutcome::Redirect(address) => {
                                Frame::error(format!("MOVED {address}"))
                            }
                        });
                NetworkResponse::Client(response)
            }
            NetworkRequest::Snapshot {
                vote,
                snapshot,
                meta,
            } => {
                let response = raft
                    .install_full_snapshot(
                        vote,
                        openraft::Snapshot {
                            meta,
                            snapshot: std::io::Cursor::new(snapshot),
                        },
                    )
                    .await
                    .map_err(|error| error.to_string());
                NetworkResponse::Snapshot(response)
            }
            NetworkRequest::SnapshotStart {
                vote,
                total_len,
                checksum,
                offset: _requested_offset,
                meta,
            } => {
                let path = snapshot_transfer_path(total_len, checksum);
                let resume = prepare_snapshot_transfer(&path, total_len, checksum)
                    .map_err(|error| error.to_string());
                write_network_message(&mut stream, &NetworkResponse::SnapshotResume(resume))
                    .await?;
                let offset = match prepare_snapshot_transfer(&path, total_len, checksum) {
                    Ok(offset) => offset,
                    Err(_) => return Ok(()),
                };
                let snapshot =
                    receive_snapshot_chunks(&mut stream, total_len, checksum, &path, offset)
                        .await?;
                let response = raft
                    .install_full_snapshot(
                        vote,
                        openraft::Snapshot {
                            meta,
                            snapshot: std::io::Cursor::new(snapshot),
                        },
                    )
                    .await
                    .map_err(|error| error.to_string());
                if response.is_ok() {
                    let _ = fs::remove_file(&path);
                }
                write_network_message(&mut stream, &NetworkResponse::Snapshot(response)).await?;
                return Ok(());
            }
        };
        write_network_message(&mut stream, &response).await?;
    }
}

/// Encode one length-prefixed bincode raft RPC frame (request or response).
///
/// Public for load tools that speak the raft RPC protocol directly; the
/// frame layout is part of the wire contract and only changes with a
/// documented protocol bump.
pub fn encode_raft_rpc_frame<T: Serialize>(message: &T) -> CacheResult<Vec<u8>> {
    let payload = bincode::serialize(message)
        .map_err(|error| Error::server(format!("serialize raft rpc frame: {error}")))?;
    let length = u32::try_from(payload.len())
        .map_err(|_| Error::protocol("raft rpc frame length overflows u32"))?;
    let mut frame = Vec::with_capacity(4 + payload.len());
    frame.extend_from_slice(&length.to_be_bytes());
    frame.extend_from_slice(&payload);
    Ok(frame)
}

/// Decode one length-prefixed bincode raft RPC frame body (payload only,
/// the 4-byte length prefix is consumed by the caller).
pub fn decode_raft_rpc_frame<T: for<'de> Deserialize<'de>>(payload: &[u8]) -> CacheResult<T> {
    bincode::deserialize(payload)
        .map_err(|error| Error::server(format!("decode raft rpc frame: {error}")))
}

async fn read_network_message<T: for<'de> Deserialize<'de>>(
    stream: &mut (impl AsyncRead + Unpin),
) -> CacheResult<Option<T>> {
    let mut header = [0_u8; 4];
    if let Err(error) = stream.read_exact(&mut header).await
        && error.kind() == std::io::ErrorKind::UnexpectedEof
    {
        // Clean client close before any byte: end of session.
        return Ok(None);
    }
    let length = u32::from_be_bytes(header) as usize;
    if length > NETWORK_MAX_FRAME {
        return Err(Error::protocol("raft rpc frame exceeds maximum size"));
    }
    let mut payload = vec![0_u8; length];
    stream
        .read_exact(&mut payload)
        .await
        .map_err(|error| Error::io("read raft rpc frame", error))?;
    bincode::deserialize(&payload)
        .map(Some)
        .map_err(|error| Error::server(format!("decode raft rpc frame: {error}")))
}

fn snapshot_transfer_path(total_len: u64, checksum: u64) -> PathBuf {
    std::env::temp_dir().join(format!(
        "alias-cache-raft-transfer-{total_len}-{checksum:016x}.part"
    ))
}

fn prepare_snapshot_transfer(path: &Path, total_len: u64, checksum: u64) -> io::Result<u64> {
    if total_len > NETWORK_MAX_SNAPSHOT_SIZE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "raft snapshot exceeds maximum size",
        ));
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let file = match OpenOptions::new().read(true).write(true).open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            OpenOptions::new().write(true).create_new(true).open(path)?;
            return Ok(0);
        }
        Err(error) => return Err(error),
    };
    let length = file.metadata()?.len();
    if length > total_len {
        drop(file);
        OpenOptions::new().write(true).truncate(true).open(path)?;
        return Ok(0);
    }
    if length == total_len {
        let mut data = Vec::with_capacity(usize::try_from(length).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot length overflows usize",
            )
        })?);
        File::open(path)?.read_to_end(&mut data)?;
        if snapshot_checksum(&data) == checksum {
            return Ok(length);
        }
        drop(file);
        OpenOptions::new().write(true).truncate(true).open(path)?;
        return Ok(0);
    }
    Ok(length)
}

async fn receive_snapshot_chunks<R: AsyncRead + Unpin>(
    stream: &mut R,
    total_len: u64,
    expected_checksum: u64,
    path: &Path,
    offset: u64,
) -> CacheResult<Vec<u8>> {
    let total_len = usize::try_from(total_len)
        .map_err(|_| Error::protocol("raft snapshot length overflows usize"))?;
    let mut received = usize::try_from(offset)
        .map_err(|_| Error::protocol("raft snapshot offset overflows usize"))?;
    if received > total_len {
        return Err(Error::protocol("raft snapshot offset exceeds length"));
    }
    let mut file = OpenOptions::new()
        .append(true)
        .open(path)
        .map_err(|error| Error::io("open raft snapshot transfer file", error))?;
    while received < total_len {
        let mut header = [0_u8; 4];
        stream
            .read_exact(&mut header)
            .await
            .map_err(|error| Error::io("read raft snapshot chunk header", error))?;
        let length = u32::from_be_bytes(header) as usize;
        let remaining = total_len - received;
        if length == 0 || length > NETWORK_MAX_FRAME || length > remaining {
            return Err(Error::protocol("raft snapshot chunk length is invalid"));
        }
        let mut chunk = vec![0_u8; length];
        stream
            .read_exact(&mut chunk)
            .await
            .map_err(|error| Error::io("read raft snapshot chunk", error))?;
        file.write_all(&chunk)
            .map_err(|error| Error::io("write raft snapshot transfer file", error))?;
        received += length;
    }
    file.sync_all()
        .map_err(|error| Error::io("sync raft snapshot transfer file", error))?;
    drop(file);

    let mut data = Vec::with_capacity(total_len);
    File::open(path)
        .map_err(|error| Error::io("open raft snapshot transfer file", error))?
        .read_to_end(&mut data)
        .map_err(|error| Error::io("read raft snapshot transfer file", error))?;
    if snapshot_checksum(&data) != expected_checksum {
        let _ = fs::remove_file(path);
        return Err(Error::protocol("raft snapshot checksum mismatch"));
    }
    Ok(data)
}

#[cfg(test)]
async fn read_snapshot_chunks<R: AsyncRead + Unpin>(
    stream: &mut R,
    total_len: u64,
    expected_checksum: u64,
) -> CacheResult<Vec<u8>> {
    if total_len > NETWORK_MAX_SNAPSHOT_SIZE {
        return Err(Error::protocol("raft snapshot exceeds maximum size"));
    }
    let total_len = usize::try_from(total_len)
        .map_err(|_| Error::protocol("raft snapshot length overflows usize"))?;
    let path = std::env::temp_dir().join(format!(
        "alias-cache-raft-snapshot-{}-{}",
        std::process::id(),
        NEXT_SNAPSHOT_ID.fetch_add(1, Ordering::Relaxed)
    ));
    let result = async {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|error| Error::io("create raft snapshot temporary file", error))?;
        let mut received = 0_usize;
        let mut checksum = SNAPSHOT_CHECKSUM_OFFSET;
        while received < total_len {
            let mut header = [0_u8; 4];
            stream
                .read_exact(&mut header)
                .await
                .map_err(|error| Error::io("read raft snapshot chunk header", error))?;
            let length = u32::from_be_bytes(header) as usize;
            let remaining = total_len - received;
            if length == 0 || length > NETWORK_MAX_FRAME || length > remaining {
                return Err(Error::protocol("raft snapshot chunk length is invalid"));
            }
            let mut chunk = vec![0_u8; length];
            stream
                .read_exact(&mut chunk)
                .await
                .map_err(|error| Error::io("read raft snapshot chunk", error))?;
            file.write_all(&chunk)
                .map_err(|error| Error::io("write raft snapshot temporary file", error))?;
            checksum = chunk.iter().fold(checksum, |checksum, byte| {
                (checksum ^ u64::from(*byte)).wrapping_mul(SNAPSHOT_CHECKSUM_PRIME)
            });
            received += length;
        }
        file.sync_all()
            .map_err(|error| Error::io("sync raft snapshot temporary file", error))?;
        if checksum != expected_checksum {
            return Err(Error::protocol("raft snapshot checksum mismatch"));
        }
        drop(file);
        let mut data = Vec::with_capacity(total_len);
        File::open(&path)
            .map_err(|error| Error::io("open raft snapshot temporary file", error))?
            .read_to_end(&mut data)
            .map_err(|error| Error::io("read raft snapshot temporary file", error))?;
        Ok(data)
    }
    .await;
    let _ = std::fs::remove_file(&path);
    result
}

async fn write_raw_frame(
    stream: &mut (impl tokio::io::AsyncWrite + Unpin),
    payload: &[u8],
) -> CacheResult<()> {
    let length = u32::try_from(payload.len())
        .map_err(|_| Error::protocol("raft rpc frame length overflows u32"))?;
    if payload.is_empty() || payload.len() > NETWORK_MAX_FRAME {
        return Err(Error::protocol("raft rpc frame length is invalid"));
    }
    stream
        .write_all(&length.to_be_bytes())
        .await
        .map_err(|error| Error::io("write raft rpc frame header", error))?;
    stream
        .write_all(payload)
        .await
        .map_err(|error| Error::io("write raft rpc frame", error))
}

async fn write_network_message<T: Serialize>(
    stream: &mut (impl tokio::io::AsyncWrite + Unpin),
    message: &T,
) -> CacheResult<()> {
    let payload = bincode::serialize(message)
        .map_err(|error| Error::server(format!("encode raft rpc frame: {error}")))?;
    let length = u32::try_from(payload.len())
        .map_err(|_| Error::server("raft rpc frame length overflows u32"))?;
    if payload.len() > NETWORK_MAX_FRAME {
        return Err(Error::protocol("raft rpc frame exceeds maximum size"));
    }
    // The length and the payload leave together: one write, one segment.
    let header = length.to_be_bytes();
    let mut frame = Buf::chain(&header[..], &payload[..]);
    stream
        .write_all_buf(&mut frame)
        .await
        .map_err(|error| Error::io("write raft rpc frame", error))?;
    stream
        .flush()
        .await
        .map_err(|error| Error::io("flush raft rpc frame", error))
}

impl RaftNetworkV2<TypeConfig> for MemNetwork {
    type SnapshotData = std::io::Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.target()
            .await?
            .append_entries(rpc)
            .await
            .map_err(|error| {
                RPCError::Network(openraft::error::NetworkError::from_string(
                    error.to_string(),
                ))
            })
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.target().await?.vote(rpc).await.map_err(|error| {
            RPCError::Network(openraft::error::NetworkError::from_string(
                error.to_string(),
            ))
        })
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        mut snapshot: openraft::alias::SnapshotOf<TypeConfig, Self::SnapshotData>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let target = self.target().await.map_err(StreamingError::from)?;
        let mut data = Vec::new();
        tokio::select! {
            closed = cancel => return Err(StreamingError::Closed(closed)),
            result = async {
                std::io::Read::read_to_end(&mut snapshot.snapshot, &mut data)
            } => {
                result.map_err(|error| StreamingError::Network(
                    openraft::error::NetworkError::from_string(error.to_string())
                ))?;
            }
        }

        target
            .install_full_snapshot(
                vote,
                openraft::Snapshot {
                    meta: snapshot.meta,
                    snapshot: std::io::Cursor::new(data),
                },
            )
            .await
            .map_err(|error| {
                StreamingError::Network(openraft::error::NetworkError::from_string(
                    error.to_string(),
                ))
            })
    }

    fn backoff(&self) -> Option<Backoff> {
        Some(Backoff::new(std::iter::repeat(Duration::from_millis(25))))
    }
}

pub async fn new_mem_raft(
    node_id: NodeId,
    peers: PeerMap,
) -> Result<RaftHandle, openraft::error::Fatal<TypeConfig>> {
    let config = openraft::Config {
        cluster_name: "alias-cache-test".to_string(),
        heartbeat_interval: 50,
        election_timeout_min: 150,
        election_timeout_max: 300,
        enable_tick: true,
        ..Default::default()
    }
    .validate()
    .map_err(|_| openraft::error::Fatal::Panicked)?;
    let raft = openraft::Raft::new(
        node_id,
        Arc::new(config),
        MemNetworkFactory::new(Arc::clone(&peers)),
        MemLogStore::default(),
        MemStateMachine::default(),
    )
    .await?;
    peers.lock().await.insert(node_id, raft.clone());
    Ok(raft)
}

pub async fn new_durable_raft(
    node_id: NodeId,
    data_dir: impl AsRef<Path>,
    peers: PeerMap,
    max_memory: Option<u64>,
) -> Result<RaftHandle, openraft::error::Fatal<TypeConfig>> {
    // Tests exercise the openraft default snapshot cadence.
    new_durable_raft_with_metrics(node_id, data_dir, peers, max_memory, 10_000)
        .await
        .map(|(raft, _)| raft)
}

pub async fn new_durable_raft_with_metrics(
    node_id: NodeId,
    data_dir: impl AsRef<Path>,
    peers: PeerMap,
    max_memory: Option<u64>,
    snapshot_policy: u64,
) -> Result<(RaftHandle, Arc<LogStoreMetrics>), openraft::error::Fatal<TypeConfig>> {
    let config = openraft::Config {
        cluster_name: "alias-cache".to_string(),
        heartbeat_interval: 50,
        election_timeout_min: 150,
        election_timeout_max: 300,
        snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(snapshot_policy.max(1)),
        // Replication flow control: the default caps one in-flight
        // AppendEntries at 300 entries, which binds a follower's acknowledge
        // rate to (300 / replication RTT). Large commit batches need large
        // payloads or the follower fsync latency dominates throughput.
        max_payload_entries: 4096,
        // A leader that restarts is a follower until it wins an election.
        // Openraft would bring it straight back as leader on the vote it
        // stored, and what it recovered stops at the last commit that
        // reached disk: nothing would tell it what the cluster committed
        // since, and its lease would vouch for reads from behind. An
        // election costs a few hundred milliseconds and its first commit
        // brings the rest along.
        enable_leader_restore: Some(false),
        enable_tick: true,
        ..Default::default()
    }
    .validate()
    .map_err(|_| openraft::error::Fatal::Panicked)?;
    let data_dir = data_dir.as_ref();
    std::fs::create_dir_all(data_dir).map_err(|_| openraft::error::Fatal::Panicked)?;
    let log_store = crate::raft_engine_store::RaftEngineLogStore::open(
        data_dir.join("raft").join("raft-engine"),
    )
    .map_err(|_| openraft::error::Fatal::Panicked)?;
    let metrics = log_store.metrics();
    let state_machine = MemStateMachine::persistent(data_dir.join("raft").join("snapshot"))
        .map_err(|_| openraft::error::Fatal::Panicked)?;
    state_machine
        .inner
        .write()
        .await
        .state
        .set_max_memory(max_memory);
    let raft = openraft::Raft::new(
        node_id,
        Arc::new(config),
        MemNetworkFactory::new(Arc::clone(&peers)),
        log_store,
        state_machine,
    )
    .await?;
    peers.lock().await.insert(node_id, raft.clone());
    Ok((raft, metrics))
}

pub async fn new_tcp_raft_with_metrics(
    node_id: NodeId,
    data_dir: impl AsRef<Path>,
    nodes: BTreeMap<NodeId, Node>,
) -> Result<(RaftHandle, Arc<LogStoreMetrics>), openraft::error::Fatal<TypeConfig>> {
    new_tcp_raft_inner_with_metrics(
        node_id,
        data_dir,
        nodes,
        true,
        TcpNetworkControl::default(),
        None,
        None,
        64,
    )
    .await
}

pub async fn new_tcp_raft(
    node_id: NodeId,
    data_dir: impl AsRef<Path>,
    nodes: BTreeMap<NodeId, Node>,
) -> Result<RaftHandle, openraft::error::Fatal<TypeConfig>> {
    new_tcp_raft_with_metrics(node_id, data_dir, nodes)
        .await
        .map(|(raft, _)| raft)
}

pub async fn new_tcp_raft_with_control(
    node_id: NodeId,
    data_dir: impl AsRef<Path>,
    nodes: BTreeMap<NodeId, Node>,
    control: TcpNetworkControl,
) -> Result<RaftHandle, openraft::error::Fatal<TypeConfig>> {
    new_tcp_raft_inner(node_id, data_dir, nodes, true, control, None, None, 64).await
}

pub async fn new_tcp_raft_with_control_and_metrics(
    node_id: NodeId,
    data_dir: impl AsRef<Path>,
    nodes: BTreeMap<NodeId, Node>,
    control: TcpNetworkControl,
) -> Result<(RaftHandle, Arc<LogStoreMetrics>), openraft::error::Fatal<TypeConfig>> {
    new_tcp_raft_inner_with_metrics(node_id, data_dir, nodes, true, control, None, None, 64).await
}

pub async fn new_tcp_raft_joiner(
    node_id: NodeId,
    data_dir: impl AsRef<Path>,
    nodes: BTreeMap<NodeId, Node>,
) -> Result<RaftHandle, openraft::error::Fatal<TypeConfig>> {
    new_tcp_raft_inner(
        node_id,
        data_dir,
        nodes,
        false,
        TcpNetworkControl::default(),
        None,
        None,
        64,
    )
    .await
}

pub async fn new_tcp_raft_joiner_with_control(
    node_id: NodeId,
    data_dir: impl AsRef<Path>,
    nodes: BTreeMap<NodeId, Node>,
    control: TcpNetworkControl,
) -> Result<RaftHandle, openraft::error::Fatal<TypeConfig>> {
    new_tcp_raft_inner(node_id, data_dir, nodes, false, control, None, None, 64).await
}

#[allow(clippy::too_many_arguments)]
async fn new_tcp_raft_inner(
    node_id: NodeId,
    data_dir: impl AsRef<Path>,
    nodes: BTreeMap<NodeId, Node>,
    bootstrap: bool,
    control: TcpNetworkControl,
    peer_connector: Option<PeerConnector>,
    max_memory: Option<u64>,
    snapshot_policy: u64,
) -> Result<RaftHandle, openraft::error::Fatal<TypeConfig>> {
    new_tcp_raft_inner_with_metrics(
        node_id,
        data_dir,
        nodes,
        bootstrap,
        control,
        peer_connector,
        max_memory,
        snapshot_policy,
    )
    .await
    .map(|(raft, _)| raft)
}

#[allow(clippy::too_many_arguments)]
async fn new_tcp_raft_inner_with_metrics(
    node_id: NodeId,
    data_dir: impl AsRef<Path>,
    nodes: BTreeMap<NodeId, Node>,
    bootstrap: bool,
    control: TcpNetworkControl,
    peer_connector: Option<PeerConnector>,
    max_memory: Option<u64>,
    snapshot_policy: u64,
) -> Result<(RaftHandle, Arc<LogStoreMetrics>), openraft::error::Fatal<TypeConfig>> {
    let config = openraft::Config {
        cluster_name: "alias-cache".to_string(),
        heartbeat_interval: 50,
        election_timeout_min: 150,
        election_timeout_max: 300,
        snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(snapshot_policy.max(1)),
        // Replication flow control: see new_durable_raft_with_metrics.
        max_payload_entries: 4096,
        // A restarted leader is a follower until it wins an election; see
        // new_durable_raft_with_metrics.
        enable_leader_restore: Some(false),
        enable_tick: bootstrap,
        ..Default::default()
    }
    .validate()
    .map_err(|_| openraft::error::Fatal::Panicked)?;
    let data_dir = data_dir.as_ref();
    std::fs::create_dir_all(data_dir).map_err(|_| openraft::error::Fatal::Panicked)?;
    let log_store = crate::raft_engine_store::RaftEngineLogStore::open(
        data_dir.join("raft").join("raft-engine"),
    )
    .map_err(|_| openraft::error::Fatal::Panicked)?;
    let metrics = log_store.metrics();
    let state_machine = MemStateMachine::persistent(data_dir.join("raft").join("snapshot"))
        .map_err(|_| openraft::error::Fatal::Panicked)?;
    state_machine
        .inner
        .write()
        .await
        .state
        .set_max_memory(max_memory);
    let raft = openraft::Raft::new(
        node_id,
        Arc::new(config),
        TcpNetworkFactory::new(node_id, control, peer_connector),
        log_store,
        state_machine,
    )
    .await?;
    if bootstrap
        && !raft
            .is_initialized()
            .await
            .map_err(|_| openraft::error::Fatal::Panicked)?
    {
        initialize_if_pristine(&raft, nodes).await?;
    }
    Ok((raft, metrics))
}

async fn initialize_if_pristine(
    raft: &RaftHandle,
    nodes: BTreeMap<NodeId, Node>,
) -> Result<(), openraft::error::Fatal<TypeConfig>> {
    match raft.initialize(nodes).await {
        Ok(())
        | Err(openraft::error::RaftError::APIError(
            openraft::error::InitializeError::NotAllowed(_),
        )) => Ok(()),
        Err(_) => Err(openraft::error::Fatal::Panicked),
    }
}

pub async fn new_tcp_raft_with_bootstrap(
    node_id: NodeId,
    data_dir: impl AsRef<Path>,
    nodes: BTreeMap<NodeId, Node>,
) -> CacheResult<RaftHandle> {
    let raft = new_tcp_raft(node_id, data_dir, nodes)
        .await
        .map_err(|error| Error::server(format!("open tcp raft node: {error}")))?;
    raft.wait(None)
        .current_leader(node_id, "tcp raft leader election")
        .await
        .map_err(|error| Error::server(format!("wait for tcp raft leader: {error}")))?;
    Ok(raft)
}

pub async fn new_tcp_raft_for_server(
    node_id: NodeId,
    data_dir: impl AsRef<Path>,
    nodes: BTreeMap<NodeId, Node>,
    bootstrap: bool,
    peer_connector: Option<PeerConnector>,
    max_memory: Option<u64>,
    snapshot_policy: u64,
) -> CacheResult<RaftHandle> {
    new_tcp_raft_for_server_with_metrics(
        node_id,
        data_dir,
        nodes,
        bootstrap,
        peer_connector,
        max_memory,
        snapshot_policy,
    )
    .await
    .map(|(raft, _)| raft)
}

pub async fn new_tcp_raft_for_server_with_metrics(
    node_id: NodeId,
    data_dir: impl AsRef<Path>,
    nodes: BTreeMap<NodeId, Node>,
    bootstrap: bool,
    peer_connector: Option<PeerConnector>,
    max_memory: Option<u64>,
    snapshot_policy: u64,
) -> CacheResult<(RaftHandle, Arc<LogStoreMetrics>)> {
    let raft = if bootstrap {
        new_tcp_raft_inner_with_metrics(
            node_id,
            data_dir,
            nodes,
            true,
            TcpNetworkControl::default(),
            peer_connector,
            max_memory,
            snapshot_policy,
        )
        .await
        .map_err(|error| Error::server(format!("open bootstrap raft node: {error}")))?
    } else {
        new_tcp_raft_inner_with_metrics(
            node_id,
            data_dir,
            nodes,
            false,
            TcpNetworkControl::default(),
            peer_connector,
            max_memory,
            snapshot_policy,
        )
        .await
        .map_err(|error| Error::server(format!("open raft joiner: {error}")))?
    };
    Ok(raft)
}

pub fn enable_raft_runtime(raft: &RaftHandle) {
    raft.runtime_config().tick(true);
    raft.runtime_config().elect(true);
}

async fn wait_for_membership_commit(
    raft: &RaftHandle,
    context: impl Into<String>,
) -> CacheResult<()> {
    let context = context.into();
    raft.wait(None)
        .metrics(
            |metrics| metrics.membership_config == metrics.committed_membership_config,
            context.clone(),
        )
        .await
        .map_err(|error| Error::server(format!("{context}: {error}")))?;
    Ok(())
}

pub async fn add_raft_learner(raft: &RaftHandle, node_id: NodeId, node: Node) -> CacheResult<()> {
    wait_for_membership_commit(raft, format!("wait before adding raft learner {node_id}")).await?;
    raft.add_learner(node_id, node, false)
        .await
        .map_err(|error| Error::server(format!("add raft learner {node_id}: {error}")))?;
    Ok(())
}

/// Move a learner to a new network address without retaining a stale replication stream.
///
/// Voters must be drained before their address is changed so an old and a new endpoint
/// cannot both participate in quorum formation.
pub async fn update_raft_node(raft: &RaftHandle, node_id: NodeId, node: Node) -> CacheResult<()> {
    let membership = raft
        .wait(None)
        .metrics(
            |_| true,
            format!("read raft node {node_id} membership before address update"),
        )
        .await
        .map_err(|error| {
            Error::server(format!(
                "read raft node {node_id} membership before address update: {error}"
            ))
        })?
        .membership_config;
    if membership.membership().get_node(&node_id).is_none() {
        return Err(Error::server(format!(
            "raft node {node_id} is not in membership"
        )));
    }
    if membership.voter_ids().any(|voter_id| voter_id == node_id) {
        return Err(Error::invalid_config(format!(
            "raft voter {node_id} must be drained before address update"
        )));
    }

    let expected_node = node.clone();
    wait_for_membership_commit(
        raft,
        format!("wait before removing raft node {node_id} for address update"),
    )
    .await?;
    raft.change_membership(
        openraft::ChangeMembers::RemoveNodes(BTreeSet::from([node_id])),
        false,
    )
    .await
    .map_err(|error| Error::server(format!("remove raft node {node_id}: {error}")))?;
    wait_for_membership_commit(
        raft,
        format!("wait after removing raft node {node_id} for address update"),
    )
    .await?;
    raft.add_learner(node_id, node, false)
        .await
        .map_err(|error| Error::server(format!("re-add raft learner {node_id}: {error}")))?;
    raft.wait(None)
        .metrics(
            |metrics| {
                metrics.membership_config.membership().get_node(&node_id) == Some(&expected_node)
                    && metrics
                        .committed_membership_config
                        .membership()
                        .get_node(&node_id)
                        == Some(&expected_node)
            },
            format!("wait for raft node {node_id} address update"),
        )
        .await
        .map_err(|error| {
            Error::server(format!(
                "wait for raft node {node_id} address update: {error}"
            ))
        })?;
    Ok(())
}

pub async fn wait_for_raft_replication(raft: &RaftHandle, node_id: NodeId) -> CacheResult<()> {
    raft.wait(None)
        .metrics(
            |metrics| {
                let Some(target) = metrics.last_log_index else {
                    return false;
                };
                if metrics
                    .membership_config
                    .membership()
                    .get_node(&node_id)
                    .is_none()
                {
                    return false;
                }
                metrics
                    .replication
                    .as_ref()
                    .and_then(|replication| replication.get(&node_id))
                    .and_then(|matched| matched.as_ref())
                    .is_some_and(|matched| matched.index >= target)
            },
            format!("wait for raft learner {node_id} replication"),
        )
        .await
        .map_err(|error| Error::server(format!("wait for raft learner {node_id}: {error}")))?;
    Ok(())
}

pub async fn trigger_raft_snapshot(raft: &RaftHandle) -> CacheResult<()> {
    raft.trigger()
        .snapshot()
        .await
        .map_err(|error| Error::server(format!("trigger raft snapshot: {error}")))?;
    Ok(())
}

/// How long SAVE waits for its snapshot: a full rebuild of a very large
/// state is a clone and a serialize, and it is the client that asked.
const SNAPSHOT_WAIT_LIMIT: std::time::Duration = std::time::Duration::from_secs(300);

/// SAVE: build a snapshot holding everything applied so far, and return
/// once it is there.
pub async fn save_raft_snapshot(raft: &RaftHandle) -> CacheResult<()> {
    use openraft::rt::WatchReceiver;
    let applied = raft.metrics().borrow_watched().last_applied;
    trigger_raft_snapshot(raft).await?;
    // Nothing applied is nothing a snapshot has to cover.
    let Some(applied) = applied else {
        return Ok(());
    };
    // A snapshot already covering the log ends the wait at once.
    raft.wait(Some(SNAPSHOT_WAIT_LIMIT))
        .metrics(
            |metrics| {
                metrics
                    .snapshot
                    .is_some_and(|saved| saved.index >= applied.index)
            },
            format!("wait for the snapshot covering log {}", applied.index),
        )
        .await
        .map_err(|error| Error::protocol(format!("ERR Error saving RDB: {error}")))?;
    Ok(())
}

pub async fn purge_raft_log(raft: &RaftHandle, upto: u64) -> CacheResult<()> {
    raft.trigger()
        .purge_log(upto)
        .await
        .map_err(|error| Error::server(format!("purge raft log through {upto}: {error}")))?;
    Ok(())
}

pub async fn promote_raft_learner(raft: &RaftHandle, node_id: NodeId) -> CacheResult<()> {
    for attempt in 0..MAX_ATTEMPTS {
        wait_for_membership_commit(
            raft,
            format!("wait before promoting raft learner {node_id}"),
        )
        .await?;
        raft.wait(None)
            .metrics(
                |metrics| metrics.current_leader == Some(metrics.id),
                format!("wait for local leader before promoting raft learner {node_id}"),
            )
            .await
            .map_err(|error| {
                Error::server(format!(
                    "wait for local leader before promoting raft learner {node_id}: {error}"
                ))
            })?;

        let mut voters = raft.voter_ids().collect::<Vec<_>>();
        if !voters.contains(&node_id) {
            voters.push(node_id);
        } else {
            return Ok(());
        }
        voters.sort_unstable();

        match submit_membership_change(raft, voters, false).await {
            Ok(()) => return Ok(()),
            Err(error) if is_retryable_membership_error(&error) => {
                if attempt + 1 < MAX_ATTEMPTS {
                    tokio::time::sleep(MEMBERSHIP_RETRY_DELAY).await;
                }
            }
            Err(error) => {
                return Err(Error::server(format!(
                    "promote raft learner {node_id}: {error}"
                )));
            }
        }
    }

    Err(Error::server(format!(
        "promote raft learner {node_id} timed out while waiting for a stable leader"
    )))
}

const MAX_ATTEMPTS: usize = 40;
const MEMBERSHIP_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(50);

async fn submit_membership_change(
    raft: &RaftHandle,
    voters: Vec<NodeId>,
    retain: bool,
) -> CacheResult<()> {
    raft.change_membership(voters, retain)
        .await
        .map(|_| ())
        .map_err(|error| Error::server(error.to_string()))
}

fn is_retryable_membership_error(error: &Error) -> bool {
    let Error::Server(message) = error else {
        return false;
    };
    message.contains("has to forward request to") || message.contains("in progress")
}

pub async fn remove_raft_voter(raft: &RaftHandle, node_id: NodeId) -> CacheResult<()> {
    wait_for_membership_commit(raft, format!("wait before removing raft voter {node_id}")).await?;
    let current_voters = raft.voter_ids().collect::<Vec<_>>();
    if !current_voters.contains(&node_id) {
        return Err(Error::server(format!("raft node {node_id} is not a voter")));
    }
    let mut voters = current_voters
        .into_iter()
        .filter(|voter_id| *voter_id != node_id)
        .collect::<Vec<_>>();
    voters.sort_unstable();
    if voters.is_empty() {
        return Err(Error::invalid_config(
            "refuse to remove the last raft voter",
        ));
    }
    for attempt in 0..MAX_ATTEMPTS {
        match submit_membership_change(raft, voters.clone(), false).await {
            Ok(()) => return Ok(()),
            Err(error) if is_retryable_membership_error(&error) => {
                if attempt + 1 < MAX_ATTEMPTS {
                    tokio::time::sleep(MEMBERSHIP_RETRY_DELAY).await;
                }
            }
            Err(error) => {
                return Err(Error::server(format!(
                    "remove raft voter {node_id}: {error}"
                )));
            }
        }
    }
    Err(Error::server(format!(
        "remove raft voter {node_id} timed out while waiting for a stable leader"
    )))
}

pub async fn drain_raft_voter(raft: &RaftHandle, node_id: NodeId) -> CacheResult<()> {
    wait_for_membership_commit(raft, format!("wait before draining raft voter {node_id}")).await?;
    let voters = raft.voter_ids().collect::<Vec<_>>();
    if !voters.contains(&node_id) {
        return Err(Error::server(format!("raft node {node_id} is not a voter")));
    }
    let remaining = voters
        .into_iter()
        .filter(|voter_id| *voter_id != node_id)
        .collect::<Vec<_>>();
    if remaining.is_empty() {
        return Err(Error::invalid_config("refuse to drain the last raft voter"));
    }
    for attempt in 0..MAX_ATTEMPTS {
        match submit_membership_change(raft, remaining.clone(), true).await {
            Ok(()) => break,
            Err(error) if is_retryable_membership_error(&error) => {
                if attempt + 1 == MAX_ATTEMPTS {
                    return Err(Error::server(format!(
                        "drain raft voter {node_id} timed out while waiting for a stable leader"
                    )));
                }
                tokio::time::sleep(MEMBERSHIP_RETRY_DELAY).await;
            }
            Err(error) => {
                return Err(Error::server(format!(
                    "drain raft voter {node_id}: {error}"
                )));
            }
        }
    }
    raft.wait(None)
        .metrics(
            |metrics| {
                !metrics
                    .membership_config
                    .voter_ids()
                    .any(|id| id == node_id)
                    && metrics
                        .membership_config
                        .membership()
                        .get_node(&node_id)
                        .is_some()
            },
            format!("wait for raft voter {node_id} drain"),
        )
        .await
        .map_err(|error| Error::server(format!("wait for raft voter {node_id} drain: {error}")))?;
    Ok(())
}

pub async fn wait_for_leader(raft: &RaftHandle, node_id: NodeId) -> CacheResult<()> {
    raft.wait(None)
        .current_leader(node_id, "tcp raft leader election")
        .await
        .map_err(|error| Error::server(format!("wait for tcp raft leader: {error}")))?;
    Ok(())
}

/// Wait until the cluster has elected any leader.
///
/// Server startup must not wait for the local node to lead: voter members that
/// did not seed the cluster would block forever even though the cluster is
/// already serving through another leader.
/// Internal command carrying a WATCH read to the leader. The leading NUL
/// keeps it off client connections: the protocol parser rejects such
/// names, so only a peer's forwarded request can ever reach it.
pub const WATCH_VERSIONS_COMMAND: &[u8] = b"\x00WATCH-VERSIONS";

/// Encode key versions as `[key, version-or-nil, ...]` for the trip
/// between a follower and its leader.
fn versions_frame(versions: Vec<(Bytes, Option<u64>)>) -> Frame {
    let mut items = Vec::with_capacity(versions.len() * 2);
    for (key, version) in versions {
        items.push(Frame::BulkString(key));
        items.push(match version {
            Some(version) => Frame::Integer(version as i64),
            None => Frame::Null,
        });
    }
    Frame::Array(items)
}

/// The WATCH versions of the given keys, observed linearizably: behind
/// the read barrier on the leader, forwarded there from a follower. A
/// plain local read on a follower could hand back versions older than the
/// client has already seen.
pub async fn watch_key_versions(
    raft: &RaftHandle,
    keys: Vec<Bytes>,
    peer_connector: Option<PeerConnector>,
) -> CacheResult<Vec<(Bytes, Option<u64>)>> {
    let mut arguments = vec![Bytes::from_static(WATCH_VERSIONS_COMMAND)];
    arguments.extend(keys);
    let request = Request::Command(arguments);
    let frame = match execute_client_request_with_id(raft, new_client_request_id(), request.clone())
        .await
    {
        Ok(ClientRequestOutcome::Applied(frame)) => frame,
        Ok(ClientRequestOutcome::Redirect(address)) => {
            let option = openraft::network::RPCOption::new(Duration::from_secs(1));
            send_client_request_with_id(
                &address,
                new_client_request_id(),
                request,
                &option,
                peer_connector,
            )
            .await?
        }
        Err(error) => return Err(Error::server(error)),
    };
    let Frame::Array(items) = frame else {
        return Err(Error::server("malformed WATCH versions reply"));
    };
    let mut versions = Vec::with_capacity(items.len() / 2);
    let mut items = items.into_iter();
    while let Some(key) = items.next() {
        let (Frame::BulkString(key), Some(version)) = (key, items.next()) else {
            return Err(Error::server("malformed WATCH versions reply"));
        };
        let version = match version {
            Frame::Integer(version) => Some(version as u64),
            Frame::Null => None,
            _ => return Err(Error::server("malformed WATCH versions reply")),
        };
        versions.push((key, version));
    }
    Ok(versions)
}

pub async fn wait_for_any_leader(raft: &RaftHandle) -> CacheResult<()> {
    raft.wait(None)
        .metrics(
            |metrics| metrics.current_leader.is_some(),
            "raft cluster leader election",
        )
        .await
        .map_err(|error| Error::server(format!("wait for raft leader: {error}")))?;
    Ok(())
}

pub async fn restart_tcp_raft(
    node_id: NodeId,
    data_dir: impl AsRef<Path>,
    nodes: BTreeMap<NodeId, Node>,
) -> CacheResult<RaftHandle> {
    restart_tcp_raft_with_control(node_id, data_dir, nodes, TcpNetworkControl::default()).await
}

pub async fn restart_tcp_raft_with_control(
    node_id: NodeId,
    data_dir: impl AsRef<Path>,
    nodes: BTreeMap<NodeId, Node>,
    control: TcpNetworkControl,
) -> CacheResult<RaftHandle> {
    new_tcp_raft_joiner_with_control(node_id, data_dir, nodes, control)
        .await
        .map_err(|error| Error::server(format!("restart tcp raft node: {error}")))
}

pub async fn open_single_node(
    node_id: NodeId,
    data_dir: impl AsRef<Path>,
    raft_addr: impl Into<String>,
    max_memory: Option<u64>,
    snapshot_policy: u64,
) -> CacheResult<RaftHandle> {
    open_single_node_with_metrics(node_id, data_dir, raft_addr, max_memory, snapshot_policy)
        .await
        .map(|(raft, _)| raft)
}

pub async fn open_single_node_with_metrics(
    node_id: NodeId,
    data_dir: impl AsRef<Path>,
    raft_addr: impl Into<String>,
    max_memory: Option<u64>,
    snapshot_policy: u64,
) -> CacheResult<(RaftHandle, Arc<LogStoreMetrics>)> {
    let peers = Arc::new(Mutex::new(BTreeMap::new()));
    let (raft, metrics) = new_durable_raft_with_metrics(
        node_id,
        data_dir,
        Arc::clone(&peers),
        max_memory,
        snapshot_policy,
    )
    .await
    .map_err(|error| Error::server(format!("open raft node: {error}")))?;
    if !raft
        .is_initialized()
        .await
        .map_err(|error| Error::server(format!("check raft initialization: {error}")))?
    {
        raft.initialize(BTreeMap::from([(
            node_id,
            Node {
                addr: raft_addr.into(),
            },
        )]))
        .await
        .map_err(|error| Error::server(format!("initialize raft cluster: {error}")))?;
    }
    raft.wait(None)
        .current_leader(node_id, "single-node raft leader election")
        .await
        .map_err(|error| Error::server(format!("wait for raft leader: {error}")))?;
    Ok((raft, metrics))
}

#[cfg(test)]
mod storage_suite {
    use super::*;
    use openraft::StorageError;
    use openraft::testing::log::{StoreBuilder, Suite};
    #[derive(Debug, Clone, Copy, Default)]
    struct Builder;

    impl StoreBuilder<TypeConfig, MemLogStore, MemStateMachine> for Builder {
        async fn build(
            &self,
        ) -> Result<((), MemLogStore, MemStateMachine), StorageError<TypeConfig>> {
            Ok(((), MemLogStore::default(), MemStateMachine::default()))
        }
    }

    #[tokio::test]
    async fn memory_storage_satisfies_openraft_contract() {
        Suite::<TypeConfig, MemLogStore, MemStateMachine, Builder, ()>::test_all(Builder)
            .await
            .expect("memory storage should satisfy OpenRaft storage contract");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tasks::FatalSignal;
    use bytes::Bytes;
    use openraft::vote::RaftLeaderId;
    use std::collections::BTreeMap;
    use tokio::time::{Duration, timeout};

    fn entry(index: u64, payload: EntryPayload<RaftRequest, NodeId, Node>) -> Entry {
        Entry {
            log_id: openraft::LogId::new(
                <TypeConfig as RaftTypeConfig>::LeaderId::new(1, 1),
                index,
            ),
            payload,
        }
    }

    fn request(parts: &[&[u8]]) -> Request {
        Request::Command(
            parts
                .iter()
                .map(|part| Bytes::copy_from_slice(part))
                .collect(),
        )
    }

    #[test]
    fn only_the_listeners_own_errors_end_it() {
        let out_of = |code| std::io::Error::from_raw_os_error(code);
        assert!(accept_failure_passes(&out_of(libc::EMFILE)));
        assert!(accept_failure_passes(&out_of(libc::ENFILE)));
        assert!(accept_failure_passes(&out_of(libc::ECONNABORTED)));
        assert!(accept_failure_passes(&out_of(libc::ENOBUFS)));
        assert!(!accept_failure_passes(&out_of(libc::EBADF)));
        assert!(!accept_failure_passes(&std::io::Error::other("closed")));
    }

    #[test]
    fn client_batch_limits_split_by_item_and_serialized_size() {
        fn items(requests: &[Request]) -> Vec<(ClientRequestId, Request)> {
            requests
                .iter()
                .enumerate()
                .map(|(index, request)| (index as u128, request.clone()))
                .collect()
        }
        let small = request(&[b"SET", b"key", b"value"]);
        let mut by_count = vec![small.clone(); CLIENT_BATCH_MAX_ITEMS + 1];
        assert!(!client_batch_fits(&[]));
        assert!(!client_batch_fits(&items(&by_count)));
        let chunks = split_client_batch_requests(std::mem::take(&mut by_count));
        assert_eq!(chunks.iter().map(Vec::len).collect::<Vec<_>>(), [1024, 1]);
        assert!(chunks.iter().all(|chunk| client_batch_fits(&items(chunk))));

        let oversized = request(&[b"SET", b"key", &vec![b'x'; CLIENT_BATCH_MAX_BYTES]]);
        assert!(!client_batch_fits(&items(std::slice::from_ref(&oversized))));
        let chunks = split_client_batch_requests(vec![oversized, small]);
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].len(), 1);
        assert!(!client_batch_fits(&items(&chunks[0])));
        assert!(client_batch_fits(&items(&chunks[1])));
    }

    #[test]
    fn client_batch_wire_size_matches_bincode() {
        // Pin the closed-form wire sizes to bincode 1.3's fixed-width
        // encoding: if the encoding of NetworkRequest::ClientBatch, the
        // (u128, Request) tuple, or Vec<Bytes> ever changes, this fails
        // before the admission limits silently drift.
        let shapes: Vec<Vec<Request>> = vec![
            vec![],
            vec![request(&[])],
            vec![request(&[b"SET", b"key", b"value"])],
            vec![
                request(&[b"SET", b"key", b"value"]),
                request(&[b"RPUSH", b"list"]),
                request(&[]),
            ],
            vec![request(&[b"SET", &vec![b'k'; 1_000], &vec![b'v'; 7_000]]); 3],
        ];
        for requests in &shapes {
            let items: Vec<(ClientRequestId, Request)> = requests
                .iter()
                .enumerate()
                .map(|(index, req)| (index as u128, req.clone()))
                .collect();
            let expected = bincode::serialized_size(&NetworkRequest::ClientBatch {
                items: items.clone(),
            })
            .unwrap();
            let actual = client_batch_wire_size(
                items
                    .iter()
                    .map(|(_, req)| client_batch_item_wire_size(req))
                    .sum(),
            );
            assert_eq!(actual, expected, "batch shapes drifted: {requests:?}");
            if let Some((id, req)) = items.first() {
                assert_eq!(
                    client_batch_item_wire_size(req),
                    bincode::serialized_size(&(*id, req)).unwrap()
                );
            }
        }
    }

    #[tokio::test]
    async fn memory_log_store_supports_append_read_and_truncate() {
        let mut store = MemLogStore::default();
        let first = entry(1, EntryPayload::Blank);
        let second = entry(
            2,
            EntryPayload::Normal(RaftRequest::Apply(Operation::Set {
                key: Bytes::from_static(b"key"),
                value: Bytes::from_static(b"value"),
            })),
        );

        store
            .append(vec![first.clone(), second.clone()], IOFlushed::noop())
            .await
            .expect("append should succeed");
        let mut reader = store.get_log_reader().await;
        assert_eq!(
            reader
                .try_get_log_entries(1..=2)
                .await
                .expect("read should succeed"),
            vec![first, second]
        );

        store
            .truncate_after(Some(openraft::LogId::new(
                <TypeConfig as RaftTypeConfig>::LeaderId::new(1, 1),
                1,
            )))
            .await
            .expect("truncate should succeed");
        assert_eq!(
            store
                .get_log_state()
                .await
                .expect("state should be readable")
                .last_log_id
                .expect("entry should remain")
                .index,
            1
        );
    }

    #[tokio::test]
    async fn tcp_durable_raft_metrics_follow_the_live_log_store() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-live-log-metrics-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let address = "127.0.0.1:1".to_string();
        let nodes = BTreeMap::from([(1, Node { addr: address })]);
        let (raft, metrics) = new_tcp_raft_with_metrics(1, &root, nodes)
            .await
            .expect("tcp file-backed raft should open");
        raft.wait(None)
            .current_leader(1, "live metrics test leader")
            .await
            .expect("single node should become leader");

        raft.client_write(RaftRequest::Apply(Operation::Set {
            key: Bytes::from_static(b"metrics-key"),
            value: Bytes::from_static(b"metrics-value"),
        }))
        .await
        .expect("write should commit");

        let snapshot = metrics.snapshot();
        assert!(snapshot.append_calls > 0);
        assert!(snapshot.appended_entries > 0);
        assert!(snapshot.sync_data_calls >= snapshot.append_calls);
        assert!(snapshot.sync_data_nanos > 0);

        raft.shutdown().await.expect("raft node should shut down");
        let _ = std::fs::remove_dir_all(root);
    }

    fn unique_test_id() -> u128 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock should be after epoch")
            .as_nanos()
    }

    #[tokio::test]
    async fn memory_state_machine_applies_operations_and_snapshots() {
        let mut state_machine = MemStateMachine::default();
        let request = RaftRequest::Apply(Operation::SetWithExpiration {
            key: Bytes::from_static(b"key"),
            value: Bytes::from_static(b"value"),
            expire_at: Some(2_000),
            write_time: 1_000,
            only_if_exists: false,
            only_if_missing: false,
            keep_ttl: false,
            return_previous: false,
        });
        let RaftRequest::Apply(operation) = request;
        let snapshot_log_id =
            openraft::LogId::new(<TypeConfig as RaftTypeConfig>::LeaderId::new(1, 1), 1);
        {
            let mut inner = state_machine.inner.write().await;
            inner.state.apply(operation);
            inner.last_applied = Some(snapshot_log_id);
        }
        let expected_snapshot_state = state_machine.state().await;

        let snapshot = state_machine
            .build_snapshot()
            .await
            .expect("snapshot should succeed");
        assert_eq!(snapshot.meta.last_log_id, Some(snapshot_log_id));
        let later_log_id =
            openraft::LogId::new(<TypeConfig as RaftTypeConfig>::LeaderId::new(1, 1), 2);
        {
            let mut inner = state_machine.inner.write().await;
            inner.state.apply(Operation::Set {
                key: Bytes::from_static(b"later-key"),
                value: Bytes::from_static(b"later-value"),
            });
            inner.last_applied = Some(later_log_id);
        }
        let current_snapshot = state_machine
            .get_current_snapshot()
            .await
            .expect("current snapshot should be readable")
            .expect("current snapshot should exist");
        assert_eq!(current_snapshot.meta.last_log_id, Some(snapshot_log_id));
        let mut restored = MemStateMachine::default();
        restored
            .install_snapshot(&current_snapshot.meta, current_snapshot.snapshot)
            .await
            .expect("snapshot install should succeed");
        assert_eq!(restored.state().await, expected_snapshot_state);
        let repeated_snapshot = restored
            .get_current_snapshot()
            .await
            .expect("repeated snapshot should be readable")
            .expect("repeated snapshot should exist");
        restored
            .install_snapshot(&repeated_snapshot.meta, repeated_snapshot.snapshot)
            .await
            .expect("repeated snapshot install should succeed");
        assert_eq!(restored.state().await, expected_snapshot_state);
        assert_eq!(
            restored
                .state()
                .await
                .snapshot()
                .get(&Bytes::from_static(b"later-key")),
            None
        );
        assert_eq!(restored.state().await.logical_time(), 1_000);
        assert_eq!(
            restored
                .state()
                .await
                .execute_request(crate::protocol::Request::Command(vec![
                    Bytes::from_static(b"PTTL"),
                    Bytes::from_static(b"key"),
                ]))
                .unwrap()
                .1,
            crate::protocol::Frame::Integer(1_000)
        );
    }

    #[tokio::test]
    async fn raft_snapshot_rejects_unsupported_payload_version() {
        let state_machine = MemStateMachine::default();
        let snapshot_log_id =
            openraft::LogId::new(<TypeConfig as RaftTypeConfig>::LeaderId::new(1, 1), 1);
        let meta = openraft::SnapshotMeta {
            last_log_id: Some(snapshot_log_id),
            last_membership: StoredMembership::default(),
        };
        let payload = bincode::serialize(&RaftSnapshotPayload {
            version: RAFT_SNAPSHOT_PAYLOAD_VERSION + 1,
            state: StateMachine::default(),
            pending_operations: Vec::new(),
        })
        .expect("snapshot payload should encode");
        let mut restored = state_machine;
        let error = restored
            .install_snapshot(&meta, std::io::Cursor::new(payload))
            .await
            .expect_err("unknown snapshot payload version should be rejected");
        assert!(
            error
                .to_string()
                .contains("unsupported raft snapshot payload version")
        );
    }

    #[tokio::test]
    async fn raft_snapshot_persists_and_recovers_after_restart() {
        let path = std::env::temp_dir().join(format!(
            "alias-cache-raft-snapshot-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut state_machine =
            MemStateMachine::persistent(&path).expect("persistent state machine should open");
        let snapshot_log_id =
            openraft::LogId::new(<TypeConfig as RaftTypeConfig>::LeaderId::new(1, 1), 7);
        {
            let mut inner = state_machine.inner.write().await;
            inner.state.apply(Operation::Set {
                key: Bytes::from_static(b"persisted"),
                value: Bytes::from_static(b"value"),
            });
            inner.last_applied = Some(snapshot_log_id);
        }
        state_machine
            .build_snapshot()
            .await
            .expect("persistent snapshot should build");
        std::fs::write(path.with_extension("tmp"), b"partial")
            .expect("temporary partial snapshot should be writable");

        let mut reopened =
            MemStateMachine::persistent(&path).expect("persisted snapshot should reopen");
        let temporary_path = path.with_extension("tmp");
        assert_eq!(std::fs::read(&temporary_path).unwrap(), b"partial");
        let snapshot = reopened
            .get_current_snapshot()
            .await
            .expect("persisted snapshot should be readable")
            .expect("persisted snapshot should exist");
        assert_eq!(snapshot.meta.last_log_id, Some(snapshot_log_id));
        reopened
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .expect("reopened snapshot should install");
        assert_eq!(
            reopened
                .state()
                .await
                .snapshot()
                .get(&Bytes::from_static(b"persisted")),
            Some(&crate::state_machine::Value::String(Bytes::from_static(
                b"value"
            )))
        );
        assert!(!temporary_path.exists());
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(temporary_path);
    }

    #[tokio::test]
    async fn raft_snapshot_persistence_rejects_corruption() {
        let path = std::env::temp_dir().join(format!(
            "alias-cache-raft-snapshot-corrupt-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut state_machine =
            MemStateMachine::persistent(&path).expect("persistent state machine should open");
        {
            let mut inner = state_machine.inner.write().await;
            inner.state.apply(Operation::Set {
                key: Bytes::from_static(b"key"),
                value: Bytes::from_static(b"value"),
            });
            inner.last_applied = Some(openraft::LogId::new(
                <TypeConfig as RaftTypeConfig>::LeaderId::new(1, 1),
                1,
            ));
        }
        state_machine
            .build_snapshot()
            .await
            .expect("persistent snapshot should build");
        let mut bytes = std::fs::read(&path).expect("snapshot file should be readable");
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        std::fs::write(&path, bytes).expect("corrupted snapshot should be writable");
        assert!(MemStateMachine::persistent(&path).is_err());
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn failed_raft_snapshot_install_preserves_previous_state() {
        let path = std::env::temp_dir().join(format!(
            "alias-cache-raft-snapshot-install-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut state_machine =
            MemStateMachine::persistent(&path).expect("persistent state machine should open");
        let snapshot_log_id =
            openraft::LogId::new(<TypeConfig as RaftTypeConfig>::LeaderId::new(1, 1), 3);
        {
            let mut inner = state_machine.inner.write().await;
            inner.state.apply(Operation::Set {
                key: Bytes::from_static(b"stable"),
                value: Bytes::from_static(b"value"),
            });
            inner.last_applied = Some(snapshot_log_id);
        }
        state_machine
            .build_snapshot()
            .await
            .expect("stable snapshot should build");
        // A build hands back its metadata; the blob is read back on demand.
        let snapshot = state_machine
            .get_current_snapshot()
            .await
            .expect("stable snapshot should be readable")
            .expect("stable snapshot should exist");
        state_machine
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .expect("stable snapshot should install");
        let persisted_before = std::fs::read(&path).expect("snapshot file should be readable");

        let invalid_meta = openraft::SnapshotMeta {
            last_log_id: Some(openraft::LogId::new(
                <TypeConfig as RaftTypeConfig>::LeaderId::new(2, 1),
                4,
            )),
            last_membership: StoredMembership::default(),
        };
        assert!(
            state_machine
                .install_snapshot(&invalid_meta, std::io::Cursor::new(b"invalid".to_vec()))
                .await
                .is_err()
        );
        assert_eq!(
            state_machine
                .state()
                .await
                .snapshot()
                .get(&Bytes::from_static(b"stable")),
            Some(&crate::state_machine::Value::String(Bytes::from_static(
                b"value"
            )))
        );
        assert_eq!(
            std::fs::read(&path).expect("snapshot file should remain readable"),
            persisted_before
        );
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn raft_snapshot_chunks_are_reassembled_in_order() {
        let (mut writer, mut reader) = tokio::io::duplex(128);
        let payload = b"snapshot payload split across frames".to_vec();
        let expected = payload.clone();
        let writer_task = tokio::spawn(async move {
            for chunk in payload.chunks(7) {
                writer
                    .write_all(&(chunk.len() as u32).to_be_bytes())
                    .await
                    .expect("chunk header should be written");
                writer
                    .write_all(chunk)
                    .await
                    .expect("chunk payload should be written");
            }
        });

        let actual = read_snapshot_chunks(
            &mut reader,
            expected.len() as u64,
            snapshot_checksum(&expected),
        )
        .await
        .expect("snapshot chunks should be reassembled");
        writer_task.await.expect("chunk writer should finish");
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn raft_snapshot_chunks_reject_length_overrun() {
        let (mut writer, mut reader) = tokio::io::duplex(32);
        writer
            .write_all(&8_u32.to_be_bytes())
            .await
            .expect("chunk header should be written");
        writer
            .write_all(b"too-long")
            .await
            .expect("chunk payload should be written");

        let error = read_snapshot_chunks(&mut reader, 4, 0)
            .await
            .expect_err("oversized chunk should be rejected");
        assert!(error.to_string().contains("chunk length is invalid"));
    }

    #[tokio::test]
    async fn raft_snapshot_chunks_reject_checksum_mismatch() {
        let (mut writer, mut reader) = tokio::io::duplex(32);
        let payload = b"snapshot".to_vec();
        writer
            .write_all(&(payload.len() as u32).to_be_bytes())
            .await
            .expect("chunk header should be written");
        writer
            .write_all(&payload)
            .await
            .expect("chunk payload should be written");

        let error = read_snapshot_chunks(&mut reader, payload.len() as u64, 0)
            .await
            .expect_err("checksum mismatch should be rejected");
        assert!(error.to_string().contains("checksum mismatch"));
    }

    #[tokio::test]
    async fn raft_snapshot_send_honors_replication_cancellation() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("snapshot listener should bind");
        let address = listener
            .local_addr()
            .expect("snapshot listener address should resolve")
            .to_string();
        let meta = openraft::SnapshotMeta {
            last_log_id: None,
            last_membership: StoredMembership::default(),
        };
        let result = send_snapshot_rpc(
            &address,
            Vote::new_committed(1, 1),
            meta,
            vec![1_u8; SNAPSHOT_CHUNK_SIZE],
            async { ReplicationClosed::new("test cancellation") },
            &RPCOption::new(Duration::from_secs(1)),
            None,
        )
        .await;

        assert!(matches!(result, Err(StreamingError::Closed(_))));
        drop(listener);
    }

    #[tokio::test]
    async fn raft_snapshot_tcp_transport_handles_payload_larger_than_one_frame() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("snapshot listener should bind");
        let address = listener
            .local_addr()
            .expect("snapshot listener address should resolve")
            .to_string();
        let vote = Vote::new_committed(1, 1);
        let meta = openraft::SnapshotMeta {
            last_log_id: None,
            last_membership: StoredMembership::default(),
        };
        let expected_len = NETWORK_MAX_FRAME + 1;
        let expected_meta = meta.clone();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener
                .accept()
                .await
                .expect("snapshot client should connect");
            let request: Option<NetworkRequest> = read_network_message(&mut stream)
                .await
                .expect("snapshot start should decode");
            let request = request.expect("frame should decode");
            let NetworkRequest::SnapshotStart {
                vote: received_vote,
                total_len,
                checksum,
                meta: received_meta,
                offset: _,
            } = request
            else {
                panic!("snapshot request should start a chunked transfer");
            };
            assert_eq!(received_vote, vote);
            assert_eq!(received_meta, expected_meta);
            assert_eq!(total_len, expected_len as u64);
            write_network_message(&mut stream, &NetworkResponse::SnapshotResume(Ok(0)))
                .await
                .expect("snapshot resume response should be written");
            let snapshot = read_snapshot_chunks(&mut stream, total_len, checksum)
                .await
                .expect("large snapshot should be reassembled");
            assert_eq!(snapshot.len(), expected_len);
            assert!(snapshot.iter().all(|byte| *byte == 0x5a));
            write_network_message(
                &mut stream,
                &NetworkResponse::Snapshot(Ok(SnapshotResponse::new(received_vote))),
            )
            .await
            .expect("snapshot response should be written");
        });

        let result = send_snapshot_rpc(
            &address,
            vote,
            meta,
            vec![0x5a; expected_len],
            std::future::pending(),
            &RPCOption::new(Duration::from_secs(10)),
            None,
        )
        .await
        .expect("large snapshot should be sent");
        assert!(matches!(result, NetworkResponse::Snapshot(Ok(_))));
        server.await.expect("snapshot server should finish");
    }

    #[tokio::test]
    async fn raft_snapshot_tcp_transport_resumes_after_connection_drop() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("snapshot listener should bind");
        let address = listener
            .local_addr()
            .expect("snapshot listener address should resolve")
            .to_string();
        let vote = Vote::new_committed(1, 1);
        let meta = openraft::SnapshotMeta {
            last_log_id: None,
            last_membership: StoredMembership::default(),
        };
        let data = vec![0x37; SNAPSHOT_CHUNK_SIZE * 2];
        let total_len = data.len() as u64;
        let checksum = snapshot_checksum(&data);
        let transfer_path = snapshot_transfer_path(total_len, checksum);
        let _ = fs::remove_file(&transfer_path);
        let expected_meta = meta.clone();
        let server_data = data.clone();
        let server_transfer_path = transfer_path.clone();
        let server = tokio::spawn(async move {
            let (mut first_stream, _) = listener
                .accept()
                .await
                .expect("first client should connect");
            let first_request: Option<NetworkRequest> = read_network_message(&mut first_stream)
                .await
                .expect("first snapshot start should decode");
            let first_request = first_request.expect("frame should decode");
            let NetworkRequest::SnapshotStart {
                vote: first_vote,
                total_len: first_total_len,
                checksum: first_checksum,
                meta: first_meta,
                ..
            } = first_request
            else {
                panic!("first request should start a snapshot");
            };
            assert_eq!(first_vote, vote);
            assert_eq!(first_total_len, total_len);
            assert_eq!(first_checksum, checksum);
            assert_eq!(first_meta, expected_meta);
            let first_offset =
                prepare_snapshot_transfer(&server_transfer_path, total_len, checksum)
                    .expect("first transfer should prepare");
            assert_eq!(first_offset, 0);
            write_network_message(
                &mut first_stream,
                &NetworkResponse::SnapshotResume(Ok(first_offset)),
            )
            .await
            .expect("first resume response should be written");
            let mut header = [0_u8; 4];
            first_stream
                .read_exact(&mut header)
                .await
                .expect("first chunk header should be read");
            let first_chunk_len = u32::from_be_bytes(header) as usize;
            assert_eq!(first_chunk_len, SNAPSHOT_CHUNK_SIZE);
            let mut first_chunk = vec![0_u8; first_chunk_len];
            first_stream
                .read_exact(&mut first_chunk)
                .await
                .expect("first chunk should be read");
            let mut transfer = OpenOptions::new()
                .append(true)
                .open(&server_transfer_path)
                .expect("transfer file should open");
            transfer
                .write_all(&first_chunk)
                .expect("first chunk should be persisted");
            transfer.sync_all().expect("first chunk should sync");
            drop(first_stream);

            let (mut second_stream, _) = listener
                .accept()
                .await
                .expect("second client should connect");
            let second_request: Option<NetworkRequest> = read_network_message(&mut second_stream)
                .await
                .expect("second snapshot start should decode");
            let second_request = second_request.expect("frame should decode");
            let NetworkRequest::SnapshotStart { .. } = second_request else {
                panic!("second request should start a snapshot");
            };
            let second_offset =
                prepare_snapshot_transfer(&server_transfer_path, total_len, checksum)
                    .expect("second transfer should prepare");
            assert_eq!(second_offset, SNAPSHOT_CHUNK_SIZE as u64);
            write_network_message(
                &mut second_stream,
                &NetworkResponse::SnapshotResume(Ok(second_offset)),
            )
            .await
            .expect("second resume response should be written");
            let snapshot = receive_snapshot_chunks(
                &mut second_stream,
                total_len,
                checksum,
                &server_transfer_path,
                second_offset,
            )
            .await
            .expect("second transfer should finish");
            assert_eq!(snapshot, server_data);
            write_network_message(
                &mut second_stream,
                &NetworkResponse::Snapshot(Ok(SnapshotResponse::new(vote))),
            )
            .await
            .expect("final snapshot response should be written");
            let _ = fs::remove_file(server_transfer_path);
        });

        let first_result = send_snapshot_rpc(
            &address,
            vote,
            meta.clone(),
            data.clone(),
            std::future::pending(),
            &RPCOption::new(Duration::from_secs(2)),
            None,
        )
        .await;
        assert!(first_result.is_err());
        let second_result = send_snapshot_rpc(
            &address,
            vote,
            meta,
            data,
            std::future::pending(),
            &RPCOption::new(Duration::from_secs(2)),
            None,
        )
        .await
        .expect("resumed snapshot should finish");
        assert!(matches!(second_result, NetworkResponse::Snapshot(Ok(_))));
        server.await.expect("snapshot server should finish");
        assert!(!transfer_path.exists());
    }

    #[test]
    fn readers_waiting_for_an_index_wake_when_that_one_is_applied() {
        let waiters = AppliedWaiters::default();
        let mut five = waiters.register(5);
        let mut nine = waiters.register(9);
        waiters.applied(4);
        assert!(five.try_recv().is_err() && nine.try_recv().is_err());
        waiters.applied(5);
        assert_eq!(five.try_recv(), Ok(()));
        assert!(nine.try_recv().is_err(), "entry 9 is not applied yet");
        // Nobody waits any more, and nothing is left behind for the next one.
        assert!(waiters.any.load(std::sync::atomic::Ordering::Acquire));
        waiters.applied(12);
        assert_eq!(nine.try_recv(), Ok(()));
        assert!(!waiters.any.load(std::sync::atomic::Ordering::Acquire));
        assert!(waiters.lock().is_empty());

        // A reader the state machine leaves behind is let go, not held.
        let waiters = AppliedWaiters::default();
        let mut orphan = waiters.register(9);
        drop(waiters);
        assert_eq!(
            orphan.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        );
    }

    #[tokio::test]
    async fn a_read_waits_for_the_entry_it_needs_and_no_longer() {
        let mut state_machine = MemStateMachine::default();
        let live = LiveState {
            inner: state_machine.inner.clone(),
        };
        {
            let mut inner = state_machine.inner.write().await;
            inner.last_applied = Some(test_log_id(3));
        }
        for applied in [0, 3] {
            timeout(Duration::from_secs(1), live.applied_up_to(applied))
                .await
                .expect("an index that is applied already is not waited for");
        }

        let reader = tokio::spawn({
            let live = live.clone();
            async move { live.applied_up_to(6).await }
        });
        while !state_machine
            .inner
            .read()
            .await
            .applied_waiters
            .lock()
            .contains_key(&6)
        {
            tokio::task::yield_now().await;
        }
        assert!(!reader.is_finished(), "entry 6 is not applied yet");

        let entries = vec![
            Ok((entry(4, EntryPayload::Blank), None)),
            Ok((
                entry(
                    5,
                    EntryPayload::Normal(RaftRequest::Apply(Operation::Set {
                        key: Bytes::from_static(b"key"),
                        value: Bytes::from_static(b"value"),
                    })),
                ),
                None,
            )),
            Ok((entry(6, EntryPayload::Blank), None)),
            Ok((entry(7, EntryPayload::Blank), None)),
        ];
        state_machine
            .apply(tokio_stream::iter(entries))
            .await
            .expect("entries should apply");
        timeout(Duration::from_secs(1), reader)
            .await
            .expect("applying the entry releases the reader waiting for it")
            .expect("the reader task should join");
        let inner = state_machine.inner.read().await;
        assert_eq!(inner.last_applied, Some(test_log_id(7)));
        assert!(
            !inner
                .applied_waiters
                .any
                .load(std::sync::atomic::Ordering::Acquire)
        );
    }

    #[tokio::test]
    async fn raft_snapshot_replays_operations_collected_during_start() {
        let mut state_machine = MemStateMachine::default();
        let base_state = {
            let mut inner = state_machine.inner.write().await;
            inner.state.advance_logical_time(1_000);
            inner.state.apply(Operation::Set {
                key: Bytes::from_static(b"base"),
                value: Bytes::from_static(b"value"),
            });
            inner.snapshot_state = SnapshotState::Start;
            inner.snapshot_queue.push(Operation::SetWithExpiration {
                key: Bytes::from_static(b"pending"),
                value: Bytes::from_static(b"value"),
                expire_at: Some(3_000),
                write_time: 2_000,
                only_if_exists: false,
                only_if_missing: false,
                keep_ttl: false,
                return_previous: false,
            });
            inner.state.clone()
        };

        state_machine
            .build_snapshot_from_base(base_state)
            .await
            .expect("snapshot with pending operations should build");
        // A build hands back its metadata; the blob is read back on demand.
        let snapshot = state_machine
            .get_current_snapshot()
            .await
            .expect("snapshot with pending operations should be readable")
            .expect("snapshot with pending operations should exist");
        let mut restored = MemStateMachine::default();
        restored
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .expect("snapshot with pending operations should install");
        let mut restored_state = restored.state().await;
        assert_eq!(
            restored_state.snapshot().get(&Bytes::from_static(b"base")),
            Some(&crate::state_machine::Value::String(Bytes::from_static(
                b"value"
            )))
        );
        assert_eq!(
            restored_state
                .snapshot()
                .get(&Bytes::from_static(b"pending")),
            Some(&crate::state_machine::Value::String(Bytes::from_static(
                b"value"
            )))
        );
        assert_eq!(restored_state.logical_time(), 2_000);
        assert_eq!(
            restored_state
                .execute_request(crate::protocol::Request::Command(vec![
                    Bytes::from_static(b"PTTL"),
                    Bytes::from_static(b"pending"),
                ]))
                .unwrap()
                .1,
            crate::protocol::Frame::Integer(1_000)
        );
    }

    #[tokio::test]
    async fn coalescer_commits_an_idle_group_without_waiting_for_company() {
        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let raft = new_mem_raft(1, Arc::clone(&peers))
            .await
            .expect("raft node should start");
        raft.initialize(BTreeMap::from([(
            1,
            Node {
                addr: "mem://1".into(),
            },
        )]))
        .await
        .expect("single node should initialize");
        timeout(
            Duration::from_secs(3),
            raft.wait(None).current_leader(1, "single node should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");

        // One single-item batch on an otherwise idle cluster commits at
        // once: the committer never holds a group open waiting for company.
        // This is the property mixed pipelines depend on — reads behind a
        // sparse write burst wait one commit round, not a window on top.
        let committer = BatchCommitterHandle::spawn(raft.clone());
        let batch = vec![(
            new_client_request_id(),
            request(&[b"SET", b"idle-flush-key", b"value"]),
        )];
        let started = std::time::Instant::now();
        let outcome = committer.execute(&raft, batch).await;
        let elapsed = started.elapsed();
        match outcome.expect("idle flush should commit") {
            ClientBatchOutcome::Applied(responses) => assert_eq!(responses.len(), 1),
            other => panic!("unexpected outcome: {other:?}"),
        }
        assert!(
            elapsed < Duration::from_millis(15),
            "an idle group should flush at the idle timeout, not the window deadline; took {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn coalescer_partitions_merged_chunk_replies_per_submitter() {
        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let raft = new_mem_raft(1, Arc::clone(&peers))
            .await
            .expect("raft node should start");
        raft.initialize(BTreeMap::from([(
            1,
            Node {
                addr: "mem://1".into(),
            },
        )]))
        .await
        .expect("single node should initialize");
        timeout(
            Duration::from_secs(3),
            raft.wait(None).current_leader(1, "single node should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");

        // Two concurrent connection batches that fit one coalescing window
        // merge into a single chunk; each submitter must see only its own
        // replies, identified here by distinct INCRBY steps.
        let committer = BatchCommitterHandle::spawn(raft.clone());
        let build_batch = |key: &'static [u8], step: u128, base: u128| {
            (0..74)
                .map(|index| {
                    (
                        base + index,
                        Request::Command(vec![
                            Bytes::from_static(b"INCRBY"),
                            Bytes::from_static(key),
                            Bytes::from(step.to_string()),
                        ]),
                    )
                })
                .collect::<Vec<_>>()
        };
        let (outcome_a, outcome_b) = tokio::join!(
            committer.execute(&raft, build_batch(b"coalesce-key-a", 1, 1_000)),
            committer.execute(&raft, build_batch(b"coalesce-key-b", 100, 2_000)),
        );

        let assert_increments =
            |outcome: Result<ClientBatchOutcome, String>, step: u128| match outcome
                .expect("batch should commit")
            {
                ClientBatchOutcome::Applied(frames) => {
                    assert_eq!(frames.len(), 74);
                    for (index, frame) in frames.iter().enumerate() {
                        assert_eq!(frame, &Frame::Integer(((index as u128 + 1) * step) as i64));
                    }
                }
                other => panic!("batch should apply locally, got {other:?}"),
            };
        assert_increments(outcome_a, 1);
        assert_increments(outcome_b, 100);

        drop(committer);
        raft.shutdown().await.expect("raft should stop");
    }

    #[tokio::test]
    async fn three_node_cluster_replicates_write_and_shuts_down() {
        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let node1 = timeout(Duration::from_secs(3), new_mem_raft(1, Arc::clone(&peers)))
            .await
            .expect("node 1 startup should finish")
            .expect("node 1 should start");
        let node2 = timeout(Duration::from_secs(3), new_mem_raft(2, Arc::clone(&peers)))
            .await
            .expect("node 2 startup should finish")
            .expect("node 2 should start");
        let node3 = timeout(Duration::from_secs(3), new_mem_raft(3, Arc::clone(&peers)))
            .await
            .expect("node 3 startup should finish")
            .expect("node 3 should start");

        let members = BTreeMap::from([
            (
                1,
                Node {
                    addr: "mem://1".into(),
                },
            ),
            (
                2,
                Node {
                    addr: "mem://2".into(),
                },
            ),
            (
                3,
                Node {
                    addr: "mem://3".into(),
                },
            ),
        ]);
        timeout(Duration::from_secs(3), node1.initialize(members))
            .await
            .expect("cluster initialization should finish")
            .expect("cluster should initialize");

        let leader = timeout(
            Duration::from_secs(3),
            node1.wait(None).current_leader(1, "node 1 should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader wait should succeed");
        assert_eq!(leader.current_leader, Some(1));

        timeout(
            Duration::from_secs(3),
            node1.client_write(RaftRequest::Apply(Operation::Set {
                key: Bytes::from_static(b"cluster-key"),
                value: Bytes::from_static(b"cluster-value"),
            })),
        )
        .await
        .expect("cluster write should finish")
        .expect("cluster write should succeed");

        for node in [&node1, &node2, &node3] {
            timeout(
                Duration::from_secs(3),
                node.wait(None)
                    .applied_index_at_least(Some(2), "write should apply"),
            )
            .await
            .expect("replication should finish")
            .expect("apply wait should succeed");
        }

        for node in [node1, node2, node3] {
            timeout(Duration::from_secs(3), node.shutdown())
                .await
                .expect("shutdown should finish")
                .expect("shutdown should succeed");
        }
    }

    #[tokio::test]
    async fn tcp_network_replicates_three_node_cluster() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-tcp-cluster-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let addresses: [std::net::SocketAddr; 3] = [
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
        ];
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for (index, address) in addresses.iter().enumerate() {
            let listener = TcpListener::bind(address)
                .await
                .expect("rpc listener should bind");
            let actual = listener.local_addr().expect("rpc address should resolve");
            listeners.push(listener);
            nodes.insert(
                (index + 1) as NodeId,
                Node {
                    addr: actual.to_string(),
                },
            );
        }

        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let raft = if index == 0 {
                new_tcp_raft(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    nodes.clone(),
                )
                .await
            } else {
                new_tcp_raft_joiner(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    nodes.clone(),
                )
                .await
            }
            .expect("tcp raft node should start");
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                        .await
                        .expect("rpc server should stop cleanly");
                }),
            ));
            rafts.push(raft);
        }

        if !rafts[0]
            .is_initialized()
            .await
            .expect("state should be readable")
        {
            rafts[0]
                .initialize(nodes)
                .await
                .expect("tcp cluster should initialize");
        }
        timeout(
            Duration::from_secs(5),
            rafts[0].wait(None).current_leader(1, "node 1 should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");

        timeout(Duration::from_secs(5), async {
            loop {
                match rafts[0]
                    .client_write(RaftRequest::Apply(Operation::Set {
                        key: Bytes::from_static(b"tcp-key"),
                        value: Bytes::from_static(b"tcp-value"),
                    }))
                    .await
                {
                    Ok(_) => break,
                    Err(openraft::error::RaftError::APIError(
                        openraft::error::ClientWriteError::ForwardToLeader(_),
                    )) => tokio::time::sleep(Duration::from_millis(25)).await,
                    Err(error) => panic!("tcp write failed: {error}"),
                }
            }
        })
        .await
        .expect("tcp write should finish");

        for raft in &rafts {
            timeout(
                Duration::from_secs(5),
                raft.wait(None)
                    .applied_index_at_least(Some(2), "tcp write should apply"),
            )
            .await
            .expect("tcp replication should finish")
            .expect("tcp apply wait should succeed");
        }

        for raft in rafts {
            raft.shutdown().await.expect("raft should shut down");
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).expect("rpc shutdown should send");
            task.await.expect("rpc task should join");
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn tcp_cluster_replicates_ttl_expiration() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-tcp-ttl-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 0..3 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("rpc listener should bind");
            let address = listener.local_addr().expect("rpc address should resolve");
            listeners.push(listener);
            nodes.insert(
                (index + 1) as NodeId,
                Node {
                    addr: address.to_string(),
                },
            );
        }

        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let raft = if index == 0 {
                new_tcp_raft(1, root.join("node-1"), nodes.clone()).await
            } else {
                new_tcp_raft_joiner(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    nodes.clone(),
                )
                .await
            }
            .expect("raft node should start");
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                        .await
                        .expect("rpc server should stop");
                }),
            ));
            rafts.push(raft);
        }
        initialize_if_pristine(&rafts[0], nodes.clone())
            .await
            .expect("cluster should initialize");
        for raft in &rafts[1..] {
            enable_raft_runtime(raft);
        }
        timeout(
            Duration::from_secs(5),
            rafts[0].wait(None).current_leader(1, "node 1 should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");

        let request = Request::Command(vec![
            Bytes::from_static(b"SET"),
            Bytes::from_static(b"ttl-key"),
            Bytes::from_static(b"ttl-value"),
            Bytes::from_static(b"PX"),
            Bytes::from_static(b"50"),
        ]);
        let response = timeout(Duration::from_secs(5), async {
            loop {
                match execute_client_request(&rafts[0], request.clone()).await {
                    Ok(response) => break response,
                    Err(error) if error.contains("leader is not known") => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Err(error) => panic!("ttl write should be handled: {error}"),
                }
            }
        })
        .await
        .expect("ttl write should finish");
        assert_eq!(
            response,
            ClientRequestOutcome::Applied(Frame::simple_string("OK"))
        );
        for raft in &rafts {
            timeout(
                Duration::from_secs(5),
                raft.wait(None)
                    .applied_index_at_least(Some(2), "ttl write should apply"),
            )
            .await
            .expect("ttl write should replicate")
            .expect("ttl write apply wait should succeed");
        }

        tokio::time::sleep(Duration::from_millis(75)).await;
        advance_raft_time(&rafts[0])
            .await
            .expect("logical time advance should be committed");
        for raft in &rafts[1..] {
            timeout(
                Duration::from_secs(5),
                raft.wait(None)
                    .applied_index_at_least(Some(3), "time advance should apply"),
            )
            .await
            .expect("time advance should replicate")
            .expect("time advance apply wait should succeed");
        }
        for raft in &rafts {
            let response = raft
                .with_state_machine(|state_machine| {
                    Box::pin(async move {
                        state_machine
                            .state()
                            .await
                            .prepare_request(Request::Command(vec![
                                Bytes::from_static(b"GET"),
                                Bytes::from_static(b"ttl-key"),
                            ]))
                    })
                })
                .await
                .expect("ttl state should be readable")
                .expect("ttl read should be valid")
                .1;
            assert_eq!(response, Frame::Null);
        }

        for raft in rafts {
            raft.shutdown().await.expect("raft should stop");
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).expect("rpc shutdown should send");
            task.await.expect("rpc task should stop");
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn clock_observer_never_appends_log_entries() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-clock-observer-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let raft = new_mem_raft(1, Arc::clone(&peers))
            .await
            .expect("raft node should start");
        raft.initialize(BTreeMap::from([(
            1,
            Node {
                addr: "mem://1".into(),
            },
        )]))
        .await
        .expect("single node should initialize");
        timeout(
            Duration::from_secs(3),
            raft.wait(None).current_leader(1, "single node should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");
        let last_log = |raft: &RaftHandle| {
            let raft = raft.clone();
            async move {
                let seen = Arc::new(std::sync::atomic::AtomicU64::new(0));
                let slot = Arc::clone(&seen);
                timeout(
                    Duration::from_secs(3),
                    raft.wait(None).metrics(
                        move |metrics| {
                            if let Some(index) = metrics.last_log_index {
                                slot.store(index, std::sync::atomic::Ordering::SeqCst);
                            }
                            true
                        },
                        "read log index",
                    ),
                )
                .await
                .unwrap()
                .unwrap();
                seen.load(std::sync::atomic::Ordering::SeqCst)
            }
        };
        let before = last_log(&raft).await;

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let worker = tokio::spawn(run_clock_observer(
            Arc::new(raft.clone()),
            shutdown_rx,
            Duration::from_millis(5),
        ));
        // Plenty of ticks: an idle node must not grow its log.
        tokio::time::sleep(Duration::from_millis(120)).await;
        shutdown_tx.send(true).expect("worker shutdown should send");
        timeout(Duration::from_secs(3), worker)
            .await
            .expect("worker should stop")
            .expect("worker task should join");
        assert_eq!(
            last_log(&raft).await,
            before,
            "observing the clock must not cost log entries"
        );
        raft.shutdown().await.expect("raft should shut down");
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn expiration_worker_removes_expired_key_on_its_own() {
        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let raft = new_mem_raft(1, Arc::clone(&peers))
            .await
            .expect("raft node should start");
        raft.initialize(BTreeMap::from([(
            1,
            Node {
                addr: "mem://1".into(),
            },
        )]))
        .await
        .expect("single node should initialize");
        timeout(
            Duration::from_secs(3),
            raft.wait(None).current_leader(1, "single node should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");

        let request = Request::Command(vec![
            Bytes::from_static(b"SET"),
            Bytes::from_static(b"cleanup-key"),
            Bytes::from_static(b"value"),
            Bytes::from_static(b"PX"),
            Bytes::from_static(b"10"),
        ]);
        execute_client_request(&raft, request)
            .await
            .expect("ttl write should succeed");
        tokio::time::sleep(Duration::from_millis(20)).await;

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let worker = tokio::spawn(run_expiration_worker(
            Arc::new(raft.clone()),
            1,
            shutdown_rx,
            Duration::from_millis(5),
        ));
        timeout(
            Duration::from_secs(3),
            raft.wait(None).metrics(
                // Membership, the write, then the one sweep entry.
                |metrics| metrics.last_log_index.is_some_and(|index| index >= 3),
                "expiration worker should append its sweep",
            ),
        )
        .await
        .expect("expiration worker should append cleanup")
        .expect("expiration worker metrics wait should succeed");
        let state = raft
            .with_state_machine(|state_machine| {
                Box::pin(async move { state_machine.state().await })
            })
            .await
            .expect("state should be readable");
        assert!(
            !state
                .snapshot()
                .contains_key(&Bytes::from_static(b"cleanup-key"))
        );

        shutdown_tx.send(true).expect("worker shutdown should send");
        timeout(Duration::from_secs(3), worker)
            .await
            .expect("worker should stop")
            .expect("worker task should join");
        raft.shutdown().await.expect("raft should shut down");
    }

    #[tokio::test]
    async fn the_node_stops_when_the_raft_core_does() {
        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let raft = new_mem_raft(1, Arc::clone(&peers))
            .await
            .expect("raft node should start");
        raft.initialize(BTreeMap::from([(
            1,
            Node {
                addr: "mem://1".into(),
            },
        )]))
        .await
        .expect("single node should initialize");
        let (fatal, _stopped) = FatalSignal::channel();
        let (_shutdown, shutdown) = watch::channel(false);
        let critical = CriticalTasks::new(fatal.clone(), shutdown);
        let watchdog = tokio::spawn(run_core_watchdog(
            Arc::new(raft.clone()),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            critical,
        ));
        // A core that is running is not a fault, however long it is watched.
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(fatal.reason(), None);
        raft.shutdown().await.expect("raft should shut down");
        timeout(Duration::from_secs(3), async {
            while fatal.reason().is_none() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the watchdog should notice the core is gone");
        let reason = fatal.reason().expect("a reason");
        assert!(reason.starts_with("raft core stopped"), "{reason}");
        timeout(Duration::from_secs(1), watchdog)
            .await
            .expect("the watchdog should stop")
            .expect("the watchdog task should join");
    }

    #[tokio::test]
    async fn the_place_in_the_cluster_is_said_when_it_changes() {
        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let raft = new_mem_raft(1, Arc::clone(&peers)).await.unwrap();
        raft.initialize(BTreeMap::from([(1, Node::default())]))
            .await
            .unwrap();
        let (said, mut heard) = tokio::sync::mpsc::unbounded_channel();
        let watching = tokio::spawn(watch_cluster_place(raft.clone(), 1, move |here, leader| {
            let _ = said.send((here, leader));
        }));
        let first = timeout(Duration::from_secs(2), heard.recv())
            .await
            .expect("the place in the cluster is said")
            .expect("the watcher is still watching");
        assert_eq!(first, (true, Some(1)));
        // Once. The metrics change many times a second; that is not news.
        assert!(
            timeout(Duration::from_millis(300), heard.recv())
                .await
                .is_err(),
            "said again without anything changing"
        );
        raft.shutdown().await.unwrap();
        timeout(Duration::from_secs(2), watching)
            .await
            .expect("the watcher ends with the raft node")
            .unwrap();
    }

    #[tokio::test]
    async fn a_shutdown_of_the_nodes_own_making_is_not_the_core_dying() {
        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let raft = new_mem_raft(1, Arc::clone(&peers))
            .await
            .expect("raft node should start");
        raft.initialize(BTreeMap::from([(
            1,
            Node {
                addr: "mem://1".into(),
            },
        )]))
        .await
        .expect("single node should initialize");
        let (fatal, _stopped) = FatalSignal::channel();
        let (_shutdown, shutdown) = watch::channel(false);
        let closing = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let watchdog = tokio::spawn(run_core_watchdog(
            Arc::new(raft.clone()),
            Arc::clone(&closing),
            CriticalTasks::new(fatal.clone(), shutdown),
        ));
        closing.store(true, std::sync::atomic::Ordering::SeqCst);
        raft.shutdown().await.expect("raft should shut down");
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(fatal.reason(), None);
        timeout(Duration::from_secs(1), watchdog)
            .await
            .expect("the watchdog should stop")
            .expect("the watchdog task should join");
    }

    #[tokio::test]
    async fn expiration_worker_keeps_sweeping_until_a_mass_expiry_is_gone() {
        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let raft = new_mem_raft(1, Arc::clone(&peers))
            .await
            .expect("raft node should start");
        raft.initialize(BTreeMap::from([(
            1,
            Node {
                addr: "mem://1".into(),
            },
        )]))
        .await
        .expect("single node should initialize");
        timeout(
            Duration::from_secs(3),
            raft.wait(None).current_leader(1, "single node should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");

        // More than one sweep's slice, all due ten milliseconds after they land.
        let keys = (crate::state_machine::EXPIRY_SWEEP_SLICE * 2 + 500) as u64;
        for index in 0..keys {
            let request = Request::Command(vec![
                Bytes::from_static(b"SET"),
                Bytes::from(format!("mass-{index}")),
                Bytes::from_static(b"v"),
                Bytes::from_static(b"PX"),
                Bytes::from_static(b"10"),
            ]);
            execute_client_request(&raft, request)
                .await
                .expect("ttl write should succeed");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;

        // Ticks an hour apart: whatever the worker does, it does in its first.
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let worker = tokio::spawn(run_expiration_worker(
            Arc::new(raft.clone()),
            1,
            shutdown_rx,
            Duration::from_secs(3600),
        ));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let due = loop {
            let due = raft
                .with_state_machine(|state_machine| {
                    Box::pin(async move { state_machine.expiration_due().await })
                })
                .await
                .expect("state should be readable");
            if !due {
                break false;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "part of the mass expiry was left for a tick an hour away"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        assert!(!due);

        shutdown_tx.send(true).expect("worker shutdown should send");
        timeout(Duration::from_secs(3), worker)
            .await
            .expect("worker should stop")
            .expect("worker task should join");
        raft.shutdown().await.expect("raft should shut down");
    }

    #[tokio::test]
    async fn expiration_worker_takes_out_timers_no_key_uses_any_more() {
        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let raft = new_mem_raft(1, Arc::clone(&peers))
            .await
            .expect("raft node should start");
        raft.initialize(BTreeMap::from([(
            1,
            Node {
                addr: "mem://1".into(),
            },
        )]))
        .await
        .expect("single node should initialize");
        timeout(
            Duration::from_secs(3),
            raft.wait(None).current_leader(1, "single node should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");

        // Keys that get a TTL of ten milliseconds and lose it again right
        // away: the wheel keeps a timer for each and no key is using any.
        let keys = 500_u64;
        for index in 0..keys {
            for ttl in [Some(b"10".to_vec()), None] {
                let mut parts = vec![
                    Bytes::from_static(b"SET"),
                    Bytes::from(format!("stale-{index}")),
                    Bytes::from_static(b"v"),
                ];
                if let Some(ttl) = ttl {
                    parts.push(Bytes::from_static(b"PX"));
                    parts.push(ttl.into());
                }
                execute_client_request(&raft, Request::Command(parts))
                    .await
                    .expect("write should succeed");
            }
        }
        let timers = || async {
            raft.with_state_machine(|state_machine| {
                Box::pin(async move { state_machine.expiry_timers().await })
            })
            .await
            .expect("state should be readable")
        };
        assert_eq!(timers().await, keys as usize);
        // Nothing counts as due until the stale timers' time has arrived.
        tokio::time::sleep(Duration::from_millis(20)).await;

        // Ticks an hour apart: the first tick has to do all of it.
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let worker = tokio::spawn(run_expiration_worker(
            Arc::new(raft.clone()),
            1,
            shutdown_rx,
            Duration::from_secs(3600),
        ));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let timers = loop {
            let timers = timers().await;
            if timers == 0 {
                break timers;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timers no key was using any more stayed in the wheel"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        assert_eq!(timers, 0);
        // The keys themselves were left alone.
        let outcome =
            execute_client_request(&raft, Request::Command(vec![Bytes::from_static(b"DBSIZE")]))
                .await
                .expect("dbsize should succeed");
        assert_eq!(outcome, ClientRequestOutcome::Applied(Frame::Integer(500)));

        shutdown_tx.send(true).expect("worker shutdown should send");
        timeout(Duration::from_secs(3), worker)
            .await
            .expect("worker should stop")
            .expect("worker task should join");
        raft.shutdown().await.expect("raft should shut down");
    }

    #[tokio::test]
    async fn tcp_cluster_adds_promotes_and_removes_learner() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-tcp-membership-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 0..4 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("rpc listener should bind");
            let address = listener.local_addr().expect("rpc address should resolve");
            listeners.push(listener);
            nodes.insert(
                (index + 1) as NodeId,
                Node {
                    addr: address.to_string(),
                },
            );
        }
        let initial_nodes = nodes
            .iter()
            .take(3)
            .map(|(id, node)| (*id, node.clone()))
            .collect::<BTreeMap<_, _>>();

        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let raft = if index == 0 {
                new_tcp_raft(1, root.join("node-1"), initial_nodes.clone()).await
            } else if index < 3 {
                new_tcp_raft_joiner(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    initial_nodes.clone(),
                )
                .await
            } else {
                new_tcp_raft_joiner(4, root.join("node-4"), BTreeMap::new()).await
            }
            .expect("tcp raft node should start");
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                        .await
                        .expect("rpc server should stop cleanly");
                }),
            ));
            rafts.push(raft);
        }

        for raft in &rafts[1..3] {
            enable_raft_runtime(raft);
        }
        timeout(
            Duration::from_secs(5),
            rafts[0].wait(None).current_leader(1, "node 1 should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");

        timeout(Duration::from_secs(5), async {
            loop {
                match rafts[0]
                    .client_write(RaftRequest::Apply(Operation::Set {
                        key: Bytes::from_static(b"membership-key"),
                        value: Bytes::from_static(b"membership-value"),
                    }))
                    .await
                {
                    Ok(_) => break,
                    Err(openraft::error::RaftError::APIError(
                        openraft::error::ClientWriteError::ForwardToLeader(_),
                    )) => tokio::time::sleep(Duration::from_millis(25)).await,
                    Err(error) => panic!("initial write failed: {error}"),
                }
            }
        })
        .await
        .expect("initial write should finish");

        add_raft_learner(&rafts[0], 4, nodes[&4].clone())
            .await
            .expect("learner should be added");
        let before_catch_up_index = rafts[0]
            .wait(None)
            .metrics(
                |metrics| metrics.last_log_index.is_some(),
                "leader should have a log before catch-up",
            )
            .await
            .expect("leader metrics should be readable")
            .last_log_index
            .expect("leader should have a log before catch-up");
        for index in 0..16 {
            rafts[0]
                .client_write(RaftRequest::Apply(Operation::Set {
                    key: Bytes::from(format!("membership-key-{index}")),
                    value: Bytes::from(format!("membership-value-{index}")),
                }))
                .await
                .expect("writes during learner catch-up should succeed");
        }
        let after_writes_index = rafts[0]
            .wait(None)
            .metrics(
                |metrics| {
                    metrics
                        .last_log_index
                        .is_some_and(|index| index > before_catch_up_index)
                },
                "leader should append catch-up writes",
            )
            .await
            .expect("leader metrics after catch-up writes should be readable")
            .last_log_index
            .expect("leader should have a log after catch-up writes");
        assert!(after_writes_index > before_catch_up_index);
        wait_for_raft_replication(&rafts[0], 4)
            .await
            .expect("learner should catch up");
        rafts[3]
            .wait(None)
            .applied_index_at_least(
                Some(after_writes_index),
                "learner should apply catch-up writes",
            )
            .await
            .expect("learner should apply catch-up writes");
        let learner_state = rafts[3]
            .with_state_machine(|state_machine| {
                Box::pin(async move { state_machine.state().await })
            })
            .await
            .expect("learner state should be readable");
        assert_eq!(
            learner_state
                .snapshot()
                .get(&Bytes::from_static(b"membership-key-15")),
            Some(&crate::state_machine::Value::String(Bytes::from_static(
                b"membership-value-15"
            )))
        );
        promote_raft_learner(&rafts[0], 4)
            .await
            .expect("learner should be promoted");
        rafts[3]
            .wait(None)
            .metrics(
                |metrics| metrics.membership_config.voter_ids().any(|id| id == 4),
                "node 4 should become voter",
            )
            .await
            .expect("promotion should reach node 4");

        remove_raft_voter(&rafts[0], 3)
            .await
            .expect("node 3 should be removed");
        rafts[0]
            .wait(None)
            .metrics(
                |metrics| metrics.membership_config.voter_ids().eq([1, 2, 4]),
                "node 3 should be removed from voters",
            )
            .await
            .expect("removal should commit");

        for raft in &rafts {
            raft.shutdown().await.expect("raft should shut down");
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).expect("rpc shutdown should send");
            task.await.expect("rpc task should join");
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn tcp_membership_change_survives_target_restart_and_leader_loss() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-tcp-membership-recovery-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 0..4 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("rpc listener should bind");
            let address = listener.local_addr().expect("rpc address should resolve");
            listeners.push(listener);
            nodes.insert(
                (index + 1) as NodeId,
                Node {
                    addr: address.to_string(),
                },
            );
        }
        let initial_nodes = nodes
            .iter()
            .take(3)
            .map(|(id, node)| (*id, node.clone()))
            .collect::<BTreeMap<_, _>>();

        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let raft = if index == 0 {
                new_tcp_raft(1, root.join("node-1"), initial_nodes.clone()).await
            } else if index < 3 {
                new_tcp_raft_joiner(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    initial_nodes.clone(),
                )
                .await
            } else {
                new_tcp_raft_joiner(4, root.join("node-4"), BTreeMap::new()).await
            }
            .expect("tcp raft node should start");
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                        .await
                        .expect("rpc server should stop");
                }),
            ));
            rafts.push(raft);
        }

        initialize_if_pristine(&rafts[0], initial_nodes.clone())
            .await
            .expect("cluster should initialize");
        for raft in &rafts[1..3] {
            enable_raft_runtime(raft);
        }
        timeout(
            Duration::from_secs(5),
            rafts[0].wait(None).current_leader(1, "node 1 should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");
        rafts[0]
            .wait(None)
            .metrics(
                |metrics| {
                    metrics
                        .committed_membership_config
                        .voter_ids()
                        .eq([1, 2, 3])
                },
                "initial membership should be committed",
            )
            .await
            .expect("initial membership commit wait should finish");

        add_raft_learner(&rafts[0], 4, nodes[&4].clone())
            .await
            .expect("learner should be added");
        enable_raft_runtime(&rafts[3]);
        timeout(
            Duration::from_secs(8),
            wait_for_raft_replication(&rafts[0], 4),
        )
        .await
        .expect("learner replication should finish")
        .expect("learner should catch up");
        add_raft_learner(&rafts[0], 4, nodes[&4].clone())
            .await
            .expect("re-adding an existing learner should be accepted");
        wait_for_raft_replication(&rafts[0], 4)
            .await
            .expect("re-added learner should remain caught up");

        let target = rafts.pop().expect("target raft should exist");
        target.shutdown().await.expect("target raft should stop");
        let (target_shutdown, target_task) = rpc_tasks.pop().expect("target rpc should exist");
        target_shutdown
            .send(true)
            .expect("target rpc shutdown should send");
        target_task.await.expect("target rpc task should stop");

        let restarted = restart_tcp_raft(4, root.join("node-4"), nodes.clone())
            .await
            .expect("target raft should restart");
        let listener = TcpListener::bind(nodes[&4].addr.clone())
            .await
            .expect("restarted target listener should bind");
        let (restart_shutdown_tx, restart_shutdown_rx) = tokio::sync::watch::channel(false);
        let rpc_raft = restarted.clone();
        let restart_task = tokio::spawn(async move {
            serve_raft_rpc(listener, rpc_raft, restart_shutdown_rx)
                .await
                .expect("restarted rpc server should stop");
        });
        enable_raft_runtime(&restarted);
        rafts.push(restarted);
        rpc_tasks.push((restart_shutdown_tx, restart_task));

        wait_for_raft_replication(&rafts[0], 4)
            .await
            .expect("restarted learner should catch up");
        add_raft_learner(&rafts[0], 4, nodes[&4].clone())
            .await
            .expect("re-adding a restarted learner should be accepted");
        wait_for_raft_replication(&rafts[0], 4)
            .await
            .expect("restarted learner should remain caught up");

        let old_leader = rafts.remove(0);
        old_leader.shutdown().await.expect("old leader should stop");
        let (leader_shutdown, leader_task) = rpc_tasks.remove(0);
        leader_shutdown
            .send(true)
            .expect("old leader rpc shutdown should send");
        leader_task.await.expect("old leader rpc task should stop");

        timeout(Duration::from_secs(8), async {
            loop {
                let node2_leader = rafts[0].current_leader().await;
                let node3_leader = rafts[1].current_leader().await;
                if node2_leader == node3_leader && matches!(node2_leader, Some(2 | 3)) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("remaining voters should elect a leader");

        let leader_index = if rafts[0].current_leader().await == Some(2) {
            0
        } else {
            1
        };
        promote_raft_learner(&rafts[leader_index], 4)
            .await
            .expect("new leader should promote the restarted learner");
        promote_raft_learner(&rafts[leader_index], 4)
            .await
            .expect("repeating promotion should be accepted");

        for raft in &rafts {
            timeout(
                Duration::from_secs(8),
                raft.wait(None).metrics(
                    |metrics| metrics.membership_config.voter_ids().eq([1, 2, 3, 4]),
                    "promoted learner should be a voter",
                ),
            )
            .await
            .expect("promotion should reach every live node")
            .expect("promotion metrics wait should succeed");
        }

        let response = timeout(Duration::from_secs(8), async {
            loop {
                match rafts[leader_index]
                    .client_write(RaftRequest::Apply(Operation::Set {
                        key: Bytes::from_static(b"membership-recovery-key"),
                        value: Bytes::from_static(b"membership-recovery-value"),
                    }))
                    .await
                {
                    Ok(response) => break response,
                    Err(openraft::error::RaftError::APIError(
                        openraft::error::ClientWriteError::ForwardToLeader(_),
                    )) => tokio::time::sleep(Duration::from_millis(20)).await,
                    Err(error) => panic!("write after membership recovery failed: {error}"),
                }
            }
        })
        .await
        .expect("write after membership recovery should finish");
        assert!(matches!(
            response.data,
            RaftResponse::Applied(Frame::SimpleString(_))
        ));

        for raft in rafts {
            raft.shutdown().await.expect("raft node should stop");
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).expect("rpc shutdown should send");
            task.await.expect("rpc task should join");
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn tcp_raft_node_address_update_rebuilds_replication_route() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-tcp-membership-address-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 0..4 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("rpc listener should bind");
            let address = listener.local_addr().expect("rpc address should resolve");
            listeners.push(listener);
            nodes.insert(
                (index + 1) as NodeId,
                Node {
                    addr: address.to_string(),
                },
            );
        }
        let initial_nodes = nodes
            .iter()
            .take(3)
            .map(|(id, node)| (*id, node.clone()))
            .collect::<BTreeMap<_, _>>();

        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let raft = if index == 0 {
                new_tcp_raft(1, root.join("node-1"), initial_nodes.clone()).await
            } else if index < 3 {
                new_tcp_raft_joiner(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    initial_nodes.clone(),
                )
                .await
            } else {
                new_tcp_raft_joiner(4, root.join("node-4"), BTreeMap::new()).await
            }
            .expect("tcp raft node should start");
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                        .await
                        .expect("rpc server should stop");
                }),
            ));
            rafts.push(raft);
        }

        initialize_if_pristine(&rafts[0], initial_nodes.clone())
            .await
            .expect("cluster should initialize");
        for raft in &rafts[1..3] {
            enable_raft_runtime(raft);
        }
        timeout(
            Duration::from_secs(5),
            rafts[0].wait(None).current_leader(1, "node 1 should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");
        rafts[0]
            .wait(None)
            .metrics(
                |metrics| {
                    metrics
                        .committed_membership_config
                        .voter_ids()
                        .eq([1, 2, 3])
                },
                "initial membership should be committed",
            )
            .await
            .expect("initial membership commit wait should finish");

        add_raft_learner(&rafts[0], 4, nodes[&4].clone())
            .await
            .expect("learner should be added");
        enable_raft_runtime(&rafts[3]);
        timeout(
            Duration::from_secs(8),
            wait_for_raft_replication(&rafts[0], 4),
        )
        .await
        .expect("learner replication should finish")
        .expect("learner should catch up");

        let new_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("new rpc listener should bind");
        let new_address = new_listener
            .local_addr()
            .expect("new rpc address should resolve")
            .to_string();
        let (new_shutdown_tx, new_shutdown_rx) = tokio::sync::watch::channel(false);
        let rpc_raft = rafts[3].clone();
        let new_task = tokio::spawn(async move {
            serve_raft_rpc(new_listener, rpc_raft, new_shutdown_rx)
                .await
                .expect("new rpc server should stop");
        });

        timeout(
            Duration::from_secs(8),
            update_raft_node(
                &rafts[0],
                4,
                Node {
                    addr: new_address.clone(),
                },
            ),
        )
        .await
        .expect("learner address update should finish")
        .expect("learner address should update");
        for raft in &rafts[..3] {
            timeout(
                Duration::from_secs(5),
                raft.wait(None).metrics(
                    |metrics| {
                        metrics
                            .membership_config
                            .membership()
                            .get_node(&4)
                            .is_some_and(|node| node.addr == new_address)
                    },
                    "updated learner address should replicate",
                ),
            )
            .await
            .expect("updated address should reach voters")
            .expect("updated address metrics wait should succeed");
        }

        let (old_target_shutdown, old_target_task) = rpc_tasks.swap_remove(3);
        old_target_shutdown
            .send(true)
            .expect("old target rpc shutdown should send");
        old_target_task
            .await
            .expect("old target rpc task should stop");

        let response = timeout(Duration::from_secs(8), async {
            loop {
                match rafts[0]
                    .client_write(RaftRequest::Apply(Operation::Set {
                        key: Bytes::from_static(b"address-update-key"),
                        value: Bytes::from_static(b"address-update-value"),
                    }))
                    .await
                {
                    Ok(response) => break response,
                    Err(openraft::error::RaftError::APIError(
                        openraft::error::ClientWriteError::ForwardToLeader(_),
                    )) => tokio::time::sleep(Duration::from_millis(20)).await,
                    Err(error) => panic!("write after address update failed: {error}"),
                }
            }
        })
        .await
        .expect("write after address update should finish");
        let final_log_index = response.log_id.index;
        timeout(
            Duration::from_secs(8),
            wait_for_raft_replication(&rafts[0], 4),
        )
        .await
        .expect("updated learner replication should finish")
        .expect("learner should replicate through the new address");
        rafts[3]
            .wait(None)
            .applied_index_at_least(Some(final_log_index), "updated learner should apply write")
            .await
            .expect("updated learner should apply write");
        let state = rafts[3]
            .with_state_machine(|state_machine| {
                Box::pin(async move { state_machine.state().await })
            })
            .await
            .expect("updated learner state should be readable");
        assert_eq!(
            state
                .snapshot()
                .get(&Bytes::from_static(b"address-update-key")),
            Some(&crate::state_machine::Value::String(Bytes::from_static(
                b"address-update-value"
            )))
        );

        for raft in rafts {
            raft.shutdown().await.expect("raft node should stop");
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).expect("rpc shutdown should send");
            task.await.expect("rpc task should join");
        }
        new_shutdown_tx
            .send(true)
            .expect("new target rpc shutdown should send");
        new_task.await.expect("new target rpc task should join");
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn raft_membership_refuses_to_remove_last_voter() {
        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let raft = new_mem_raft(1, Arc::clone(&peers))
            .await
            .expect("raft node should start");
        raft.initialize(BTreeMap::from([(
            1,
            Node {
                addr: "mem://1".into(),
            },
        )]))
        .await
        .expect("single-node cluster should initialize");
        raft.wait(None)
            .current_leader(1, "single node should lead")
            .await
            .expect("single node should elect itself");

        let error = remove_raft_voter(&raft, 1)
            .await
            .expect_err("last voter removal should fail");
        assert!(error.to_string().contains("last raft voter"));
        let error = drain_raft_voter(&raft, 1)
            .await
            .expect_err("last voter drain should fail");
        assert!(error.to_string().contains("last raft voter"));
        let error = update_raft_node(
            &raft,
            1,
            Node {
                addr: "mem://new-address".into(),
            },
        )
        .await
        .expect_err("voter address update should require a drain");
        assert!(error.to_string().contains("must be drained"));
        raft.shutdown().await.expect("raft should shut down");
    }

    #[tokio::test]
    async fn mem_cluster_self_drain_stops_before_remaining_voters_write() {
        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let node1 = new_mem_raft(1, Arc::clone(&peers))
            .await
            .expect("node 1 should start");
        let node2 = new_mem_raft(2, Arc::clone(&peers))
            .await
            .expect("node 2 should start");
        let node3 = new_mem_raft(3, Arc::clone(&peers))
            .await
            .expect("node 3 should start");
        node1
            .initialize(BTreeMap::from([
                (
                    1,
                    Node {
                        addr: "mem://1".into(),
                    },
                ),
                (
                    2,
                    Node {
                        addr: "mem://2".into(),
                    },
                ),
                (
                    3,
                    Node {
                        addr: "mem://3".into(),
                    },
                ),
            ]))
            .await
            .expect("cluster should initialize");
        timeout(
            Duration::from_secs(3),
            node1.wait(None).current_leader(1, "node 1 should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");
        node1
            .wait(None)
            .metrics(
                |metrics| {
                    metrics
                        .committed_membership_config
                        .voter_ids()
                        .eq([1, 2, 3])
                },
                "initial membership should be committed",
            )
            .await
            .expect("initial membership should commit");

        drain_raft_voter(&node1, 1)
            .await
            .expect("local voter should drain");
        node1
            .wait(None)
            .metrics(
                |metrics| {
                    !metrics.membership_config.voter_ids().any(|id| id == 1)
                        && metrics
                            .membership_config
                            .membership()
                            .learner_ids()
                            .any(|id| id == 1)
                },
                "local node should become a learner",
            )
            .await
            .expect("local drain should commit");
        node1
            .shutdown()
            .await
            .expect("drained node should stop before leaving");

        timeout(Duration::from_secs(5), async {
            loop {
                let leader = node2.current_leader().await;
                if matches!(leader, Some(2 | 3)) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("remaining voters should elect a leader");
        let leader = if node2.current_leader().await == Some(2) {
            &node2
        } else {
            &node3
        };
        let response = leader
            .client_write(RaftRequest::Apply(Operation::Set {
                key: Bytes::from_static(b"self-drain-key"),
                value: Bytes::from_static(b"self-drain-value"),
            }))
            .await
            .expect("remaining voters should accept writes");
        assert!(matches!(
            response.data,
            RaftResponse::Applied(Frame::SimpleString(_))
        ));

        node2.shutdown().await.expect("node 2 should stop");
        node3.shutdown().await.expect("node 3 should stop");
    }

    #[tokio::test]
    async fn tcp_cluster_drains_voter_and_retains_it_as_learner() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-tcp-drain-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 0..3 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("rpc listener should bind");
            let address = listener.local_addr().expect("rpc address should resolve");
            listeners.push(listener);
            nodes.insert(
                (index + 1) as NodeId,
                Node {
                    addr: address.to_string(),
                },
            );
        }

        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let raft = if index == 0 {
                new_tcp_raft(1, root.join("node-1"), nodes.clone()).await
            } else {
                new_tcp_raft_joiner(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    nodes.clone(),
                )
                .await
            }
            .expect("raft node should start");
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                        .await
                        .expect("rpc server should stop");
                }),
            ));
            rafts.push(raft);
        }
        initialize_if_pristine(&rafts[0], nodes.clone())
            .await
            .expect("cluster should initialize");
        for raft in &rafts[1..] {
            enable_raft_runtime(raft);
        }
        timeout(
            Duration::from_secs(5),
            rafts[0].wait(None).current_leader(1, "node 1 should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");
        rafts[0]
            .wait(None)
            .metrics(
                |metrics| {
                    metrics
                        .committed_membership_config
                        .voter_ids()
                        .eq([1, 2, 3])
                },
                "initial membership should be committed",
            )
            .await
            .expect("initial membership should commit");

        drain_raft_voter(&rafts[0], 3)
            .await
            .expect("node 3 should drain");
        rafts[0]
            .wait(None)
            .metrics(
                |metrics| {
                    metrics.membership_config.voter_ids().eq([1, 2])
                        && metrics
                            .membership_config
                            .membership()
                            .learner_ids()
                            .any(|id| id == 3)
                },
                "node 3 should be retained as learner",
            )
            .await
            .expect("drain membership should commit");
        rafts[2]
            .wait(None)
            .metrics(
                |metrics| {
                    !metrics.membership_config.voter_ids().any(|id| id == 3)
                        && metrics
                            .membership_config
                            .membership()
                            .learner_ids()
                            .any(|id| id == 3)
                },
                "drained node should observe learner membership",
            )
            .await
            .expect("drained node should observe membership");
        let error = remove_raft_voter(&rafts[0], 3)
            .await
            .expect_err("removing a drained learner as voter should fail");
        assert!(error.to_string().contains("is not a voter"));

        let response = timeout(Duration::from_secs(5), async {
            loop {
                match rafts[0]
                    .client_write(RaftRequest::Apply(Operation::Set {
                        key: Bytes::from_static(b"drain-key"),
                        value: Bytes::from_static(b"drain-value"),
                    }))
                    .await
                {
                    Ok(response) => break response,
                    Err(openraft::error::RaftError::APIError(
                        openraft::error::ClientWriteError::ForwardToLeader(_),
                    )) => tokio::time::sleep(Duration::from_millis(10)).await,
                    Err(error) => panic!("write after drain should succeed: {error}"),
                }
            }
        })
        .await
        .expect("write after drain should finish");
        assert!(matches!(
            response.data,
            RaftResponse::Applied(Frame::SimpleString(_))
        ));

        let drained_outcome = execute_client_request(
            &rafts[2],
            Request::Command(vec![
                Bytes::from_static(b"SET"),
                Bytes::from_static(b"drained-local-key"),
                Bytes::from_static(b"must-forward"),
            ]),
        )
        .await
        .expect("drained node request should be handled");
        assert!(matches!(drained_outcome, ClientRequestOutcome::Redirect(_)));

        for raft in rafts {
            raft.shutdown().await.expect("raft node should stop");
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).expect("rpc shutdown should send");
            task.await.expect("rpc task should join");
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn tcp_client_request_returns_applied_response() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("rpc listener should bind");
        let address = listener.local_addr().expect("rpc address should resolve");
        let raft = new_mem_raft(1, Arc::new(Mutex::new(BTreeMap::new())))
            .await
            .expect("raft should start");
        raft.initialize(BTreeMap::from([(
            1,
            Node {
                addr: address.to_string(),
            },
        )]))
        .await
        .expect("raft should initialize");
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let rpc_raft = raft.clone();
        let task = tokio::spawn(async move {
            serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                .await
                .expect("rpc server should stop");
        });
        timeout(
            Duration::from_secs(3),
            raft.wait(None).current_leader(1, "node should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");

        let response = send_client_request(
            &address.to_string(),
            Request::Command(vec![
                Bytes::from_static(b"SET"),
                Bytes::from_static(b"rpc-key"),
                Bytes::from_static(b"rpc-value"),
            ]),
            &RPCOption::new(Duration::from_secs(1)),
        )
        .await
        .expect("client rpc should succeed");
        assert_eq!(response, Frame::simple_string("OK"));

        raft.shutdown().await.expect("raft should stop");
        shutdown_tx.send(true).expect("rpc shutdown should send");
        task.await.expect("rpc task should join");
    }

    #[tokio::test]
    async fn a_follower_hands_a_script_to_the_leader() {
        let _turn = crate::lua::take_turns().await;
        let root = std::env::temp_dir().join(format!(
            "alias-cache-script-rpc-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 0..3 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("rpc listener should bind");
            let address = listener.local_addr().expect("rpc address should resolve");
            listeners.push(listener);
            nodes.insert(
                (index + 1) as NodeId,
                Node {
                    addr: address.to_string(),
                },
            );
        }
        let leader = nodes[&1].addr.clone();

        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let raft = if index == 0 {
                new_tcp_raft(1, root.join("node-1"), nodes.clone()).await
            } else {
                new_tcp_raft_joiner(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    nodes.clone(),
                )
                .await
            }
            .expect("raft node should start");
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                        .await
                        .expect("rpc server should stop");
                }),
            ));
            rafts.push(raft);
        }
        initialize_if_pristine(&rafts[0], nodes.clone())
            .await
            .expect("cluster should initialize");
        for raft in &rafts[1..] {
            enable_raft_runtime(raft);
        }
        timeout(
            Duration::from_secs(5),
            rafts[0]
                .wait(None)
                .current_leader(1, "leader should be elected"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");
        timeout(Duration::from_secs(5), async {
            loop {
                if rafts[1].current_leader().await == Some(1) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("follower should observe leader");

        // A script asked of a follower is named back to the leader, and
        // the leader's answer is the client's.
        let source = Bytes::from_static(
            b"redis.call('SET', KEYS[1], ARGV[1]) return redis.call('GET', KEYS[1])",
        );
        let plan = crate::lua::ScriptPlan {
            request_id: new_client_request_id(),
            steps: vec![crate::lua::ScriptStep::Eval {
                sha: crate::lua::script_name(&source),
                source: Some(source),
                keys: vec![Bytes::from_static(b"handed")],
                args: vec![Bytes::from_static(b"over")],
            }],
            multi: false,
            proto: 2,
            watch_expectations: Vec::new(),
        };
        let address = match crate::lua::run(&rafts[1], None, plan.clone())
            .await
            .expect("follower should answer")
        {
            crate::lua::ScriptOutcome::Applied(frame) => {
                panic!("a follower ran the script itself: {frame:?}")
            }
            crate::lua::ScriptOutcome::Redirect(address) => address,
        };
        assert_eq!(address, leader);
        let reply = send_script_request(&address, plan, None)
            .await
            .expect("leader should run it");
        assert_eq!(reply, Frame::bulk_string("over"));

        // A MULTI with a script in it travels the same way.
        let source = Bytes::from_static(b"return redis.call('INCR', KEYS[1])");
        let plan = crate::lua::ScriptPlan {
            request_id: new_client_request_id(),
            steps: vec![
                crate::lua::ScriptStep::Command(Request::Command(vec![
                    Bytes::from_static(b"SET"),
                    Bytes::from_static(b"handed"),
                    Bytes::from_static(b"41"),
                ])),
                crate::lua::ScriptStep::Eval {
                    sha: crate::lua::script_name(&source),
                    source: Some(source),
                    keys: vec![Bytes::from_static(b"handed")],
                    args: Vec::new(),
                },
            ],
            multi: true,
            proto: 2,
            watch_expectations: Vec::new(),
        };
        let address = match crate::lua::run(&rafts[2], None, plan.clone())
            .await
            .expect("follower should answer")
        {
            crate::lua::ScriptOutcome::Applied(frame) => {
                panic!("a follower ran the queue itself: {frame:?}")
            }
            crate::lua::ScriptOutcome::Redirect(address) => address,
        };
        assert_eq!(
            send_script_request(&address, plan, None)
                .await
                .expect("leader should run it"),
            Frame::Array(vec![Frame::simple_string("OK"), Frame::Integer(42)])
        );
        // What the script did is in the log: every node has it.
        timeout(Duration::from_secs(5), async {
            loop {
                let mut seen = 0;
                for raft in &rafts {
                    let read = raft
                        .with_state_machine(|state_machine| {
                            Box::pin(async move {
                                state_machine
                                    .state()
                                    .await
                                    .execute_request(Request::Command(vec![
                                        Bytes::from_static(b"GET"),
                                        Bytes::from_static(b"handed"),
                                    ]))
                                    .map(|(_, frame)| frame)
                            })
                        })
                        .await
                        .expect("state machine should answer")
                        .expect("GET should run");
                    seen += usize::from(read == Frame::bulk_string("42"));
                }
                if seen == rafts.len() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the script's writes should reach every node");

        for raft in rafts {
            raft.shutdown().await.expect("raft node should stop");
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).expect("rpc shutdown should send");
            task.await.expect("rpc task should join");
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn follower_client_rpc_returns_redirect_to_leader() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-follower-rpc-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 0..3 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("rpc listener should bind");
            let address = listener.local_addr().expect("rpc address should resolve");
            listeners.push(listener);
            nodes.insert(
                (index + 1) as NodeId,
                Node {
                    addr: address.to_string(),
                },
            );
        }

        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let raft = if index == 0 {
                new_tcp_raft(1, root.join("node-1"), nodes.clone()).await
            } else {
                new_tcp_raft_joiner(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    nodes.clone(),
                )
                .await
            }
            .expect("raft node should start");
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                        .await
                        .expect("rpc server should stop");
                }),
            ));
            rafts.push(raft);
        }
        initialize_if_pristine(&rafts[0], nodes.clone())
            .await
            .expect("cluster should initialize");
        for raft in &rafts[1..] {
            enable_raft_runtime(raft);
        }
        timeout(
            Duration::from_secs(5),
            rafts[0]
                .wait(None)
                .current_leader(1, "leader should be elected"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");
        timeout(Duration::from_secs(5), async {
            loop {
                if rafts[1].current_leader().await == Some(1) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("follower should observe leader");

        let outcome = execute_client_request(
            &rafts[1],
            Request::Command(vec![
                Bytes::from_static(b"SET"),
                Bytes::from_static(b"follower-key"),
                Bytes::from_static(b"follower-value"),
            ]),
        )
        .await
        .expect("follower request should be handled");
        let address = match outcome {
            ClientRequestOutcome::Redirect(address) => address,
            ClientRequestOutcome::Applied(_) => {
                panic!("follower should not apply a write locally")
            }
        };
        assert_eq!(address, nodes.get(&1).unwrap().addr);
        let response = send_client_request(
            &address,
            Request::Command(vec![
                Bytes::from_static(b"SET"),
                Bytes::from_static(b"follower-key"),
                Bytes::from_static(b"follower-value"),
            ]),
            &RPCOption::new(Duration::from_secs(1)),
        )
        .await
        .expect("leader forwarding should succeed");
        assert_eq!(response, Frame::simple_string("OK"));

        let batch_items = vec![
            (
                9_001,
                Request::Command(vec![
                    Bytes::from_static(b"INCRBY"),
                    Bytes::from_static(b"batch-counter"),
                    Bytes::from_static(b"2"),
                ]),
            ),
            (
                9_002,
                Request::Command(vec![
                    Bytes::from_static(b"INCRBY"),
                    Bytes::from_static(b"batch-counter"),
                    Bytes::from_static(b"invalid"),
                ]),
            ),
            (
                9_003,
                Request::Command(vec![
                    Bytes::from_static(b"INCRBY"),
                    Bytes::from_static(b"batch-counter"),
                    Bytes::from_static(b"3"),
                ]),
            ),
        ];
        assert_eq!(
            send_client_batch_request_with_ids(
                &nodes[&2].addr,
                batch_items.clone(),
                &RPCOption::new(Duration::from_secs(1)),
                None,
            )
            .await
            .expect("follower batch rpc should return a redirect"),
            ClientBatchOutcome::Redirect(nodes[&1].addr.clone())
        );
        let batch_response = send_client_batch_request_with_ids(
            &nodes[&1].addr,
            batch_items.clone(),
            &RPCOption::new(Duration::from_secs(1)),
            None,
        )
        .await
        .expect("leader should apply the batch");
        assert_eq!(
            batch_response,
            ClientBatchOutcome::Applied(vec![
                Frame::Integer(2),
                Frame::error("ERR value is not an integer or out of range"),
                Frame::Integer(5),
            ])
        );
        let retry_items = vec![
            (
                9_001,
                Request::Command(vec![
                    Bytes::from_static(b"INCRBY"),
                    Bytes::from_static(b"batch-counter"),
                    Bytes::from_static(b"100"),
                ]),
            ),
            (
                9_002,
                Request::Command(vec![
                    Bytes::from_static(b"INCRBY"),
                    Bytes::from_static(b"batch-counter"),
                    Bytes::from_static(b"1"),
                ]),
            ),
            (
                9_003,
                Request::Command(vec![
                    Bytes::from_static(b"INCRBY"),
                    Bytes::from_static(b"batch-counter"),
                    Bytes::from_static(b"100"),
                ]),
            ),
        ];
        assert_eq!(
            send_client_batch_request_with_ids(
                &nodes[&1].addr,
                retry_items,
                &RPCOption::new(Duration::from_secs(1)),
                None,
            )
            .await
            .expect("duplicate batch should return cached responses"),
            batch_response
        );
        assert_eq!(
            execute_client_request(
                &rafts[0],
                Request::Command(vec![
                    Bytes::from_static(b"GET"),
                    Bytes::from_static(b"batch-counter"),
                ]),
            )
            .await
            .expect("batch state should be readable"),
            ClientRequestOutcome::Applied(Frame::bulk_string("5"))
        );

        for raft in rafts {
            raft.shutdown().await.expect("raft should stop");
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).expect("rpc shutdown should send");
            task.await.expect("rpc task should join");
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn tcp_cluster_elects_new_leader_after_old_leader_shutdown() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-tcp-failover-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 0..3 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("rpc listener should bind");
            let address = listener.local_addr().expect("rpc address should resolve");
            listeners.push(listener);
            nodes.insert(
                (index + 1) as NodeId,
                Node {
                    addr: address.to_string(),
                },
            );
        }

        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let raft = if index == 0 {
                new_tcp_raft(1, root.join("node-1"), nodes.clone()).await
            } else {
                new_tcp_raft_joiner(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    nodes.clone(),
                )
                .await
            }
            .expect("raft node should start");
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                        .await
                        .expect("rpc server should stop");
                }),
            ));
            rafts.push(raft);
        }
        initialize_if_pristine(&rafts[0], nodes.clone())
            .await
            .expect("cluster should initialize");
        for raft in &rafts[1..] {
            enable_raft_runtime(raft);
        }
        timeout(
            Duration::from_secs(5),
            rafts[0]
                .wait(None)
                .current_leader(1, "initial leader should be elected"),
        )
        .await
        .expect("initial election should finish")
        .expect("initial election should succeed");
        timeout(Duration::from_secs(5), async {
            loop {
                if rafts[1].current_leader().await == Some(1)
                    && rafts[2].current_leader().await == Some(1)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("followers should observe initial leader");

        rafts[0].shutdown().await.expect("old leader should stop");
        let (leader_shutdown, leader_task) = rpc_tasks.remove(0);
        leader_shutdown
            .send(true)
            .expect("leader rpc shutdown should send");
        leader_task.await.expect("leader rpc task should stop");

        timeout(Duration::from_secs(8), async {
            loop {
                let node2_leader = rafts[1].current_leader().await;
                let node3_leader = rafts[2].current_leader().await;
                if node2_leader == Some(2) && node3_leader == Some(2) {
                    break;
                }
                if node2_leader == Some(3) && node3_leader == Some(3) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("new leader should be elected");

        let new_leader = rafts[1]
            .current_leader()
            .await
            .expect("new leader should be known");
        let leader_index = match new_leader {
            2 => 1,
            3 => 2,
            _ => panic!("unexpected leader {new_leader}"),
        };
        let response = timeout(Duration::from_secs(5), async {
            loop {
                match rafts[leader_index]
                    .client_write(RaftRequest::Apply(Operation::Set {
                        key: Bytes::from_static(b"failover-key"),
                        value: Bytes::from_static(b"failover-value"),
                    }))
                    .await
                {
                    Ok(response) => break response,
                    Err(openraft::error::RaftError::APIError(
                        openraft::error::ClientWriteError::ForwardToLeader(_),
                    )) => tokio::time::sleep(Duration::from_millis(25)).await,
                    Err(error) => panic!("failover write should succeed: {error}"),
                }
            }
        })
        .await
        .expect("failover write should finish");
        assert!(matches!(
            response.data,
            RaftResponse::Applied(Frame::SimpleString(_))
        ));

        for raft in rafts.iter().skip(1) {
            timeout(
                Duration::from_secs(5),
                raft.wait(None)
                    .applied_index_at_least(Some(2), "failover write should apply"),
            )
            .await
            .expect("failover replication should finish")
            .expect("failover replication should succeed");
        }

        for raft in rafts.into_iter().skip(1) {
            raft.shutdown().await.expect("raft node should stop");
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).expect("rpc shutdown should send");
            task.await.expect("rpc task should join");
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn tcp_minority_partition_separates_read_write_and_redirect_errors() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-tcp-minority-partition-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let control = TcpNetworkControl::default();
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 0..3 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("rpc listener should bind");
            let address = listener.local_addr().expect("rpc address should resolve");
            listeners.push(listener);
            nodes.insert(
                (index + 1) as NodeId,
                Node {
                    addr: address.to_string(),
                },
            );
        }

        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let raft = if index == 0 {
                new_tcp_raft_with_control(1, root.join("node-1"), nodes.clone(), control.clone())
                    .await
            } else {
                new_tcp_raft_joiner_with_control(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    nodes.clone(),
                    control.clone(),
                )
                .await
            }
            .expect("tcp raft node should start");
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                        .await
                        .expect("rpc server should stop");
                }),
            ));
            rafts.push(raft);
        }

        initialize_if_pristine(&rafts[0], nodes.clone())
            .await
            .expect("cluster should initialize");
        for raft in &rafts[1..] {
            enable_raft_runtime(raft);
        }
        timeout(
            Duration::from_secs(5),
            rafts[0].wait(None).current_leader(1, "node 1 should lead"),
        )
        .await
        .expect("initial leader election should finish")
        .expect("initial leader election should succeed");
        rafts[0]
            .wait(None)
            .metrics(
                |metrics| {
                    metrics
                        .committed_membership_config
                        .voter_ids()
                        .eq([1, 2, 3])
                },
                "initial membership should be committed",
            )
            .await
            .expect("initial membership commit wait should succeed");

        let initial_write = execute_client_request(
            &rafts[0],
            Request::Command(vec![
                Bytes::from_static(b"SET"),
                Bytes::from_static(b"partition-key"),
                Bytes::from_static(b"initial-value"),
            ]),
        )
        .await
        .expect("initial write should be handled");
        assert_eq!(
            initial_write,
            ClientRequestOutcome::Applied(Frame::simple_string("OK"))
        );
        for raft in &rafts {
            timeout(
                Duration::from_secs(5),
                raft.wait(None)
                    .applied_index_at_least(Some(2), "initial write should apply"),
            )
            .await
            .expect("initial write replication should finish")
            .expect("initial write apply wait should succeed");
        }

        control.block_bidirectional(1, 2).await;
        control.block_bidirectional(1, 3).await;

        let majority_leader = timeout(Duration::from_secs(8), async {
            loop {
                let node2_leader = rafts[1].current_leader().await;
                let node3_leader = rafts[2].current_leader().await;
                if node2_leader == node3_leader && matches!(node2_leader, Some(2 | 3)) {
                    break node2_leader.expect("majority leader should be known");
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("majority should elect a new leader");
        let majority_index = match majority_leader {
            2 => 1,
            3 => 2,
            leader => panic!("unexpected majority leader {leader}"),
        };
        let majority_follower_index = if majority_index == 1 { 2 } else { 1 };

        let majority_read = timeout(
            Duration::from_secs(5),
            execute_client_request(
                &rafts[majority_index],
                Request::Command(vec![
                    Bytes::from_static(b"GET"),
                    Bytes::from_static(b"partition-key"),
                ]),
            ),
        )
        .await
        .expect("majority read should finish")
        .expect("majority read should succeed");
        assert_eq!(
            majority_read,
            ClientRequestOutcome::Applied(Frame::bulk_string("initial-value"))
        );

        let majority_write = timeout(
            Duration::from_secs(5),
            execute_client_request(
                &rafts[majority_index],
                Request::Command(vec![
                    Bytes::from_static(b"SET"),
                    Bytes::from_static(b"majority-key"),
                    Bytes::from_static(b"majority-value"),
                ]),
            ),
        )
        .await
        .expect("majority write should finish")
        .expect("majority write should succeed");
        assert_eq!(
            majority_write,
            ClientRequestOutcome::Applied(Frame::simple_string("OK"))
        );

        let majority_redirect = timeout(
            Duration::from_secs(5),
            execute_client_request(
                &rafts[majority_follower_index],
                Request::Command(vec![
                    Bytes::from_static(b"SET"),
                    Bytes::from_static(b"redirect-key"),
                    Bytes::from_static(b"redirect-value"),
                ]),
            ),
        )
        .await
        .expect("majority follower request should finish")
        .expect("majority follower request should be classified");
        assert_eq!(
            majority_redirect,
            ClientRequestOutcome::Redirect(nodes[&majority_leader].addr.clone())
        );

        // Lease reads let the partitioned leader answer only while its lease
        // (election_timeout_max, renewed by follower heartbeat
        // acknowledgements) is still valid, and only from pre-partition
        // state. The lease must then expire into a fail-closed error —
        // never a stale value and never a redirect to an unreachable quorum.
        let lease_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let minority_read = timeout(
                Duration::from_secs(1),
                execute_client_request(
                    &rafts[0],
                    Request::Command(vec![
                        Bytes::from_static(b"GET"),
                        Bytes::from_static(b"partition-key"),
                    ]),
                ),
            )
            .await
            .expect("minority read should finish");
            match minority_read {
                Err(error) => {
                    // Fail-closed forms: the lease path reports an unknown
                    // leader; the ReadIndex fallback reports the quorum
                    // failure. Either way no value is served.
                    assert!(
                        error == "raft leader is not known"
                            || error.starts_with("raft read barrier failed"),
                        "expired lease must fail closed, got {error}"
                    );
                    break;
                }
                Ok(ClientRequestOutcome::Applied(value)) => {
                    assert_eq!(
                        value,
                        Frame::bulk_string("initial-value"),
                        "a lease-window read may only serve the pre-partition value"
                    );
                }
                Ok(other) => panic!("minority leader must not redirect reads: {other:?}"),
            }
            assert!(
                tokio::time::Instant::now() < lease_deadline,
                "partitioned leader lease must expire and fail reads closed"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let minority_write_error = timeout(
            Duration::from_secs(5),
            execute_client_request(
                &rafts[0],
                Request::Command(vec![
                    Bytes::from_static(b"SET"),
                    Bytes::from_static(b"minority-key"),
                    Bytes::from_static(b"minority-value"),
                ]),
            ),
        )
        .await
        .expect("minority write should finish")
        .expect_err("minority write must not be acknowledged");
        assert_eq!(minority_write_error, "raft leader is not known");

        let minority_state = rafts[0]
            .with_state_machine(|state_machine| {
                Box::pin(async move { state_machine.state().await })
            })
            .await
            .expect("minority state should be readable locally");
        assert_eq!(
            minority_state
                .snapshot()
                .get(&Bytes::from_static(b"minority-key")),
            None
        );

        control.unblock_bidirectional(1, 2).await;
        control.unblock_bidirectional(1, 3).await;
        timeout(Duration::from_secs(5), async {
            loop {
                if rafts[0].current_leader().await == Some(majority_leader) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("old leader should learn the majority leader after recovery");

        let request_id = new_client_request_id();
        let rediscovery_request = Request::Command(vec![
            Bytes::from_static(b"SET"),
            Bytes::from_static(b"rediscovery-key"),
            Bytes::from_static(b"first-value"),
        ]);
        let old_leader_response = send_client_request_with_id(
            &nodes[&1].addr,
            request_id,
            rediscovery_request.clone(),
            &RPCOption::new(Duration::from_secs(1)),
            None,
        )
        .await
        .expect("old leader redirect should be returned as a RESP error");
        assert_eq!(
            old_leader_response,
            Frame::error(format!("MOVED {}", nodes[&majority_leader].addr))
        );

        let response = send_client_request_with_id(
            &nodes[&majority_leader].addr,
            request_id,
            rediscovery_request,
            &RPCOption::new(Duration::from_secs(1)),
            None,
        )
        .await
        .expect("rediscovered leader should accept the request");
        assert_eq!(response, Frame::simple_string("OK"));

        let duplicate_response = send_client_request_with_id(
            &nodes[&majority_leader].addr,
            request_id,
            Request::Command(vec![
                Bytes::from_static(b"SET"),
                Bytes::from_static(b"rediscovery-key"),
                Bytes::from_static(b"second-value"),
            ]),
            &RPCOption::new(Duration::from_secs(1)),
            None,
        )
        .await
        .expect("duplicate request should return the cached response");
        assert_eq!(duplicate_response, Frame::simple_string("OK"));
        let value = execute_client_request(
            &rafts[majority_index],
            Request::Command(vec![
                Bytes::from_static(b"GET"),
                Bytes::from_static(b"rediscovery-key"),
            ]),
        )
        .await
        .expect("rediscovery value read should succeed");
        assert_eq!(
            value,
            ClientRequestOutcome::Applied(Frame::bulk_string("first-value"))
        );

        for raft in rafts {
            raft.shutdown().await.expect("raft node should stop");
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).expect("rpc shutdown should send");
            task.await.expect("rpc task should join");
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn tcp_old_leader_conflict_is_overwritten_after_partition_recovery() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-tcp-old-leader-recovery-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let control = TcpNetworkControl::default();
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 0..3 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("rpc listener should bind");
            let address = listener.local_addr().expect("rpc address should resolve");
            listeners.push(listener);
            nodes.insert(
                (index + 1) as NodeId,
                Node {
                    addr: address.to_string(),
                },
            );
        }

        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let raft = if index == 0 {
                new_tcp_raft_with_control(1, root.join("node-1"), nodes.clone(), control.clone())
                    .await
            } else {
                new_tcp_raft_joiner_with_control(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    nodes.clone(),
                    control.clone(),
                )
                .await
            }
            .expect("tcp raft node should start");
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                        .await
                        .expect("rpc server should stop");
                }),
            ));
            rafts.push(raft);
        }

        initialize_if_pristine(&rafts[0], nodes.clone())
            .await
            .expect("cluster should initialize");
        for raft in &rafts[1..] {
            enable_raft_runtime(raft);
        }
        timeout(
            Duration::from_secs(5),
            rafts[0].wait(None).current_leader(1, "node 1 should lead"),
        )
        .await
        .expect("initial leader election should finish")
        .expect("initial leader election should succeed");
        rafts[0]
            .wait(None)
            .metrics(
                |metrics| {
                    metrics
                        .committed_membership_config
                        .voter_ids()
                        .eq([1, 2, 3])
                },
                "initial membership should be committed",
            )
            .await
            .expect("initial membership commit wait should succeed");

        let initial_write = rafts[0]
            .client_write(RaftRequest::Apply(Operation::Set {
                key: Bytes::from_static(b"recovery-base-key"),
                value: Bytes::from_static(b"recovery-base-value"),
            }))
            .await
            .expect("initial write should commit");
        let base_log_index = initial_write.log_id.index;
        for raft in &rafts {
            timeout(
                Duration::from_secs(5),
                raft.wait(None)
                    .applied_index_at_least(Some(base_log_index), "base write should apply"),
            )
            .await
            .expect("base write replication should finish")
            .expect("base write apply wait should succeed");
        }

        rafts[1].runtime_config().elect(false);
        rafts[2].runtime_config().elect(false);
        control.block_bidirectional(1, 2).await;
        control.block_bidirectional(1, 3).await;

        let before_conflict_index = rafts[0]
            .wait(None)
            .metrics(
                |metrics| metrics.last_log_index.is_some(),
                "old leader should expose its current log index",
            )
            .await
            .expect("old leader metrics should be readable")
            .last_log_index
            .expect("old leader log index should exist");
        // OpenRaft keeps a leader-side client write pending while it waits for quorum.
        // Observe the local append, then cancel only the caller so the uncommitted entry
        // remains available for the conflict-overwrite check.
        let stale_write = {
            let raft = rafts[0].clone();
            tokio::spawn(async move {
                raft.client_write(RaftRequest::Apply(Operation::Set {
                    key: Bytes::from_static(b"recovery-conflict-key"),
                    value: Bytes::from_static(b"stale-value"),
                }))
                .await
            })
        };
        let stale_log_index = timeout(
            Duration::from_secs(5),
            rafts[0].wait(None).metrics(
                |metrics| {
                    metrics
                        .last_log_index
                        .is_some_and(|index| index > before_conflict_index)
                },
                "old leader should append an uncommitted conflict",
            ),
        )
        .await
        .expect("old leader conflict append should finish")
        .expect("old leader should append the conflict")
        .last_log_index
        .expect("stale log index should exist");
        stale_write.abort();
        let _ = stale_write.await;
        assert!(stale_log_index > before_conflict_index);

        rafts[1].runtime_config().elect(true);
        rafts[2].runtime_config().elect(true);
        let majority_leader = timeout(Duration::from_secs(8), async {
            loop {
                let node2_leader = rafts[1].current_leader().await;
                let node3_leader = rafts[2].current_leader().await;
                if node2_leader == node3_leader && matches!(node2_leader, Some(2 | 3)) {
                    break node2_leader.expect("majority leader should be known");
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("majority should elect a new leader");
        let majority_index = match majority_leader {
            2 => 1,
            3 => 2,
            leader => panic!("unexpected majority leader {leader}"),
        };

        let committed_conflict = timeout(Duration::from_secs(5), async {
            loop {
                match rafts[majority_index]
                    .client_write(RaftRequest::Apply(Operation::Set {
                        key: Bytes::from_static(b"recovery-conflict-key"),
                        value: Bytes::from_static(b"fresh-value"),
                    }))
                    .await
                {
                    Ok(response) => break response,
                    Err(openraft::error::RaftError::APIError(
                        openraft::error::ClientWriteError::ForwardToLeader(_),
                    )) => tokio::time::sleep(Duration::from_millis(20)).await,
                    Err(error) => panic!("majority conflict write failed: {error}"),
                }
            }
        })
        .await
        .expect("majority conflict write should finish");
        let committed_log_index = committed_conflict.log_id.index;
        assert!(committed_log_index >= stale_log_index);
        assert!(matches!(
            committed_conflict.data,
            RaftResponse::Applied(Frame::SimpleString(_))
        ));

        control.unblock_bidirectional(1, 2).await;
        control.unblock_bidirectional(1, 3).await;
        timeout(Duration::from_secs(12), async {
            loop {
                let mut states = Vec::new();
                for raft in &rafts {
                    let (state, applied) = raft
                        .with_state_machine(|state_machine| {
                            Box::pin(async move { state_machine.state_with_applied_index().await })
                        })
                        .await
                        .expect("recovered state should be readable");
                    if applied.is_none_or(|log_id| log_id.index < committed_log_index) {
                        states.clear();
                        break;
                    }
                    states.push(state);
                }
                if states.len() == rafts.len() && states.windows(2).all(|pair| pair[0] == pair[1]) {
                    break states;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("all nodes should converge after partition recovery");

        let expected_state = rafts[majority_index]
            .with_state_machine(|state_machine| {
                Box::pin(async move { state_machine.state().await })
            })
            .await
            .expect("expected state should be readable");
        assert_eq!(
            expected_state
                .snapshot()
                .get(&Bytes::from_static(b"recovery-conflict-key")),
            Some(&crate::state_machine::Value::String(Bytes::from_static(
                b"fresh-value"
            )))
        );
        for raft in &rafts {
            let state = raft
                .with_state_machine(|state_machine| {
                    Box::pin(async move { state_machine.state().await })
                })
                .await
                .expect("final state should be readable");
            assert_eq!(state, expected_state);
            assert_ne!(
                state
                    .snapshot()
                    .get(&Bytes::from_static(b"recovery-conflict-key")),
                Some(&crate::state_machine::Value::String(Bytes::from_static(
                    b"stale-value"
                )))
            );
        }

        for raft in rafts {
            raft.shutdown().await.expect("raft node should stop");
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).expect("rpc shutdown should send");
            task.await.expect("rpc task should join");
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn committed_expired_key_does_not_reappear_after_leader_failover() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-tcp-ttl-failover-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 0..3 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("rpc listener should bind");
            let address = listener.local_addr().expect("rpc address should resolve");
            listeners.push(listener);
            nodes.insert(
                (index + 1) as NodeId,
                Node {
                    addr: address.to_string(),
                },
            );
        }

        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let raft = if index == 0 {
                new_tcp_raft(1, root.join("node-1"), nodes.clone()).await
            } else {
                new_tcp_raft_joiner(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    nodes.clone(),
                )
                .await
            }
            .expect("raft node should start");
            let (shutdown_tx, shutdown_rx) = watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                        .await
                        .expect("rpc server should stop");
                }),
            ));
            rafts.push(raft);
        }
        initialize_if_pristine(&rafts[0], nodes.clone())
            .await
            .expect("cluster should initialize");
        for raft in &rafts[1..] {
            enable_raft_runtime(raft);
        }
        timeout(
            Duration::from_secs(5),
            rafts[0].wait(None).current_leader(1, "node 1 should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");

        let request = Request::Command(vec![
            Bytes::from_static(b"SET"),
            Bytes::from_static(b"failover-key"),
            Bytes::from_static(b"value"),
            Bytes::from_static(b"PX"),
            Bytes::from_static(b"25"),
        ]);
        let response = timeout(Duration::from_secs(5), async {
            loop {
                match execute_client_request(&rafts[0], request.clone()).await {
                    Ok(response) => break response,
                    Err(error) if error.contains("leader is not known") => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Err(error) => panic!("ttl write should succeed: {error}"),
                }
            }
        })
        .await
        .expect("ttl write should finish");
        assert_eq!(
            response,
            ClientRequestOutcome::Applied(Frame::simple_string("OK"))
        );
        for raft in &rafts {
            timeout(
                Duration::from_secs(5),
                raft.wait(None)
                    .applied_index_at_least(Some(2), "ttl write should replicate"),
            )
            .await
            .expect("ttl write should replicate")
            .expect("ttl write apply wait should succeed");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        advance_raft_time(&rafts[0])
            .await
            .expect("time advance should succeed");
        for raft in &rafts {
            timeout(
                Duration::from_secs(5),
                raft.wait(None)
                    .applied_index_at_least(Some(3), "time advance should replicate"),
            )
            .await
            .expect("time advance should replicate")
            .expect("time advance apply wait should succeed");
        }

        rafts[0].shutdown().await.expect("old leader should stop");
        let (leader_shutdown, leader_task) = rpc_tasks.remove(0);
        leader_shutdown
            .send(true)
            .expect("leader rpc shutdown should send");
        leader_task.await.expect("leader rpc task should stop");
        timeout(Duration::from_secs(8), async {
            loop {
                if rafts[1].current_leader().await == Some(2)
                    || rafts[2].current_leader().await == Some(2)
                {
                    break;
                }
                if rafts[1].current_leader().await == Some(3)
                    || rafts[2].current_leader().await == Some(3)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("new leader should be elected");
        let new_leader = if rafts[1].current_leader().await == Some(2) {
            &rafts[1]
        } else if rafts[1].current_leader().await == Some(3) {
            &rafts[2]
        } else if rafts[2].current_leader().await == Some(2) {
            &rafts[1]
        } else {
            &rafts[2]
        };
        let response = timeout(Duration::from_secs(5), async {
            loop {
                match execute_client_request(
                    new_leader,
                    Request::Command(vec![
                        Bytes::from_static(b"GET"),
                        Bytes::from_static(b"failover-key"),
                    ]),
                )
                .await
                {
                    Ok(response) => break response,
                    Err(error)
                        if error.contains("not enough for a quorum")
                            || error.contains("leader is not known") =>
                    {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Err(error) => panic!("read after failover should succeed: {error}"),
                }
            }
        })
        .await
        .expect("read after failover should finish");
        assert_eq!(response, ClientRequestOutcome::Applied(Frame::Null));

        for raft in rafts.into_iter().skip(1) {
            raft.shutdown().await.expect("raft node should stop");
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).expect("rpc shutdown should send");
            task.await.expect("rpc task should stop");
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn tcp_network_recovers_state_after_node_restart() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-tcp-restart-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 0..3 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("rpc listener should bind");
            let address = listener.local_addr().expect("rpc address should resolve");
            listeners.push(listener);
            nodes.insert(
                (index + 1) as NodeId,
                Node {
                    addr: address.to_string(),
                },
            );
        }

        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let raft = if index == 0 {
                new_tcp_raft(1, root.join("node-1"), nodes.clone()).await
            } else {
                new_tcp_raft_joiner(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    nodes.clone(),
                )
                .await
            }
            .expect("raft node should start");
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                        .await
                        .expect("rpc server should stop");
                }),
            ));
            rafts.push(raft);
        }

        initialize_if_pristine(&rafts[0], nodes.clone())
            .await
            .expect("cluster should initialize or already be running");
        timeout(
            Duration::from_secs(5),
            rafts[0]
                .wait(None)
                .current_leader(1, "leader should be elected"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");
        timeout(Duration::from_secs(5), async {
            loop {
                match rafts[0]
                    .client_write(RaftRequest::Apply(Operation::Set {
                        key: Bytes::from_static(b"restart-key"),
                        value: Bytes::from_static(b"restart-value"),
                    }))
                    .await
                {
                    Ok(_) => break,
                    Err(openraft::error::RaftError::APIError(
                        openraft::error::ClientWriteError::ForwardToLeader(_),
                    )) => tokio::time::sleep(Duration::from_millis(25)).await,
                    Err(error) => panic!("write should succeed: {error}"),
                }
            }
        })
        .await
        .expect("write should finish");
        for raft in &rafts {
            timeout(
                Duration::from_secs(5),
                raft.wait(None)
                    .applied_index_at_least(Some(2), "write should replicate"),
            )
            .await
            .expect("replication should finish")
            .expect("replication should succeed");
        }

        let restarted_data_dir = root.join("node-3");
        rafts
            .pop()
            .unwrap()
            .shutdown()
            .await
            .expect("node should stop");
        let (shutdown_tx, shutdown_task) = rpc_tasks.pop().unwrap();
        shutdown_tx.send(true).expect("rpc shutdown should send");
        shutdown_task.await.expect("rpc task should stop");
        let restarted = restart_tcp_raft(3, &restarted_data_dir, nodes.clone())
            .await
            .expect("node should restart");
        let listener = TcpListener::bind(nodes.get(&3).unwrap().addr.clone())
            .await
            .expect("restart listener should bind");
        let (restart_shutdown_tx, restart_shutdown_rx) = tokio::sync::watch::channel(false);
        let rpc_raft = restarted.clone();
        let restart_task = tokio::spawn(async move {
            serve_raft_rpc(listener, rpc_raft, restart_shutdown_rx)
                .await
                .expect("restart rpc server should stop");
        });
        timeout(
            Duration::from_secs(5),
            restarted
                .wait(None)
                .applied_index_at_least(Some(2), "restarted node should apply state"),
        )
        .await
        .expect("restart recovery should finish")
        .expect("restart recovery should succeed");
        let state = restarted
            .with_state_machine(|state_machine| {
                Box::pin(async move { state_machine.state().await })
            })
            .await
            .expect("restarted state machine should be readable");
        assert_eq!(
            state.snapshot().get(&Bytes::from_static(b"restart-key")),
            Some(&crate::state_machine::Value::String(Bytes::from_static(
                b"restart-value"
            )))
        );

        restarted
            .shutdown()
            .await
            .expect("restarted node should stop");
        restart_shutdown_tx
            .send(true)
            .expect("restart rpc shutdown should send");
        restart_task.await.expect("restart rpc task should join");
        for raft in rafts {
            raft.shutdown().await.expect("raft node should stop");
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).expect("rpc shutdown should send");
            task.await.expect("rpc task should join");
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn a_crashed_leader_leads_again_only_after_an_election() {
        // Openraft brings a leader that restarts straight back as leader, on
        // the strength of the vote it stored, unless told not to. What it
        // recovers stops at the last commit that reached disk, and without an
        // election nothing tells it what the cluster committed past that: its
        // lease would vouch for reads from behind. Leading again has to go
        // through an election, whose first commit brings the rest along.
        let root = std::env::temp_dir().join(format!(
            "alias-cache-tcp-crashed-leader-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let control = TcpNetworkControl::default();
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 0..3 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("rpc listener should bind");
            let address = listener.local_addr().expect("rpc address should resolve");
            listeners.push(listener);
            nodes.insert(
                (index + 1) as NodeId,
                Node {
                    addr: address.to_string(),
                },
            );
        }
        let key = Bytes::from_static(b"crashed-leader-key");
        async fn read_key(raft: &RaftHandle, key: Bytes) -> Option<crate::state_machine::Value> {
            raft.with_state_machine(move |state_machine| {
                Box::pin(async move { state_machine.state().await.snapshot().get(&key).cloned() })
            })
            .await
            .unwrap()
        }

        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let raft = if index == 0 {
                new_tcp_raft_with_control(1, root.join("node-1"), nodes.clone(), control.clone())
                    .await
            } else {
                new_tcp_raft_joiner_with_control(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    nodes.clone(),
                    control.clone(),
                )
                .await
            }
            .expect("raft node should start");
            if index > 0 {
                // A joiner only campaigns once told to, as the server tells it.
                enable_raft_runtime(&raft);
            }
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                        .await
                        .expect("rpc server should stop");
                }),
            ));
            rafts.push(raft);
        }
        initialize_if_pristine(&rafts[0], nodes.clone())
            .await
            .expect("cluster should initialize");
        timeout(
            Duration::from_secs(5),
            rafts[0].wait(None).current_leader(1, "node 1 should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");
        let led_as = rafts[0]
            .with_raft_state(|state| *state.vote_ref())
            .await
            .expect("the leader's vote should read");

        // Node 1 commits a write, and everyone applies it.
        timeout(Duration::from_secs(5), async {
            loop {
                match rafts[0]
                    .client_write(RaftRequest::Apply(Operation::Set {
                        key: key.clone(),
                        value: Bytes::from_static(b"before"),
                    }))
                    .await
                {
                    Ok(_) => break,
                    Err(openraft::error::RaftError::APIError(
                        openraft::error::ClientWriteError::ForwardToLeader(_),
                    )) => tokio::time::sleep(Duration::from_millis(25)).await,
                    Err(error) => panic!("the leader should commit: {error}"),
                }
            }
        })
        .await
        .expect("the leader should commit");
        timeout(Duration::from_secs(5), async {
            while read_key(&rafts[2], key.clone()).await.is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("everyone should apply");

        // Node 1 dies with the commit pointer on disk still from before the
        // write, the way a crash between a commit and its rewrite leaves it.
        // The others do not time out while it is gone: the quick return the
        // restore is there for.
        for follower in &rafts[1..] {
            follower.runtime_config().tick(false);
        }
        let (shutdown_tx, shutdown_task) = rpc_tasks.remove(0);
        shutdown_tx.send(true).expect("rpc shutdown should send");
        shutdown_task.await.expect("rpc task should stop");
        rafts
            .remove(0)
            .shutdown()
            .await
            .expect("node 1 should stop");
        {
            use openraft::storage::RaftLogStorage;
            let mut store = crate::raft_engine_store::RaftEngineLogStore::open(
                root.join("node-1").join("raft").join("raft-engine"),
            )
            .expect("node 1's log should open");
            store
                .save_committed(None)
                .await
                .expect("the commit pointer should save");
        }

        let restarted = restart_tcp_raft_with_control(1, root.join("node-1"), nodes, control)
            .await
            .expect("node 1 should restart");
        enable_raft_runtime(&restarted);
        timeout(
            Duration::from_secs(5),
            restarted
                .wait(None)
                .current_leader(1, "node 1 should lead again"),
        )
        .await
        .expect("the election should finish")
        .expect("the election should succeed");
        let leads_as = restarted
            .with_raft_state(|state| *state.vote_ref())
            .await
            .expect("the leader's vote should read");
        assert_ne!(
            leads_as, led_as,
            "it leads again on the vote it died with, so nothing told it what the cluster committed since"
        );

        // What it acknowledged before it died is what a read gets.
        let request = Request::Command(vec![Bytes::from_static(b"GET"), key.clone()]);
        let response = timeout(Duration::from_secs(5), async {
            loop {
                match execute_client_request(&restarted, request.clone()).await {
                    Ok(response) => break response,
                    Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
                }
            }
        })
        .await
        .expect("the read should finish");
        assert_eq!(
            response,
            ClientRequestOutcome::Applied(Frame::bulk_string("before"))
        );

        restarted.shutdown().await.expect("node 1 should stop");
        for raft in rafts {
            raft.shutdown().await.expect("raft node should stop");
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).expect("rpc shutdown should send");
            task.await.expect("rpc task should join");
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn tcp_network_installs_snapshot_on_lagging_node() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-tcp-snapshot-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 0..3 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("rpc listener should bind");
            let address = listener.local_addr().expect("rpc address should resolve");
            listeners.push(listener);
            nodes.insert(
                (index + 1) as NodeId,
                Node {
                    addr: address.to_string(),
                },
            );
        }

        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let raft = if index == 0 {
                new_tcp_raft(1, root.join("node-1"), nodes.clone()).await
            } else {
                new_tcp_raft_joiner(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    nodes.clone(),
                )
                .await
            }
            .expect("raft node should start");
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                        .await
                        .expect("rpc server should stop");
                }),
            ));
            rafts.push(raft);
        }

        initialize_if_pristine(&rafts[0], nodes.clone())
            .await
            .expect("cluster should initialize");
        for raft in &rafts[1..] {
            enable_raft_runtime(raft);
        }
        timeout(
            Duration::from_secs(5),
            rafts[0].wait(None).current_leader(1, "node 1 should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");

        let (node3_shutdown, node3_task) = rpc_tasks.pop().unwrap();
        rafts[2].shutdown().await.expect("lagging node should stop");
        node3_shutdown
            .send(true)
            .expect("lagging rpc shutdown should send");
        node3_task.await.expect("lagging rpc task should stop");

        for index in 0..80_u8 {
            let key = format!("snapshot-key-{index:03}");
            timeout(Duration::from_secs(5), async {
                loop {
                    match rafts[0]
                        .client_write(RaftRequest::Apply(Operation::Set {
                            key: Bytes::from(key.as_bytes().to_vec()),
                            value: Bytes::from_static(b"snapshot-value"),
                        }))
                        .await
                    {
                        Ok(_) => break,
                        Err(openraft::error::RaftError::APIError(
                            openraft::error::ClientWriteError::ForwardToLeader(_),
                        )) => tokio::time::sleep(Duration::from_millis(10)).await,
                        Err(error) => panic!("snapshot workload write failed: {error}"),
                    }
                }
            })
            .await
            .expect("snapshot workload write should finish");
        }

        timeout(
            Duration::from_secs(10),
            rafts[0].wait(None).metrics(
                |metrics| metrics.snapshot.is_some(),
                "leader should build a snapshot",
            ),
        )
        .await
        .expect("snapshot should be built")
        .expect("snapshot metrics should become available");
        let snapshot_index = rafts[0]
            .wait(None)
            .metrics(
                |metrics| metrics.snapshot.is_some(),
                "leader snapshot index should exist",
            )
            .await
            .expect("leader snapshot metrics should be available")
            .snapshot
            .expect("leader snapshot index should exist")
            .index;
        purge_raft_log(&rafts[0], snapshot_index)
            .await
            .expect("leader log purge should be triggered");

        let final_response = timeout(Duration::from_secs(5), async {
            loop {
                match rafts[0]
                    .client_write(RaftRequest::Apply(Operation::Set {
                        key: Bytes::from_static(b"post-snapshot-key"),
                        value: Bytes::from_static(b"post-snapshot-value"),
                    }))
                    .await
                {
                    Ok(response) => break response,
                    Err(openraft::error::RaftError::APIError(
                        openraft::error::ClientWriteError::ForwardToLeader(_),
                    )) => tokio::time::sleep(Duration::from_millis(10)).await,
                    Err(error) => panic!("post-snapshot write failed: {error}"),
                }
            }
        })
        .await
        .expect("post-snapshot write should finish");
        let final_log_index = final_response.log_id.index;
        assert!(matches!(
            final_response.data,
            RaftResponse::Applied(Frame::SimpleString(_))
        ));

        let restarted = restart_tcp_raft(3, root.join("node-3"), nodes.clone())
            .await
            .expect("lagging node should restart");
        let listener = TcpListener::bind(nodes.get(&3).unwrap().addr.clone())
            .await
            .expect("lagging listener should rebind");
        let (restart_shutdown_tx, restart_shutdown_rx) = tokio::sync::watch::channel(false);
        let rpc_raft = restarted.clone();
        let restart_task = tokio::spawn(async move {
            serve_raft_rpc(listener, rpc_raft, restart_shutdown_rx)
                .await
                .expect("restart rpc server should stop");
        });
        enable_raft_runtime(&restarted);

        timeout(Duration::from_secs(15), async {
            loop {
                let (state, applied) = restarted
                    .with_state_machine(|state_machine| {
                        Box::pin(async move { state_machine.state_with_applied_index().await })
                    })
                    .await
                    .expect("snapshot follower state should be readable");
                if applied.is_some_and(|log_id| log_id.index >= final_log_index)
                    && state
                        .snapshot()
                        .get(&Bytes::from_static(b"post-snapshot-key"))
                        == Some(&crate::state_machine::Value::String(Bytes::from_static(
                            b"post-snapshot-value",
                        )))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("snapshot follower state should contain final write");

        restarted
            .shutdown()
            .await
            .expect("restarted node should stop");
        restart_shutdown_tx
            .send(true)
            .expect("restart rpc shutdown should send");
        restart_task.await.expect("restart rpc task should join");
        for raft in rafts.into_iter().take(2) {
            raft.shutdown().await.expect("raft node should stop");
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).expect("rpc shutdown should send");
            task.await.expect("rpc task should join");
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn durable_raft_recovers_committed_state_after_restart() {
        let data_dir = std::env::temp_dir().join(format!(
            "alias-cache-file-raft-restart-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let node = timeout(
            Duration::from_secs(3),
            new_durable_raft(1, &data_dir, Arc::clone(&peers), None),
        )
        .await
        .expect("initial startup should finish")
        .expect("initial node should start");
        timeout(
            Duration::from_secs(3),
            node.initialize(BTreeMap::from([(
                1,
                Node {
                    addr: "file://1".into(),
                },
            )])),
        )
        .await
        .expect("initialization should finish")
        .expect("initialization should succeed");
        timeout(
            Duration::from_secs(3),
            node.wait(None)
                .current_leader(1, "node should become leader"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");
        timeout(
            Duration::from_secs(3),
            node.client_write(RaftRequest::Apply(Operation::Set {
                key: Bytes::from_static(b"restart-key"),
                value: Bytes::from_static(b"restart-value"),
            })),
        )
        .await
        .expect("write should finish")
        .expect("write should succeed");
        timeout(Duration::from_secs(3), node.shutdown())
            .await
            .expect("initial shutdown should finish")
            .expect("initial shutdown should succeed");

        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let restarted = timeout(
            Duration::from_secs(3),
            new_durable_raft(1, &data_dir, Arc::clone(&peers), None),
        )
        .await
        .expect("restart should finish")
        .expect("restarted node should start");
        let metrics = timeout(
            Duration::from_secs(3),
            restarted
                .wait(None)
                .applied_index_at_least(Some(2), "state should recover"),
        )
        .await
        .expect("recovery should finish")
        .expect("recovery should succeed");
        assert!(metrics.last_applied.is_some());
        let state = restarted
            .with_state_machine(|state_machine| {
                Box::pin(async move { state_machine.state().await })
            })
            .await
            .expect("state machine should be readable");
        assert_eq!(
            state.snapshot().get(&Bytes::from_static(b"restart-key")),
            Some(&crate::state_machine::Value::String(Bytes::from_static(
                b"restart-value"
            )))
        );
        timeout(Duration::from_secs(3), restarted.shutdown())
            .await
            .expect("restart shutdown should finish")
            .expect("restart shutdown should succeed");
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[tokio::test]
    async fn durable_raft_incremental_snapshots_survive_restart() {
        let data_dir = std::env::temp_dir().join(format!(
            "alias-cache-file-raft-incremental-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let deltas_path = data_dir.join("raft").join("snapshot.deltas");
        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let (node, _) = new_durable_raft_with_metrics(1, &data_dir, Arc::clone(&peers), None, 100)
            .await
            .expect("initial node should start");
        node.initialize(BTreeMap::from([(
            1,
            Node {
                addr: "file://1".into(),
            },
        )]))
        .await
        .expect("single node should initialize");
        timeout(
            Duration::from_secs(5),
            node.wait(None)
                .current_leader(1, "node should become leader"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");

        // Policy 100: these writes produce one base plus several delta
        // records, and openraft purges covered log entries along the way.
        for index in 0..350 {
            node.client_write(RaftRequest::Apply(Operation::Set {
                key: Bytes::from(format!("incremental-key-{index}")),
                value: Bytes::from(format!("incremental-value-{index}")),
            }))
            .await
            .expect("write should succeed");
        }
        assert!(
            deltas_path.exists(),
            "delta records must be durable while the base stays in place"
        );
        node.shutdown().await.expect("node should shut down");

        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let (restarted, _) =
            new_durable_raft_with_metrics(1, &data_dir, Arc::clone(&peers), None, 100)
                .await
                .expect("restarted node should start");
        timeout(
            Duration::from_secs(5),
            restarted
                .wait(None)
                .applied_index_at_least(Some(351), "all entries should recover"),
        )
        .await
        .expect("recovery should finish")
        .expect("recovery should succeed");
        let state = restarted
            .with_state_machine(|state_machine| {
                Box::pin(async move { state_machine.state().await })
            })
            .await
            .expect("state machine should be readable");
        // Early keys are only recoverable through the base + delta records
        // (their log entries are purged); late keys ride the log replay.
        for index in [0, 99, 100, 250, 349] {
            assert_eq!(
                state
                    .snapshot()
                    .get(&Bytes::from(format!("incremental-key-{index}"))),
                Some(&crate::state_machine::Value::String(Bytes::from(format!(
                    "incremental-value-{index}"
                )))),
                "key {index} must survive the restart"
            );
        }
        restarted.shutdown().await.expect("node should shut down");
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[tokio::test]
    async fn incremental_snapshots_compact_and_keep_state() {
        let data_dir = std::env::temp_dir().join(format!(
            "alias-cache-file-raft-compact-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        // Policy 10 with 5,150 writes: 515 delta builds trigger the
        // count-based compaction well before the run ends.
        let (node, _) = new_durable_raft_with_metrics(1, &data_dir, Arc::clone(&peers), None, 10)
            .await
            .expect("initial node should start");
        node.initialize(BTreeMap::from([(
            1,
            Node {
                addr: "file://1".into(),
            },
        )]))
        .await
        .expect("single node should initialize");
        timeout(
            Duration::from_secs(5),
            node.wait(None)
                .current_leader(1, "node should become leader"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");

        for index in 0..5_150 {
            node.client_write(RaftRequest::Apply(Operation::Set {
                key: Bytes::from(format!("compact-key-{index}")),
                value: Bytes::from(format!("compact-value-{index}")),
            }))
            .await
            .expect("write should succeed");
        }
        // The compaction rate limiter defers full rebuilds for 30s after the
        // previous one; age the marker past the window, let a few more builds
        // run, and the next compaction must retire the delta records.
        node.with_state_machine(|state_machine| {
            Box::pin(async move {
                state_machine.inner.write().await.last_full_build =
                    Some(std::time::Instant::now() - Duration::from_secs(31));
            })
        })
        .await
        .expect("rate-limit marker should be writable");
        for index in 5_150..5_200 {
            node.client_write(RaftRequest::Apply(Operation::Set {
                key: Bytes::from(format!("compact-key-{index}")),
                value: Bytes::from(format!("compact-value-{index}")),
            }))
            .await
            .expect("write should succeed");
        }
        // The compaction retired the delta records; the few builds after it
        // started a fresh delta generation (count far below the 514 builds a
        // run without compaction would have accumulated). It folds off the
        // state lock, so it can still be at it when the last write returns.
        let coverage = timeout(Duration::from_secs(30), async {
            loop {
                let coverage = node
                    .with_state_machine(|state_machine| {
                        Box::pin(async move { state_machine.inner.read().await.snapshot.clone() })
                    })
                    .await
                    .expect("coverage should be readable");
                if coverage
                    .as_ref()
                    .is_some_and(|coverage| coverage.delta_count < 100)
                {
                    return coverage;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("compaction should finish before the timeout")
        .expect("coverage should exist after snapshots");
        assert!(
            coverage.delta_count < 100,
            "delta count must have been reset by compaction, got {}",
            coverage.delta_count
        );
        let state = node
            .with_state_machine(|state_machine| {
                Box::pin(async move { state_machine.state().await })
            })
            .await
            .expect("state machine should be readable");
        assert_eq!(
            state
                .snapshot()
                .get(&Bytes::from_static(b"compact-key-5149")),
            Some(&crate::state_machine::Value::String(Bytes::from_static(
                b"compact-value-5149"
            )))
        );
        node.shutdown().await.expect("node should shut down");
        let _ = std::fs::remove_dir_all(data_dir);
    }

    fn test_log_id(index: u64) -> LogId {
        openraft::LogId::new(<TypeConfig as RaftTypeConfig>::LeaderId::new(1, 1), index)
    }

    /// What applying entry `index` does, without a log: the operation goes
    /// into the state, and to the build in flight or to the next delta.
    async fn apply_without_log(state_machine: &MemStateMachine, index: u64, operation: Operation) {
        let mut inner = state_machine.inner.write().await;
        inner.last_applied = Some(test_log_id(index));
        inner.state.advance_logical_time(operation.write_time());
        let _ = inner.state.apply(operation.clone());
        if inner.snapshot_state == SnapshotState::Start {
            inner.snapshot_queue.push(operation);
        } else {
            inner.pending_deltas.push(operation);
        }
    }

    /// One entry that shows whether it was replayed, and in what order: its
    /// index, appended to one key.
    fn appended_operation(index: u64) -> Operation {
        Operation::Append {
            key: Bytes::from_static(b"log"),
            suffix: Bytes::from(index.to_string()),
        }
    }

    fn appended_so_far(mut state: StateMachine) -> Frame {
        state.execute_request(request(&[b"GET", b"log"])).unwrap().1
    }

    /// The state as a restart puts it together: the files on disk, read back.
    async fn state_from_files(path: &Path) -> StateMachine {
        let mut reopened = MemStateMachine::persistent(path).expect("state machine should reopen");
        let snapshot = reopened
            .get_current_snapshot()
            .await
            .expect("snapshot should read back")
            .expect("a base should exist");
        let mut restored = MemStateMachine::default();
        restored
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .expect("snapshot should install");
        restored.state().await
    }

    /// What a follower holds that installs the snapshot `state_machine`
    /// hands out now, and is then sent the log from there up to `head`.
    async fn follower_caught_up(state_machine: &mut MemStateMachine, head: u64) -> Frame {
        let snapshot = state_machine
            .get_current_snapshot()
            .await
            .expect("snapshot should be readable")
            .expect("snapshot should exist");
        let from = snapshot
            .meta
            .last_log_id
            .expect("snapshot covers something");
        let mut follower = MemStateMachine::default();
        follower
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .expect("snapshot should install");
        for index in from.index + 1..=head {
            apply_without_log(&follower, index, appended_operation(index)).await;
        }
        appended_so_far(follower.state().await)
    }

    #[tokio::test]
    async fn a_snapshot_holds_what_it_says_it_covers_and_nothing_more() {
        let path = std::env::temp_dir().join(format!(
            "alias-cache-raft-coverage-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut state_machine =
            MemStateMachine::persistent(&path).expect("state machine should open");
        let everything = Frame::bulk_string("123456");
        for index in 1..=6 {
            apply_without_log(&state_machine, index, appended_operation(index)).await;
            match index {
                2 => drop(state_machine.build_full_snapshot().await.expect("base")),
                4 => drop(
                    state_machine
                        .build_incremental_snapshot()
                        .await
                        .expect("delta"),
                ),
                _ => {}
            }
        }
        // A build stopped between its two steps: the record is in the file,
        // the coverage does not know of it yet.
        append_delta_record(
            &delta_file_path(&path),
            &DeltaSegment {
                version: RAFT_DELTA_FILE_VERSION,
                last_log_id: Some(test_log_id(6)),
                membership: StoredMembership::default(),
                operations: vec![appended_operation(5), appended_operation(6)],
            },
        )
        .expect("record should append");
        assert_eq!(follower_caught_up(&mut state_machine, 6).await, everything);

        // The files are taken together: a compaction that lands after they
        // were opened changes nothing about what is read from them.
        let files = SnapshotFiles::open(&path).expect("files should open");
        state_machine
            .compact_snapshot_files()
            .await
            .expect("compaction should fold the records");
        let blob = build_snapshot_envelope(files, Some(test_log_id(4))).expect("envelope");
        let (state, _) = decode_snapshot_blob(&blob).expect("envelope should decode");
        assert_eq!(appended_so_far(state), Frame::bulk_string("1234"));
        let _ = std::fs::remove_file(delta_file_path(&path));
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn snapshots_taken_while_builds_run_never_apply_an_entry_twice() {
        let path = std::env::temp_dir().join(format!(
            "alias-cache-raft-coverage-race-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut state_machine =
            MemStateMachine::persistent(&path).expect("state machine should open");
        apply_without_log(&state_machine, 1, appended_operation(1)).await;
        state_machine
            .build_full_snapshot()
            .await
            .expect("base should build");
        const HEAD: u64 = 400;
        let writer = state_machine.clone();
        let building = tokio::spawn(async move {
            for index in 2..=HEAD {
                apply_without_log(&writer, index, appended_operation(index)).await;
                if index % 4 == 0 {
                    writer.build_incremental_snapshot().await.expect("delta");
                }
                if index % 100 == 0 {
                    writer.compact_snapshot_files().await.expect("compaction");
                }
                tokio::task::yield_now().await;
            }
        });
        let everything: String = (1..=HEAD).map(|index| index.to_string()).collect();
        let everything = Frame::bulk_string(everything);
        while !building.is_finished() {
            assert_eq!(
                follower_caught_up(&mut state_machine, HEAD).await,
                everything
            );
        }
        building.await.expect("builds should finish");
        assert_eq!(
            follower_caught_up(&mut state_machine, HEAD).await,
            everything
        );
        let _ = std::fs::remove_file(delta_file_path(&path));
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn an_installed_snapshot_leaves_the_memory_limit_alone() {
        let mut leader = MemStateMachine::default();
        apply_without_log(&leader, 1, appended_operation(1)).await;
        let snapshot = leader.build_snapshot().await.expect("snapshot");
        let mut node = MemStateMachine::default();
        node.inner.write().await.state.set_max_memory(Some(64));
        let taken = leader.get_current_snapshot().await.unwrap().unwrap();
        node.install_snapshot(&snapshot.meta, taken.snapshot)
            .await
            .expect("snapshot should install");
        assert_eq!(node.max_memory_limit().await, Some(64));
    }

    #[tokio::test]
    async fn a_script_cannot_write_past_the_memory_limit() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-script-memory-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let (raft, _) =
            open_single_node_with_metrics(1, &root, "127.0.0.1:1".to_string(), Some(100), 10_000)
                .await
                .expect("node should start");
        let set = |key: &'static str, len: usize| {
            Request::Command(vec![
                Bytes::from_static(b"SET"),
                Bytes::from_static(key.as_bytes()),
                Bytes::from(vec![b'x'; len]),
            ])
        };
        execute_client_request(&raft, set("held", 60))
            .await
            .expect("the first write fits");
        let mut view = ScriptView::open(&raft, current_time_millis())
            .await
            .expect("view should open");
        // A key the view borrows is not counted twice.
        view.load(&[Bytes::from_static(b"held")]).await;
        view.load(&[Bytes::from_static(b"new")]).await;
        view.execute(&set("new", 20))
            .expect("there is room for this");
        let refused = view.execute(&set("new", 60)).expect_err("and not for this");
        assert!(matches!(refused, Frame::Error(message) if message.starts_with(b"OOM")));
        raft.shutdown().await.expect("node should stop");
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn the_raft_port_answers_only_peers_that_hold_the_secret() {
        use crate::cluster_auth::ClusterSecret;
        let root = std::env::temp_dir().join(format!(
            "alias-cache-raft-port-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let (raft, _) =
            open_single_node_with_metrics(1, &root, "127.0.0.1:1".to_string(), None, 10_000)
                .await
                .expect("node should start");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let address = listener.local_addr().expect("address").to_string();
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let secret =
            |value: &'static str| Some(ClusterSecret::new(&Bytes::from_static(value.as_bytes())));
        let serving = tokio::spawn(serve_raft_rpc_with_peers(
            listener,
            raft.clone(),
            stopped,
            PeerAcceptor::new(None, secret("secret")),
        ));
        let set = |key: &'static str, connector: Option<PeerConnector>| {
            let address = address.clone();
            async move {
                send_client_request_with_id(
                    &address,
                    new_client_request_id(),
                    Request::Command(vec![
                        Bytes::from_static(b"SET"),
                        Bytes::from_static(key.as_bytes()),
                        Bytes::from_static(b"value"),
                    ]),
                    &RPCOption::new(Duration::from_millis(500)),
                    connector,
                )
                .await
            }
        };
        assert!(set("stranger", None).await.is_err());
        assert!(
            set("guess", PeerConnector::new(None, secret("guess")))
                .await
                .is_err()
        );
        let peer = set("peer", PeerConnector::new(None, secret("secret"))).await;
        assert_eq!(peer.expect("a peer is served"), Frame::simple_string("OK"));

        let held = raft
            .with_state_machine(|state_machine| {
                Box::pin(async move { state_machine.state().await.snapshot() })
            })
            .await
            .expect("state should be readable");
        assert_eq!(held.len(), 1, "only the peer's write ran: {held:?}");
        stop.send(true).expect("listener should be told to stop");
        serving.await.expect("listener task").expect("listener");
        raft.shutdown().await.expect("node should stop");
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn compaction_folds_the_records_into_the_base_from_the_files_alone() {
        let path = std::env::temp_dir().join(format!(
            "alias-cache-raft-fold-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut state_machine =
            MemStateMachine::persistent(&path).expect("state machine should open");
        for index in 1..=9 {
            apply_without_log(&state_machine, index, appended_operation(index)).await;
            match index {
                3 => {
                    state_machine
                        .build_full_snapshot()
                        .await
                        .expect("first base should build");
                }
                6 | 9 => {
                    state_machine
                        .build_incremental_snapshot()
                        .await
                        .expect("delta record should append");
                }
                _ => {}
            }
        }
        let delta_path = delta_file_path(&path);
        let old_records = std::fs::read(&delta_path).expect("delta records should be durable");
        let live = state_machine.state().await;

        state_machine
            .compact_snapshot_files()
            .await
            .expect("compaction should fold the records");

        {
            let inner = state_machine.inner.read().await;
            assert_eq!(inner.snapshot_state, SnapshotState::End);
            let coverage = inner.snapshot.as_ref().expect("coverage should exist");
            assert_eq!(coverage.last_log_id, Some(test_log_id(9)));
            assert_eq!((coverage.delta_bytes, coverage.delta_count), (0, 0));
            assert!(
                inner.pending_deltas.is_empty() && inner.snapshot_queue.is_empty(),
                "every entry is in the base"
            );
        }
        // Coverage stood still, so the records went with the base that holds
        // them.
        assert!(!delta_path.exists());
        assert!(!path.with_extension("folding").exists());
        assert_eq!(state_machine.state().await.snapshot(), live.snapshot());

        for stale_records in [false, true] {
            // A crash between the new base taking its name and the records
            // going leaves them on disk. The base's log id tells every reader
            // they are already in it.
            if stale_records {
                std::fs::write(&delta_path, &old_records).expect("stale records should go back");
            }
            assert_eq!(
                appended_so_far(state_from_files(&path).await),
                Frame::BulkString(Bytes::from_static(b"123456789")),
                "stale records left on disk: {stale_records}"
            );
        }
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&delta_path);
    }

    #[tokio::test]
    async fn entries_applied_during_a_compaction_become_the_next_delta() {
        let path = std::env::temp_dir().join(format!(
            "alias-cache-raft-fold-during-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut state_machine =
            MemStateMachine::persistent(&path).expect("state machine should open");
        for index in 1..=6 {
            apply_without_log(&state_machine, index, appended_operation(index)).await;
            if index == 3 {
                state_machine
                    .build_full_snapshot()
                    .await
                    .expect("first base should build");
            }
        }
        state_machine
            .build_incremental_snapshot()
            .await
            .expect("delta record should append");
        // The fold runs with the lock free; what is applied meanwhile is the
        // compaction's, as with any full build.
        state_machine.inner.write().await.snapshot_state = SnapshotState::Start;
        let folded = fold_delta_records_into_base(&path).expect("records should fold");
        for index in 7..=8 {
            apply_without_log(&state_machine, index, appended_operation(index)).await;
        }
        state_machine
            .finish_compaction(&path, Ok(folded))
            .await
            .expect("compaction should finish");
        {
            let inner = state_machine.inner.read().await;
            assert_eq!(inner.snapshot_state, SnapshotState::End);
            assert!(inner.snapshot_queue.is_empty());
            assert_eq!(
                inner.pending_deltas.len(),
                2,
                "entries applied during the fold wait for the next delta"
            );
        }
        // The base stops where the files stopped.
        assert_eq!(
            appended_so_far(state_from_files(&path).await),
            Frame::BulkString(Bytes::from_static(b"123456"))
        );
        state_machine
            .build_incremental_snapshot()
            .await
            .expect("delta record should append");
        assert_eq!(
            appended_so_far(state_from_files(&path).await),
            Frame::BulkString(Bytes::from_static(b"12345678"))
        );
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(delta_file_path(&path));
    }

    #[tokio::test]
    async fn a_fold_that_fails_leaves_the_state_machine_whole() {
        let path = std::env::temp_dir().join(format!(
            "alias-cache-raft-fold-failed-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut state_machine =
            MemStateMachine::persistent(&path).expect("state machine should open");
        for index in 1..=2 {
            apply_without_log(&state_machine, index, appended_operation(index)).await;
        }
        state_machine.inner.write().await.snapshot_state = SnapshotState::Start;
        apply_without_log(&state_machine, 3, appended_operation(3)).await;

        let failed = state_machine
            .finish_compaction(&path, Err(io::Error::other("no space left on device")))
            .await;
        assert!(failed.is_err());
        {
            let inner = state_machine.inner.read().await;
            assert_eq!(
                inner.snapshot_state,
                SnapshotState::End,
                "a failed fold must not hold the state machine"
            );
            assert!(inner.snapshot_queue.is_empty());
            let waiting: Vec<_> = inner
                .pending_deltas
                .iter()
                .map(|operation| match operation {
                    Operation::Append { suffix, .. } => suffix.to_vec(),
                    other => panic!("unexpected operation {other:?}"),
                })
                .collect();
            assert_eq!(
                waiting,
                vec![b"1".to_vec(), b"2".to_vec(), b"3".to_vec()],
                "what was waiting comes first, then what the fold saw applied"
            );
        }
        assert!(!path.with_extension("folding").exists());

        let built = state_machine
            .build_full_snapshot()
            .await
            .expect("builds go on after a failed fold");
        assert_eq!(built.meta.last_log_id, Some(test_log_id(3)));
        assert_eq!(
            appended_so_far(state_from_files(&path).await),
            Frame::BulkString(Bytes::from_static(b"123"))
        );
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn an_install_during_a_compaction_keeps_the_installed_base() {
        let path = std::env::temp_dir().join(format!(
            "alias-cache-raft-fold-install-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut state_machine =
            MemStateMachine::persistent(&path).expect("state machine should open");
        for index in 1..=4 {
            apply_without_log(&state_machine, index, appended_operation(index)).await;
            if index == 2 {
                state_machine
                    .build_full_snapshot()
                    .await
                    .expect("first base should build");
            }
        }
        state_machine
            .build_incremental_snapshot()
            .await
            .expect("delta record should append");
        // A compaction is in flight...
        state_machine.inner.write().await.snapshot_state = SnapshotState::Start;
        let folded = fold_delta_records_into_base(&path).expect("records should fold");
        // ...and a snapshot from the leader lands before it commits.
        let mut installed = StateMachine::default();
        let _ = installed.apply(Operation::Set {
            key: Bytes::from_static(b"installed"),
            value: Bytes::from_static(b"by the leader"),
        });
        let meta = openraft::SnapshotMeta {
            last_log_id: Some(test_log_id(40)),
            last_membership: StoredMembership::default(),
        };
        state_machine
            .install_snapshot(
                &meta,
                std::io::Cursor::new(
                    encode_raft_snapshot(&installed, Vec::new()).expect("snapshot should encode"),
                ),
            )
            .await
            .expect("snapshot should install");
        state_machine
            .finish_compaction(&path, Ok(folded))
            .await
            .expect("a fold an install outran is thrown away, not an error");
        {
            let inner = state_machine.inner.read().await;
            assert_eq!(
                inner.snapshot.as_ref().map(|coverage| coverage.last_log_id),
                Some(Some(test_log_id(40)))
            );
            assert_eq!(inner.snapshot_state, SnapshotState::End);
        }
        assert!(!path.with_extension("folding").exists());
        assert!(!delta_file_path(&path).exists());
        let restored = state_from_files(&path).await;
        let values = restored.snapshot();
        assert_eq!(values.get(&Bytes::from_static(b"log")), None);
        assert_eq!(
            values.get(&Bytes::from_static(b"installed")),
            Some(&crate::state_machine::Value::String(Bytes::from_static(
                b"by the leader"
            )))
        );
        let _ = std::fs::remove_file(&path);
    }

    /// A snapshot from the leader, of a state that never had `log` and has
    /// `installed` instead, lands on `state_machine` at entry `index`.
    async fn install_fresh_state(state_machine: &mut MemStateMachine, index: u64) {
        let mut installed = StateMachine::default();
        let _ = installed.apply(Operation::Set {
            key: Bytes::from_static(b"installed"),
            value: Bytes::from_static(b"by the leader"),
        });
        let meta = openraft::SnapshotMeta {
            last_log_id: Some(test_log_id(index)),
            last_membership: StoredMembership::default(),
        };
        state_machine
            .install_snapshot(
                &meta,
                std::io::Cursor::new(
                    encode_raft_snapshot(&installed, Vec::new()).expect("snapshot should encode"),
                ),
            )
            .await
            .expect("snapshot should install");
    }

    fn assert_installed(state: &StateMachine) {
        let values = state.snapshot();
        assert_eq!(values.get(&Bytes::from_static(b"log")), None);
        assert_eq!(
            values.get(&Bytes::from_static(b"installed")),
            Some(&crate::state_machine::Value::String(Bytes::from_static(
                b"by the leader"
            )))
        );
    }

    #[tokio::test]
    async fn an_install_that_outruns_a_full_build_keeps_the_installed_base() {
        let path = std::env::temp_dir().join(format!(
            "alias-cache-raft-build-install-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut state_machine =
            MemStateMachine::persistent(&path).expect("state machine should open");
        for index in 1..=2 {
            apply_without_log(&state_machine, index, appended_operation(index)).await;
        }
        // A full build takes its clone, and entries keep coming...
        let base_state = {
            let mut inner = state_machine.inner.write().await;
            inner.snapshot_state = SnapshotState::Start;
            inner.state.clone()
        };
        apply_without_log(&state_machine, 3, appended_operation(3)).await;
        // ...then a snapshot from the leader lands before the build goes on.
        install_fresh_state(&mut state_machine, 40).await;

        let built = state_machine
            .build_snapshot_from_base(base_state)
            .await
            .expect("a build an install outran gives way, it does not fail");
        assert_eq!(built.meta.last_log_id, Some(test_log_id(40)));
        {
            let inner = state_machine.inner.read().await;
            assert_eq!(inner.snapshot_state, SnapshotState::End);
            assert_eq!(
                inner.snapshot.as_ref().map(|coverage| coverage.last_log_id),
                Some(Some(test_log_id(40)))
            );
            assert!(
                inner.pending_deltas.is_empty() && inner.snapshot_queue.is_empty(),
                "nothing of the replaced state is left to write"
            );
        }
        assert!(!delta_file_path(&path).exists());
        assert_installed(&state_from_files(&path).await);
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn a_fold_that_an_install_outruns_in_its_window_is_thrown_away() {
        let path = std::env::temp_dir().join(format!(
            "alias-cache-raft-fold-window-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut state_machine =
            MemStateMachine::persistent(&path).expect("state machine should open");
        for index in 1..=3 {
            apply_without_log(&state_machine, index, appended_operation(index)).await;
            if index == 2 {
                state_machine
                    .build_full_snapshot()
                    .await
                    .expect("first base should build");
            }
        }
        state_machine
            .build_incremental_snapshot()
            .await
            .expect("delta record should append");
        // A compaction is folding, with one more entry set aside for it...
        state_machine.inner.write().await.snapshot_state = SnapshotState::Start;
        let folded = fold_delta_records_into_base(&path).expect("records should fold");
        apply_without_log(&state_machine, 4, appended_operation(4)).await;
        // ...when an install marks the state machine and starts on its base.
        state_machine.inner.write().await.snapshot_state = SnapshotState::Installing;
        state_machine
            .finish_compaction(&path, Ok(folded))
            .await
            .expect("the fold is thrown away, not an error");
        {
            let inner = state_machine.inner.read().await;
            assert_eq!(
                inner.snapshot_state,
                SnapshotState::Installing,
                "the install's mark is the install's to clear"
            );
            let waiting: Vec<_> = inner
                .pending_deltas
                .iter()
                .map(|operation| match operation {
                    Operation::Append { suffix, .. } => suffix.to_vec(),
                    other => panic!("unexpected operation {other:?}"),
                })
                .collect();
            assert_eq!(
                waiting,
                vec![b"4".to_vec()],
                "the live state gets back the entry the fold had taken"
            );
        }
        assert!(!path.with_extension("folding").exists());
        // The files are as the compaction found them, until the install
        // replaces them.
        assert_eq!(
            appended_so_far(state_from_files(&path).await),
            Frame::BulkString(Bytes::from_static(b"123"))
        );
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(delta_file_path(&path));
    }

    #[tokio::test]
    async fn a_delta_build_leaves_the_coverage_to_an_install_in_flight() {
        let path = std::env::temp_dir().join(format!(
            "alias-cache-raft-delta-install-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut state_machine =
            MemStateMachine::persistent(&path).expect("state machine should open");
        for index in 1..=4 {
            apply_without_log(&state_machine, index, appended_operation(index)).await;
            if index == 3 {
                state_machine
                    .build_full_snapshot()
                    .await
                    .expect("first base should build");
            }
        }
        // The build takes the waiting entries, and an install marks the
        // state machine before it gets to publish.
        state_machine.inner.write().await.snapshot_state = SnapshotState::Installing;
        let built = state_machine
            .build_incremental_snapshot()
            .await
            .expect("a delta build is not stopped by an install");
        assert_eq!(
            built.meta.last_log_id,
            Some(test_log_id(3)),
            "it answers with the coverage in place"
        );
        {
            let inner = state_machine.inner.read().await;
            assert_eq!(inner.snapshot_state, SnapshotState::Installing);
            let coverage = inner.snapshot.as_ref().expect("coverage should exist");
            assert_eq!(coverage.last_log_id, Some(test_log_id(3)));
            assert_eq!(
                coverage.delta_count, 0,
                "the coverage is the install's to move"
            );
        }
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(delta_file_path(&path));
    }

    #[tokio::test]
    async fn a_failed_install_leaves_an_in_flight_build_where_it_was() {
        let path = std::env::temp_dir().join(format!(
            "alias-cache-raft-install-failed-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut state_machine =
            MemStateMachine::persistent(&path).expect("state machine should open");
        for index in 1..=2 {
            apply_without_log(&state_machine, index, appended_operation(index)).await;
        }
        let base_state = {
            let mut inner = state_machine.inner.write().await;
            inner.snapshot_state = SnapshotState::Start;
            inner.state.clone()
        };
        apply_without_log(&state_machine, 3, appended_operation(3)).await;
        let invalid_meta = openraft::SnapshotMeta {
            last_log_id: Some(test_log_id(9)),
            last_membership: StoredMembership::default(),
        };
        assert!(
            state_machine
                .install_snapshot(&invalid_meta, std::io::Cursor::new(b"invalid".to_vec()))
                .await
                .is_err()
        );
        assert_eq!(
            state_machine.inner.read().await.snapshot_state,
            SnapshotState::Start
        );
        let built = state_machine
            .build_snapshot_from_base(base_state)
            .await
            .expect("the build goes on");
        assert_eq!(built.meta.last_log_id, Some(test_log_id(3)));
        assert_eq!(
            appended_so_far(state_from_files(&path).await),
            Frame::BulkString(Bytes::from_static(b"123"))
        );
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn a_full_build_gives_way_when_an_install_beats_it_to_the_end() {
        for landed in [false, true] {
            let path = std::env::temp_dir().join(format!(
                "alias-cache-raft-tail-install-{landed}-{}-{}",
                std::process::id(),
                unique_test_id()
            ));
            let mut state_machine =
                MemStateMachine::persistent(&path).expect("state machine should open");
            for index in 1..=2 {
                apply_without_log(&state_machine, index, appended_operation(index)).await;
            }
            // A full build takes its clone and then its mark...
            let base_state = {
                let mut inner = state_machine.inner.write().await;
                inner.snapshot_state = SnapshotState::Start;
                inner.state.clone()
            };
            apply_without_log(&state_machine, 3, appended_operation(3)).await;
            let base = state_machine
                .mark_base()
                .await
                .expect("the mark should be taken");
            // ...and entries keep coming while it encodes.
            apply_without_log(&state_machine, 4, appended_operation(4)).await;
            // An install marks the state machine and starts on its base.
            state_machine.inner.write().await.snapshot_state = SnapshotState::Installing;
            let encoded =
                encode_raft_snapshot(&base_state, base.taken.clone()).expect("base should encode");
            if landed {
                install_fresh_state(&mut state_machine, 40).await;
            }
            let built = state_machine
                .commit_base(base, Ok(encoded))
                .await
                .expect("a build an install outran gives way, it does not fail");
            let waiting: Vec<_> = state_machine
                .inner
                .read()
                .await
                .pending_deltas
                .iter()
                .map(|operation| match operation {
                    Operation::Append { suffix, .. } => suffix.to_vec(),
                    other => panic!("unexpected operation {other:?}"),
                })
                .collect();
            if landed {
                assert_eq!(built.meta.last_log_id, Some(test_log_id(40)));
                assert!(
                    waiting.is_empty(),
                    "nothing of the replaced state is left to write"
                );
                assert_installed(&state_from_files(&path).await);
            } else {
                assert_eq!(
                    built.meta.last_log_id, None,
                    "the coverage in place, which is none yet"
                );
                assert_eq!(
                    waiting,
                    vec![b"1".to_vec(), b"2".to_vec(), b"3".to_vec(), b"4".to_vec()],
                    "the live state gets back what the build took, in order"
                );
                assert!(!path.exists(), "nothing of the build reached a file");
            }
            let _ = std::fs::remove_file(&path);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_install_marks_the_state_machine_before_it_touches_a_file() {
        let path = std::env::temp_dir().join(format!(
            "alias-cache-raft-install-mark-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut state_machine =
            MemStateMachine::persistent(&path).expect("state machine should open");
        for index in 1..=2 {
            apply_without_log(&state_machine, index, appended_operation(index)).await;
        }
        state_machine
            .build_full_snapshot()
            .await
            .expect("first base should build");
        // A snapshot big enough that decoding and writing it takes a while.
        let mut installed = StateMachine::default();
        for index in 0..100_000 {
            let _ = installed.apply(Operation::Set {
                key: Bytes::from(format!("key-{index}")),
                value: Bytes::from_static(b"value"),
            });
        }
        let data = encode_raft_snapshot(&installed, Vec::new()).expect("snapshot should encode");
        let mut installer = state_machine.clone();
        let install = tokio::spawn(async move {
            let meta = openraft::SnapshotMeta {
                last_log_id: Some(test_log_id(40)),
                last_membership: StoredMembership::default(),
            };
            installer
                .install_snapshot(&meta, std::io::Cursor::new(data))
                .await
                .expect("snapshot should install");
        });
        let mut saw_the_mark = false;
        while !install.is_finished() {
            let in_window =
                state_machine.inner.read().await.snapshot_state == SnapshotState::Installing;
            if !in_window {
                tokio::time::sleep(Duration::from_millis(1)).await;
                continue;
            }
            saw_the_mark = true;
            assert!(
                state_machine
                    .try_create_snapshot_builder(false)
                    .await
                    .is_none(),
                "no builder while an install is on its way in"
            );
            let built = state_machine
                .build_full_snapshot()
                .await
                .expect("a taken state machine is not a failure");
            assert_eq!(built.meta.last_log_id, Some(test_log_id(2)));
            assert!(state_machine.compact_snapshot_files().await.is_err());
            assert_eq!(
                state_machine.inner.read().await.snapshot_state,
                SnapshotState::Installing,
                "the install's mark is the install's to clear"
            );
            break;
        }
        install.await.expect("install task should join");
        assert!(saw_the_mark, "the install never showed its mark");
        assert_eq!(
            state_machine.inner.read().await.snapshot_state,
            SnapshotState::End
        );
        let values = state_from_files(&path).await.snapshot();
        assert_eq!(values.get(&Bytes::from_static(b"log")), None);
        assert_eq!(
            values.get(&Bytes::from_static(b"key-99999")),
            Some(&crate::state_machine::Value::String(Bytes::from_static(
                b"value"
            )))
        );
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn entries_applied_while_a_base_is_encoded_belong_to_the_next_delta() {
        // Either side can take the lock first once the build is spawned: an
        // entry may land between the clone and the mark, and on a slow machine
        // the mark comes before any of them.
        for build_marks_first in [false, true] {
            let path = std::env::temp_dir().join(format!(
                "alias-cache-raft-encode-window-{}-{}-{build_marks_first}",
                std::process::id(),
                unique_test_id()
            ));
            let state_machine =
                MemStateMachine::persistent(&path).expect("state machine should open");
            {
                // Enough state that encoding the base takes a while: whatever
                // is applied meanwhile has to go somewhere.
                let mut inner = state_machine.inner.write().await;
                for index in 0..80_000 {
                    let _ = inner.state.apply(Operation::Set {
                        key: Bytes::from(format!("key-{index}")),
                        value: Bytes::from_static(b"value"),
                    });
                }
                inner.last_applied = Some(test_log_id(80_000));
            }
            let base_state = {
                let mut inner = state_machine.inner.write().await;
                inner.snapshot_state = SnapshotState::Start;
                inner.state.clone()
            };
            let applier = state_machine.clone();
            let build = tokio::spawn(async move {
                state_machine
                    .build_snapshot_from_base(base_state)
                    .await
                    .expect("base should build")
                    .meta
            });
            if build_marks_first {
                let mut marked = false;
                while !build.is_finished() && !marked {
                    marked = applier.inner.read().await.snapshot_state == SnapshotState::Tail;
                    if !marked {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                }
                assert!(marked, "the build was never seen after its mark");
            }
            let mut applied = 0_u64;
            let mut before_the_mark = 0_u64;
            let mut encoded_over = Vec::new();
            while !build.is_finished() {
                applied += 1;
                let operation = appended_operation(applied);
                let mut inner = applier.inner.write().await;
                inner.last_applied = Some(test_log_id(100_000 + applied));
                let _ = inner.state.apply(operation.clone());
                match inner.snapshot_state {
                    SnapshotState::Start => {
                        inner.snapshot_queue.push(operation);
                        before_the_mark += 1;
                    }
                    SnapshotState::Tail => {
                        inner.pending_deltas.push(operation);
                        encoded_over.push(applied);
                    }
                    _ => inner.pending_deltas.push(operation),
                }
                drop(inner);
                tokio::task::yield_now().await;
            }
            let meta = build.await.expect("build task should join");
            assert!(
                !encoded_over.is_empty(),
                "nothing was applied while the base was encoded"
            );
            // The base ends where it was marked: at the last entry applied
            // before the mark, or at what the state came with if that is none.
            let base_upto = if before_the_mark == 0 {
                80_000
            } else {
                100_000 + before_the_mark
            };
            assert_eq!(
                meta.last_log_id,
                Some(test_log_id(base_upto)),
                "the base should end where it was marked"
            );
            if build_marks_first {
                assert_eq!(before_the_mark, 0, "something was applied before the mark");
            }
            {
                let inner = applier.inner.write().await;
                assert_eq!(inner.snapshot_state, SnapshotState::End);
                let waiting: Vec<u64> = inner
                    .pending_deltas
                    .iter()
                    .map(|operation| match operation {
                        Operation::Append { suffix, .. } => std::str::from_utf8(suffix)
                            .expect("suffix should be text")
                            .parse()
                            .expect("suffix should be a number"),
                        other => panic!("unexpected operation {other:?}"),
                    })
                    .collect();
                assert_eq!(
                    waiting,
                    (before_the_mark + 1..=applied).collect::<Vec<_>>(),
                    "everything after the mark is still waiting, in order, and nothing before it"
                );
            }
            applier
                .build_incremental_snapshot()
                .await
                .expect("delta record should append");
            let expected: String = (1..=applied).map(|index| index.to_string()).collect();
            assert_eq!(
                appended_so_far(state_from_files(&path).await),
                Frame::BulkString(Bytes::from(expected)),
                "what was applied while the base was encoded is on disk"
            );
            let _ = std::fs::remove_file(&path);
            let _ = std::fs::remove_file(delta_file_path(&path));
        }
    }

    #[tokio::test]
    async fn delta_records_scan_stops_at_torn_tail() {
        let data_dir = std::env::temp_dir().join(format!(
            "alias-cache-delta-torn-tail-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        std::fs::create_dir_all(&data_dir).expect("test dir should create");
        let deltas_path = data_dir.join("snapshot.deltas");
        let segment = |last_index: u64| DeltaSegment {
            version: RAFT_DELTA_FILE_VERSION,
            last_log_id: Some(openraft::LogId::new(
                <TypeConfig as RaftTypeConfig>::LeaderId::new(1, 1),
                last_index,
            )),
            membership: StoredMembership::default(),
            operations: Vec::new(),
        };
        let mut bytes = Vec::new();
        for last_index in [10_u64, 20, 30] {
            bytes.extend_from_slice(
                &encode_delta_record(&segment(last_index)).expect("delta record should encode"),
            );
        }
        // A torn append: the last record is cut short mid-payload.
        bytes.truncate(bytes.len() - 8);
        std::fs::write(&deltas_path, &bytes).expect("delta file should write");

        let segments = read_delta_records(File::open(&deltas_path).expect("records should open"))
            .expect("scan should not fail");
        assert_eq!(segments.len(), 2, "torn tail must not yield records");
        assert_eq!(
            segments[1].0.last_log_id.map(|log_id| log_id.index),
            Some(20),
            "recovery must stop at the last durable record"
        );
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[tokio::test]
    async fn durable_raft_preserves_ttl_across_restart() {
        let data_dir = std::env::temp_dir().join(format!(
            "alias-cache-file-raft-ttl-restart-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let node = new_durable_raft(1, &data_dir, Arc::clone(&peers), None)
            .await
            .expect("initial node should start");
        node.initialize(BTreeMap::from([(
            1,
            Node {
                addr: "file://1".into(),
            },
        )]))
        .await
        .expect("single node should initialize");
        timeout(
            Duration::from_secs(3),
            node.wait(None)
                .current_leader(1, "node should become leader"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");

        node.client_write(RaftRequest::Apply(Operation::SetWithExpiration {
            key: Bytes::from_static(b"restart-ttl-key"),
            value: Bytes::from_static(b"restart-ttl-value"),
            expire_at: Some(2_000),
            write_time: 1_000,
            only_if_exists: false,
            only_if_missing: false,
            keep_ttl: false,
            return_previous: false,
        }))
        .await
        .expect("ttl write should succeed");
        node.client_write(RaftRequest::Apply(Operation::AdvanceTime {
            write_time: 1_500,
        }))
        .await
        .expect("time advance should succeed");
        node.shutdown().await.expect("initial node should stop");

        let peers = Arc::new(Mutex::new(BTreeMap::new()));
        let restarted = new_durable_raft(1, &data_dir, Arc::clone(&peers), None)
            .await
            .expect("restarted node should start");
        timeout(
            Duration::from_secs(3),
            restarted
                .wait(None)
                .applied_index_at_least(Some(3), "ttl state should recover"),
        )
        .await
        .expect("ttl state recovery should finish")
        .expect("ttl state recovery should succeed");
        let state = restarted
            .with_state_machine(|state_machine| {
                Box::pin(async move { state_machine.state().await })
            })
            .await
            .expect("state should be readable");
        assert_eq!(state.logical_time(), 1_500);
        assert_eq!(
            state
                .prepare_request(Request::Command(vec![
                    Bytes::from_static(b"PTTL"),
                    Bytes::from_static(b"restart-ttl-key"),
                ]))
                .unwrap()
                .1,
            Frame::Integer(500)
        );
        restarted
            .shutdown()
            .await
            .expect("restarted node should stop");
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[tokio::test]
    async fn tcp_learner_joins_after_snapshot_purge() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-tcp-learner-snapshot-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 0..4 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("rpc listener should bind");
            let address = listener.local_addr().expect("rpc address should resolve");
            listeners.push(listener);
            nodes.insert(
                (index + 1) as NodeId,
                Node {
                    addr: address.to_string(),
                },
            );
        }
        let initial_nodes = nodes
            .iter()
            .take(3)
            .map(|(id, node)| (*id, node.clone()))
            .collect::<BTreeMap<_, _>>();

        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let raft = if index == 0 {
                new_tcp_raft(1, root.join("node-1"), initial_nodes.clone()).await
            } else if index < 3 {
                new_tcp_raft_joiner(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    initial_nodes.clone(),
                )
                .await
            } else {
                new_tcp_raft_joiner(4, root.join("node-4"), BTreeMap::new()).await
            }
            .expect("tcp raft node should start");
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                        .await
                        .expect("rpc server should stop");
                }),
            ));
            rafts.push(raft);
        }

        initialize_if_pristine(&rafts[0], initial_nodes.clone())
            .await
            .expect("cluster should initialize");
        for raft in &rafts[1..] {
            enable_raft_runtime(raft);
        }
        timeout(
            Duration::from_secs(5),
            rafts[0].wait(None).current_leader(1, "node 1 should lead"),
        )
        .await
        .expect("leader election should finish")
        .expect("leader election should succeed");

        for index in 0..96_u16 {
            timeout(Duration::from_secs(5), async {
                loop {
                    match rafts[0]
                        .client_write(RaftRequest::Apply(Operation::Set {
                            key: Bytes::from(format!("learner-snapshot-key-{index:03}")),
                            value: Bytes::from(format!("learner-snapshot-value-{index:03}")),
                        }))
                        .await
                    {
                        Ok(_) => break,
                        Err(openraft::error::RaftError::APIError(
                            openraft::error::ClientWriteError::ForwardToLeader(_),
                        )) => tokio::time::sleep(Duration::from_millis(10)).await,
                        Err(error) => panic!("snapshot workload write failed: {error}"),
                    }
                }
            })
            .await
            .expect("snapshot workload write should finish");
        }
        timeout(
            Duration::from_secs(10),
            rafts[0].wait(None).metrics(
                |metrics| metrics.snapshot.is_some(),
                "leader should build a snapshot",
            ),
        )
        .await
        .expect("snapshot should be built")
        .expect("snapshot metrics should become available");
        let snapshot_index = rafts[0]
            .wait(None)
            .metrics(
                |metrics| metrics.snapshot.is_some(),
                "leader snapshot index should exist",
            )
            .await
            .expect("leader snapshot metrics should be available")
            .snapshot
            .expect("leader snapshot index should exist")
            .index;
        purge_raft_log(&rafts[0], snapshot_index)
            .await
            .expect("leader log purge should be triggered");

        add_raft_learner(&rafts[0], 4, nodes[&4].clone())
            .await
            .expect("learner should be added after snapshot purge");
        wait_for_raft_replication(&rafts[0], 4)
            .await
            .expect("learner should catch up from snapshot");
        let final_response = timeout(Duration::from_secs(5), async {
            loop {
                match rafts[0]
                    .client_write(RaftRequest::Apply(Operation::Set {
                        key: Bytes::from_static(b"learner-post-snapshot-key"),
                        value: Bytes::from_static(b"learner-post-snapshot-value"),
                    }))
                    .await
                {
                    Ok(response) => break response,
                    Err(openraft::error::RaftError::APIError(
                        openraft::error::ClientWriteError::ForwardToLeader(_),
                    )) => tokio::time::sleep(Duration::from_millis(10)).await,
                    Err(error) => panic!("post-snapshot write failed: {error}"),
                }
            }
        })
        .await
        .expect("post-snapshot write should finish");
        let final_log_index = final_response.log_id.index;
        rafts[3]
            .wait(None)
            .metrics(
                |metrics| {
                    metrics
                        .last_applied
                        .is_some_and(|log_id| log_id.index >= final_log_index)
                },
                "learner should apply snapshot and trailing log",
            )
            .await
            .expect("learner should apply snapshot and trailing log");
        timeout(Duration::from_secs(10), async {
            loop {
                let learner_state = rafts[3]
                    .with_state_machine(|state_machine| {
                        Box::pin(async move { state_machine.state().await })
                    })
                    .await
                    .expect("learner state should be readable");
                if learner_state
                    .snapshot()
                    .get(&Bytes::from_static(b"learner-post-snapshot-key"))
                    == Some(&crate::state_machine::Value::String(Bytes::from_static(
                        b"learner-post-snapshot-value",
                    )))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("learner should apply snapshot state");

        for raft in rafts {
            raft.shutdown().await.expect("raft node should stop");
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).expect("rpc shutdown should send");
            task.await.expect("rpc task should join");
        }
        let _ = std::fs::remove_dir_all(root);
    }

    /// A real v4 snapshot payload (tree-backed sets/hashes, written by the
    /// v0.2.0-era build) must load into current state unchanged: the array
    /// collections serialize byte-identically to the tree layout, so no
    /// version bump or conversion exists to get wrong.
    #[test]
    fn v4_snapshot_fixture_loads_into_current_state() {
        let data = include_bytes!("../tests/fixtures/snapshot-payload-v4.bin");
        let (mut state, pending_operations) =
            decode_raft_snapshot(data).expect("v4 snapshot payload decodes");
        assert!(pending_operations.is_empty());

        assert_eq!(
            state
                .execute_request(request(&[b"GET", b"plain"]))
                .unwrap()
                .1,
            Frame::BulkString(Bytes::from("string-value"))
        );
        let (_, members) = state
            .execute_request(request(&[b"SMEMBERS", b"set-key"]))
            .unwrap();
        let Frame::Set(members) = members else {
            panic!("SMEMBERS must reply with a set");
        };
        let mut names: Vec<&[u8]> = members
            .iter()
            .map(|frame| match frame {
                Frame::BulkString(bytes) => bytes.as_ref(),
                _ => panic!("members must be bulk strings"),
            })
            .collect();
        names.sort_unstable();
        assert_eq!(
            names,
            vec![b"alpha".as_slice(), b"beta".as_slice(), b"gamma".as_slice()]
        );

        // The rebuilt index must serve SPOP immediately on restored state.
        let (_, popped) = state
            .execute_request(request(&[b"SPOP", b"set-key", b"1"]))
            .unwrap();
        assert!(matches!(popped, Frame::Array(ref items) if items.len() == 1));
        assert_eq!(
            state
                .execute_request(request(&[b"SCARD", b"set-key"]))
                .unwrap()
                .1,
            Frame::Integer(2)
        );

        let (_, value) = state
            .execute_request(request(&[b"HGET", b"hash-key", b"field-one"]))
            .unwrap();
        assert_eq!(value, Frame::BulkString(Bytes::from("value-one")));
        // TTL pins both the restored expire_at and logical_time:
        // 4_000_000_000 - 3_999_970_000 = 30_000 ms = 30 s.
        assert_eq!(
            state
                .execute_request(request(&[b"TTL", b"ttl-key"]))
                .unwrap()
                .1,
            Frame::Integer(30)
        );
        // The idempotency cache restored with its entry.
        assert_eq!(
            state
                .execute_request(request(&[b"EXISTS", b"dedup-key"]))
                .unwrap()
                .1,
            Frame::Integer(1)
        );
    }

    #[test]
    fn client_request_ids_carry_the_node_tag() {
        // Two nodes minting in the same millisecond must never produce the
        // same id: the leader dedups replies by it.
        set_request_id_node(1);
        let first: Vec<_> = (0..256).map(|_| new_client_request_id()).collect();
        set_request_id_node(2);
        let second: Vec<_> = (0..256).map(|_| new_client_request_id()).collect();
        set_request_id_node(0);
        assert!(
            first.iter().all(|id| !second.contains(id)),
            "ids from different nodes collided"
        );
        let (left, right) = (
            first.len(),
            first.iter().collect::<std::collections::HashSet<_>>().len(),
        );
        assert_eq!(left, right, "ids from one node must stay unique");
    }

    #[tokio::test]
    async fn single_path_entries_carry_the_leader_clock() {
        let root = std::env::temp_dir().join(format!("alias-single-clock-{}", unique_test_id()));
        let raft = open_single_node(31, &root, "127.0.0.1:1", None, 10_000)
            .await
            .unwrap();
        let run = |name: &'static [u8], arguments: &[&'static [u8]]| {
            let mut request = vec![Bytes::from_static(name)];
            request.extend(
                arguments
                    .iter()
                    .map(|argument| Bytes::from_static(argument)),
            );
            execute_client_request(&raft, Request::Command(request))
        };
        assert_eq!(
            run(b"RPUSH", &[b"probe", b"member"]).await.unwrap(),
            ClientRequestOutcome::Applied(Frame::Integer(1))
        );
        let started = current_time_millis();
        // LPOP is an order-critical write: it takes the single-request path.
        assert_eq!(
            run(b"LPOP", &[b"probe"]).await.unwrap(),
            ClientRequestOutcome::Applied(Frame::bulk_string("member"))
        );
        let clock = raft
            .with_state_machine(|state_machine| {
                Box::pin(async move { state_machine.replicated_clock().await })
            })
            .await
            .unwrap();
        assert!(
            clock >= started,
            "the single-path entry reached apply without its clock: {clock}"
        );
        // A write that changes nothing is answered under the read barrier
        // and spends no log entry.
        assert_eq!(
            run(b"LPOP", &[b"probe"]).await.unwrap(),
            ClientRequestOutcome::Applied(Frame::Null)
        );
        raft.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn failed_base_persist_keeps_coverage_and_queued_operations() {
        let root = std::env::temp_dir().join(format!("alias-snap-fail-{}", unique_test_id()));
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("snapshot.bin");
        // A directory squatting on the temporary path makes every write of
        // the new base fail.
        std::fs::create_dir(path.with_extension("tmp")).unwrap();
        let mut state_machine = MemStateMachine {
            inner: Arc::new(RwLock::new(MemState::default())),
            snapshot_path: Some(path.clone()),
        };
        let first = openraft::LogId::new(<TypeConfig as RaftTypeConfig>::LeaderId::new(1, 1), 1);
        {
            let mut inner = state_machine.inner.write().await;
            inner.state.apply(Operation::Set {
                key: Bytes::from_static(b"key"),
                value: Bytes::from_static(b"value"),
            });
            // Model one operation applied since the last durable delta.
            inner.pending_deltas.push(Operation::Set {
                key: Bytes::from_static(b"key"),
                value: Bytes::from_static(b"value"),
            });
            inner.last_applied = Some(first);
        }
        assert!(state_machine.build_snapshot().await.is_err());
        {
            let inner = state_machine.inner.read().await;
            assert!(
                inner.snapshot.is_none(),
                "coverage must not advance before the base is durable"
            );
            assert_eq!(inner.pending_deltas.len(), 1);
            assert!(inner.snapshot_queue.is_empty());
        }

        std::fs::remove_dir(path.with_extension("tmp")).unwrap();
        let snapshot = state_machine.build_snapshot().await.unwrap();
        assert_eq!(snapshot.meta.last_log_id, Some(first));
        {
            let inner = state_machine.inner.read().await;
            assert!(inner.pending_deltas.is_empty());
            assert_eq!(inner.snapshot.as_ref().unwrap().last_log_id, Some(first));
        }
        // A fresh process reads the same coverage from disk.
        let mut reopened = MemStateMachine::persistent(&path).unwrap();
        let current = reopened
            .get_current_snapshot()
            .await
            .unwrap()
            .expect("coverage should be durable");
        assert_eq!(current.meta.last_log_id, Some(first));
        let _ = std::fs::remove_dir_all(root);
    }

    // Random input with a seed, so a failure repeats, in the places where
    // bytes from another node become things: raft rpc frames and the
    // snapshot blob. Whatever the bytes, a decoder answers with a value or
    // an error; what was encoded whole comes back the same; and a byte
    // changed anywhere in a snapshot blob is refused.

    fn random_bytes(rng: &mut fastrand::Rng, longest: usize) -> Vec<u8> {
        (0..rng.usize(0..longest)).map(|_| rng.u8(..)).collect()
    }

    /// `bytes` with one byte changed, dropped or added.
    fn knocked(bytes: &[u8], rng: &mut fastrand::Rng) -> Vec<u8> {
        let mut bytes = bytes.to_vec();
        if !bytes.is_empty() {
            let at = rng.usize(0..bytes.len());
            match rng.u8(0..3) {
                0 => bytes[at] ^= 1 << rng.u8(0..8),
                1 => {
                    bytes.remove(at);
                }
                _ => bytes.insert(at, rng.u8(..)),
            }
        }
        bytes
    }

    /// A batch of commands as a follower really forwards one: any bytes in
    /// the commands.
    fn random_batch(rng: &mut fastrand::Rng) -> NetworkRequest {
        let items = (0..rng.usize(1..6))
            .map(|_| {
                let arguments = (0..rng.usize(1..5))
                    .map(|_| Bytes::from(random_bytes(rng, 40)))
                    .collect();
                (new_client_request_id(), Request::Command(arguments))
            })
            .collect();
        NetworkRequest::ClientBatch { items }
    }

    #[test]
    fn random_bytes_only_ever_decode_into_an_error_or_a_message() {
        let mut rng = fastrand::Rng::with_seed(0xa7c);
        for _ in 0..20_000 {
            let payload = if !rng.bool() {
                random_bytes(&mut rng, 300)
            } else {
                let whole = bincode::serialize(&random_batch(&mut rng)).unwrap();
                if rng.bool() {
                    whole
                } else {
                    knocked(&whole, &mut rng)
                }
            };
            // No panic is the point: an error or a message, never a crash.
            let _ = decode_raft_rpc_frame::<NetworkRequest>(&payload);
        }
        // What was encoded whole comes back as the same bytes.
        for _ in 0..2_000 {
            let payload = bincode::serialize(&random_batch(&mut rng)).unwrap();
            let message: NetworkRequest = decode_raft_rpc_frame(&payload).unwrap();
            assert_eq!(bincode::serialize(&message).unwrap(), payload);
        }
    }

    #[tokio::test]
    async fn a_frame_is_read_whole_or_not_at_all() {
        let mut rng = fastrand::Rng::with_seed(0xf4a3);
        for _ in 0..300 {
            let wire = encode_raft_rpc_frame(&random_batch(&mut rng)).unwrap();
            let mut stream = std::io::Cursor::new(wire.clone());
            let read: Option<NetworkRequest> = read_network_message(&mut stream).await.unwrap();
            assert_eq!(
                bincode::serialize(&read.unwrap()).unwrap(),
                wire[4..],
                "the message, whole"
            );
            let ended: Option<NetworkRequest> = read_network_message(&mut stream).await.unwrap();
            assert!(ended.is_none(), "then the end of the session");
            // Any cut of it is an error or the end of a session, never part
            // of a message.
            for _ in 0..8 {
                let cut = rng.usize(0..wire.len());
                let mut stream = std::io::Cursor::new(wire[..cut].to_vec());
                let read: Option<NetworkRequest> =
                    read_network_message(&mut stream).await.unwrap_or(None);
                assert!(
                    read.is_none(),
                    "{cut} of {} bytes came back as a message",
                    wire.len()
                );
            }
        }
        let mut stream = std::io::Cursor::new(Vec::new());
        let nothing: Option<NetworkRequest> = read_network_message(&mut stream).await.unwrap();
        assert!(nothing.is_none());
        let past_the_maximum = (NETWORK_MAX_FRAME as u32 + 1).to_be_bytes();
        let mut stream = std::io::Cursor::new(past_the_maximum.to_vec());
        assert!(
            read_network_message::<NetworkRequest>(&mut stream)
                .await
                .is_err()
        );
        for _ in 0..5_000 {
            let mut stream = std::io::Cursor::new(random_bytes(&mut rng, 200));
            let _ = read_network_message::<NetworkRequest>(&mut stream).await;
        }
    }

    /// `payload`, and `after` it, in the checksummed envelope a leader
    /// sends, put together the way `build_snapshot_envelope` does.
    fn envelope(payload: &[u8], after: &[u8]) -> Vec<u8> {
        let mut blob = Vec::new();
        blob.extend_from_slice(&RAFT_SNAPSHOT_ENVELOPE_MAGIC);
        blob.extend_from_slice(&RAFT_SNAPSHOT_ENVELOPE_VERSION.to_le_bytes());
        blob.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        blob.extend_from_slice(payload);
        blob.extend_from_slice(after);
        let checksum = snapshot_checksum(&blob);
        blob.extend_from_slice(&checksum.to_le_bytes());
        blob
    }

    /// The base of a snapshot as it lies in the file: the state, and the
    /// log position and membership it reached.
    fn stored_of(state: &StateMachine) -> Vec<u8> {
        bincode::serialize(&StoredSnapshot {
            data: encode_raft_snapshot(state, Vec::new()).unwrap(),
            last_log_id: None,
            membership: StoredMembership::default(),
        })
        .unwrap()
    }

    fn held(state: &StateMachine) -> Vec<(Bytes, crate::state_machine::Value)> {
        let mut held: Vec<_> = state.snapshot().into_iter().collect();
        held.sort_by(|(one, _), (other, _)| one.cmp(other));
        held
    }

    fn setting(key: &'static [u8], value: &'static [u8]) -> Operation {
        Operation::Set {
            key: Bytes::from_static(key),
            value: Bytes::from_static(value),
        }
    }

    fn state_with_a_few_things() -> StateMachine {
        let mut state = StateMachine::default();
        for (key, value) in [("one", "first"), ("two", "second"), ("three", "third")] {
            state.apply(setting(key.as_bytes(), value.as_bytes()));
        }
        state
    }

    #[test]
    fn a_snapshot_blob_reads_back_and_a_byte_changed_anywhere_is_refused() {
        let state = state_with_a_few_things();
        let stored = stored_of(&state);
        // What a node had before the envelope: still loads.
        let (old, pending) =
            decode_snapshot_blob(&encode_raft_snapshot(&state, Vec::new()).unwrap()).unwrap();
        assert!(pending.is_empty());
        assert_eq!(held(&old), held(&state));

        let base = envelope(&stored, &[]);
        let (back, pending) = decode_snapshot_blob(&base).unwrap();
        assert!(pending.is_empty());
        assert_eq!(held(&back), held(&state));

        // A base and the delta records after it: everything comes back.
        let delta = DeltaSegment {
            version: RAFT_DELTA_FILE_VERSION,
            last_log_id: None,
            membership: StoredMembership::default(),
            operations: vec![
                setting(b"four", b"fourth"),
                setting(b"one", "once more".as_bytes()),
            ],
        };
        let record = encode_delta_record(&delta).unwrap();
        let whole = envelope(&stored, &[record.clone(), record].concat());
        let (back, _) = decode_snapshot_blob(&whole).unwrap();
        let mut expected = state.clone();
        expected.apply(setting(b"four", b"fourth"));
        expected.apply(setting(b"one", b"once more"));
        expected.apply(setting(b"four", b"fourth"));
        expected.apply(setting(b"one", b"once more"));
        assert_eq!(held(&back), held(&expected));

        // A byte changed anywhere, or the end missing, is refused.
        for blob in [&base, &whole] {
            for at in 0..blob.len() {
                let mut changed = blob.clone();
                changed[at] ^= 0x80;
                assert!(
                    decode_snapshot_blob(&changed).is_err(),
                    "byte {at} of {}",
                    blob.len()
                );
            }
            for cut in 0..blob.len() {
                assert!(
                    decode_snapshot_blob(&blob[..cut]).is_err(),
                    "{cut} of {} bytes",
                    blob.len()
                );
            }
        }

        let mut rng = fastrand::Rng::with_seed(0x5aab);
        for _ in 0..20_000 {
            let _ = decode_snapshot_blob(&random_bytes(&mut rng, 600));
        }
        // The envelope sound around what it carries: it says the bytes came
        // as they were sent. A delta record with a byte changed, dropped or
        // added is still refused, and whatever became of the base is an
        // answer or an error, never a crash.
        let sound = encode_delta_record(&delta).unwrap();
        assert!(decode_snapshot_blob(&envelope(&sound, &sound)).is_err());
        for _ in 0..2_000 {
            let changed = knocked(&sound, &mut rng);
            assert!(decode_snapshot_blob(&envelope(&stored, &changed)).is_err());
        }
        for _ in 0..20_000 {
            let changed = knocked(&stored, &mut rng);
            let _ = decode_snapshot_blob(&envelope(&changed, &sound));
        }
    }

    #[tokio::test]
    async fn a_script_that_left_whole_is_not_sent_twice() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let address = listener.local_addr().expect("address").to_string();
        let pooled = TcpStream::connect(&address).await.expect("connection");
        let (peer, _) = listener.accept().await.expect("peer should accept");
        keep_connection(&address, false, Box::pin(pooled));
        // The peer takes the script and closes. It would take another.
        let taking = tokio::spawn(async move {
            let mut peer = peer;
            let first: Option<NetworkRequest> = read_network_message(&mut peer).await.unwrap();
            assert!(matches!(first, Some(NetworkRequest::Script(_))));
            drop(peer);
            timeout(Duration::from_millis(300), listener.accept())
                .await
                .is_err()
        });
        let plan = crate::lua::ScriptPlan {
            request_id: 1,
            steps: Vec::new(),
            multi: false,
            proto: 2,
            watch_expectations: Vec::new(),
        };
        send_script_request(&address, plan, None)
            .await
            .expect_err("nobody answered");
        assert!(taking.await.unwrap(), "the script went out again");
    }

    #[tokio::test]
    async fn a_request_that_left_whole_is_never_said_to_be_refused() {
        // A peer that takes a request, answers nothing and is gone for good,
        // on a connection that waited in the pool.
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener should bind");
        let address = listener.local_addr().expect("address").to_string();
        let pooled = TcpStream::connect(&address)
            .await
            .expect("pooled connection should connect");
        let (peer, _) = listener.accept().await.expect("peer should accept");
        keep_connection(&address, false, Box::pin(pooled));
        let gone = tokio::spawn(async move {
            let (mut reader, _) = peer.into_split();
            let mut header = [0_u8; 4];
            reader.read_exact(&mut header).await.unwrap();
            let mut taken = vec![0_u8; u32::from_be_bytes(header) as usize];
            reader.read_exact(&mut taken).await.unwrap();
            drop(reader);
            drop(listener);
            taken
        });
        let error = send_rpc(
            &address,
            NetworkRequest::Reads(Vec::new()),
            &RPCOption::new(Duration::from_secs(2)),
            None,
        )
        .await
        .expect_err("nobody answered");
        let taken = gone.await.unwrap();
        assert_eq!(
            taken,
            bincode::serialize(&NetworkRequest::Reads(Vec::new())).unwrap()
        );
        let said = error.to_string();
        assert!(said.contains("closed before a response"), "{said}");
        assert!(
            !said.contains("refused"),
            "{said}: the request was taken, so it may have been done"
        );
    }

    #[tokio::test]
    async fn a_write_that_left_and_got_no_answer_is_not_said_to_be_undone() {
        let root = std::env::temp_dir().join(format!(
            "alias-cache-script-commit-unanswered-{}-{}",
            std::process::id(),
            unique_test_id()
        ));
        let control = TcpNetworkControl::default();
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 0..3 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("rpc listener should bind");
            let address = listener.local_addr().expect("rpc address should resolve");
            listeners.push(listener);
            nodes.insert(
                (index + 1) as NodeId,
                Node {
                    addr: address.to_string(),
                },
            );
        }
        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let raft = if index == 0 {
                new_tcp_raft_with_control(1, root.join("node-1"), nodes.clone(), control.clone())
                    .await
            } else {
                new_tcp_raft_joiner_with_control(
                    (index + 1) as NodeId,
                    root.join(format!("node-{}", index + 1)),
                    nodes.clone(),
                    control.clone(),
                )
                .await
            }
            .expect("tcp raft node should start");
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, rpc_raft, shutdown_rx)
                        .await
                        .expect("rpc server should stop");
                }),
            ));
            rafts.push(raft);
        }
        initialize_if_pristine(&rafts[0], nodes.clone())
            .await
            .expect("cluster should initialize");
        for raft in &rafts[1..] {
            enable_raft_runtime(raft);
        }
        timeout(
            Duration::from_secs(5),
            rafts[0].wait(None).current_leader(1, "node 1 should lead"),
        )
        .await
        .expect("initial leader election should finish")
        .expect("initial leader election should succeed");

        // Node 1 leads, and its way out is cut: what it appends from here
        // reaches nobody. The other two elect between themselves, and what
        // node 1 appended is cut off its log again.
        // A leader takes writes once a quorum has answered it.
        timeout(Duration::from_secs(5), async {
            loop {
                let answered = rafts[0]
                    .as_leader()
                    .ok()
                    .and_then(|leader| leader.last_quorum_acked());
                if answered.is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a quorum should answer the leader");
        control.block_link(1, 2).await;
        control.block_link(1, 3).await;
        let mut view = ScriptView::open(&rafts[0], current_time_millis())
            .await
            .expect("view should open");
        view.load(&[Bytes::from_static(b"script-key")]).await;
        view.execute(&Request::Command(vec![
            Bytes::from_static(b"SET"),
            Bytes::from_static(b"script-key"),
            Bytes::from_static(b"from the script"),
        ]))
        .expect("the script's write should run on the view");
        // Every way a write has into the log. By the time they fail node 1
        // may know who leads now, and still must not send the client there:
        // for all it knows the write is done.
        let set = || {
            Request::Command(vec![
                Bytes::from_static(b"SET"),
                Bytes::from_static(b"script-key"),
                Bytes::from_static(b"from a client"),
            ])
        };
        let batch = vec![(new_client_request_id(), set())];
        let (commit, single, batch, transaction) = timeout(Duration::from_secs(10), async {
            tokio::join!(
                commit_view(&rafts[0], &mut view, Vec::new()),
                execute_client_request(&rafts[0], set()),
                execute_client_batch_request_with_ids(&rafts[0], batch),
                execute_transaction_request(&rafts[0], vec![set()]),
            )
        })
        .await
        .expect("the writes should be answered");
        let commit = commit.expect_err("a commit nobody answered is not a commit");
        for outcome in [single.map(drop), batch.map(drop), transaction.map(drop)] {
            assert_eq!(outcome, Err(LEADER_CHANGED_BEFORE_ANSWERED.to_string()));
        }
        assert_eq!(commit, LEADER_CHANGED_BEFORE_ANSWERED);

        let leader = timeout(Duration::from_secs(8), async {
            loop {
                let second = rafts[1].current_leader().await;
                let third = rafts[2].current_leader().await;
                if second == third && matches!(second, Some(2 | 3)) {
                    break second.expect("a leader should be known");
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the other two should elect");
        let leader_raft = &rafts[usize::try_from(leader).expect("leader id") - 1];
        leader_raft
            .wait(None)
            .current_leader(leader, "the new leader should settle")
            .await
            .expect("the new leader should settle");
        // Not run again anywhere: the cluster never holds what the script
        // wrote.
        let held = execute_client_request(
            leader_raft,
            Request::Command(vec![
                Bytes::from_static(b"GET"),
                Bytes::from_static(b"script-key"),
            ]),
        )
        .await
        .expect("the leader should answer");
        assert_eq!(held, ClientRequestOutcome::Applied(Frame::Null));

        for raft in rafts {
            raft.shutdown().await.expect("raft node should stop");
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).expect("rpc shutdown should send");
            task.await.expect("rpc task should join");
        }
        let _ = std::fs::remove_dir_all(root);
    }
}
