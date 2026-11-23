use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_rustls::TlsConnector;
use tracing::{info, warn};

use crate::config::Config;
use crate::error::{Error, Result};
#[cfg(test)]
use crate::node_state::{NodeState, SharedNodeState};
use crate::protocol::{Decoder, Frame, Request, RespVersion, command_from_frame};
use crate::raft::{
    BatchCommitterHandle, ClientBatchOutcome, ClientRequestOutcome, RaftHandle, client_batch_fits,
    current_time_millis, enable_raft_runtime, execute_client_request_with_id,
    execute_transaction_request_with_id, new_client_request_id,
    new_tcp_raft_for_server_with_metrics, open_single_node_with_metrics, run_clock_observer,
    run_expiration_worker, send_client_batch_request_with_ids, send_client_request_with_id,
    send_transaction_request_with_id, serve_raft_rpc_with_tls, split_client_batch_requests,
    wait_for_any_leader, watch_key_versions,
};
use crate::sentinel::{self, SentinelContext};
use crate::state_machine::{
    ClientRequestId, batch_request_has_unique_keys, is_batchable_write, is_replicated_write,
};
use crate::tls::TlsContext;

pub struct Server {
    config: Config,
    shutdown: watch::Receiver<bool>,
}

impl Server {
    pub fn new(config: Config, shutdown: watch::Receiver<bool>) -> Result<Self> {
        config.validate()?;
        Ok(Self { config, shutdown })
    }

    /// Open the local Raft node for the configured topology.
    ///
    /// A single-node deployment initializes itself and waits for its own
    /// leader. In a cluster, exactly one seed node bootstraps membership;
    /// every other voter joins passively and must have its election runtime
    /// enabled so it can win leadership after it catches up.
    async fn open_raft(
        &self,
        tls_connector: Option<tokio_rustls::TlsConnector>,
    ) -> Result<(Arc<RaftHandle>, Arc<crate::raft::LogStoreMetrics>)> {
        let max_memory = self.config.max_memory_non_zero();
        if self.config.cluster_nodes.is_empty() {
            let (raft, metrics) = open_single_node_with_metrics(
                self.config.node_id,
                &self.config.data_dir,
                self.config.raft_addr.to_string(),
                max_memory,
                self.config.snapshot_policy(),
            )
            .await?;
            return Ok((Arc::new(raft), metrics));
        }
        let (raft, metrics) = new_tcp_raft_for_server_with_metrics(
            self.config.node_id,
            &self.config.data_dir,
            self.config.cluster_nodes.clone(),
            self.config.bootstrap,
            tls_connector,
            max_memory,
            self.config.snapshot_policy(),
        )
        .await?;
        if !self.config.bootstrap {
            enable_raft_runtime(&raft);
        }
        Ok((Arc::new(raft), metrics))
    }

    pub async fn run(self) -> Result<()> {
        crate::raft::set_request_id_node(self.config.node_id);
        self.config.ensure_data_dir()?;
        let tls_context = TlsContext::load(&self.config)?;
        let client_tls_acceptor = tls_context.client_acceptor();
        let raft_tls_acceptor = tls_context.replication_acceptor();
        let tls_connector = tls_context.replication_connector();
        let listener = TcpListener::bind(self.config.client_addr)
            .await
            .map_err(|source| Error::io("bind client listener", source))?;
        info!(addr = %self.config.client_addr, node_id = self.config.node_id, "client listener started");

        let raft_listener = TcpListener::bind(self.config.raft_addr)
            .await
            .map_err(|source| Error::io("bind raft listener", source))?;
        let (raft, log_store_metrics) = self.open_raft(tls_connector.clone()).await?;
        let shutdown = Arc::new(self.shutdown);
        let raft_shutdown = shutdown.as_ref().clone();
        let rpc_raft = raft.clone();
        tokio::spawn(async move {
            if let Err(error) = serve_raft_rpc_with_tls(
                raft_listener,
                (*rpc_raft).clone(),
                raft_shutdown,
                raft_tls_acceptor,
            )
            .await
            {
                warn!(%error, "raft rpc listener failed");
            }
        });
        let time_worker_raft = raft.clone();
        let time_worker_shutdown = shutdown.as_ref().clone();
        tokio::spawn(async move {
            run_clock_observer(
                time_worker_raft,
                time_worker_shutdown,
                std::time::Duration::from_millis(200),
            )
            .await;
        });
        let expiration_worker_raft = raft.clone();
        let expiration_worker_shutdown = shutdown.as_ref().clone();
        let node_id = self.config.node_id;
        let sentinel_context = SentinelContext::from_config(&self.config);
        let mut stats = crate::info::StatsContext::new(
            &self.config.data_dir,
            self.config.max_connections,
            self.config.max_memory_non_zero(),
        );
        stats.log_store_metrics = log_store_metrics;
        let live_connections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        tokio::spawn(async move {
            run_expiration_worker(
                expiration_worker_raft,
                node_id,
                expiration_worker_shutdown,
                std::time::Duration::from_secs(1),
            )
            .await;
        });
        // One coalescing committer per node: every connection's batch joins
        // whatever is already queued, so raft appends grow with load instead
        // of connection count.
        let batch_committer = BatchCommitterHandle::spawn((*raft).clone());
        if !self.config.cluster_nodes.is_empty() {
            wait_for_any_leader(&raft).await?;
        }
        loop {
            tokio::select! {
                result = listener.accept() => {
                    let (stream, peer) = result
                        .map_err(|source| Error::io("accept client connection", source))?;
                    // Small RESP replies must not wait on Nagle + delayed-ACK
                    // (worth tens of ms per exchange on interactive workloads).
                    stream.set_nodelay(true).map_err(|source| {
                        Error::io("enable TCP_NODELAY on client connection", source)
                    })?;
                    let child_shutdown = shutdown.clone();
                    let limits = self.config.protocol_limits();
                    let child_raft = raft.clone();
                    let sentinel_context = sentinel_context.clone();
                    let password = self.config.password.clone();
                    let tls_acceptor = client_tls_acceptor.clone();
                    let tls_connector = tls_connector.clone();
                    let connection_stats = stats.clone();
                    let connection_committer = batch_committer.clone();
                    let max_connections = self.config.max_connections as usize;
                    let live_connections = Arc::clone(&live_connections);
                    tokio::spawn(async move {
                        // Connection cap: a rejected peer gets the Redis
                        // error reply and an immediate close.
                        if max_connections > 0
                            && live_connections.load(std::sync::atomic::Ordering::SeqCst)
                                >= max_connections
                        {
                            warn!(%peer, limit = max_connections, "rejecting client connection");
                            let mut rejected = stream;
                            let _ = rejected
                                .write_all(b"-ERR max number of clients reached\r\n")
                                .await;
                            let _ = rejected.shutdown().await;
                            return;
                        }
                        live_connections.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let result = match tls_acceptor {
                            Some(acceptor) => match acceptor.accept(stream).await {
                                Ok(stream) => {
                                    handle_raft_connection(
                                        stream,
                                        child_shutdown,
                                        child_raft,
                                        limits,
                                        sentinel_context,
                                        password,
                                        tls_connector.clone(),
                                        connection_stats.clone(),
                                        connection_committer.clone(),
                                    )
                                    .await
                                }
                                Err(error) => Err(Error::server(format!(
                                    "TLS client handshake failed: {error}"
                                ))),
                            },
                            None => {
                                handle_raft_connection(
                                    stream,
                                    child_shutdown,
                                    child_raft,
                                    limits,
                                    sentinel_context,
                                    password,
                                    tls_connector.clone(),
                                    connection_stats,
                                    connection_committer,
                                )
                                .await
                            }
                        };
                        if let Err(error) = result {
                            warn!(%peer, %error, "client connection failed");
                        }
                        live_connections.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                    });
                }
                result = wait_for_shutdown(shutdown.clone()) => {
                    result?;
                    info!("client listener stopped");
                    raft.shutdown()
                        .await
                        .map_err(|error| Error::server(format!("shutdown raft node: {error}")))?;
                    return Ok(());
                }
            }
        }
    }
}

async fn wait_for_shutdown(shutdown: Arc<watch::Receiver<bool>>) -> Result<()> {
    let mut receiver = shutdown.as_ref().clone();
    receiver
        .wait_for(|value| *value)
        .await
        .map(|_| ())
        .map_err(|_| Error::server("shutdown signal was closed"))
}

#[cfg(test)]
async fn handle_connection(
    mut stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send,
    shutdown: Arc<watch::Receiver<bool>>,
    node_state: SharedNodeState,
    limits: crate::protocol::ProtocolLimits,
    password: Option<Bytes>,
) -> Result<()> {
    let mut decoder = Decoder::new(limits);
    let mut resp_version = RespVersion::Resp2;
    let mut authenticated = password.is_none();
    let mut input = [0_u8; 8 * 1024];
    loop {
        tokio::select! {
            result = stream.read(&mut input) => {
                let read = result.map_err(|source| Error::io("read client request", source))?;
                if read == 0 {
                    return Ok(());
                }
                let frames = match decoder.push(&input[..read]) {
                    Ok(frames) => frames,
                    Err(error) => {
                        write_frame(
                            &mut stream,
                            crate::protocol::error_frame(&error),
                            resp_version,
                        )
                        .await?;
                        return Err(error);
                    }
                };
                for frame in frames {
                    let response = match command_from_frame(frame) {
                        Ok(request) => {
                            if let Some(response) = connection_command(
                                &request,
                                &mut resp_version,
                                &mut authenticated,
                                password.as_deref(),
                            ) {
                                response
                            } else {
                                let mut state = node_state.lock().await;
                                match state.execute(request) {
                                    Ok(response) => response,
                                    Err(error) => crate::protocol::error_frame(error),
                                }
                            }
                        }
                        Err(error) => crate::protocol::error_frame(error),
                    };
                    write_frame(&mut stream, response, resp_version).await?;
                }
            }
            result = wait_for_shutdown(shutdown.clone()) => {
                result?;
                stream.shutdown().await
                    .map_err(|source| Error::io("close client connection", source))?;
                return Ok(());
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_raft_connection(
    mut stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send,
    shutdown: Arc<watch::Receiver<bool>>,
    raft: Arc<RaftHandle>,
    limits: crate::protocol::ProtocolLimits,
    sentinel_context: SentinelContext,
    password: Option<Bytes>,
    tls_connector: Option<TlsConnector>,
    stats: crate::info::StatsContext,
    batch_committer: BatchCommitterHandle,
) -> Result<()> {
    let mut decoder = Decoder::new(limits);
    let mut input = [0_u8; 8 * 1024];
    let mut transaction: Option<TransactionState> = None;
    let mut watched: BTreeMap<Bytes, Option<u64>> = BTreeMap::new();
    let mut resp_version = RespVersion::Resp2;
    let mut authenticated = password.is_none();
    loop {
        tokio::select! {
            result = stream.read(&mut input) => {
                let read = result.map_err(|source| Error::io("read client request", source))?;
                if read == 0 {
                    return Ok(());
                }
                let frames = match decoder.push(&input[..read]) {
                    Ok(frames) => frames,
                    Err(error) => {
                        write_frame(
                            &mut stream,
                            crate::protocol::error_frame(&error),
                            resp_version,
                        )
                        .await?;
                        return Err(error);
                    }
                };
                // A segment of pure state-machine commands is a pipeline:
                // submit them concurrently so one fsync batch covers the whole
                // segment, then write replies back in request order. Segments
                // with transaction or connection state stay strictly ordered.
                let mut parsed: Vec<_> = frames.into_iter().map(command_from_frame).collect();
                // QUIT answers +OK and closes the connection; nothing
                // queued behind it in the same segment runs.
                let quit = parsed
                    .iter()
                    .position(|result| {
                        matches!(
                            result,
                            Ok(crate::protocol::Request::Command(arguments))
                                if arguments.len() == 1 && arguments[0].as_ref() == b"QUIT"
                        )
                    })
                    .is_some_and(|index| {
                        parsed.truncate(index + 1);
                        true
                    });
                // An unauthenticated connection always takes the ordered
                // path: that is where the NOAUTH gate lives.
                let parallel = transaction.is_none()
                    && (password.is_none() || authenticated)
                    && parsed.iter().all(|result| {
                        matches!(result, Ok(request) if is_pipeline_safe(request))
                });
                // Replies encode into one per-segment buffer and flush with a
                // single write; each frame encodes with the RESP version
                // current at its production point.
                let mut output = BytesMut::new();
                if parallel {
                    // The segment splits into alternating stages: runs of
                    // batchable writes commit as one coalesced batch; a read
                    // run starts only after the preceding write run has
                    // committed (read-your-pipeline-writes), but the reads
                    // INSIDE a run are independent of each other and execute
                    // concurrently — one lease barrier each, no per-read
                    // serialization. Replies are written FIFO either way.
                    enum Stage {
                        Batch(Vec<Request>),
                        Single(Request),
                        ReadRun(Vec<Request>),
                    }
                    let mut stages: Vec<Stage> = Vec::new();
                    for result in parsed {
                        let Ok(request) = result else { continue };
                        let command = request.command_name();
                        if is_batchable_write(command, &request)
                            && batch_request_has_unique_keys(command, &request)
                        {
                            match stages.last_mut() {
                                Some(Stage::Batch(batch)) => batch.push(request),
                                _ => stages.push(Stage::Batch(vec![request])),
                            }
                            continue;
                        }
                        if is_replicated_write(command) {
                            // Order-critical writes (duplicate keys, oversized
                            // payloads) commit one at a time.
                            stages.push(Stage::Single(request));
                            continue;
                        }
                        match stages.last_mut() {
                            Some(Stage::ReadRun(run)) => run.push(request),
                            _ => stages.push(Stage::ReadRun(vec![request])),
                        }
                    }

                    for stage in stages {
                        match stage {
                            Stage::Batch(batch) => {
                                for response in execute_client_batch_with_tls(
                                    &raft,
                                    batch,
                                    &batch_committer,
                                    tls_connector.clone(),
                                )
                                .await
                                {
                                    buffer_response(
                                        &mut stream,
                                        &mut output,
                                        &response,
                                        resp_version,
                                    )
                                    .await?;
                                }
                            }
                            Stage::Single(request) => {
                                let response = execute_client_command_with_tls(
                                    &raft,
                                    request,
                                    tls_connector.clone(),
                                )
                                .await;
                                buffer_response(&mut stream, &mut output, &response, resp_version)
                                    .await?;
                            }
                            Stage::ReadRun(run) => {
                                let replies =
                                    execute_read_run_with_tls(&raft, run, tls_connector.clone())
                                        .await?;
                                for response in replies {
                                    buffer_response(
                                        &mut stream,
                                        &mut output,
                                        &response,
                                        resp_version,
                                    )
                                    .await?;
                                }
                            }
                        }
                    }
                    flush_buffered(&mut stream, &mut output).await?;
                    continue;
                }
                for parsed in parsed {
                    let response = match parsed {
                        Ok(request) => {
                            handle_transaction_command(
                                &raft,
                                &mut transaction,
                                &mut watched,
                                request,
                                &sentinel_context,
                                &stats,
                                &mut resp_version,
                                &mut authenticated,
                                password.as_deref(),
                                tls_connector.clone(),
                            )
                            .await
                        }
                        Err(error) => crate::protocol::error_frame(error),
                    };
                    buffer_response(&mut stream, &mut output, &response, resp_version).await?;
                }
                flush_buffered(&mut stream, &mut output).await?;
                if quit {
                    stream.shutdown().await.map_err(|source| {
                        Error::io("close client connection", source)
                    })?;
                    return Ok(());
                }
            }
            result = wait_for_shutdown(shutdown.clone()) => {
                result?;
                stream.shutdown().await
                    .map_err(|source| Error::io("close client connection", source))?;
                return Ok(());
            }
        }
    }
}

/// Whether a request can be submitted without observing connection state.
///
/// Pipeline-safe commands depend only on the replicated state machine (or a
/// ReadIndex barrier), so their execution order across a segment is free;
/// replies are still written back in request order. Anything that touches
/// transaction state, connection state, or local-only reporting must run in
/// the ordered path.
fn is_pipeline_safe(request: &crate::protocol::Request) -> bool {
    let crate::protocol::Request::Command(arguments) = request;
    let Some(command) = arguments.first() else {
        return false;
    };
    !ORDERED_COMMAND_NAMES
        .iter()
        .any(|name| command.eq_ignore_ascii_case(name))
        && !connection_command_names()
            .iter()
            .any(|name| command.eq_ignore_ascii_case(name))
}

/// Commands that need transaction state or the ordered path's handlers.
const ORDERED_COMMAND_NAMES: &[&[u8]] = &[
    b"MULTI",
    b"EXEC",
    b"DISCARD",
    b"WATCH",
    b"UNWATCH",
    b"SENTINEL",
    b"INFO",
    // Lua executes on the leader through the ordered path's handler;
    // the parallel staging has no branch for it.
    b"EVAL",
    b"EVALSHA",
    b"SCRIPT",
];

/// Connection-level command names that must stay on the ordered path.
const fn connection_command_names() -> &'static [&'static [u8]; 7] {
    &[
        b"HELLO", b"AUTH", b"QUIT", b"SELECT", b"PING", b"ECHO", b"CONFIG",
    ]
}

/// Connection-level commands that never touch the replicated state machine.
///
/// PING and ECHO observe no state, so any node answers them locally without
/// leader redirection; a follower must stay usable as a liveness endpoint.
fn connection_command(
    request: &crate::protocol::Request,
    resp_version: &mut RespVersion,
    authenticated: &mut bool,
    configured_password: Option<&[u8]>,
) -> Option<Frame> {
    let crate::protocol::Request::Command(arguments) = request;
    let command = arguments.first()?;
    if command.eq_ignore_ascii_case(b"HELLO") {
        return Some(hello_command(
            arguments,
            resp_version,
            authenticated,
            configured_password,
        ));
    }
    if command.eq_ignore_ascii_case(b"AUTH") {
        return Some(auth_command(arguments, authenticated, configured_password));
    }
    if command.eq_ignore_ascii_case(b"QUIT") {
        return Some(match arguments.len() {
            1 => Frame::simple_string("OK"),
            _ => Frame::error("ERR wrong number of arguments for 'quit' command"),
        });
    }
    if configured_password.is_some() && !*authenticated {
        return Some(Frame::error("NOAUTH Authentication required."));
    }
    if command.eq_ignore_ascii_case(b"SELECT") {
        // The store is deliberately single-database; only index 0 exists.
        return Some(match arguments.len() {
            2 if arguments[1].as_ref() == b"0" => Frame::simple_string("OK"),
            _ => Frame::error("ERR DB index is out of range"),
        });
    }
    if command.eq_ignore_ascii_case(b"PING") {
        return Some(match arguments.len() {
            1 => Frame::simple_string("PONG"),
            2 => Frame::bulk_string(arguments[1].clone()),
            _ => Frame::error("ERR wrong number of arguments for 'ping' command"),
        });
    }
    if command.eq_ignore_ascii_case(b"ECHO") {
        return Some(match arguments.len() {
            2 => Frame::bulk_string(arguments[1].clone()),
            _ => Frame::error("ERR wrong number of arguments for 'echo' command"),
        });
    }
    if command.eq_ignore_ascii_case(b"CONFIG") {
        return Some(config_command(arguments));
    }
    None
}

/// Read-only CONFIG subset used by Redis-compatible clients and benchmarks.
///
/// Persistence is always through the Raft WAL; snapshots are controlled by
/// `--snapshot-policy`, not Redis RDB save intervals.
fn config_command(arguments: &[Bytes]) -> Frame {
    let [_, subcommand, pattern] = arguments else {
        return Frame::error("ERR wrong number of arguments for 'config|get' command");
    };
    if !subcommand.eq_ignore_ascii_case(b"GET") {
        return Frame::error("ERR CONFIG only supports the read-only GET subcommand");
    }

    let settings: [(&[u8], &[u8]); 2] = [(b"save", b""), (b"appendonly", b"no")];
    let mut response = Vec::with_capacity(settings.len() * 2);
    for (name, value) in settings {
        if pattern.as_ref() == b"*" || pattern.eq_ignore_ascii_case(name) {
            response.push(Frame::bulk_string(Bytes::copy_from_slice(name)));
            response.push(Frame::bulk_string(Bytes::copy_from_slice(value)));
        }
    }
    Frame::Array(response)
}

fn auth_command(
    arguments: &[Bytes],
    authenticated: &mut bool,
    configured_password: Option<&[u8]>,
) -> Frame {
    let password = match arguments {
        [command, password] if command.eq_ignore_ascii_case(b"AUTH") => password.as_ref(),
        [command, username, password]
            if command.eq_ignore_ascii_case(b"AUTH")
                && username.eq_ignore_ascii_case(b"default") =>
        {
            password.as_ref()
        }
        [command, _, _] if command.eq_ignore_ascii_case(b"AUTH") => {
            return Frame::error("WRONGPASS invalid username-password pair");
        }
        _ => return Frame::error("ERR wrong number of arguments for 'auth' command"),
    };
    let Some(configured_password) = configured_password else {
        return Frame::error(
            "ERR AUTH <password> called without any password configured for the default user.",
        );
    };
    if password == configured_password {
        *authenticated = true;
        Frame::simple_string("OK")
    } else {
        Frame::error("WRONGPASS invalid username-password pair")
    }
}

fn hello_command(
    arguments: &[Bytes],
    resp_version: &mut RespVersion,
    authenticated: &mut bool,
    configured_password: Option<&[u8]>,
) -> Frame {
    let requested = match arguments.get(1) {
        None => *resp_version,
        Some(value) => match value.as_ref() {
            b"2" => RespVersion::Resp2,
            b"3" => RespVersion::Resp3,
            _ => return Frame::error("NOPROTO unsupported protocol version"),
        },
    };
    let mut index = usize::from(arguments.len() > 1) + 1;
    while index < arguments.len() {
        if arguments[index].eq_ignore_ascii_case(b"SETNAME") {
            if index + 1 >= arguments.len() {
                return Frame::error("ERR syntax error");
            }
            index += 2;
        } else if arguments[index].eq_ignore_ascii_case(b"AUTH") {
            if index + 2 >= arguments.len()
                || !arguments[index + 1].eq_ignore_ascii_case(b"default")
            {
                return Frame::error("WRONGPASS invalid username-password pair");
            }
            let Some(configured_password) = configured_password else {
                return Frame::error("ERR AUTH is not configured");
            };
            if arguments[index + 2].as_ref() != configured_password {
                return Frame::error("WRONGPASS invalid username-password pair");
            }
            *authenticated = true;
            index += 3;
        } else {
            return Frame::error("ERR Syntax error");
        }
    }
    if configured_password.is_some() && !*authenticated {
        return Frame::error(
            "NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO AUTH <user> <pass> option can be used",
        );
    }
    *resp_version = requested;
    Frame::Map(vec![
        (
            Frame::bulk_string("server"),
            Frame::bulk_string("alias-cache"),
        ),
        (
            Frame::bulk_string("version"),
            Frame::bulk_string(env!("CARGO_PKG_VERSION")),
        ),
        (
            Frame::bulk_string("proto"),
            Frame::Integer(if requested == RespVersion::Resp3 {
                3
            } else {
                2
            }),
        ),
        (Frame::bulk_string("id"), Frame::Integer(0)),
        (Frame::bulk_string("mode"), Frame::bulk_string("standalone")),
        (Frame::bulk_string("role"), Frame::bulk_string("master")),
        (Frame::bulk_string("modules"), Frame::Array(Vec::new())),
    ])
}

/// A connection's MULTI state: the queued commands, and whether one of
/// them was rejected at queue time (EXEC then answers EXECABORT).
#[derive(Default)]
struct TransactionState {
    queue: Vec<crate::protocol::Request>,
    dirty: bool,
}

#[allow(clippy::too_many_arguments)]
async fn handle_transaction_command(
    raft: &RaftHandle,
    transaction: &mut Option<TransactionState>,
    watched: &mut BTreeMap<Bytes, Option<u64>>,
    request: crate::protocol::Request,
    sentinel_context: &SentinelContext,
    stats: &crate::info::StatsContext,
    resp_version: &mut RespVersion,
    authenticated: &mut bool,
    configured_password: Option<&[u8]>,
    tls_connector: Option<TlsConnector>,
) -> Frame {
    let command = match &request {
        crate::protocol::Request::Command(arguments) => {
            arguments.first().map(|argument| argument.as_ref())
        }
    };
    if configured_password.is_some()
        && !*authenticated
        && !command.is_some_and(|command| {
            command.eq_ignore_ascii_case(b"AUTH")
                || command.eq_ignore_ascii_case(b"HELLO")
                || command.eq_ignore_ascii_case(b"QUIT")
        })
    {
        return Frame::error("NOAUTH Authentication required.");
    }
    if transaction.is_none() {
        if let Some(response) =
            connection_command(&request, resp_version, authenticated, configured_password)
        {
            return response;
        }
        if let Some(response) = sentinel::execute(raft, sentinel_context, &request).await {
            return response;
        }
        if let Some(response) = crate::info::execute(raft, stats, &request).await {
            return response;
        }
    }
    let crate::protocol::Request::Command(arguments) = &request;
    let command = arguments.first().map(|argument| argument.as_ref());
    if command.is_some_and(|command| command.eq_ignore_ascii_case(b"MULTI")) {
        if arguments.len() != 1 {
            return Frame::error("ERR wrong number of arguments for 'multi' command");
        }
        if transaction.is_some() {
            return Frame::error("ERR MULTI calls can not be nested");
        }
        *transaction = Some(TransactionState::default());
        return Frame::simple_string("OK");
    }
    if command.is_some_and(|command| command.eq_ignore_ascii_case(b"DISCARD")) {
        if arguments.len() != 1 {
            return Frame::error("ERR wrong number of arguments for 'discard' command");
        }
        if transaction.take().is_none() {
            return Frame::error("ERR DISCARD without MULTI");
        }
        watched.clear();
        return Frame::simple_string("OK");
    }
    if command.is_some_and(|command| command.eq_ignore_ascii_case(b"EXEC")) {
        if arguments.len() != 1 {
            return Frame::error("ERR wrong number of arguments for 'exec' command");
        }
        let Some(transaction) = transaction.take() else {
            return Frame::error("ERR EXEC without MULTI");
        };
        let mut expectations = std::mem::take(watched);
        if transaction.dirty {
            return Frame::error("EXECABORT Transaction discarded because previous errors.");
        }
        // UNWATCH queued inside MULTI drops every WATCH before the CAS
        // check, exactly as it does at top level.
        let unwatches = transaction
            .queue
            .iter()
            .any(|request| request.command_name() == b"UNWATCH");
        if unwatches {
            expectations.clear();
        }
        let requests: Vec<crate::protocol::Request> = transaction
            .queue
            .into_iter()
            .filter(|request| request.command_name() != b"UNWATCH")
            .collect();
        if requests.is_empty() {
            return Frame::Array(Vec::new());
        }
        let expectations = expectations.into_iter().collect();
        return execute_transaction_with_tls(raft, requests, expectations, tls_connector).await;
    }
    if let Some(transaction) = transaction.as_mut() {
        // Queue time: a command that can never run is reported here and
        // dooms the transaction, instead of failing the whole EXEC later.
        if command.is_some_and(|command| command.eq_ignore_ascii_case(b"WATCH")) {
            return Frame::error("ERR WATCH inside MULTI is not allowed");
        }
        if command.is_some_and(|command| {
            command.eq_ignore_ascii_case(b"EVAL")
                || command.eq_ignore_ascii_case(b"EVALSHA")
                || command.eq_ignore_ascii_case(b"SCRIPT")
        }) {
            // Scripts run on the leader before the entry is proposed; they
            // cannot run inside apply like a queued command.
            transaction.dirty = true;
            return Frame::error("ERR script commands are not supported inside MULTI");
        }
        if let Err(message) = crate::state_machine::StateMachine::validate_queued_command(&request)
        {
            transaction.dirty = true;
            return Frame::error(message);
        }
        if transaction.queue.len() >= 1_024 {
            return Frame::error("ERR transaction command limit exceeded");
        }
        transaction.queue.push(request);
        return Frame::simple_string("QUEUED");
    }
    if command.is_some_and(|command| command.eq_ignore_ascii_case(b"UNWATCH")) {
        if arguments.len() != 1 {
            return Frame::error("ERR wrong number of arguments for 'unwatch' command");
        }
        watched.clear();
        return Frame::simple_string("OK");
    }
    if command.is_some_and(|command| command.eq_ignore_ascii_case(b"EVALSHA")) {
        // EVALSHA source lookup is out of scope for the first version; the
        // stable error matches Redis so clients fall back to EVAL.
        return Frame::error("NOSCRIPT No matching script. Please use EVAL.");
    }
    if command.is_some_and(|command| command.eq_ignore_ascii_case(b"SCRIPT")) {
        return Frame::error("ERR SCRIPT is not supported; use EVAL directly");
    }
    if command.is_some_and(|command| command.eq_ignore_ascii_case(b"EVAL")) {
        if arguments.len() < 3 {
            return Frame::error("ERR wrong number of arguments for 'eval' command");
        }
        let (source, keys, args) = match crate::lua::parse_eval_arguments(arguments) {
            Ok(parts) => parts,
            Err(message) => return Frame::error(message),
        };
        return crate::lua::eval_on_leader(raft, source, &keys, &args)
            .await
            .unwrap_or_else(Frame::error);
    }
    if command.is_some_and(|command| command.eq_ignore_ascii_case(b"WATCH")) {
        if arguments.len() < 2 {
            return Frame::error("ERR wrong number of arguments for 'watch' command");
        }
        if transaction.is_some() {
            return Frame::error("ERR WATCH inside MULTI is not allowed");
        }
        let keys: Vec<Bytes> = arguments[1..].to_vec();
        return match watch_key_versions(raft, keys, tls_connector).await {
            Ok(versions) => {
                for (key, version) in versions {
                    watched.insert(key, version);
                }
                Frame::simple_string("OK")
            }
            Err(error) => crate::protocol::error_frame(error),
        };
    }
    execute_client_command_with_tls(raft, request, tls_connector).await
}

async fn execute_transaction_with_tls(
    raft: &RaftHandle,
    requests: Vec<crate::protocol::Request>,
    watch_expectations: Vec<(Bytes, Option<u64>)>,
    tls_connector: Option<TlsConnector>,
) -> Frame {
    let request_id = new_client_request_id();
    match execute_transaction_request_with_id(
        raft,
        request_id,
        requests.clone(),
        watch_expectations.clone(),
    )
    .await
    {
        Ok(ClientRequestOutcome::Applied(response)) => response,
        // The expectations travel with the transaction: on a follower the
        // leader would otherwise run EXEC with no CAS check at all.
        Ok(ClientRequestOutcome::Redirect(address)) => match send_transaction_request_with_id(
            &address,
            request_id,
            requests,
            watch_expectations,
            &openraft::network::RPCOption::new(std::time::Duration::from_secs(1)),
            tls_connector,
        )
        .await
        {
            Ok(response) => response,
            Err(error) => crate::protocol::error_frame(error),
        },
        Err(error) => crate::protocol::error_frame(error),
    }
}

/// Execute a run of pipeline reads under ONE shared lease barrier.
///
/// Reads in a run are independent point reads; a single barrier covers them
/// all, saving (n-1) core round trips per run versus per-read barriers.
/// When the lease timer has lapsed (bursty traffic leaves followers idle),
/// the barrier falls back to the quorum-confirmed ReadIndex round: live
/// leaders keep serving, partitioned leaders fail closed. Follower runs are
/// forwarded to the leader per read, matching the single-read path.
/// Returns one reply frame per read, in request order.
///
/// `XREAD BLOCK` is the one read that may have to wait: it answers a null
/// array at once when nothing is past its cursor, and that is the signal to
/// park the connection until an append wakes it or the timeout runs out.
async fn execute_read_run_with_tls(
    raft: &RaftHandle,
    reads: Vec<crate::protocol::Request>,
    tls_connector: Option<TlsConnector>,
) -> Result<Vec<Frame>> {
    let mut frames = execute_read_run_once(raft, &reads, tls_connector.clone()).await?;
    for (request, frame) in reads.into_iter().zip(&mut frames) {
        if !matches!(frame, Frame::NullArray) {
            continue;
        }
        let Some((block_ms, keys)) = crate::state_machine::StateMachine::xread_block(&request)
        else {
            continue;
        };
        *frame =
            wait_for_stream_entries(raft, request, &keys, block_ms, tls_connector.clone()).await;
    }
    Ok(frames)
}

/// Replace every `$` cursor of an XREAD with the ID of that stream's
/// newest entry. `$` means "only what is added from here on": pinned once,
/// before the first read, the re-reads keep looking past it instead of
/// past whatever is newest at the time.
async fn pin_xread_tails(
    raft: &RaftHandle,
    mut arguments: Vec<bytes::Bytes>,
    tls_connector: Option<TlsConnector>,
) -> Vec<bytes::Bytes> {
    let Some(streams_at) = arguments
        .iter()
        .position(|argument| argument.eq_ignore_ascii_case(b"STREAMS"))
    else {
        return arguments;
    };
    let stream_count = (arguments.len() - streams_at - 1) / 2;
    for stream in 0..stream_count {
        let cursor_at = streams_at + 1 + stream_count + stream;
        if arguments[cursor_at].as_ref() != b"$" {
            continue;
        }
        let newest = execute_client_command_with_tls(
            raft,
            crate::protocol::Request::Command(vec![
                bytes::Bytes::from_static(b"XREVRANGE"),
                arguments[streams_at + 1 + stream].clone(),
                bytes::Bytes::from_static(b"+"),
                bytes::Bytes::from_static(b"-"),
                bytes::Bytes::from_static(b"COUNT"),
                bytes::Bytes::from_static(b"1"),
            ]),
            tls_connector.clone(),
        )
        .await;
        arguments[cursor_at] = match newest {
            Frame::Array(entries) => match entries.first() {
                Some(Frame::Array(pair)) => match &pair[0] {
                    Frame::BulkString(id) => id.clone(),
                    _ => continue,
                },
                // Empty (or drained) stream: everything added later counts.
                _ => bytes::Bytes::from_static(b"0-0"),
            },
            // Unreadable for the XREAD itself to report.
            _ => continue,
        };
    }
    arguments
}

/// `XREAD BLOCK ms`: read again on every append to one of `keys` until
/// there is an answer or `ms` runs out (a null array then; forever when
/// `ms` is 0). Every re-read is a linearizable read of its own. The
/// counters are marked seen before each read, so an append landing
/// between the read and the wait still wakes it.
async fn wait_for_stream_entries(
    raft: &RaftHandle,
    request: crate::protocol::Request,
    keys: &[bytes::Bytes],
    block_ms: u64,
    tls_connector: Option<TlsConnector>,
) -> Frame {
    let request = match request {
        crate::protocol::Request::Command(arguments) => crate::protocol::Request::Command(
            pin_xread_tails(raft, arguments, tls_connector.clone()).await,
        ),
    };
    let deadline =
        tokio::time::Instant::now().checked_add(std::time::Duration::from_millis(block_ms));
    let mut receivers: Vec<watch::Receiver<u64>> =
        keys.iter().map(crate::raft::watch_stream).collect();
    let response = loop {
        for receiver in &mut receivers {
            while receiver.has_changed().unwrap_or(false) {
                let _ = receiver.changed().await;
            }
        }
        match execute_client_command_with_tls(raft, request.clone(), tls_connector.clone()).await {
            Frame::NullArray => {}
            response => break response,
        }
        let woken = futures_util::future::select_all(
            receivers
                .iter_mut()
                .map(|receiver| Box::pin(receiver.changed())),
        );
        match deadline {
            Some(deadline) => match tokio::time::timeout_at(deadline, woken).await {
                Ok(_) => {}
                Err(_) => break Frame::NullArray,
            },
            None => {
                let _ = woken.await;
            }
        }
    };
    // Only once every receiver is gone can the stream's counter be dropped.
    drop(receivers);
    for key in keys {
        crate::raft::unwatch_stream(key);
    }
    response
}

async fn execute_read_run_once(
    raft: &RaftHandle,
    reads: &[crate::protocol::Request],
    tls_connector: Option<TlsConnector>,
) -> Result<Vec<Frame>> {
    let option = openraft::network::RPCOption::new(std::time::Duration::from_secs(1));
    let barrier = match raft
        .ensure_linearizable(openraft::ReadPolicy::LeaseRead)
        .await
    {
        Ok(done) => Ok(done),
        Err(error) => {
            let lease_lapsed_no_leader = error
                .forward_to_leader()
                .is_some_and(|forward| forward.leader_node.is_none());
            if lease_lapsed_no_leader {
                raft.ensure_linearizable(openraft::ReadPolicy::ReadIndex)
                    .await
            } else {
                Err(error)
            }
        }
    };
    if let Err(error) = barrier {
        let mut frames = Vec::with_capacity(reads.len());
        if let Some(forward) = error.forward_to_leader() {
            if let Some(node) = &forward.leader_node {
                for request in reads {
                    let request_id = new_client_request_id();
                    frames.push(
                        send_client_request_with_id(
                            &node.addr,
                            request_id,
                            request.clone(),
                            &option,
                            tls_connector.clone(),
                        )
                        .await
                        .unwrap_or_else(crate::protocol::error_frame),
                    );
                }
                return Ok(frames);
            }
        }
        return Ok(vec![
            Frame::error("ERR raft leader is not known");
            reads.len()
        ]);
    }

    // Barrier established: every read executes against the live state in
    // order. None of them is a replicated write (the stage split guarantees
    // it), so each yields its reply frame directly.
    let write_time = current_time_millis();
    let mut frames = Vec::with_capacity(reads.len());
    for request in reads {
        let request_id = new_client_request_id();
        let probe = request.clone();
        let response = raft
            .with_state_machine(move |state_machine| {
                Box::pin(async move {
                    let (_, response) = state_machine
                        .prepare_request_live(probe, write_time, Some(request_id))
                        .await
                        .map_err(crate::protocol::error_frame)?;
                    Ok::<_, Frame>(response)
                })
            })
            .await
            .map_err(|error| Error::server(format!("raft state machine: {error}")))?;
        match response {
            Ok(response) => frames.push(response),
            Err(error_frame) => frames.push(error_frame),
        }
    }
    Ok(frames)
}

async fn execute_client_command_with_tls(
    raft: &RaftHandle,
    request: crate::protocol::Request,
    tls_connector: Option<TlsConnector>,
) -> Frame {
    let request_id = new_client_request_id();
    match execute_client_request_with_id(raft, request_id, request.clone()).await {
        Ok(ClientRequestOutcome::Applied(response)) => response,
        Ok(ClientRequestOutcome::Redirect(address)) => {
            match send_client_request_with_id(
                &address,
                request_id,
                request,
                &openraft::network::RPCOption::new(std::time::Duration::from_secs(1)),
                tls_connector,
            )
            .await
            {
                Ok(response) => response,
                Err(error) => crate::protocol::error_frame(error),
            }
        }
        Err(error) => crate::protocol::error_frame(error),
    }
}

async fn execute_client_batch_with_tls(
    raft: &RaftHandle,
    requests: Vec<Request>,
    batch_committer: &BatchCommitterHandle,
    tls_connector: Option<TlsConnector>,
) -> Vec<Frame> {
    let mut responses = Vec::with_capacity(requests.len());
    for chunk in split_client_batch_requests(requests) {
        let items: Vec<(ClientRequestId, Request)> = chunk
            .into_iter()
            .map(|request| (new_client_request_id(), request))
            .collect();
        if !client_batch_fits(&items) {
            for (_, request) in items {
                responses.push(
                    execute_client_command_with_tls(raft, request, tls_connector.clone()).await,
                );
            }
            continue;
        }
        responses.extend(
            execute_client_batch_chunk_with_tls(
                raft,
                items,
                batch_committer,
                tls_connector.clone(),
            )
            .await,
        );
    }
    responses
}

async fn execute_client_batch_chunk_with_tls(
    raft: &RaftHandle,
    items: Vec<(crate::state_machine::ClientRequestId, Request)>,
    batch_committer: &BatchCommitterHandle,
    tls_connector: Option<TlsConnector>,
) -> Vec<Frame> {
    let request_count = items.len();
    let option = openraft::network::RPCOption::new(std::time::Duration::from_secs(1));
    match batch_committer.execute(raft, items.clone()).await {
        Ok(ClientBatchOutcome::Applied(responses)) if responses.len() == request_count => responses,
        Ok(ClientBatchOutcome::Applied(responses)) => batch_error_frames(
            request_count,
            format!(
                "ERR client batch response count mismatch: expected {}, got {}",
                request_count,
                responses.len()
            ),
        ),
        Ok(ClientBatchOutcome::Redirect(address)) => {
            match send_client_batch_request_with_ids(&address, items, &option, tls_connector).await
            {
                Ok(ClientBatchOutcome::Applied(responses)) if responses.len() == request_count => {
                    responses
                }
                Ok(ClientBatchOutcome::Applied(responses)) => batch_error_frames(
                    request_count,
                    format!(
                        "ERR client batch response count mismatch: expected {}, got {}",
                        request_count,
                        responses.len()
                    ),
                ),
                Ok(ClientBatchOutcome::Redirect(address)) => {
                    batch_error_frames(request_count, format!("MOVED {address}"))
                }
                Err(error) => batch_error_frames(request_count, format!("ERR {error}")),
            }
        }
        Err(error) => batch_error_frames(request_count, format!("ERR {error}")),
    }
}

fn batch_error_frames(count: usize, message: String) -> Vec<Frame> {
    (0..count).map(|_| Frame::error(message.clone())).collect()
}

/// Per-segment soft cap on buffered reply bytes: a segment of huge replies
/// flushes in chunks instead of buffering without bound.
const MAX_BUFFERED_RESPONSE_BYTES: usize = 32 * 1024 * 1024;

/// Encode one reply into the segment buffer, flushing to the stream once the
/// buffer crosses [`MAX_BUFFERED_RESPONSE_BYTES`].
async fn buffer_response(
    stream: &mut (impl tokio::io::AsyncWrite + Unpin),
    output: &mut BytesMut,
    frame: &Frame,
    resp_version: RespVersion,
) -> Result<()> {
    frame.encode_for(resp_version, output)?;
    if output.len() >= MAX_BUFFERED_RESPONSE_BYTES {
        stream
            .write_all(output)
            .await
            .map_err(|source| Error::io("write client response", source))?;
        output.clear();
    }
    Ok(())
}

/// Write out whatever the segment buffer still holds.
async fn flush_buffered(
    stream: &mut (impl tokio::io::AsyncWrite + Unpin),
    output: &mut BytesMut,
) -> Result<()> {
    if output.is_empty() {
        return Ok(());
    }
    stream
        .write_all(output)
        .await
        .map_err(|source| Error::io("write client response", source))?;
    output.clear();
    Ok(())
}

async fn write_frame(
    stream: &mut (impl tokio::io::AsyncWrite + Unpin),
    frame: Frame,
    resp_version: RespVersion,
) -> Result<()> {
    let mut output = BytesMut::new();
    frame.encode_for(resp_version, &mut output)?;
    stream
        .write_all(&output)
        .await
        .map_err(|source| Error::io("write client response", source))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn lua_commands_stay_on_the_ordered_path() {
        // The parallel pipeline staging has no branch for Lua; if these
        // routed there, EVAL would surface as "unknown command" (regression
        // found by the three-way capability probe, 2026-10-19).
        for name in ["EVAL", "EVALSHA", "SCRIPT"] {
            let request = crate::protocol::Request::Command(vec![bytes::Bytes::copy_from_slice(
                name.as_bytes(),
            )]);
            assert!(!is_pipeline_safe(&request), "{name} must be ordered-path");
        }
    }

    use std::collections::BTreeMap;
    use std::net::SocketAddr;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio::time::timeout;

    use super::*;
    use crate::raft::{open_single_node, serve_raft_rpc};

    fn unique_server_dir(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "alias-cache-server-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        ))
    }

    /// Buffered RESP frame reader that keeps decoder state across reads, so
    /// multiple responses arriving in one TCP segment are not lost.
    struct FrameReader {
        decoder: crate::protocol::Decoder,
        pending: std::collections::VecDeque<Frame>,
        buffer: [u8; 256],
    }

    impl FrameReader {
        fn new() -> Self {
            Self {
                decoder: crate::protocol::Decoder::new(crate::protocol::ProtocolLimits::default()),
                pending: std::collections::VecDeque::new(),
                buffer: [0_u8; 256],
            }
        }

        async fn next_frame(&mut self, stream: &mut TcpStream) -> Frame {
            loop {
                if let Some(frame) = self.pending.pop_front() {
                    return frame;
                }
                let read = timeout(Duration::from_secs(5), stream.read(&mut self.buffer))
                    .await
                    .unwrap()
                    .unwrap();
                assert_ne!(read, 0);
                self.pending
                    .extend(self.decoder.push(&self.buffer[..read]).unwrap());
            }
        }
    }

    /// A real three-node cluster serving RESP connections through the
    /// production server path, used by cluster-level connection tests.
    struct TestCluster {
        client_addrs: Vec<SocketAddr>,
        rafts: Vec<Arc<RaftHandle>>,
        connection_tasks: Vec<tokio::task::JoinHandle<()>>,
        rpc_tasks: Vec<(watch::Sender<bool>, tokio::task::JoinHandle<()>)>,
        shutdown: watch::Sender<bool>,
        root: std::path::PathBuf,
    }

    async fn spawn_three_node_cluster(name: &str) -> TestCluster {
        use crate::raft::Node;

        let root = unique_server_dir(name);
        let mut raft_listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 1..=3_u64 {
            let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            nodes.insert(
                index,
                Node {
                    addr: address.to_string(),
                },
            );
            raft_listeners.push(listener);
        }

        let (shutdown_tx, _) = watch::channel(false);
        let mut client_addrs = Vec::new();
        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        let mut connection_tasks = Vec::new();
        for (index, raft_listener) in raft_listeners.into_iter().enumerate() {
            let node_id = u64::try_from(index + 1).unwrap();
            let client_listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
                .await
                .unwrap();
            client_addrs.push(client_listener.local_addr().unwrap());
            let config = Config {
                node_id,
                bootstrap: index == 0,
                cluster_nodes: nodes.clone(),
                data_dir: root.join(format!("node-{node_id}")),
                client_addr: client_listener.local_addr().unwrap(),
                ..Config::default()
            };
            let server = Server::new(config.clone(), watch::channel(false).1).unwrap();
            let (raft, _) = server.open_raft(None).await.unwrap();
            let rpc_raft = raft.clone();
            let rpc_shutdown = shutdown_tx.subscribe();
            rpc_tasks.push((
                shutdown_tx.clone(),
                tokio::spawn(async move {
                    serve_raft_rpc(raft_listener, (*rpc_raft).clone(), rpc_shutdown)
                        .await
                        .expect("rpc server should stop");
                }),
            ));
            let connection_raft = raft.clone();
            let connection_shutdown = Arc::new(shutdown_tx.subscribe());
            let limits = config.protocol_limits();
            let sentinel_context = SentinelContext::from_config(&config);
            connection_tasks.push(tokio::spawn(async move {
                loop {
                    tokio::select! {
                        accepted = client_listener.accept() => {
                            let (stream, _) = accepted.unwrap();
                            let raft = connection_raft.clone();
                            let shutdown = connection_shutdown.clone();
                            let sentinel_context = sentinel_context.clone();
                            let password = config.password.clone();
                            tokio::spawn(async move {
                                let _ = handle_raft_connection(
                                    stream,
                                    shutdown,
                                    raft,
                                    limits,
                                    sentinel_context,
                                    password,
                                    None,
                                    crate::info::StatsContext::new("target/stats-test", 0, None),
                                    BatchCommitterHandle::direct(),
                                )
                                .await;
                            });
                        }
                        result = wait_for_shutdown(connection_shutdown.clone()) => {
                            result.unwrap();
                            break;
                        }
                    }
                }
            }));
            rafts.push(raft);
        }
        TestCluster {
            client_addrs,
            rafts,
            connection_tasks,
            rpc_tasks,
            shutdown: shutdown_tx,
            root,
        }
    }

    impl TestCluster {
        /// Wait until every node observes the same leader and return it.
        ///
        /// A leader known to one node is not yet usable: writes race the
        /// leadership-confirmation window on the others under parallel test
        /// load, so the cluster must agree before the test proceeds.
        async fn leader_index(&self) -> usize {
            // Four cluster tests run in parallel under cargo test; election
            // under that load can take several election timeouts.
            timeout(Duration::from_secs(30), async {
                loop {
                    let mut observed = Vec::with_capacity(self.rafts.len());
                    for raft in &self.rafts {
                        observed.push(raft.current_leader().await);
                    }
                    if let Some(leader) = observed[0]
                        && observed.iter().all(|leader_id| *leader_id == observed[0])
                    {
                        return usize::try_from(leader - 1).unwrap();
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("cluster should elect an agreed leader")
        }

        async fn shutdown(self) {
            // One broadcast stops the connection loops and every rpc task.
            self.shutdown.send(true).unwrap();
            for task in self.connection_tasks {
                task.await.unwrap();
            }
            for raft in &self.rafts {
                raft.shutdown().await.unwrap();
            }
            for (_, task) in self.rpc_tasks {
                task.await.unwrap();
            }
            let _ = std::fs::remove_dir_all(self.root);
        }
    }

    #[tokio::test]
    async fn info_serves_raft_observability_from_any_node() {
        let cluster = spawn_three_node_cluster("info").await;
        let leader = cluster.leader_index().await;
        let follower = if leader == 0 { 1 } else { 0 };

        let mut conn = TcpStream::connect(cluster.client_addrs[follower])
            .await
            .unwrap();
        let mut frames = FrameReader::new();
        conn.write_all(&encode_command(&[b"INFO", b"replication"]))
            .await
            .unwrap();
        // A plain RESP2 connection receives the verbatim report downgraded to
        // a bulk string; either shape carries the same body.
        let data = match frames.next_frame(&mut conn).await {
            Frame::VerbatimString { data, .. } => data,
            Frame::BulkString(data) => data,
            other => panic!("INFO must return a report, got {other:?}"),
        };
        let text = String::from_utf8(data.to_vec()).unwrap();
        assert!(text.contains("# Replication"));
        assert!(text.contains("term:"));
        assert!(text.contains(&format!("leader_id:{}", leader + 1)));

        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn stats_section_is_served_from_any_cluster_node() {
        let cluster = spawn_three_node_cluster("stats").await;
        let leader = cluster.leader_index().await;
        let follower = if leader == 0 { 1 } else { 0 };

        let mut conn = TcpStream::connect(cluster.client_addrs[follower])
            .await
            .unwrap();
        let mut frames = FrameReader::new();
        conn.write_all(&encode_command(&[b"INFO", b"stats"]))
            .await
            .unwrap();
        let data = match frames.next_frame(&mut conn).await {
            Frame::VerbatimString { data, .. } => data,
            Frame::BulkString(data) => data,
            other => panic!("INFO stats must return a report, got {other:?}"),
        };
        // The RESP2 downgrade of a verbatim string keeps the "txt:" format
        // tag inline; both forms carry the same body after it.
        let text = String::from_utf8(data.to_vec()).unwrap();
        let text = text.strip_prefix("txt:").unwrap_or(&text);
        assert!(text.starts_with("# Stats"), "got: {text}");
        assert!(
            text.contains("raft_log_bytes:"),
            "log size must be reported: {text}"
        );
        assert!(
            text.contains("raft_log_append_calls:"),
            "log append count must be reported: {text}"
        );
        assert!(
            text.contains("raft_log_sync_data_avg_us:"),
            "log sync latency must be reported: {text}"
        );
        assert!(
            text.contains("client_requests:"),
            "request counter must be reported: {text}"
        );
        assert!(
            text.contains("memory_usage_bytes:"),
            "memory usage must be reported: {text}"
        );

        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn stream_commands_commit_through_pipeline_and_single_paths() {
        let cluster = spawn_three_node_cluster("stream-commit").await;
        let leader = cluster.leader_index().await;
        let mut conn = TcpStream::connect(cluster.client_addrs[leader])
            .await
            .unwrap();
        let mut frames = FrameReader::new();

        // Regression (found 2026-11-17): XADD/XDEL/XTRIM were missing from
        // the WRITES table, so the pipeline staging routed them into the
        // read run, which drops the returned operation — the client got an
        // ID reply while nothing ever committed. Both the pipelined and the
        // single-command path lost data.
        let pipeline = [
            encode_command(&[b"XADD", b"s", b"*", b"f", b"one"]),
            encode_command(&[b"XLEN", b"s"]),
            encode_command(&[b"XADD", b"s", b"*", b"f", b"two"]),
            encode_command(&[b"XLEN", b"s"]),
        ];
        conn.write_all(&pipeline.concat()).await.unwrap();
        let parse_id = |frame: Frame| match frame {
            Frame::BulkString(id) => {
                let text = String::from_utf8_lossy(&id);
                let (ms, seq) = text.split_once('-').expect("stream id is ms-seq");
                (
                    ms.parse::<u64>().expect("ms numeric"),
                    seq.parse::<u64>().expect("seq numeric"),
                )
            }
            other => panic!("XADD must reply with an ID, got {other:?}"),
        };
        let first = parse_id(frames.next_frame(&mut conn).await);
        assert_eq!(frames.next_frame(&mut conn).await, Frame::Integer(1));
        let second = parse_id(frames.next_frame(&mut conn).await);
        assert!(second > first, "auto IDs must strictly increase");
        assert_eq!(frames.next_frame(&mut conn).await, Frame::Integer(2));

        // The single-command path must commit too.
        conn.write_all(&encode_command(&[b"XADD", b"s", b"*", b"f", b"three"]))
            .await
            .unwrap();
        let third = parse_id(frames.next_frame(&mut conn).await);
        assert!(third > second);
        conn.write_all(&encode_command(&[b"XLEN", b"s"]))
            .await
            .unwrap();
        assert_eq!(frames.next_frame(&mut conn).await, Frame::Integer(3));

        // XDEL removes a committed entry.
        let first_text = format!("{}-{}", first.0, first.1);
        conn.write_all(&encode_command(&[b"XDEL", b"s", first_text.as_bytes()]))
            .await
            .unwrap();
        assert_eq!(frames.next_frame(&mut conn).await, Frame::Integer(1));
        conn.write_all(&encode_command(&[b"XLEN", b"s"]))
            .await
            .unwrap();
        assert_eq!(frames.next_frame(&mut conn).await, Frame::Integer(2));

        // XTRIM keeps the newest MAXLEN entries.
        conn.write_all(&encode_command(&[b"XTRIM", b"s", b"MAXLEN", b"1"]))
            .await
            .unwrap();
        assert_eq!(frames.next_frame(&mut conn).await, Frame::Integer(1));
        conn.write_all(&encode_command(&[b"XLEN", b"s"]))
            .await
            .unwrap();
        assert_eq!(frames.next_frame(&mut conn).await, Frame::Integer(1));

        cluster.shutdown().await;
    }

    /// Read from `stream` until `buffer` ends with `tail`, giving up after
    /// `limit` so a reply that never comes fails the test instead of
    /// hanging it.
    async fn read_until(
        stream: &mut TcpStream,
        buffer: &mut Vec<u8>,
        tail: &[u8],
        limit: Duration,
    ) {
        let read = timeout(limit, async {
            loop {
                if buffer.ends_with(tail) {
                    break;
                }
                let mut chunk = [0_u8; 4096];
                let read = stream.read(&mut chunk).await.unwrap();
                assert!(read > 0, "connection closed with {buffer:?}");
                buffer.extend_from_slice(&chunk[..read]);
            }
        })
        .await;
        assert!(
            read.is_ok(),
            "no reply ending in {tail:?} within {limit:?}: {buffer:?}"
        );
    }

    #[tokio::test]
    async fn blocking_xread_waits_for_an_append_and_times_out() {
        let cluster = spawn_three_node_cluster("xread-block").await;
        let leader = cluster.leader_index().await;
        let mut reader = TcpStream::connect(cluster.client_addrs[leader])
            .await
            .unwrap();
        let mut writer = TcpStream::connect(cluster.client_addrs[leader])
            .await
            .unwrap();
        let mut frames = FrameReader::new();

        // Nothing is past `$`: BLOCK must not answer before an append.
        reader
            .write_all(&encode_command(&[
                b"XREAD", b"BLOCK", b"5000", b"STREAMS", b"s", b"$",
            ]))
            .await
            .unwrap();
        let mut early = [0_u8; 64];
        let answered_early = timeout(Duration::from_millis(300), reader.read(&mut early)).await;
        assert!(
            answered_early.is_err(),
            "XREAD BLOCK answered with nothing to read"
        );

        // An append from another connection wakes the reader, which then
        // gets the new entry in the XREAD shape: [key, [[id, [f, v]]]].
        writer
            .write_all(&encode_command(&[b"XADD", b"s", b"*", b"f", b"v"]))
            .await
            .unwrap();
        let Frame::BulkString(id) = frames.next_frame(&mut writer).await else {
            panic!("XADD must reply with an ID");
        };
        let mut reply = Vec::new();
        read_until(
            &mut reader,
            &mut reply,
            b"*2\r\n$1\r\nf\r\n$1\r\nv\r\n",
            Duration::from_secs(5),
        )
        .await;
        assert!(
            reply.starts_with(b"*2\r\n$1\r\ns\r\n*1\r\n"),
            "reply is not one entry of stream s: {reply:?}"
        );
        assert!(
            reply.windows(id.len()).any(|window| window == id),
            "reply lacks the appended entry {id:?}: {reply:?}"
        );

        // Nothing new again: this time BLOCK runs out and answers a null
        // array (a bare `*-1`, not a nil bulk string).
        reader
            .write_all(&encode_command(&[
                b"XREAD", b"BLOCK", b"100", b"STREAMS", b"s", b"$",
            ]))
            .await
            .unwrap();
        let mut reply = Vec::new();
        read_until(&mut reader, &mut reply, b"\r\n", Duration::from_secs(5)).await;
        assert_eq!(reply, b"*-1\r\n");

        // A wrong-type key is an error, not a wait.
        reader
            .write_all(&encode_command(&[b"SET", b"str", b"v"]))
            .await
            .unwrap();
        let mut reply = Vec::new();
        read_until(&mut reader, &mut reply, b"\r\n", Duration::from_secs(5)).await;
        assert_eq!(reply, b"+OK\r\n");
        reader
            .write_all(&encode_command(&[
                b"XREAD", b"BLOCK", b"5000", b"STREAMS", b"str", b"$",
            ]))
            .await
            .unwrap();
        let mut reply = Vec::new();
        read_until(&mut reader, &mut reply, b"\r\n", Duration::from_secs(5)).await;
        assert!(
            reply.starts_with(b"-WRONGTYPE"),
            "XREAD on a string must fail at once: {reply:?}"
        );

        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn follower_connection_serves_reads_through_leader_redirect() {
        let cluster = spawn_three_node_cluster("follower-read").await;
        let leader = cluster.leader_index().await;
        let follower = if leader == 0 { 1 } else { 0 };

        let mut writer = TcpStream::connect(cluster.client_addrs[leader])
            .await
            .unwrap();
        let mut writer_frames = FrameReader::new();
        writer
            .write_all(b"*3\r\n$3\r\nSET\r\n$8\r\nread-key\r\n$10\r\nread-value\r\n")
            .await
            .unwrap();
        assert_eq!(
            writer_frames.next_frame(&mut writer).await,
            Frame::simple_string("OK")
        );

        // The follower cannot pass a linearizable read barrier, so the read
        // must be redirected to the leader and answered with the same value
        // a directly connected client would observe.
        let mut reader = TcpStream::connect(cluster.client_addrs[follower])
            .await
            .unwrap();
        let mut reader_frames = FrameReader::new();
        reader
            .write_all(b"*2\r\n$3\r\nGET\r\n$8\r\nread-key\r\n")
            .await
            .unwrap();
        assert_eq!(
            reader_frames.next_frame(&mut reader).await,
            Frame::bulk_string("read-value")
        );

        cluster.shutdown().await;
    }

    /// Encode one RESP command as a bulk-array frame so tests cannot desync
    /// the declared length from the payload.
    fn encode_command(parts: &[&[u8]]) -> Vec<u8> {
        let mut frame = format!("*{}\r\n", parts.len()).into_bytes();
        for part in parts {
            frame.extend(format!("${}\r\n", part.len()).into_bytes());
            frame.extend_from_slice(part);
            frame.extend_from_slice(b"\r\n");
        }
        frame
    }

    #[tokio::test]
    async fn cluster_replicates_every_data_structure_and_serves_follower_reads() {
        let cluster = spawn_three_node_cluster("structures").await;
        let leader = cluster.leader_index().await;
        let follower = if leader == 0 { 1 } else { 0 };

        let mut leader_conn = TcpStream::connect(cluster.client_addrs[leader])
            .await
            .unwrap();
        let mut leader_frames = FrameReader::new();
        // Hash, list, set, sorted set, and string counters: one write round
        // through the leader, then the same reads through a follower to prove
        // replication plus read forwarding agree on every structure.
        for command in [
            encode_command(&[b"HSET", b"h", b"b", b"two", b"a", b"one"]),
            encode_command(&[b"LPUSH", b"l", b"one"]),
            encode_command(&[b"LPUSH", b"l", b"two"]),
            encode_command(&[b"SADD", b"s", b"x"]),
            encode_command(&[b"SADD", b"s", b"y"]),
            encode_command(&[b"ZADD", b"z", b"2", b"beta"]),
            encode_command(&[b"ZADD", b"z", b"1", b"alpha"]),
            encode_command(&[b"INCRBY", b"hits", b"7"]),
        ] {
            leader_conn.write_all(&command).await.unwrap();
        }
        for expected in [
            Frame::Integer(2), // HSET: two new fields
            Frame::Integer(1), // LPUSH: list length after one element
            Frame::Integer(2), // LPUSH: list length after two elements
            Frame::Integer(1), // SADD
            Frame::Integer(1), // SADD
            Frame::Integer(1), // ZADD
            Frame::Integer(1), // ZADD
            Frame::Integer(7), // INCRBY from zero
        ] {
            assert_eq!(
                leader_frames.next_frame(&mut leader_conn).await,
                expected,
                "leader write round must return canonical counts"
            );
        }

        let mut follower_conn = TcpStream::connect(cluster.client_addrs[follower])
            .await
            .unwrap();
        let mut follower_frames = FrameReader::new();
        for command in [
            encode_command(&[b"HGETALL", b"h"]),
            encode_command(&[b"LRANGE", b"l", b"0", b"-1"]),
            encode_command(&[b"SMEMBERS", b"s"]),
            encode_command(&[b"ZRANGE", b"z", b"0", b"-1", b"WITHSCORES"]),
            encode_command(&[b"GET", b"hits"]),
            encode_command(&[b"TYPE", b"z"]),
        ] {
            follower_conn.write_all(&command).await.unwrap();
        }
        assert_eq!(
            follower_frames.next_frame(&mut follower_conn).await,
            Frame::Array(vec![
                Frame::bulk_string("b"),
                Frame::bulk_string("two"),
                Frame::bulk_string("a"),
                Frame::bulk_string("one"),
            ]),
            "HGETALL returns fields in replicated insertion order"
        );
        assert_eq!(
            follower_frames.next_frame(&mut follower_conn).await,
            Frame::Array(vec![Frame::bulk_string("two"), Frame::bulk_string("one"),]),
            "LRANGE reflects the last push first"
        );
        assert_eq!(
            follower_frames.next_frame(&mut follower_conn).await,
            Frame::Array(vec![Frame::bulk_string("x"), Frame::bulk_string("y"),]),
            "SMEMBERS returns members in replicated insertion order"
        );
        assert_eq!(
            follower_frames.next_frame(&mut follower_conn).await,
            Frame::Array(vec![
                Frame::bulk_string("alpha"),
                Frame::bulk_string("1"),
                Frame::bulk_string("beta"),
                Frame::bulk_string("2"),
            ]),
            "ZRANGE sorts by score then member"
        );
        assert_eq!(
            follower_frames.next_frame(&mut follower_conn).await,
            Frame::bulk_string("7"),
            "INCRBY result must be visible through a follower read"
        );
        assert_eq!(
            follower_frames.next_frame(&mut follower_conn).await,
            Frame::simple_string("zset"),
            "TYPE must agree with the replicated value type"
        );

        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn foundation_server_preserves_pipeline_response_order() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let config = Config {
            client_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            data_dir: std::env::temp_dir()
                .join(format!("alias-cache-server-test-{}", std::process::id())),
            ..Config::default()
        };
        let listener = TcpListener::bind(config.client_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        config.ensure_data_dir().unwrap();
        let shutdown = Arc::new(shutdown_rx);
        let limits = config.protocol_limits();
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let state = Arc::new(tokio::sync::Mutex::new(
                NodeState::open(&config.data_dir).unwrap(),
            ));
            handle_connection(stream, shutdown, state, limits, None).await
        });

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(
                b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n",
            )
            .await
            .unwrap();
        let expected = b"+OK\r\n$5\r\nvalue\r\n";
        let mut output = Vec::with_capacity(expected.len());
        let mut buffer = [0_u8; 96];
        while output.len() < expected.len() {
            let read = tokio::time::timeout(Duration::from_secs(1), client.read(&mut buffer))
                .await
                .unwrap()
                .unwrap();
            assert_ne!(read, 0);
            output.extend_from_slice(&buffer[..read]);
        }
        assert_eq!(&output[..expected.len()], expected);

        shutdown_tx.send(true).unwrap();
        let _ = task.await;
    }

    #[tokio::test]
    async fn foundation_server_preserves_ttl_pipeline_responses() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let config = Config {
            client_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            data_dir: std::env::temp_dir().join(format!(
                "alias-cache-server-ttl-pipeline-{}",
                std::process::id()
            )),
            ..Config::default()
        };
        let listener = TcpListener::bind(config.client_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        config.ensure_data_dir().unwrap();
        let data_dir = config.data_dir.clone();
        let shutdown = Arc::new(shutdown_rx);
        let limits = config.protocol_limits();
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let state = Arc::new(tokio::sync::Mutex::new(
                NodeState::open(&config.data_dir).unwrap(),
            ));
            handle_connection(stream, shutdown, state, limits, None).await
        });

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(
                b"*5\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n$2\r\nPX\r\n$3\r\n500\r\n\
*2\r\n$4\r\nPTTL\r\n$3\r\nkey\r\n\
*2\r\n$6\r\nEXISTS\r\n$3\r\nkey\r\n",
            )
            .await
            .unwrap();
        let expected_prefix = b"+OK\r\n:500\r\n:1\r\n";
        let mut output = Vec::with_capacity(expected_prefix.len());
        let mut buffer = [0_u8; 96];
        while output.len() < expected_prefix.len() {
            let read = tokio::time::timeout(Duration::from_secs(1), client.read(&mut buffer))
                .await
                .unwrap()
                .unwrap();
            assert_ne!(read, 0);
            output.extend_from_slice(&buffer[..read]);
        }
        assert_eq!(&output[..expected_prefix.len()], expected_prefix);

        shutdown_tx.send(true).unwrap();
        let _ = task.await;
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[tokio::test]
    async fn connection_commands_answer_ping_and_echo_without_raft() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let config = Config {
            client_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            raft_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            data_dir: unique_server_dir("connection-commands"),
            ..Config::default()
        };
        let listener = TcpListener::bind(config.client_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let data_dir = config.data_dir.clone();
        let shutdown = Arc::new(shutdown_rx);
        let raft = Arc::new(
            open_single_node(
                config.node_id,
                &config.data_dir,
                config.raft_addr.to_string(),
                None,
                10_000,
            )
            .await
            .unwrap(),
        );
        let limits = config.protocol_limits();
        let sentinel_context = SentinelContext::from_config(&config);
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            handle_raft_connection(
                stream,
                shutdown,
                raft,
                limits,
                sentinel_context,
                None,
                None,
                crate::info::StatsContext::new("target/stats-test", 0, None),
                BatchCommitterHandle::direct(),
            )
            .await
        });

        let mut client = TcpStream::connect(addr).await.unwrap();
        let mut frames = FrameReader::new();
        client
            .write_all(
                b"*1\r\n$4\r\nPING\r\n\
                *2\r\n$4\r\nPING\r\n$5\r\nhello\r\n\
                *2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n\
                *1\r\n$4\r\nECHO\r\n\
                *3\r\n$4\r\nPING\r\n$1\r\na\r\n$1\r\nb\r\n\
                *2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n\
                *2\r\n$6\r\nSELECT\r\n$1\r\n1\r\n",
            )
            .await
            .unwrap();
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::simple_string("PONG")
        );
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::bulk_string("hello")
        );
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::bulk_string("hello")
        );
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::error("ERR wrong number of arguments for 'echo' command")
        );
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::error("ERR wrong number of arguments for 'ping' command")
        );
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::simple_string("OK"),
            "SELECT 0 succeeds on the single-database store"
        );
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::error("ERR DB index is out of range"),
            "nonzero database indexes do not exist"
        );

        shutdown_tx.send(true).unwrap();
        let _ = task.await;
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[test]
    fn hello_negotiates_resp3_and_can_switch_back_to_resp2() {
        let mut version = RespVersion::Resp2;
        let mut authenticated = true;
        let response = hello_command(
            &[
                bytes::Bytes::from_static(b"HELLO"),
                bytes::Bytes::from_static(b"3"),
            ],
            &mut version,
            &mut authenticated,
            None,
        );
        assert_eq!(version, RespVersion::Resp3);
        assert!(matches!(response, Frame::Map(_)));

        let mut output = BytesMut::new();
        response.encode_for(version, &mut output).unwrap();
        assert!(output.starts_with(b"%7\r\n"));

        let response = hello_command(
            &[
                bytes::Bytes::from_static(b"HELLO"),
                bytes::Bytes::from_static(b"2"),
            ],
            &mut version,
            &mut authenticated,
            None,
        );
        assert_eq!(version, RespVersion::Resp2);
        assert!(matches!(response, Frame::Map(_)));
        let mut output = BytesMut::new();
        response.encode_for(version, &mut output).unwrap();
        assert!(output.starts_with(b"*14\r\n"));
    }

    #[test]
    fn hello_rejects_unsupported_versions_and_auth_without_configuration() {
        let mut version = RespVersion::Resp2;
        let mut authenticated = true;
        assert_eq!(
            hello_command(
                &[
                    bytes::Bytes::from_static(b"HELLO"),
                    bytes::Bytes::from_static(b"4"),
                ],
                &mut version,
                &mut authenticated,
                None,
            ),
            Frame::error("NOPROTO unsupported protocol version")
        );
        assert_eq!(
            hello_command(
                &[
                    bytes::Bytes::from_static(b"HELLO"),
                    bytes::Bytes::from_static(b"3"),
                    bytes::Bytes::from_static(b"AUTH"),
                    bytes::Bytes::from_static(b"default"),
                    bytes::Bytes::from_static(b"secret"),
                ],
                &mut version,
                &mut authenticated,
                None,
            ),
            Frame::error("ERR AUTH is not configured")
        );
        assert_eq!(version, RespVersion::Resp2);
    }

    #[tokio::test]
    async fn password_protects_client_commands_and_supports_hello_auth() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut config = Config {
            client_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            raft_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            data_dir: unique_server_dir("password-auth"),
            ..Config::default()
        };
        config.password = Some(Bytes::from_static(b"secret"));
        let listener = TcpListener::bind(config.client_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let data_dir = config.data_dir.clone();
        let password = config.password.clone();
        let shutdown = Arc::new(shutdown_rx);
        let raft = Arc::new(
            open_single_node(
                config.node_id,
                &config.data_dir,
                config.raft_addr.to_string(),
                None,
                10_000,
            )
            .await
            .unwrap(),
        );
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            handle_raft_connection(
                stream,
                shutdown,
                raft,
                config.protocol_limits(),
                SentinelContext::from_config(&config),
                password,
                None,
                crate::info::StatsContext::new("target/stats-test", 0, None),
                BatchCommitterHandle::direct(),
            )
            .await
        });

        let mut client = TcpStream::connect(addr).await.unwrap();
        let mut frames = FrameReader::new();
        // Each write is its own segment: a lone data command, a lone write
        // and a mixed pipeline all take the parallel staging, which used to
        // skip the NOAUTH gate entirely.
        for segment in [
            &b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n"[..],
            &b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n"[..],
            &b"*2\r\n$3\r\nget\r\n$3\r\nkey\r\n\
              *3\r\n$4\r\nSADD\r\n$1\r\ns\r\n$1\r\na\r\n\
              *2\r\n$7\r\nHGETALL\r\n$1\r\nh\r\n"[..],
        ] {
            client.write_all(segment).await.unwrap();
            let replies = 1 + segment.iter().filter(|&&byte| byte == b'*').count() - 1;
            for _ in 0..replies {
                assert_eq!(
                    frames.next_frame(&mut client).await,
                    Frame::error("NOAUTH Authentication required.")
                );
            }
        }
        for (segment, expected) in [
            (
                &b"*2\r\n$4\r\nAUTH\r\n$5\r\nwrong\r\n"[..],
                Frame::error("WRONGPASS invalid username-password pair"),
            ),
            (
                &b"*2\r\n$4\r\nAUTH\r\n$6\r\nsecret\r\n"[..],
                Frame::simple_string("OK"),
            ),
            (&b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n"[..], Frame::Null),
            (
                &b"*3\r\n$3\r\nset\r\n$3\r\nkey\r\n$5\r\nvalue\r\n"[..],
                Frame::simple_string("OK"),
            ),
            (
                &b"*2\r\n$3\r\nget\r\n$3\r\nkey\r\n"[..],
                Frame::bulk_string("value"),
            ),
            // Lowercase transaction and server commands used to fall into
            // the parallel staging and come back as unknown commands.
            (&b"*1\r\n$5\r\nmulti\r\n"[..], Frame::simple_string("OK")),
            (
                &b"*3\r\n$3\r\nset\r\n$2\r\nk1\r\n$2\r\nv1\r\n"[..],
                Frame::simple_string("QUEUED"),
            ),
            (
                &b"*1\r\n$4\r\nexec\r\n"[..],
                Frame::Array(vec![Frame::simple_string("OK")]),
            ),
        ] {
            client.write_all(segment).await.unwrap();
            assert_eq!(frames.next_frame(&mut client).await, expected);
        }
        client.write_all(b"*1\r\n$4\r\ninfo\r\n").await.unwrap();
        match frames.next_frame(&mut client).await {
            Frame::BulkString(text) => assert!(text.starts_with(b"# Health"), "{text:?}"),
            other => panic!("expected an INFO bulk string, got {other:?}"),
        }

        shutdown_tx.send(true).unwrap();
        let _ = task.await;
        let _ = std::fs::remove_dir_all(data_dir);

        let mut version = RespVersion::Resp2;
        let response = hello_command(
            &[
                Bytes::from_static(b"HELLO"),
                Bytes::from_static(b"3"),
                Bytes::from_static(b"AUTH"),
                Bytes::from_static(b"default"),
                Bytes::from_static(b"secret"),
            ],
            &mut version,
            &mut false,
            Some(b"secret"),
        );
        assert_eq!(version, RespVersion::Resp3);
        assert!(matches!(response, Frame::Map(_)));
    }

    #[test]
    fn config_get_reports_raft_persistence_without_exposing_mutation() {
        assert_eq!(
            config_command(&[
                Bytes::from_static(b"CONFIG"),
                Bytes::from_static(b"GET"),
                Bytes::from_static(b"save"),
            ]),
            Frame::Array(vec![Frame::bulk_string("save"), Frame::bulk_string("")])
        );
        assert_eq!(
            config_command(&[
                Bytes::from_static(b"CONFIG"),
                Bytes::from_static(b"GET"),
                Bytes::from_static(b"appendonly"),
            ]),
            Frame::Array(vec![
                Frame::bulk_string("appendonly"),
                Frame::bulk_string("no"),
            ])
        );
        assert_eq!(
            config_command(&[
                Bytes::from_static(b"CONFIG"),
                Bytes::from_static(b"SET"),
                Bytes::from_static(b"maxmemory"),
            ]),
            Frame::error("ERR CONFIG only supports the read-only GET subcommand")
        );
    }

    #[tokio::test]
    async fn quit_replies_and_closes_without_running_queued_commands() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let config = Config {
            client_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            raft_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            data_dir: unique_server_dir("quit-closes"),
            ..Config::default()
        };
        let listener = TcpListener::bind(config.client_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let data_dir = config.data_dir.clone();
        let shutdown = Arc::new(shutdown_rx);
        let raft = Arc::new(
            open_single_node(
                config.node_id,
                &config.data_dir,
                config.raft_addr.to_string(),
                None,
                10_000,
            )
            .await
            .unwrap(),
        );
        let limits = config.protocol_limits();
        let sentinel_context = SentinelContext::from_config(&config);
        let stats = crate::info::StatsContext::new("target/stats-test", 0, None);
        let task = tokio::spawn(async move {
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                handle_raft_connection(
                    stream,
                    shutdown.clone(),
                    raft.clone(),
                    limits,
                    sentinel_context.clone(),
                    None,
                    None,
                    stats.clone(),
                    BatchCommitterHandle::direct(),
                )
                .await
                .unwrap();
            }
        });

        let mut frames = FrameReader::new();
        let mut client = TcpStream::connect(addr).await.unwrap();
        // The SET queued behind QUIT must never run.
        client
            .write_all(b"*1\r\n$4\r\nQUIT\r\n*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n")
            .await
            .unwrap();
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::simple_string("OK")
        );
        let mut byte = [0_u8; 1];
        let read = timeout(Duration::from_secs(5), client.read(&mut byte))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read, 0, "QUIT should close the connection");

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n")
            .await
            .unwrap();
        assert_eq!(frames.next_frame(&mut client).await, Frame::Null);
        // A malformed QUIT is an error, and the connection stays up.
        client
            .write_all(b"*2\r\n$4\r\nQUIT\r\n$1\r\nx\r\n")
            .await
            .unwrap();
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::error("ERR wrong number of arguments for 'quit' command")
        );
        client.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::simple_string("PONG")
        );

        shutdown_tx.send(true).unwrap();
        let _ = task.await;
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[tokio::test]
    async fn connection_cap_rejects_new_clients_with_error_reply() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let config = Config {
            client_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            raft_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            data_dir: unique_server_dir("conn-cap"),
            max_connections: 1,
            ..Config::default()
        };
        let listener = TcpListener::bind(config.client_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let data_dir = config.data_dir.clone();
        let shutdown = Arc::new(shutdown_rx);
        let raft = Arc::new(
            open_single_node(
                config.node_id,
                &config.data_dir,
                config.raft_addr.to_string(),
                None,
                10_000,
            )
            .await
            .unwrap(),
        );
        let limits = config.protocol_limits();
        let sentinel_context = SentinelContext::from_config(&config);
        let live = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let accept_live = Arc::clone(&live);
        let accept_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (stream, _) = accepted.unwrap();
                        // Mirror the server accept loop's cap logic.
                        if 1 > 0
                            && accept_live.load(std::sync::atomic::Ordering::SeqCst) >= 1
                        {
                            let mut rejected = stream;
                            let _ = rejected
                                .write_all(b"-ERR max number of clients reached\r\n")
                                .await;
                            let _ = rejected.shutdown().await;
                            continue;
                        }
                        accept_live.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let raft = raft.clone();
                        let shutdown = shutdown.clone();
                        let sentinel_context = sentinel_context.clone();
                        let live_counter = Arc::clone(&accept_live);
                        tokio::spawn(async move {
                            let _ = handle_raft_connection(
                                stream,
                                shutdown,
                                raft,
                                limits,
                                sentinel_context,
                                None,
                                None,
                                crate::info::StatsContext::new("target/stats-test", 0, None),
                                BatchCommitterHandle::direct(),
                            )
                            .await;
                            live_counter.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                        });
                    }
                    _ = tokio::time::sleep(std::time::Duration::from_secs(10)) => break,
                }
            }
        });

        // First connection occupies the single slot and works.
        let mut first = TcpStream::connect(addr).await.unwrap();
        let mut first_frames = FrameReader::new();
        first.write_all(&encode_command(&[b"PING"])).await.unwrap();
        assert_eq!(
            first_frames.next_frame(&mut first).await,
            Frame::simple_string("PONG")
        );

        // The second connection is rejected with the Redis error reply.
        let mut second = TcpStream::connect(addr).await.unwrap();
        let mut rejected = vec![];
        second.read_to_end(&mut rejected).await.unwrap();
        assert_eq!(
            String::from_utf8(rejected).unwrap(),
            "-ERR max number of clients reached\r\n"
        );

        // Dropping the first connection frees the slot.
        drop(first);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let mut third = TcpStream::connect(addr).await.unwrap();
        third.write_all(&encode_command(&[b"PING"])).await.unwrap();
        let mut third_frames = FrameReader::new();
        assert_eq!(
            third_frames.next_frame(&mut third).await,
            Frame::simple_string("PONG")
        );

        shutdown_tx.send(true).unwrap();
        let _ = accept_task.await;
        let _ = std::fs::remove_dir_all(data_dir);
        let _ = live;
    }

    #[tokio::test]
    async fn watch_aborts_transaction_when_watched_key_changes() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let config = Config {
            client_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            raft_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            data_dir: unique_server_dir("watch-abort"),
            ..Config::default()
        };
        let listener = TcpListener::bind(config.client_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let data_dir = config.data_dir.clone();
        let shutdown = Arc::new(shutdown_rx);
        let raft = Arc::new(
            open_single_node(
                config.node_id,
                &config.data_dir,
                config.raft_addr.to_string(),
                None,
                10_000,
            )
            .await
            .unwrap(),
        );
        let limits = config.protocol_limits();
        let sentinel_context = SentinelContext::from_config(&config);
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            handle_raft_connection(
                stream,
                shutdown,
                raft,
                limits,
                sentinel_context,
                None,
                None,
                crate::info::StatsContext::new("target/stats-test", 0, None),
                BatchCommitterHandle::direct(),
            )
            .await
        });

        let mut client = TcpStream::connect(addr).await.unwrap();
        let mut frames = FrameReader::new();
        // Seed, watch, then modify the watched key from the same server
        // through a second write before EXEC: the transaction must abort
        // with a null reply and the queued commands must not run.
        for parts in [
            encode_command(&[b"SET", b"acct", b"100"]),
            encode_command(&[b"WATCH", b"acct"]),
            encode_command(&[b"SET", b"acct", b"999"]),
            encode_command(&[b"MULTI"]),
            encode_command(&[b"SET", b"acct", b"0"]),
            encode_command(&[b"SET", b"audit", b"stolen"]),
            encode_command(&[b"EXEC"]),
        ] {
            client.write_all(&parts).await.unwrap();
        }
        let mut responses = Vec::new();
        for _ in 0..7 {
            responses.push(frames.next_frame(&mut client).await);
        }
        assert_eq!(responses[0], Frame::simple_string("OK"));
        assert_eq!(responses[1], Frame::simple_string("OK"));
        assert_eq!(responses[2], Frame::simple_string("OK"));
        assert_eq!(responses[3], Frame::simple_string("OK"));
        assert_eq!(responses[4], Frame::simple_string("QUEUED"));
        assert_eq!(responses[5], Frame::simple_string("QUEUED"));
        assert_eq!(
            responses[6],
            Frame::Null,
            "EXEC must abort when a watched key changed"
        );

        // The abort left the account untouched.
        client
            .write_all(&encode_command(&[b"GET", b"acct"]))
            .await
            .unwrap();
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::bulk_string("999")
        );

        // After UNWATCH the same flow commits.
        for parts in [
            encode_command(&[b"UNWATCH"]),
            encode_command(&[b"MULTI"]),
            encode_command(&[b"SET", b"audit", b"clean"]),
            encode_command(&[b"EXEC"]),
        ] {
            client.write_all(&parts).await.unwrap();
        }
        let unwatch_reply = frames.next_frame(&mut client).await;
        assert_eq!(unwatch_reply, Frame::simple_string("OK"));
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::simple_string("OK")
        );
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::simple_string("QUEUED")
        );
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::Array(vec![Frame::simple_string("OK")]),
            "without watches the transaction commits normally"
        );

        shutdown_tx.send(true).unwrap();
        let _ = task.await;
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[tokio::test]
    async fn pipelined_write_batch_preserves_order_and_per_command_errors() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let config = Config {
            client_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            raft_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            data_dir: unique_server_dir("pipeline-concurrent"),
            ..Config::default()
        };
        let listener = TcpListener::bind(config.client_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let data_dir = config.data_dir.clone();
        let shutdown = Arc::new(shutdown_rx);
        let raft = Arc::new(
            open_single_node(
                config.node_id,
                &config.data_dir,
                config.raft_addr.to_string(),
                None,
                10_000,
            )
            .await
            .unwrap(),
        );
        let limits = config.protocol_limits();
        let sentinel_context = SentinelContext::from_config(&config);
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            handle_raft_connection(
                stream,
                shutdown,
                raft,
                limits,
                sentinel_context,
                None,
                None,
                crate::info::StatsContext::new("target/stats-test", 0, None),
                BatchCommitterHandle::direct(),
            )
            .await
        });

        let mut client = TcpStream::connect(addr).await.unwrap();
        let mut frames = FrameReader::new();
        let pipeline = [
            encode_command(&[b"SET", b"a", b"10"]),
            encode_command(&[b"INCRBY", b"a", b"5"]),
            encode_command(&[b"INCRBY", b"a", b"invalid"]),
            encode_command(&[b"INCRBY", b"a", b"2"]),
            encode_command(&[b"GET", b"a"]),
            encode_command(&[b"SET", b"b", b"tail"]),
        ]
        .concat();
        client.write_all(&pipeline).await.unwrap();
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::simple_string("OK")
        );
        assert_eq!(frames.next_frame(&mut client).await, Frame::Integer(15));
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::error("ERR value is not an integer or out of range")
        );
        assert_eq!(frames.next_frame(&mut client).await, Frame::Integer(17));
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::bulk_string("17")
        );
        assert_eq!(
            frames.next_frame(&mut client).await,
            Frame::simple_string("OK")
        );

        shutdown_tx.send(true).unwrap();
        let _ = task.await;
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[tokio::test]
    async fn single_connection_executes_ttl_transaction_atomically() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let config = Config {
            client_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            raft_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            data_dir: std::env::temp_dir().join(format!(
                "alias-cache-server-transaction-{}",
                std::process::id()
            )),
            ..Config::default()
        };
        let listener = TcpListener::bind(config.client_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let data_dir = config.data_dir.clone();
        let shutdown = Arc::new(shutdown_rx);
        let raft = Arc::new(
            open_single_node(
                config.node_id,
                &config.data_dir,
                config.raft_addr.to_string(),
                None,
                10_000,
            )
            .await
            .unwrap(),
        );
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            handle_raft_connection(
                stream,
                shutdown,
                raft,
                config.protocol_limits(),
                SentinelContext::from_config(&config),
                None,
                None,
                crate::info::StatsContext::new("target/stats-test", 0, None),
                BatchCommitterHandle::direct(),
            )
            .await
        });

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(
                b"*1\r\n$5\r\nMULTI\r\n\
*5\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n$2\r\nPX\r\n$3\r\n500\r\n\
*3\r\n$7\r\nPEXPIRE\r\n$3\r\nkey\r\n$3\r\n250\r\n\
*2\r\n$7\r\nPERSIST\r\n$3\r\nkey\r\n\
*1\r\n$4\r\nEXEC\r\n",
            )
            .await
            .unwrap();
        let mut decoder = crate::protocol::Decoder::new(crate::protocol::ProtocolLimits::default());
        let mut frames = Vec::new();
        let mut buffer = [0_u8; 128];
        while frames.len() < 5 {
            let read = tokio::time::timeout(Duration::from_secs(2), client.read(&mut buffer))
                .await
                .unwrap()
                .unwrap();
            assert_ne!(read, 0);
            frames.extend(decoder.push(&buffer[..read]).unwrap());
        }
        assert_eq!(
            frames,
            vec![
                Frame::simple_string("OK"),
                Frame::simple_string("QUEUED"),
                Frame::simple_string("QUEUED"),
                Frame::simple_string("QUEUED"),
                Frame::Array(vec![
                    Frame::simple_string("OK"),
                    Frame::Integer(1),
                    Frame::Integer(1),
                ]),
            ]
        );

        client
            .write_all(b"*2\r\n$4\r\nPTTL\r\n$3\r\nkey\r\n")
            .await
            .unwrap();
        let mut frames = Vec::new();
        while frames.is_empty() {
            let read = tokio::time::timeout(Duration::from_secs(2), client.read(&mut buffer))
                .await
                .unwrap()
                .unwrap();
            assert_ne!(read, 0);
            frames.extend(decoder.push(&buffer[..read]).unwrap());
        }
        assert_eq!(frames, vec![Frame::Integer(-1)]);

        shutdown_tx.send(true).unwrap();
        let _ = task.await;
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[tokio::test]
    async fn single_node_server_serves_raft_backed_commands() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let data_dir = std::env::temp_dir().join(format!(
            "alias-cache-raft-server-test-{}",
            std::process::id()
        ));
        let config = Config {
            client_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            raft_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            data_dir: data_dir.clone(),
            ..Config::default()
        };
        let listener = TcpListener::bind(config.client_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = Arc::new(shutdown_rx);
        let raft = Arc::new(
            open_single_node(
                config.node_id,
                &config.data_dir,
                config.raft_addr.to_string(),
                None,
                10_000,
            )
            .await
            .unwrap(),
        );
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            handle_raft_connection(
                stream,
                shutdown,
                raft,
                config.protocol_limits(),
                SentinelContext::from_config(&config),
                None,
                None,
                crate::info::StatsContext::new("target/stats-test", 0, None),
                BatchCommitterHandle::direct(),
            )
            .await
        });

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(
                b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n",
            )
            .await
            .unwrap();
        let expected = b"+OK\r\n$5\r\nvalue\r\n";
        let mut output = Vec::with_capacity(expected.len());
        let mut buffer = [0_u8; 96];
        while output.len() < expected.len() {
            let read = tokio::time::timeout(Duration::from_secs(2), client.read(&mut buffer))
                .await
                .unwrap()
                .unwrap();
            assert_ne!(read, 0);
            output.extend_from_slice(&buffer[..read]);
        }
        assert_eq!(&output[..expected.len()], expected);

        shutdown_tx.send(true).unwrap();
        let _ = task.await;
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[tokio::test]
    async fn single_node_server_serves_read_only_sentinel_discovery() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let data_dir = std::env::temp_dir().join(format!(
            "alias-cache-sentinel-server-test-{}",
            std::process::id()
        ));
        let config = Config {
            client_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            raft_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            data_dir: data_dir.clone(),
            sentinel_master_name: "cache".to_string(),
            ..Config::default()
        };
        let listener = TcpListener::bind(config.client_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = Arc::new(shutdown_rx);
        let raft = Arc::new(
            open_single_node(
                config.node_id,
                &config.data_dir,
                config.raft_addr.to_string(),
                None,
                10_000,
            )
            .await
            .unwrap(),
        );
        let mut sentinel_context = SentinelContext::from_config(&config);
        sentinel_context.local_client_addr = addr;
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            handle_raft_connection(
                stream,
                shutdown,
                raft,
                config.protocol_limits(),
                sentinel_context,
                None,
                None,
                crate::info::StatsContext::new("target/stats-test", 0, None),
                BatchCommitterHandle::direct(),
            )
            .await
        });

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"*3\r\n$8\r\nSENTINEL\r\n$23\r\nGET-MASTER-ADDR-BY-NAME\r\n$5\r\ncache\r\n")
            .await
            .unwrap();
        let mut decoder = crate::protocol::Decoder::new(crate::protocol::ProtocolLimits::default());
        let mut buffer = [0_u8; 128];
        let response = loop {
            let read = tokio::time::timeout(Duration::from_secs(2), client.read(&mut buffer))
                .await
                .unwrap()
                .unwrap();
            assert_ne!(read, 0);
            let frames = decoder.push(&buffer[..read]).unwrap();
            if let Some(frame) = frames.into_iter().next() {
                break frame;
            }
        };
        assert_eq!(
            response,
            Frame::Array(vec![
                Frame::bulk_string("127.0.0.1"),
                Frame::bulk_string(addr.port().to_string()),
            ])
        );

        shutdown_tx.send(true).unwrap();
        let _ = task.await;
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[tokio::test]
    async fn cluster_servers_form_and_fail_over_without_seed() {
        use crate::raft::{Node, RaftRequest};
        use crate::state_machine::Operation;
        use bytes::Bytes;

        let root = unique_server_dir("cluster-failover");

        // Bind raft listeners first so the seeded membership can reference
        // concrete ports.
        let mut listeners = Vec::new();
        let mut nodes = BTreeMap::new();
        for index in 1..=3_u64 {
            let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            nodes.insert(
                index,
                Node {
                    addr: address.to_string(),
                },
            );
            listeners.push(listener);
        }

        let mut rafts = Vec::new();
        let mut rpc_tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let node_id = u64::try_from(index + 1).unwrap();
            let config = Config {
                node_id,
                bootstrap: index == 0,
                cluster_nodes: nodes.clone(),
                data_dir: root.join(format!("node-{node_id}")),
                ..Config::default()
            };
            let server = Server::new(config, watch::channel(false).1).unwrap();
            let (raft, _) = server.open_raft(None).await.unwrap();
            let (shutdown_tx, shutdown_rx) = watch::channel(false);
            let rpc_raft = raft.clone();
            rpc_tasks.push((
                shutdown_tx,
                tokio::spawn(async move {
                    serve_raft_rpc(listener, (*rpc_raft).clone(), shutdown_rx)
                        .await
                        .expect("rpc server should stop");
                }),
            ));
            rafts.push(raft);
        }

        // Non-seed voters must get past startup by waiting for any cluster
        // leader instead of blocking until they lead themselves.
        timeout(Duration::from_secs(10), async {
            for raft in &rafts {
                wait_for_any_leader(raft)
                    .await
                    .expect("leader wait should succeed");
            }
        })
        .await
        .expect("cluster servers should observe a leader");

        rafts.remove(0).shutdown().await.unwrap();
        let (leader_shutdown, leader_task) = rpc_tasks.remove(0);
        leader_shutdown.send(true).unwrap();
        leader_task.await.unwrap();

        let new_leader = timeout(Duration::from_secs(8), async {
            loop {
                match rafts[0].current_leader().await {
                    Some(node_id) if node_id != 1 => break node_id,
                    _ => tokio::time::sleep(Duration::from_millis(20)).await,
                }
            }
        })
        .await
        .expect("remaining voters should elect a new leader");
        let leader_raft = &rafts[usize::try_from(new_leader - 2).unwrap()];
        timeout(Duration::from_secs(5), async {
            loop {
                match leader_raft
                    .client_write(RaftRequest::Apply(Operation::Set {
                        key: Bytes::from_static(b"failover-key"),
                        value: Bytes::from_static(b"failover-value"),
                    }))
                    .await
                {
                    Ok(_) => break,
                    Err(openraft::error::RaftError::APIError(
                        openraft::error::ClientWriteError::ForwardToLeader(_),
                    )) => tokio::time::sleep(Duration::from_millis(25)).await,
                    Err(error) => panic!("failover write should succeed: {error}"),
                }
            }
        })
        .await
        .expect("failover write should finish");

        for raft in &rafts {
            raft.shutdown().await.unwrap();
        }
        for (shutdown_tx, task) in rpc_tasks {
            shutdown_tx.send(true).unwrap();
            task.await.unwrap();
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn watch_on_a_follower_still_guards_the_transaction() {
        let cluster = spawn_three_node_cluster("watch-follower").await;
        let leader = cluster.leader_index().await;
        let follower = (leader + 1) % 3;
        let mut leader_conn = TcpStream::connect(cluster.client_addrs[leader])
            .await
            .unwrap();
        let mut leader_frames = FrameReader::new();
        let mut conn = TcpStream::connect(cluster.client_addrs[follower])
            .await
            .unwrap();
        let mut frames = FrameReader::new();
        conn.write_all(&encode_command(&[b"SET", b"acct", b"100"]))
            .await
            .unwrap();
        assert_eq!(
            frames.next_frame(&mut conn).await,
            Frame::simple_string("OK")
        );

        // WATCH from a client on a follower, then the key changes on the
        // leader before EXEC. The expectations used to be dropped in
        // transit, so the follower's transaction committed blind.
        conn.write_all(&encode_command(&[b"WATCH", b"acct"]))
            .await
            .unwrap();
        assert_eq!(
            frames.next_frame(&mut conn).await,
            Frame::simple_string("OK")
        );
        leader_conn
            .write_all(&encode_command(&[b"SET", b"acct", b"999"]))
            .await
            .unwrap();
        assert_eq!(
            leader_frames.next_frame(&mut leader_conn).await,
            Frame::simple_string("OK")
        );
        for parts in [
            encode_command(&[b"MULTI"]),
            encode_command(&[b"SET", b"acct", b"0"]),
            encode_command(&[b"SET", b"audit", b"stolen"]),
            encode_command(&[b"EXEC"]),
        ] {
            conn.write_all(&parts).await.unwrap();
        }
        assert_eq!(
            frames.next_frame(&mut conn).await,
            Frame::simple_string("OK")
        );
        assert_eq!(
            frames.next_frame(&mut conn).await,
            Frame::simple_string("QUEUED")
        );
        assert_eq!(
            frames.next_frame(&mut conn).await,
            Frame::simple_string("QUEUED")
        );
        assert_eq!(
            frames.next_frame(&mut conn).await,
            Frame::Null,
            "EXEC from a follower must abort when the watched key changed"
        );
        conn.write_all(&encode_command(&[b"GET", b"acct"]))
            .await
            .unwrap();
        assert_eq!(
            frames.next_frame(&mut conn).await,
            Frame::bulk_string("999")
        );
        conn.write_all(&encode_command(&[b"EXISTS", b"audit"]))
            .await
            .unwrap();
        assert_eq!(frames.next_frame(&mut conn).await, Frame::Integer(0));

        // Nothing in between: the same flow from the follower commits.
        conn.write_all(&encode_command(&[b"WATCH", b"acct"]))
            .await
            .unwrap();
        assert_eq!(
            frames.next_frame(&mut conn).await,
            Frame::simple_string("OK")
        );
        for parts in [
            encode_command(&[b"MULTI"]),
            encode_command(&[b"SET", b"audit", b"clean"]),
            encode_command(&[b"EXEC"]),
        ] {
            conn.write_all(&parts).await.unwrap();
        }
        assert_eq!(
            frames.next_frame(&mut conn).await,
            Frame::simple_string("OK")
        );
        assert_eq!(
            frames.next_frame(&mut conn).await,
            Frame::simple_string("QUEUED")
        );
        assert_eq!(
            frames.next_frame(&mut conn).await,
            Frame::Array(vec![Frame::simple_string("OK")])
        );
        conn.write_all(&encode_command(&[b"GET", b"audit"]))
            .await
            .unwrap();
        assert_eq!(
            frames.next_frame(&mut conn).await,
            Frame::bulk_string("clean")
        );

        // A reserved peer-only name never leaves the client protocol.
        let mut reserved = vec![0_u8];
        reserved.extend_from_slice(b"WATCH-VERSIONS");
        conn.write_all(&encode_command(&[&reserved, b"acct"]))
            .await
            .unwrap();
        assert_eq!(
            frames.next_frame(&mut conn).await,
            Frame::error("ERR unknown command")
        );
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn transactions_run_reads_collect_errors_and_abort_on_queue_time_errors() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let config = Config {
            client_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            raft_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            data_dir: unique_server_dir("multi-semantics"),
            ..Config::default()
        };
        let listener = TcpListener::bind(config.client_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let data_dir = config.data_dir.clone();
        let shutdown = Arc::new(shutdown_rx);
        let raft = Arc::new(
            open_single_node(
                config.node_id,
                &config.data_dir,
                config.raft_addr.to_string(),
                None,
                10_000,
            )
            .await
            .unwrap(),
        );
        let limits = config.protocol_limits();
        let sentinel_context = SentinelContext::from_config(&config);
        let stats = crate::info::StatsContext::new("target/stats-test", 0, None);
        // Two clients at once: the second one races the first one's
        // transaction.
        let task = tokio::spawn(async move {
            let mut handlers = Vec::new();
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                handlers.push(tokio::spawn(handle_raft_connection(
                    stream,
                    shutdown.clone(),
                    raft.clone(),
                    limits,
                    sentinel_context.clone(),
                    None,
                    None,
                    stats.clone(),
                    BatchCommitterHandle::direct(),
                )));
            }
            for handler in handlers {
                let _ = handler.await;
            }
        });
        let mut frames = FrameReader::new();
        let mut client = TcpStream::connect(addr).await.unwrap();
        async fn round(client: &mut TcpStream, frames: &mut FrameReader, parts: &[&[u8]]) -> Frame {
            client.write_all(&encode_command(parts)).await.unwrap();
            frames.next_frame(client).await
        }
        let queued = Frame::simple_string("QUEUED");
        let ok = || Frame::simple_string("OK");

        // A read and a no-op pop inside MULTI: both used to fail the whole
        // EXEC with "transaction command must be a replicated write".
        assert_eq!(
            round(&mut client, &mut frames, &[b"RPUSH", b"q", b"x"]).await,
            Frame::Integer(1)
        );
        assert_eq!(round(&mut client, &mut frames, &[b"MULTI"]).await, ok());
        assert_eq!(
            round(&mut client, &mut frames, &[b"LPOP", b"q"]).await,
            queued
        );
        assert_eq!(
            round(&mut client, &mut frames, &[b"LPOP", b"q"]).await,
            queued
        );
        assert_eq!(
            round(&mut client, &mut frames, &[b"SET", b"done", b"1"]).await,
            queued
        );
        assert_eq!(
            round(&mut client, &mut frames, &[b"GET", b"done"]).await,
            queued
        );
        assert_eq!(round(&mut client, &mut frames, &[b"PING"]).await, queued);
        assert_eq!(
            round(&mut client, &mut frames, &[b"EXEC"]).await,
            Frame::Array(vec![
                Frame::bulk_string("x"),
                Frame::Null,
                ok(),
                Frame::bulk_string("1"),
                Frame::simple_string("PONG"),
            ])
        );

        // A command that can never run is reported when queued and dooms
        // the transaction: EXEC answers EXECABORT and runs nothing.
        assert_eq!(round(&mut client, &mut frames, &[b"MULTI"]).await, ok());
        assert_eq!(
            round(&mut client, &mut frames, &[b"SET", b"a"]).await,
            Frame::error("ERR wrong number of arguments for 'set' command")
        );
        assert_eq!(
            round(&mut client, &mut frames, &[b"SET", b"b", b"2"]).await,
            queued
        );
        assert_eq!(
            round(&mut client, &mut frames, &[b"EXEC"]).await,
            Frame::error("EXECABORT Transaction discarded because previous errors.")
        );
        assert_eq!(
            round(&mut client, &mut frames, &[b"EXISTS", b"a", b"b"]).await,
            Frame::Integer(0)
        );
        assert_eq!(round(&mut client, &mut frames, &[b"MULTI"]).await, ok());
        assert_eq!(
            round(&mut client, &mut frames, &[b"NOPE"]).await,
            Frame::error("ERR unknown command 'NOPE'")
        );
        assert_eq!(
            round(&mut client, &mut frames, &[b"EXEC"]).await,
            Frame::error("EXECABORT Transaction discarded because previous errors.")
        );

        // A runtime failure is one error element; the rest still commit.
        assert_eq!(
            round(&mut client, &mut frames, &[b"SET", b"k", b"abc"]).await,
            ok()
        );
        assert_eq!(round(&mut client, &mut frames, &[b"MULTI"]).await, ok());
        assert_eq!(
            round(&mut client, &mut frames, &[b"SET", b"j", b"1"]).await,
            queued
        );
        assert_eq!(
            round(&mut client, &mut frames, &[b"INCR", b"k"]).await,
            queued
        );
        assert_eq!(
            round(&mut client, &mut frames, &[b"EXEC"]).await,
            Frame::Array(vec![
                ok(),
                Frame::error("ERR value is not an integer or out of range"),
            ])
        );
        assert_eq!(
            round(&mut client, &mut frames, &[b"GET", b"j"]).await,
            Frame::bulk_string("1")
        );

        // UNWATCH is queued; it drops the WATCH before the CAS check, so a
        // change to the key no longer aborts.
        assert_eq!(
            round(&mut client, &mut frames, &[b"WATCH", b"k"]).await,
            ok()
        );
        assert_eq!(round(&mut client, &mut frames, &[b"MULTI"]).await, ok());
        assert_eq!(round(&mut client, &mut frames, &[b"UNWATCH"]).await, queued);
        assert_eq!(
            round(&mut client, &mut frames, &[b"SET", b"k", b"mine"]).await,
            queued
        );
        let mut other = TcpStream::connect(addr).await.unwrap();
        assert_eq!(
            round(&mut other, &mut frames, &[b"SET", b"k", b"theirs"]).await,
            ok()
        );
        assert_eq!(
            round(&mut client, &mut frames, &[b"EXEC"]).await,
            Frame::Array(vec![ok()])
        );
        assert_eq!(
            round(&mut client, &mut frames, &[b"GET", b"k"]).await,
            Frame::bulk_string("mine")
        );

        // Scripts cannot be queued, control commands take no arguments,
        // and an empty queue answers with an empty array.
        assert_eq!(round(&mut client, &mut frames, &[b"MULTI"]).await, ok());
        assert_eq!(
            round(&mut client, &mut frames, &[b"EVAL", b"return 1", b"0"]).await,
            Frame::error("ERR script commands are not supported inside MULTI")
        );
        assert_eq!(
            round(&mut client, &mut frames, &[b"EXEC"]).await,
            Frame::error("EXECABORT Transaction discarded because previous errors.")
        );
        assert_eq!(
            round(&mut client, &mut frames, &[b"MULTI", b"x"]).await,
            Frame::error("ERR wrong number of arguments for 'multi' command")
        );
        assert_eq!(round(&mut client, &mut frames, &[b"MULTI"]).await, ok());
        // An empty queue answers `*0`. The shared test decoder skips empty
        // arrays (they are a no-op on the command side), so read the raw
        // bytes for this one.
        client.write_all(&encode_command(&[b"EXEC"])).await.unwrap();
        let mut raw = [0_u8; 4];
        client.read_exact(&mut raw).await.unwrap();
        assert_eq!(&raw, b"*0\r\n");

        shutdown_tx.send(true).unwrap();
        let _ = task.await;
        let _ = std::fs::remove_dir_all(data_dir);
    }
}
