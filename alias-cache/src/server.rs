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
use crate::protocol::{Decoder, Frame, Request, RespVersion, command_from_frame, integer};
use crate::raft::{
    ACCEPT_RETRY_DELAY, BatchCommitterHandle, ClientBatchOutcome, ClientRequestOutcome, RaftHandle,
    accept_failure_passes, client_batch_fits, enable_raft_runtime, execute_client_request_with_id,
    execute_transaction_request_with_id, new_client_request_id,
    new_tcp_raft_for_server_with_metrics, open_single_node_with_metrics, run_clock_observer,
    run_core_watchdog, run_expiration_worker, save_raft_snapshot,
    send_client_batch_request_with_ids, send_client_request_with_id,
    send_transaction_request_with_id, serve_raft_rpc_with_tls, split_client_batch_requests,
    wait_for_any_leader, watch_cluster_place, watch_key_versions,
};
use crate::sentinel::{self, SentinelContext};
use crate::state_machine::{
    ClientRequestId, batch_request_has_unique_keys, is_batchable_write, is_replicated_write,
};
use crate::tasks::{CriticalTasks, FatalSignal};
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
        let (fatal, stopped) = FatalSignal::channel();
        self.serve(fatal, stopped).await
    }

    /// `run`, with the signal that stops the node where a test can raise it.
    async fn serve(
        self,
        fatal: FatalSignal,
        mut stopped: watch::Receiver<Option<String>>,
    ) -> Result<()> {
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
        // What the node cannot do without is started through `critical`:
        // when one of those tasks dies, `stopped` says so and the node goes
        // down with an error instead of serving on without it.
        let critical = CriticalTasks::new(fatal.clone(), self.shutdown.clone());
        let shutdown = Arc::new(self.shutdown);
        let raft_shutdown = shutdown.as_ref().clone();
        let rpc_raft = raft.clone();
        critical.spawn_fallible("raft rpc listener", async move {
            serve_raft_rpc_with_tls(
                raft_listener,
                (*rpc_raft).clone(),
                raft_shutdown,
                raft_tls_acceptor,
            )
            .await
        });
        let time_worker_raft = raft.clone();
        let time_worker_shutdown = shutdown.as_ref().clone();
        critical.spawn(
            "clock observer",
            run_clock_observer(
                time_worker_raft,
                time_worker_shutdown,
                std::time::Duration::from_millis(200),
            ),
        );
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
        // What SHUTDOWN raises: the listener stops and the node goes down.
        let stop_server = Arc::new(tokio::sync::Notify::new());
        critical.spawn(
            "expiry worker",
            run_expiration_worker(
                expiration_worker_raft,
                node_id,
                expiration_worker_shutdown,
                std::time::Duration::from_secs(1),
            ),
        );
        // One coalescing committer per node: every connection's batch joins
        // whatever is already queued, so raft appends grow with load instead
        // of connection count.
        let batch_committer = BatchCommitterHandle::spawn_watched((*raft).clone(), &critical);
        // Set on the way out, before the raft node is shut down: the
        // watchdog must not take a shutdown of the node's own making for
        // the raft core dying.
        let closing = Arc::new(std::sync::atomic::AtomicBool::new(false));
        critical.spawn(
            "raft core watchdog",
            run_core_watchdog(Arc::clone(&raft), Arc::clone(&closing), critical.clone()),
        );
        if !self.config.cluster_nodes.is_empty() {
            tokio::spawn(watch_cluster_place(
                (*raft).clone(),
                self.config.node_id,
                |leader_here, leader| info!(leader_here, ?leader, "place in the cluster"),
            ));
        }
        if !self.config.cluster_nodes.is_empty() {
            // A node without a quorum waits here for as long as it takes. A
            // shutdown or a dead task stops it here as much as it would
            // once it serves.
            tokio::select! {
                result = wait_for_any_leader(&raft) => result?,
                result = wait_for_shutdown(shutdown.clone()) => {
                    result?;
                    info!("client listener stopped");
                    return stop_node(&raft, &closing, &critical, Stop::Asked).await;
                }
                _ = stopped.changed() => {
                    return stop_node(&raft, &closing, &critical, Stop::Fault).await;
                }
            }
        }
        info!(addr = %self.config.client_addr, "ready to accept connections");
        loop {
            tokio::select! {
                result = listener.accept() => {
                    let (stream, peer) = match result {
                        Ok(accepted) => accepted,
                        Err(error) if accept_failure_passes(&error) => {
                            warn!(%error, "accepting a client connection failed, going on");
                            tokio::time::sleep(ACCEPT_RETRY_DELAY).await;
                            continue;
                        }
                        Err(source) => {
                            return Err(Error::io("accept client connection", source));
                        }
                    };
                    // Small RESP replies must not wait on Nagle + delayed-ACK
                    // (worth tens of ms per exchange on interactive workloads).
                    if let Err(error) = stream.set_nodelay(true) {
                        warn!(%peer, %error, "a client connection could not skip Nagle, dropping it");
                        continue;
                    }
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
                    let child_stop = Arc::clone(&stop_server);
                    let endpoints = stream
                        .peer_addr()
                        .ok()
                        .zip(stream.local_addr().ok())
                        .map(|(peer, local)| (peer.to_string(), local.to_string()));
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
                        let client = ClientState::new(endpoints, child_stop);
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
                                        client,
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
                                    client,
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
                _ = stop_server.notified() => {
                    info!("shutdown asked for by a client");
                    return stop_node(&raft, &closing, &critical, Stop::Asked).await;
                }
                result = wait_for_shutdown(shutdown.clone()) => {
                    result?;
                    info!("client listener stopped");
                    return stop_node(&raft, &closing, &critical, Stop::Asked).await;
                }
                // Only a task raising a reason gets here.
                _ = stopped.changed() => {
                    return stop_node(&raft, &closing, &critical, Stop::Fault).await;
                }
            }
        }
    }
}

/// Why the node stops.
#[derive(Clone, Copy)]
enum Stop {
    /// SHUTDOWN from a client, or the shutdown signal.
    Asked,
    /// A task the node needs is gone; the reason is with [`CriticalTasks`].
    Fault,
}

/// Take the raft node down and say how the run ended. Whoever asked for the
/// stop, the first task that went down is the cause, and a shutdown that
/// came after it is not.
async fn stop_node(
    raft: &RaftHandle,
    closing: &std::sync::atomic::AtomicBool,
    critical: &CriticalTasks,
    stop: Stop,
) -> Result<()> {
    // From here on nothing that ends is a fault, and the watchdog must not
    // take the raft node's shutdown for the core dying.
    critical.stop();
    closing.store(true, std::sync::atomic::Ordering::SeqCst);
    let shut_down = match stop {
        Stop::Asked => raft.shutdown().await,
        // The raft core may be what died: shut what is left of it down as
        // well as it can be, but not for ever.
        Stop::Fault => {
            match tokio::time::timeout(std::time::Duration::from_secs(5), raft.shutdown()).await {
                Ok(shut_down) => shut_down,
                Err(_) => {
                    warn!("shutting the raft node down did not finish in time");
                    Ok(())
                }
            }
        }
    };
    match critical.reason() {
        Some(cause) => Err(Error::server(cause)),
        None if matches!(stop, Stop::Asked) => {
            shut_down.map_err(|error| Error::server(format!("shutdown raft node: {error}")))
        }
        None => Err(Error::server("a task the node needs is gone")),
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
    let client = ClientState::new(None, Arc::new(tokio::sync::Notify::new()));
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
                            let resp = if resp_version == RespVersion::Resp3 { 3 } else { 2 };
                            client.note_command(&request, resp, false);
                            if let Some(response) = connection_command(
                                &request,
                                &client,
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
                    if client.closing.swap(false, std::sync::atomic::Ordering::Relaxed) {
                        return close_connection(&mut stream).await;
                    }
                    write_frame(&mut stream, response, resp_version).await?;
                }
            }
            result = wait_for_shutdown(shutdown.clone()) => {
                result?;
                return close_connection(&mut stream).await;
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
    client: ClientState,
) -> Result<()> {
    let mut decoder = Decoder::new(limits);
    let mut input = [0_u8; 8 * 1024];
    let mut transaction: Option<TransactionState> = None;
    let mut watched: BTreeMap<Bytes, Option<u64>> = BTreeMap::new();
    let mut resp_version = RespVersion::Resp2;
    let mut authenticated = password.is_none();
    // Taken once: a read then runs on this connection's task, under the
    // state's lock, instead of waiting its turn on the state machine's
    // worker with every other read on the node.
    let live = crate::raft::live_state(&raft).await;
    let client = client.on_node(crate::raft::node_id(&raft));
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
                // Of a whole segment CLIENT LIST can only ever show the
                // last command, so only that one is noted: once a segment,
                // not once a command.
                if let Some(Ok(request)) = parsed.last() {
                    let resp = if resp_version == RespVersion::Resp3 { 3 } else { 2 };
                    client.note_command(request, resp, transaction.is_some());
                }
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
                // path: that is where the NOAUTH gate lives. So does a
                // RESP2 subscriber: every command of theirs is checked there
                // against the few it may run, since any other reply could
                // not be told from a message.
                let gated = resp_version == RespVersion::Resp2
                    && client.record.subscriber.is_subscribed();
                let parallel = transaction.is_none()
                    && !gated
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
                                    execute_read_run_with_tls(
                                        &raft,
                                        live.as_ref(),
                                        run,
                                        tls_connector.clone(),
                                    )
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
                    // `None`: pub/sub answered with pushes of its own, which
                    // went out in their turn already.
                    let response: Option<Frame> = match parsed {
                        Ok(request) => match pubsub_step(
                            &raft,
                            &client,
                            &request,
                            transaction.is_some(),
                            resp_version,
                            password.is_none() || authenticated,
                            tls_connector.clone(),
                        )
                        .await
                        {
                            PubSubStep::Pass => Some(
                                handle_transaction_command(
                                    &raft,
                                    &mut transaction,
                                    &mut watched,
                                    &client,
                                    request,
                                    &sentinel_context,
                                    &stats,
                                    &mut resp_version,
                                    &mut authenticated,
                                    password.as_deref(),
                                    tls_connector.clone(),
                                )
                                .await,
                            ),
                            PubSubStep::Answered(frame) => Some(frame),
                            PubSubStep::Pushed => {
                                // A confirmation is a reply like any other:
                                // what was answered before it goes first, and
                                // it goes before what is answered after.
                                flush_buffered(&mut stream, &mut output).await?;
                                write_pushes(&client, &mut stream, resp_version).await?;
                                None
                            }
                        },
                        Err(error) => Some(crate::protocol::error_frame(error)),
                    };
                    // SHUTDOWN answers by closing.
                    if client.closing.swap(false, std::sync::atomic::Ordering::Relaxed) {
                        flush_buffered(&mut stream, &mut output).await?;
                        return close_connection(&mut stream).await;
                    }
                    if let Some(response) = response {
                        buffer_response(&mut stream, &mut output, &response, resp_version)
                            .await?;
                    }
                }
                flush_buffered(&mut stream, &mut output).await?;
                if quit {
                    return close_connection(&mut stream).await;
                }
                // What was published to the connection while it was at work.
                write_pushes(&client, &mut stream, resp_version).await?;
            }
            result = wait_for_shutdown(shutdown.clone()) => {
                result?;
                return close_connection(&mut stream).await;
            }
            // A message for a subscriber arrives whenever it is published.
            _ = client.record.subscriber.waiting() => {
                write_pushes(&client, &mut stream, resp_version).await?;
            }
            _ = client.killed() => return close_connection(&mut stream).await,
        }
    }
}

/// Write what pub/sub delivered to the connection and it has not written
/// yet. A subscriber that let too much pile up is let go instead.
async fn write_pushes(
    client: &ClientState,
    stream: &mut (impl tokio::io::AsyncWrite + Unpin),
    resp_version: RespVersion,
) -> Result<()> {
    let subscriber = &client.record.subscriber;
    if subscriber.is_dropped() {
        return close_connection(stream).await;
    }
    let frames = subscriber.take_pending();
    if frames.is_empty() {
        return Ok(());
    }
    let mut output = BytesMut::new();
    for frame in frames {
        buffer_response(stream, &mut output, &frame, resp_version).await?;
    }
    flush_buffered(stream, &mut output).await
}

/// What becomes of a pub/sub command on a connection outside MULTI.
enum PubSubStep {
    /// Another command's, or one queued for EXEC.
    Pass,
    /// One reply, in the ordinary place.
    Answered(Frame),
    /// Its confirmations are in front of the connection, and went out in
    /// their turn among the replies.
    Pushed,
}

/// A pub/sub command outside MULTI, and the gate a subscriber lives behind
/// under RESP2, where a reply to anything else could not be told from a
/// message. The gate comes first, as it does in Redis: then a command inside
/// a transaction is left to be queued, to run at EXEC in its turn.
#[allow(clippy::too_many_arguments)]
async fn pubsub_step(
    raft: &RaftHandle,
    client: &ClientState,
    request: &crate::protocol::Request,
    in_multi: bool,
    resp_version: RespVersion,
    authenticated: bool,
    tls_connector: Option<TlsConnector>,
) -> PubSubStep {
    let crate::protocol::Request::Command(arguments) = request;
    let Some(command) = arguments.first() else {
        return PubSubStep::Pass;
    };
    let subscriber = &client.record.subscriber;
    if resp_version == RespVersion::Resp2
        && subscriber.is_subscribed()
        && !crate::pubsub::allowed_in_subscribe_mode(command)
    {
        // What is wrong with the command is said first, the way Redis does,
        // by whoever would answer it.
        let broken = if is_local_command(command) {
            check_local_command(request).err()
        } else if is_script_command(command) {
            check_script_shape(request).err()
        } else if is_transaction_word(command) {
            transaction_shape_error(arguments)
        } else {
            crate::state_machine::StateMachine::validate_queued_command(request)
                .err()
                .map(Frame::error)
        };
        return PubSubStep::Answered(
            broken.unwrap_or_else(|| crate::pubsub::not_in_this_context(&listed_name(arguments))),
        );
    }
    if in_multi || !authenticated || !crate::pubsub::is_command(command) {
        return PubSubStep::Pass;
    }
    match crate::pubsub::execute(raft, &client.pubsub, subscriber, request, tls_connector).await {
        Some(crate::pubsub::Outcome::Reply(frame)) => PubSubStep::Answered(frame),
        Some(crate::pubsub::Outcome::Confirmations(frames)) => {
            subscriber.queue(frames);
            PubSubStep::Pushed
        }
        None => PubSubStep::Pass,
    }
}

fn is_transaction_word(command: &[u8]) -> bool {
    [b"MULTI".as_slice(), b"EXEC", b"DISCARD", b"WATCH"]
        .iter()
        .any(|word| command.eq_ignore_ascii_case(word))
}

/// What is wrong with the shape of MULTI, EXEC, DISCARD and WATCH: nothing
/// once theirs is right.
fn transaction_shape_error(arguments: &[Bytes]) -> Option<Frame> {
    let command = arguments.first()?.as_ref();
    let name = [
        (b"MULTI".as_slice(), "multi"),
        (b"EXEC", "exec"),
        (b"DISCARD", "discard"),
        (b"WATCH", "watch"),
    ]
    .into_iter()
    .find(|(word, _)| command.eq_ignore_ascii_case(word))
    .map(|(_, name)| name)?;
    let wrong = if name == "watch" {
        arguments.len() < 2
    } else {
        arguments.len() != 1
    };
    wrong.then(|| {
        Frame::error(format!(
            "ERR wrong number of arguments for '{name}' command"
        ))
    })
}

async fn close_connection(stream: &mut (impl tokio::io::AsyncWrite + Unpin)) -> Result<()> {
    stream
        .shutdown()
        .await
        .map_err(|source| Error::io("close client connection", source))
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
    b"SAVE",
    b"BGSAVE",
    b"LASTSAVE",
    // Lua executes on the leader through the ordered path's handler;
    // the parallel staging has no branch for it.
    b"EVAL",
    b"EVALSHA",
    b"SCRIPT",
    b"SUBSCRIBE",
    b"UNSUBSCRIBE",
    b"PSUBSCRIBE",
    b"PUNSUBSCRIBE",
    b"SSUBSCRIBE",
    b"SUNSUBSCRIBE",
    b"PUBLISH",
    b"SMESSAGE",
    b"PUBSUB",
];

/// Connection-level command names that must stay on the ordered path.
const fn connection_command_names() -> &'static [&'static [u8]; 20] {
    &[
        b"HELLO",
        b"AUTH",
        b"QUIT",
        b"SELECT",
        b"PING",
        b"ECHO",
        b"CONFIG",
        b"CLIENT",
        b"TIME",
        b"SHUTDOWN",
        b"RESET",
        b"SUBSCRIBE",
        b"UNSUBSCRIBE",
        b"PSUBSCRIBE",
        b"PUNSUBSCRIBE",
        b"SSUBSCRIBE",
        b"SUNSUBSCRIBE",
        b"PUBLISH",
        b"SMESSAGE",
        b"PUBSUB",
    ]
}

fn connection_command(
    request: &crate::protocol::Request,
    client: &ClientState,
    resp_version: &mut RespVersion,
    authenticated: &mut bool,
    configured_password: Option<&[u8]>,
) -> Option<Frame> {
    let crate::protocol::Request::Command(arguments) = request;
    let command = arguments.first()?;
    if command.eq_ignore_ascii_case(b"HELLO") {
        return Some(hello_command(
            arguments,
            client,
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
    if crate::pubsub::is_command(command) {
        // The shape only. What a pub/sub command does is its connection's
        // to do, on the node it is on.
        if let Some(error) = crate::pubsub::check(request) {
            return Some(error);
        }
    }
    if command.eq_ignore_ascii_case(b"SELECT") {
        return Some(select_command(arguments));
    }
    if command.eq_ignore_ascii_case(b"PING") {
        if ![1, 2].contains(&arguments.len()) {
            return Some(Frame::error(
                "ERR wrong number of arguments for 'ping' command",
            ));
        }
        if *resp_version == RespVersion::Resp2 && client.record.subscriber.is_subscribed() {
            // An array, like every other reply to a subscriber: a bare
            // PONG would read as one.
            return Some(Frame::Array(vec![
                Frame::bulk_string("pong"),
                Frame::bulk_string(arguments.get(1).cloned().unwrap_or_default()),
            ]));
        }
        return Some(match arguments.len() {
            1 => Frame::simple_string("PONG"),
            _ => Frame::bulk_string(arguments[1].clone()),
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
    if command.eq_ignore_ascii_case(b"CLIENT") {
        return Some(client_command(arguments, client));
    }
    if command.eq_ignore_ascii_case(b"TIME") {
        return Some(match arguments.len() {
            1 => time_command(),
            _ => Frame::error("ERR wrong number of arguments for 'time' command"),
        });
    }
    if command.eq_ignore_ascii_case(b"SHUTDOWN") {
        return Some(shutdown_command(arguments, client));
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

/// SELECT index: one database exists, so only 0 is taken. The index is
/// read the way Redis reads it, as a C int.
fn select_command(arguments: &[Bytes]) -> Frame {
    let [_, index] = arguments else {
        return Frame::error("ERR wrong number of arguments for 'select' command");
    };
    match integer(index).and_then(|index| i32::try_from(index).ok()) {
        Some(0) => Frame::simple_string("OK"),
        Some(_) => Frame::error("ERR DB index is out of range"),
        None => Frame::error("ERR value is not an integer or out of range"),
    }
}

/// TIME: seconds and microseconds past the epoch, as Redis prints them.
fn time_command() -> Frame {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    Frame::Array(vec![
        Frame::bulk_string(now.as_secs().to_string()),
        Frame::bulk_string(now.subsec_micros().to_string()),
    ])
}

/// SHUTDOWN [NOSAVE|SAVE|NOW|FORCE|ABORT]: there is no reply, the server
/// stops. SAVE and NOSAVE name an RDB there is no equivalent of: the log
/// is the durability, and stopping is what they both come to.
fn shutdown_command(arguments: &[Bytes], client: &ClientState) -> Frame {
    // What of SAVE and NOSAVE was asked for, and whether anything was.
    let (mut saving, mut flags, mut abort) = (None, false, false);
    for argument in &arguments[1..] {
        if argument.eq_ignore_ascii_case(b"ABORT") {
            abort = true;
        } else if argument.eq_ignore_ascii_case(b"SAVE") || argument.eq_ignore_ascii_case(b"NOSAVE")
        {
            let save = argument.eq_ignore_ascii_case(b"SAVE");
            if saving.is_some_and(|before| before != save) {
                return Frame::error("ERR syntax error");
            }
            saving = Some(save);
            flags = true;
        } else if argument.eq_ignore_ascii_case(b"NOW") || argument.eq_ignore_ascii_case(b"FORCE") {
            flags = true;
        } else {
            return Frame::error("ERR syntax error");
        }
    }
    // A shutdown here is over before it could be aborted.
    if abort {
        return if flags {
            Frame::error("ERR syntax error")
        } else {
            Frame::error("ERR No shutdown in progress.")
        };
    }
    client.stop_server.notify_one();
    client
        .closing
        .store(true, std::sync::atomic::Ordering::Relaxed);
    Frame::Null
}

/// Text a client may put on its own line in CLIENT LIST: printable ASCII
/// and no space, so the line still splits by fields.
fn plain_client_text(value: &[u8]) -> bool {
    value.iter().all(|byte| (b'!'..=b'~').contains(byte))
}

const BAD_CLIENT_TEXT: &str =
    "ERR Client names cannot contain spaces, newlines or special characters.";

fn text(value: &[u8]) -> String {
    String::from_utf8_lossy(value).into_owned()
}

/// CLIENT subcommand [arguments...]: what the server knows about its own
/// connections.
fn client_command(arguments: &[Bytes], client: &ClientState) -> Frame {
    let [_, name, rest @ ..] = arguments else {
        return Frame::error("ERR wrong number of arguments for 'client' command");
    };
    let is = |subcommand: &[u8]| name.eq_ignore_ascii_case(subcommand);
    // on|off, as CLIENT NO-EVICT and CLIENT NO-TOUCH read it.
    let switch = |flag: &std::sync::atomic::AtomicBool| match rest {
        [value] if value.eq_ignore_ascii_case(b"on") => {
            flag.store(true, std::sync::atomic::Ordering::Relaxed);
            Frame::simple_string("OK")
        }
        [value] if value.eq_ignore_ascii_case(b"off") => {
            flag.store(false, std::sync::atomic::Ordering::Relaxed);
            Frame::simple_string("OK")
        }
        [_] => Frame::error("ERR syntax error"),
        _ => client_arity_error(name),
    };
    if is(b"ID") {
        return match rest {
            [] => Frame::Integer(client.id() as i64),
            _ => client_arity_error(name),
        };
    }
    if is(b"GETNAME") {
        return match rest {
            // No name, or a name removed with an empty one, reads as nil.
            [] => match client.name() {
                name if name.is_empty() => Frame::Null,
                name => Frame::BulkString(name),
            },
            _ => client_arity_error(name),
        };
    }
    if is(b"SETNAME") {
        return match rest {
            [proposed] if !plain_client_text(proposed) => Frame::error(BAD_CLIENT_TEXT),
            [proposed] => {
                client.set_name(proposed.clone());
                Frame::simple_string("OK")
            }
            _ => client_arity_error(name),
        };
    }
    if is(b"SETINFO") {
        let [option, value] = rest else {
            return client_arity_error(name);
        };
        // An empty value clears the field.
        let library = match option.to_ascii_lowercase().as_slice() {
            b"lib-name" => (Some(value.clone()), None),
            b"lib-ver" => (None, Some(value.clone())),
            _ => return Frame::error(format!("ERR Unrecognized option '{}'", text(option))),
        };
        if !plain_client_text(value) {
            return Frame::error(format!(
                "ERR {} cannot contain spaces, newlines or special characters.",
                text(option)
            ));
        }
        client.set_library(library.0, library.1);
        return Frame::simple_string("OK");
    }
    if is(b"INFO") {
        return match rest {
            [] => verbatim(client.line()),
            _ => client_arity_error(name),
        };
    }
    if is(b"LIST") {
        return client_list(rest);
    }
    if is(b"KILL") {
        return client_kill(rest, client.id());
    }
    if is(b"NO-EVICT") {
        return switch(&client.no_evict);
    }
    if is(b"NO-TOUCH") {
        return switch(&client.no_touch);
    }
    if is(b"UNPAUSE") {
        return match rest {
            // Nothing here is ever paused, so there is nothing to undo.
            [] => Frame::simple_string("OK"),
            _ => client_arity_error(name),
        };
    }
    Frame::error(format!(
        "ERR Unknown subcommand or wrong number of arguments for '{}'. Try CLIENT HELP.",
        text(name)
    ))
}

/// The arity error of a CLIENT subcommand, worded the way Redis words a
/// subcommand's.
fn client_arity_error(subcommand: &[u8]) -> Frame {
    Frame::error(format!(
        "ERR wrong number of arguments for 'client|{}' command",
        text(subcommand).to_lowercase()
    ))
}

/// A multi-line reply the way CLIENT LIST and CLIENT INFO send it: a
/// verbatim text string on RESP3, a bulk string on RESP2.
fn verbatim(lines: String) -> Frame {
    Frame::VerbatimString {
        format: Bytes::from_static(b"txt"),
        data: Bytes::from(lines),
    }
}

/// CLIENT LIST [TYPE type | ID id...]: a line for every matching connection.
fn client_list(filters: &[Bytes]) -> Frame {
    if let [keyword, kind] = filters {
        if keyword.eq_ignore_ascii_case(b"TYPE") {
            if !is_client_kind(kind) {
                return Frame::error(format!("ERR Unknown client type '{}'", text(kind)));
            }
            return verbatim(
                live_clients()
                    .iter()
                    .filter(|record| is_of_kind(record, kind))
                    .map(|record| line_of(record))
                    .collect(),
            );
        }
    }
    if filters.len() > 1 && filters[0].eq_ignore_ascii_case(b"ID") {
        let live = live_clients();
        let mut lines = String::new();
        for id in &filters[1..] {
            // Any integer is an id; one that names nobody adds no line.
            let Some(id) = integer(id) else {
                return Frame::error("ERR Invalid client ID");
            };
            if let Some(record) = live.iter().find(|record| record.id as i64 == id) {
                lines.push_str(&line_of(record));
            }
        }
        return verbatim(lines);
    }
    if !filters.is_empty() {
        return Frame::error("ERR syntax error");
    }
    verbatim(
        live_clients()
            .iter()
            .map(|record| line_of(record))
            .collect(),
    )
}

/// The client types CLIENT LIST and CLIENT KILL name.
fn is_client_kind(kind: &[u8]) -> bool {
    matches!(
        kind.to_ascii_lowercase().as_slice(),
        b"normal" | b"master" | b"replica" | b"pubsub"
    )
}

/// Whether a connection is of a CLIENT LIST type. Every connection here is
/// normal or a subscriber: nothing is a master or a replica of a client.
fn is_of_kind(record: &ClientRecord, kind: &[u8]) -> bool {
    let subscribed = record.subscriber.is_subscribed();
    match kind.to_ascii_lowercase().as_slice() {
        b"normal" => !subscribed,
        b"pubsub" => subscribed,
        _ => false,
    }
}

/// CLIENT KILL [filters...]: close every connection the filters all name,
/// and answer how many. One address on its own is the form the command
/// began with: the caller may be the one killed, and the reply is OK or an
/// error, not a count.
fn client_kill(filters: &[Bytes], caller: u64) -> Frame {
    if filters.is_empty() {
        return Frame::error("ERR syntax error");
    }
    let old_form = filters.len() == 1;
    let (mut id, mut kind, mut address, mut local) = (0_u64, None, None, None);
    // The old form can kill its own caller; the filter form spares it
    // unless SKIPME NO says otherwise.
    let mut skipme = !old_form;
    if old_form {
        address = Some(text(&filters[0]));
    }
    let mut index = 0;
    while !old_form && index < filters.len() {
        let keyword = filters[index].to_ascii_uppercase();
        let Some(value) = filters.get(index + 1) else {
            return Frame::error("ERR syntax error");
        };
        match keyword.as_slice() {
            b"ID" => {
                let Some(parsed) = integer(value).filter(|id| *id > 0) else {
                    return Frame::error("ERR client-id should be greater than 0");
                };
                id = parsed as u64;
            }
            b"TYPE" => {
                if !is_client_kind(value) {
                    return Frame::error(format!("ERR Unknown client type '{}'", text(value)));
                }
                kind = Some(text(value).to_ascii_lowercase());
            }
            b"ADDR" => address = Some(text(value)),
            b"LADDR" => local = Some(text(value)),
            // The default user is the only user there is, spelled just so;
            // a connection by it is every connection.
            b"USER" if value.as_ref() == &b"default"[..] => {}
            b"USER" => return Frame::error(format!("ERR No such user '{}'", text(value))),
            b"SKIPME" if value.eq_ignore_ascii_case(b"yes") => skipme = true,
            b"SKIPME" if value.eq_ignore_ascii_case(b"no") => skipme = false,
            b"SKIPME" => return Frame::error("ERR syntax error"),
            _ => return Frame::error("ERR syntax error"),
        }
        index += 2;
    }
    let targets: Vec<Arc<ClientRecord>> = live_clients()
        .into_iter()
        .filter(|record| {
            address.as_ref().is_none_or(|known| known == &record.addr)
                && local.as_ref().is_none_or(|known| known == &record.laddr)
                && kind
                    .as_ref()
                    .is_none_or(|kind| is_of_kind(record, kind.as_bytes()))
                && (id == 0 || record.id == id)
                && !(skipme && record.id == caller)
        })
        .collect();
    for record in &targets {
        record.kill.notify_one();
    }
    if old_form {
        return if targets.is_empty() {
            Frame::error("ERR No such client")
        } else {
            Frame::simple_string("OK")
        };
    }
    Frame::Integer(targets.len() as i64)
}

/// Unix time in milliseconds.
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |passed| {
            u64::try_from(passed.as_millis()).unwrap_or(u64::MAX)
        })
}

/// The listed client connections, for CLIENT LIST and CLIENT KILL. The
/// entries are weak: a connection that ended drops out with its task.
static CLIENTS: std::sync::OnceLock<std::sync::Mutex<Vec<std::sync::Weak<ClientRecord>>>> =
    std::sync::OnceLock::new();
static NEXT_CLIENT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// One connection's line in CLIENT LIST, and how CLIENT KILL reaches it.
struct ClientRecord {
    id: u64,
    /// The peer and the local end, as text; empty on a connection that is
    /// not on a socket of its own.
    addr: String,
    laddr: String,
    connected_at_ms: u64,
    /// Signalled by CLIENT KILL; the connection's loop waits on it.
    kill: tokio::sync::Notify,
    details: std::sync::Mutex<ClientDetails>,
    /// What the connection is subscribed to, and what pub/sub delivered to
    /// it that is not written yet.
    subscriber: Arc<crate::pubsub::Subscriber>,
}

/// The parts of that line that change while the connection lives.
#[derive(Default)]
struct ClientDetails {
    name: Bytes,
    lib_name: Bytes,
    lib_ver: Bytes,
    /// The last command seen, lower case, its subcommand joined with `|`.
    command: String,
    resp: u8,
    in_multi: bool,
    seen_at_ms: u64,
}

/// What the server knows about one client connection besides the wire.
struct ClientState {
    record: Arc<ClientRecord>,
    /// What SHUTDOWN raises: the server stops once this fires.
    stop_server: Arc<tokio::sync::Notify>,
    /// The reply in hand is not written: the connection just closes.
    closing: std::sync::atomic::AtomicBool,
    /// Set by CLIENT NO-EVICT and CLIENT NO-TOUCH. Nothing here evicts or
    /// touches LRU clocks on a client's behalf, so the flags only read back.
    no_evict: std::sync::atomic::AtomicBool,
    no_touch: std::sync::atomic::AtomicBool,
    /// The subscriptions of the node this connection is on.
    pubsub: Arc<crate::pubsub::PubSub>,
}

/// Commands whose second word is a subcommand, as CLIENT LIST prints them.
const CONTAINER_COMMANDS: &[&[u8]] = &[
    b"CLIENT",
    b"COMMAND",
    b"CONFIG",
    b"FUNCTION",
    b"LATENCY",
    b"MEMORY",
    b"OBJECT",
    b"PUBSUB",
    b"SCRIPT",
    b"SLOWLOG",
    b"XINFO",
];

/// How CLIENT LIST writes a command: lower case, and a subcommand joined
/// to its container with `|`.
fn listed_name(arguments: &[Bytes]) -> String {
    let container = arguments
        .first()
        .is_some_and(|name| CONTAINER_COMMANDS.contains(&name.as_ref()));
    let mut command = String::new();
    for (position, argument) in arguments
        .iter()
        .take(if container { 2 } else { 1 })
        .enumerate()
    {
        if position == 1 {
            command.push('|');
        }
        command.push_str(&text(argument).to_lowercase());
    }
    command
}

impl ClientState {
    /// Open the connection's line. With addresses it is one of the listed
    /// connections; without (an in-memory test connection) it is on no list.
    fn new(endpoints: Option<(String, String)>, stop_server: Arc<tokio::sync::Notify>) -> Self {
        let record = Arc::new(ClientRecord {
            id: NEXT_CLIENT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            addr: endpoints
                .as_ref()
                .map_or_else(String::new, |(addr, _)| addr.clone()),
            laddr: endpoints
                .as_ref()
                .map_or_else(String::new, |(_, laddr)| laddr.clone()),
            connected_at_ms: now_ms(),
            kill: tokio::sync::Notify::new(),
            details: std::sync::Mutex::new(ClientDetails {
                seen_at_ms: now_ms(),
                ..Default::default()
            }),
            subscriber: crate::pubsub::Subscriber::new(),
        });
        if endpoints.is_some() {
            let mut clients = clients();
            // Ended connections are dropped as they are passed over.
            clients.retain(|known| known.strong_count() > 0);
            clients.push(Arc::downgrade(&record));
        }
        Self {
            record,
            stop_server,
            closing: std::sync::atomic::AtomicBool::new(false),
            no_evict: std::sync::atomic::AtomicBool::new(false),
            no_touch: std::sync::atomic::AtomicBool::new(false),
            // On no node yet: the connection's loop moves it to its node's.
            pubsub: crate::pubsub::registry(0),
        }
    }

    /// On the node this raft instance is: its subscriptions are the node's
    /// from here on, and a message published anywhere in the cluster reaches
    /// it once.
    fn on_node(mut self, node: u64) -> Self {
        self.pubsub = crate::pubsub::registry(node);
        self
    }

    fn id(&self) -> u64 {
        self.record.id
    }

    fn name(&self) -> Bytes {
        details_of(&self.record).name.clone()
    }

    fn set_name(&self, name: Bytes) {
        details_of(&self.record).name = name;
    }

    fn set_library(&self, name: Option<Bytes>, version: Option<Bytes>) {
        let mut details = details_of(&self.record);
        if let Some(name) = name {
            details.lib_name = name;
        }
        if let Some(version) = version {
            details.lib_ver = version;
        }
    }

    /// RESET: the name and the client's switches go. The library fields
    /// stay; they describe what is on the other end of the socket.
    fn reset(&self) {
        self.set_name(Bytes::new());
        for flag in [&self.no_evict, &self.no_touch] {
            flag.store(false, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Remember the command a reply answers, for the `cmd` and `idle`
    /// fields of CLIENT LIST.
    fn note_command(&self, request: &crate::protocol::Request, resp: u8, in_multi: bool) {
        let crate::protocol::Request::Command(arguments) = request;
        let mut details = details_of(&self.record);
        details.command = listed_name(arguments);
        details.resp = resp;
        details.in_multi = in_multi;
        details.seen_at_ms = now_ms();
    }

    /// The connection's line in CLIENT LIST, newline included.
    fn line(&self) -> String {
        line_of(&self.record)
    }

    /// Resolves once CLIENT KILL names this connection.
    async fn killed(&self) {
        self.record.kill.notified().await
    }
}

fn clients() -> std::sync::MutexGuard<'static, Vec<std::sync::Weak<ClientRecord>>> {
    CLIENTS
        .get_or_init(|| std::sync::Mutex::new(Vec::new()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Drop for ClientState {
    /// A connection that ended is off the list at once: CLIENT LIST and
    /// CLIENT KILL do not name it in the moment before its task returns.
    fn drop(&mut self) {
        {
            let mut clients = clients();
            clients.retain(|known| known.as_ptr() != Arc::as_ptr(&self.record));
        }
        self.pubsub.remove(&self.record.subscriber);
    }
}

/// Every connection that is still open.
fn live_clients() -> Vec<Arc<ClientRecord>> {
    let mut clients = clients();
    clients.retain(|known| known.strong_count() > 0);
    clients
        .iter()
        .filter_map(std::sync::Weak::upgrade)
        .collect()
}

fn details_of(record: &ClientRecord) -> std::sync::MutexGuard<'_, ClientDetails> {
    record
        .details
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// One connection as CLIENT LIST prints it, newline included.
fn line_of(record: &ClientRecord) -> String {
    let details = details_of(record);
    let (sub, psub, ssub) = record.subscriber.counts();
    let flags = match (details.in_multi, record.subscriber.is_subscribed()) {
        (false, false) => "N",
        (true, false) => "x",
        (false, true) => "P",
        (true, true) => "xP",
    };
    let now = now_ms();
    format!(
        "id={} addr={} laddr={} fd=-1 name={} age={} idle={} flags={} db=0 sub={sub} psub={psub} ssub={ssub} multi={} qbuf=0 qbuf-free=0 argv-mem=0 obl=0 oll=0 omem=0 tot-mem=0 events=r cmd={} user=default redir=-1 resp={} lib-name={} lib-ver={}\n",
        record.id,
        record.addr,
        record.laddr,
        text(&details.name),
        now.saturating_sub(record.connected_at_ms) / 1000,
        now.saturating_sub(details.seen_at_ms) / 1000,
        flags,
        if details.in_multi { 0 } else { -1 },
        details.command,
        details.resp,
        text(&details.lib_name),
        text(&details.lib_ver),
    )
}

/// A connection that is on no list and has nothing on it: what in-memory
/// tests run against, and what a queued command is checked on.
fn stand_in_client() -> ClientState {
    ClientState::new(None, Arc::new(tokio::sync::Notify::new()))
}

/// SAVE, BGSAVE and LASTSAVE: a snapshot of this node, on demand.
async fn snapshot_command(
    raft: &RaftHandle,
    stats: &crate::info::StatsContext,
    request: &crate::protocol::Request,
) -> Option<Frame> {
    let crate::protocol::Request::Command(arguments) = request;
    let command = arguments.first()?;
    if command.eq_ignore_ascii_case(b"LASTSAVE") {
        return Some(if arguments.len() != 1 {
            Frame::error("ERR wrong number of arguments for 'lastsave' command")
        } else {
            Frame::Integer(crate::raft::last_snapshot_seconds(&stats.data_dir))
        });
    }
    if command.eq_ignore_ascii_case(b"SAVE") {
        return Some(if arguments.len() != 1 {
            Frame::error("ERR wrong number of arguments for 'save' command")
        } else {
            // Synchronous, as in Redis: one save at a time, and OK once
            // the snapshot is there.
            match stats.saving.compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Relaxed,
            ) {
                Err(_) => Frame::error("ERR Background save already in progress"),
                Ok(_) => {
                    let result = save_raft_snapshot(raft).await;
                    stats
                        .saving
                        .store(false, std::sync::atomic::Ordering::Release);
                    match result {
                        Ok(()) => Frame::simple_string("OK"),
                        Err(error) => crate::protocol::error_frame(error),
                    }
                }
            }
        });
    }
    if command.eq_ignore_ascii_case(b"BGSAVE") {
        if !bgsave_understood(arguments) {
            return Some(Frame::error("ERR syntax error"));
        }
        if stats
            .saving
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Relaxed,
            )
            .is_err()
        {
            return Some(Frame::error("ERR Background save already in progress"));
        }
        let raft = raft.clone();
        let saving = Arc::clone(&stats.saving);
        tokio::spawn(async move {
            if let Err(error) = save_raft_snapshot(&raft).await {
                warn!(%error, "background snapshot failed");
            }
            saving.store(false, std::sync::atomic::Ordering::Release);
        });
        return Some(Frame::simple_string("Background saving started"));
    }
    None
}

/// The one shape BGSAVE takes: nothing, or SCHEDULE.
fn bgsave_understood(arguments: &[Bytes]) -> bool {
    arguments.len() == 1 || (arguments.len() == 2 && arguments[1].eq_ignore_ascii_case(b"SCHEDULE"))
}

fn auth_command(
    arguments: &[Bytes],
    authenticated: &mut bool,
    configured_password: Option<&[u8]>,
) -> Frame {
    const WRONG: &str = "WRONGPASS invalid username-password pair or user is disabled.";
    let (named, username, password) = match arguments {
        [_, password] => (false, &b"default"[..], password.as_ref()),
        [_, username, password] => (true, username.as_ref(), password.as_ref()),
        [_] => return Frame::error("ERR wrong number of arguments for 'auth' command"),
        _ => return Frame::error("ERR syntax error"),
    };
    if username != b"default" {
        return Frame::error(WRONG);
    }
    match configured_password {
        // Nothing is configured: a default user that is named takes any
        // password, the same as Redis' default user.
        None if named => *authenticated = true,
        None => {
            return Frame::error(
                "ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?",
            );
        }
        Some(configured) if configured == password => *authenticated = true,
        Some(_) => return Frame::error(WRONG),
    }
    Frame::simple_string("OK")
}

fn hello_command(
    arguments: &[Bytes],
    client: &ClientState,
    resp_version: &mut RespVersion,
    authenticated: &mut bool,
    configured_password: Option<&[u8]>,
) -> Frame {
    const WRONG: &str = "WRONGPASS invalid username-password pair or user is disabled.";
    // What went wrong is named by the argument it went wrong at.
    let syntax = |at: usize| {
        let option = arguments
            .get(at)
            .map_or_else(String::new, |argument| text(argument));
        Frame::error(format!("ERR Syntax error in HELLO option '{option}'"))
    };
    let requested = match arguments.get(1) {
        None => None,
        // Any integer is a version; only 2 and 3 are ones this server speaks.
        Some(value) => match integer(value) {
            Some(2) => Some(RespVersion::Resp2),
            Some(3) => Some(RespVersion::Resp3),
            Some(_) => return Frame::error("NOPROTO unsupported protocol version"),
            None => return Frame::error("ERR Protocol version is not an integer or out of range"),
        },
    };
    // The options are read to the end before anything takes effect: the
    // last AUTH is the one that counts, and a bad option later on leaves
    // the name alone.
    let (mut credentials, mut name) = (None, None);
    let mut index = 2;
    while index < arguments.len() {
        let following = arguments.len() - index - 1;
        if arguments[index].eq_ignore_ascii_case(b"AUTH") && following >= 2 {
            credentials = Some((&arguments[index + 1], &arguments[index + 2]));
            index += 3;
        } else if arguments[index].eq_ignore_ascii_case(b"SETNAME") && following >= 1 {
            let proposed = &arguments[index + 1];
            if !plain_client_text(proposed) {
                return Frame::error(BAD_CLIENT_TEXT);
            }
            name = Some(proposed.clone());
            index += 2;
        } else {
            return syntax(index);
        }
    }
    if let Some((username, password)) = credentials {
        if !username.eq_ignore_ascii_case(b"default")
            || configured_password.is_some_and(|configured| configured != password.as_ref())
        {
            return Frame::error(WRONG);
        }
        // With nothing configured the named default user takes any
        // password, the same as AUTH.
        *authenticated = true;
    }
    if configured_password.is_some() && !*authenticated {
        return Frame::error(
            "NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time",
        );
    }
    if let Some(name) = name {
        client.set_name(name);
    }
    if let Some(requested) = requested {
        *resp_version = requested;
    }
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
            Frame::Integer(if *resp_version == RespVersion::Resp3 {
                3
            } else {
                2
            }),
        ),
        (Frame::bulk_string("id"), Frame::Integer(client.id() as i64)),
        (Frame::bulk_string("mode"), Frame::bulk_string("standalone")),
        (Frame::bulk_string("role"), Frame::bulk_string("master")),
        (Frame::bulk_string("modules"), Frame::Array(Vec::new())),
    ])
}

/// A connection's MULTI state: what EXEC runs, and whether one queued
/// command was rejected at queue time (EXEC then answers EXECABORT).
#[derive(Default)]
struct TransactionState {
    queue: Vec<Queued>,
    dirty: bool,
}

/// One command waiting for EXEC.
enum Queued {
    /// A command the state machine runs, replicated with the rest of the
    /// transaction as one entry.
    Replicated(crate::protocol::Request),
    /// A command only this connection or this node can answer. It runs at
    /// EXEC, where Redis runs it, in its place in the reply.
    Local(crate::protocol::Request),
    /// EVAL, EVALSHA or SCRIPT. It runs at EXEC in its place too, on the
    /// same view of the state as every command queued with it.
    Script(crate::protocol::Request),
}

fn is_script_command(command: &[u8]) -> bool {
    command.eq_ignore_ascii_case(b"EVAL")
        || command.eq_ignore_ascii_case(b"EVALSHA")
        || command.eq_ignore_ascii_case(b"SCRIPT")
}

/// What Redis looks at when it queues a script command: the count of the
/// arguments. Whether the script compiles, or is there at all, is EXEC's
/// business.
fn check_script_shape(request: &crate::protocol::Request) -> std::result::Result<(), Frame> {
    let crate::protocol::Request::Command(arguments) = request;
    let name = match arguments.first().map(|name| name.as_ref()) {
        Some(command) if command.eq_ignore_ascii_case(b"SCRIPT") => "script",
        Some(command) if command.eq_ignore_ascii_case(b"EVALSHA") => "evalsha",
        _ => "eval",
    };
    let least = if name == "script" { 2 } else { 3 };
    if arguments.len() < least {
        return Err(Frame::error(format!(
            "ERR wrong number of arguments for '{name}' command"
        )));
    }
    Ok(())
}

/// What the ordered path answers for this node alone, besides the
/// connection commands.
const NODE_COMMAND_NAMES: &[&[u8]] = &[b"INFO", b"SENTINEL", b"BGSAVE", b"LASTSAVE"];

/// What MULTI refuses outright: a synchronous save would hold the
/// transaction open for its whole duration, and a shutdown ends it all.
const NO_MULTI_NAMES: &[&[u8]] = &[b"SAVE", b"SHUTDOWN"];

/// Whether a command is answered by this connection or this node, so that
/// inside MULTI it waits for EXEC without going through the log.
fn is_local_command(command: &[u8]) -> bool {
    connection_command_names()
        .iter()
        .chain(NODE_COMMAND_NAMES.iter())
        .chain(NO_MULTI_NAMES.iter())
        .any(|name| command.eq_ignore_ascii_case(name))
}

/// The handlers that answer for this connection or this node without the
/// log: what the ordered path tries first, and what MULTI runs at EXEC.
#[allow(clippy::too_many_arguments)]
async fn local_command(
    raft: &RaftHandle,
    client: &ClientState,
    request: &crate::protocol::Request,
    sentinel_context: &SentinelContext,
    stats: &crate::info::StatsContext,
    resp_version: &mut RespVersion,
    authenticated: &mut bool,
    configured_password: Option<&[u8]>,
    tls_connector: Option<TlsConnector>,
) -> Option<Frame> {
    if let Some(response) = connection_command(
        request,
        client,
        resp_version,
        authenticated,
        configured_password,
    ) {
        return Some(response);
    }
    // A pub/sub command queued in a MULTI runs here, on the connection that
    // queued it; its confirmations take the command's place in the answer.
    match crate::pubsub::execute(
        raft,
        &client.pubsub,
        &client.record.subscriber,
        request,
        tls_connector,
    )
    .await
    {
        Some(crate::pubsub::Outcome::Reply(frame)) => return Some(frame),
        Some(crate::pubsub::Outcome::Confirmations(frames)) => {
            return Some(Frame::Replies(frames));
        }
        None => {}
    }
    if let Some(response) = sentinel::execute(raft, sentinel_context, request).await {
        return Some(response);
    }
    if let Some(response) = crate::info::execute(raft, stats, request).await {
        return Some(response);
    }
    snapshot_command(raft, stats, request).await
}

/// Queue-time check for a command this node answers by itself: what is
/// wrong with its shape is reported as it is queued, the way Redis reports
/// it, and nothing runs.
fn check_local_command(request: &crate::protocol::Request) -> std::result::Result<(), Frame> {
    let crate::protocol::Request::Command(arguments) = request;
    let Some(command) = arguments.first() else {
        return Err(Frame::error("ERR unknown command ''"));
    };
    if command.eq_ignore_ascii_case(b"CLIENT")
        && arguments
            .get(1)
            .is_some_and(|subcommand| subcommand.eq_ignore_ascii_case(b"KILL"))
    {
        // The filters are read at EXEC: CLIENT KILL acts on other
        // connections, so it is not run on a stand-in.
        return if arguments.len() == 2 {
            Err(client_arity_error(b"KILL"))
        } else {
            Ok(())
        };
    }
    // AUTH and HELLO read the connection and the server's configuration:
    // only their shape is checked here.
    if command.eq_ignore_ascii_case(b"AUTH") {
        return if arguments.len() == 1 {
            Err(Frame::error(
                "ERR wrong number of arguments for 'auth' command",
            ))
        } else {
            Ok(())
        };
    }
    if command.eq_ignore_ascii_case(b"HELLO") {
        return Ok(());
    }
    if command.eq_ignore_ascii_case(b"BGSAVE") && !bgsave_understood(arguments) {
        return Err(Frame::error("ERR syntax error"));
    }
    if command.eq_ignore_ascii_case(b"LASTSAVE") && arguments.len() != 1 {
        return Err(Frame::error(
            "ERR wrong number of arguments for 'lastsave' command",
        ));
    }
    // The rest are answered on a stand-in connection: a name or a switch
    // set on it is set on nothing.
    match connection_command(
        request,
        &stand_in_client(),
        &mut RespVersion::Resp2,
        &mut true,
        None,
    ) {
        Some(error @ Frame::Error(_)) => Err(error),
        _ => Ok(()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_transaction_command(
    raft: &RaftHandle,
    transaction: &mut Option<TransactionState>,
    watched: &mut BTreeMap<Bytes, Option<u64>>,
    client: &ClientState,
    request: crate::protocol::Request,
    sentinel_context: &SentinelContext,
    stats: &crate::info::StatsContext,
    resp_version: &mut RespVersion,
    authenticated: &mut bool,
    configured_password: Option<&[u8]>,
    tls_connector: Option<TlsConnector>,
) -> Frame {
    let crate::protocol::Request::Command(arguments) = &request;
    let command = arguments.first().map(|argument| argument.as_ref());
    if configured_password.is_some()
        && !*authenticated
        && !command.is_some_and(|command| {
            command.eq_ignore_ascii_case(b"AUTH")
                || command.eq_ignore_ascii_case(b"HELLO")
                || command.eq_ignore_ascii_case(b"QUIT")
                || command.eq_ignore_ascii_case(b"RESET")
        })
    {
        return Frame::error("NOAUTH Authentication required.");
    }
    if command.is_some_and(|command| command.eq_ignore_ascii_case(b"RESET")) {
        if arguments.len() != 1 {
            return Frame::error("ERR wrong number of arguments for 'reset' command");
        }
        // A fresh connection on the same socket: no transaction, nothing
        // watched or subscribed, RESP2, no name, and the access a new
        // connection gets.
        *transaction = None;
        watched.clear();
        *resp_version = RespVersion::Resp2;
        *authenticated = configured_password.is_none();
        client.reset();
        client.pubsub.remove(&client.record.subscriber);
        return Frame::simple_string("RESET");
    }
    // QUIT does not wait for EXEC either: it closes the connection the
    // moment it arrives. AUTH and HELLO are queued like the rest.
    let immediate = command.is_some_and(|command| command.eq_ignore_ascii_case(b"QUIT"));
    if transaction.is_none() || immediate {
        if let Some(response) = local_command(
            raft,
            client,
            &request,
            sentinel_context,
            stats,
            resp_version,
            authenticated,
            configured_password,
            tls_connector.clone(),
        )
        .await
        {
            return response;
        }
    }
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
            return Frame::error("EXECABORT Transaction discarded because of previous errors.");
        }
        // UNWATCH queued inside MULTI drops every WATCH before the CAS
        // check, exactly as it does at top level, and answers nothing.
        let unwatches = transaction.queue.iter().any(|queued| {
            matches!(queued, Queued::Replicated(request) if request.command_name() == b"UNWATCH")
        });
        if unwatches {
            expectations.clear();
        }
        let queued: Vec<Queued> = transaction
            .queue
            .into_iter()
            .filter(|queued| {
                !matches!(queued, Queued::Replicated(request) if request.command_name() == b"UNWATCH")
            })
            .collect();
        if queued
            .iter()
            .any(|queued| matches!(queued, Queued::Script(_)))
        {
            return exec_with_scripts(
                raft,
                client,
                queued,
                expectations,
                sentinel_context,
                stats,
                resp_version,
                authenticated,
                configured_password,
                tls_connector,
            )
            .await;
        }
        // Each reply's place in the answer, and what fills it.
        let mut replies = vec![Frame::Null; queued.len()];
        let (mut requests, mut replicated_at, mut locals) = (Vec::new(), Vec::new(), Vec::new());
        for (position, queued) in queued.into_iter().enumerate() {
            match queued {
                Queued::Replicated(request) => {
                    requests.push(request);
                    replicated_at.push(position);
                }
                // A queue with a script in it took the path above.
                Queued::Script(_) => unreachable!("a script in the queue ran the plain path"),
                Queued::Local(request) => locals.push((position, request)),
            }
        }
        if !requests.is_empty() {
            let expectations = expectations.into_iter().collect();
            let replicated = match execute_transaction_with_tls(
                raft,
                requests,
                expectations,
                tls_connector.clone(),
            )
            .await
            {
                Frame::Array(replicated) => replicated,
                other => return other,
            };
            for (position, reply) in replicated_at.into_iter().zip(replicated) {
                replies[position] = reply;
            }
        }
        // The node's own commands run once the transaction is in the log,
        // so INFO reports it and TIME is after it.
        for (position, request) in locals {
            replies[position] = local_command(
                raft,
                client,
                &request,
                sentinel_context,
                stats,
                resp_version,
                authenticated,
                configured_password,
                tls_connector.clone(),
            )
            .await
            .unwrap_or_else(|| {
                Frame::error(format!(
                    "ERR unknown command '{}'",
                    String::from_utf8_lossy(request.command_name())
                ))
            });
        }
        return Frame::Array(replies);
    }
    if let Some(transaction) = transaction.as_mut() {
        // Queue time: a command that can never run is reported here and
        // dooms the transaction, instead of failing the whole EXEC later.
        if command.is_some_and(|command| command.eq_ignore_ascii_case(b"WATCH")) {
            return Frame::error("ERR WATCH inside MULTI is not allowed");
        }
        if command.is_some_and(is_script_command) {
            if let Err(response) = check_script_shape(&request) {
                transaction.dirty = true;
                return response;
            }
            transaction.queue.push(Queued::Script(request));
            return Frame::simple_string("QUEUED");
        }
        if transaction.queue.len() >= 1_024 {
            return Frame::error("ERR transaction command limit exceeded");
        }
        if command.is_some_and(|command| {
            NO_MULTI_NAMES
                .iter()
                .any(|name| command.eq_ignore_ascii_case(name))
        }) {
            transaction.dirty = true;
            return Frame::error("ERR Command not allowed inside a transaction");
        }
        if command.is_some_and(is_local_command) {
            if let Err(response) = check_local_command(&request) {
                transaction.dirty = true;
                return response;
            }
            transaction.queue.push(Queued::Local(request));
            return Frame::simple_string("QUEUED");
        }
        if let Err(message) = crate::state_machine::StateMachine::validate_queued_command(&request)
        {
            transaction.dirty = true;
            return Frame::error(message);
        }
        transaction.queue.push(Queued::Replicated(request));
        return Frame::simple_string("QUEUED");
    }
    if command.is_some_and(|command| command.eq_ignore_ascii_case(b"UNWATCH")) {
        if arguments.len() != 1 {
            return Frame::error("ERR wrong number of arguments for 'unwatch' command");
        }
        watched.clear();
        return Frame::simple_string("OK");
    }
    if command.is_some_and(is_script_command) {
        return script_command(raft, stats, tls_connector, request.clone(), resp_version).await;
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

/// An EXEC with a script in the queue. Redis runs the queue in order, so
/// the plain commands and the scripts all run on one view of the state: a
/// command sees what the script before it did, and the other way round.
#[allow(clippy::too_many_arguments)]
async fn exec_with_scripts(
    raft: &RaftHandle,
    client: &ClientState,
    queued: Vec<Queued>,
    expectations: BTreeMap<Bytes, Option<u64>>,
    sentinel_context: &SentinelContext,
    stats: &crate::info::StatsContext,
    resp_version: &mut RespVersion,
    authenticated: &mut bool,
    configured_password: Option<&[u8]>,
    tls_connector: Option<TlsConnector>,
) -> Frame {
    let (mut steps, mut locals) = (Vec::with_capacity(queued.len()), Vec::new());
    for (position, queued) in queued.into_iter().enumerate() {
        match queued {
            Queued::Script(request) => {
                let crate::protocol::Request::Command(arguments) = &request;
                let step = if arguments[0].eq_ignore_ascii_case(b"SCRIPT") {
                    crate::lua::ScriptStep::Cache(arguments[1..].to_vec())
                } else {
                    match crate::lua::eval_step(arguments) {
                        Ok((_, step)) => step,
                        // Not even a script the leader could run: the
                        // answer is this, in its place.
                        Err(frame) => crate::lua::ScriptStep::Failed(frame),
                    }
                };
                steps.push(step);
            }
            Queued::Replicated(request) => steps.push(crate::lua::ScriptStep::Command(request)),
            Queued::Local(request) => locals.push((position, request)),
        }
    }
    let plan = crate::lua::ScriptPlan {
        request_id: new_client_request_id(),
        steps,
        multi: true,
        proto: if *resp_version == RespVersion::Resp3 {
            3
        } else {
            2
        },
        watch_expectations: expectations.into_iter().collect(),
    };
    let mut replies = match run_script_plan(raft, stats, tls_connector.clone(), plan).await {
        Frame::Array(replies) => replies,
        frame => return frame,
    };
    // The node's own commands run once everything else is in the log, in
    // the place they were queued.
    for (position, request) in locals {
        let reply = local_command(
            raft,
            client,
            &request,
            sentinel_context,
            stats,
            resp_version,
            authenticated,
            configured_password,
            tls_connector.clone(),
        )
        .await
        .unwrap_or_else(|| {
            Frame::error(format!(
                "ERR unknown command '{}'",
                String::from_utf8_lossy(request.command_name())
            ))
        });
        replies.insert(position, reply);
    }
    Frame::Array(replies)
}

/// EVAL, EVALSHA and SCRIPT outside a MULTI. SCRIPT is this node's own
/// business; a script runs where it can be lined up with the log.
async fn script_command(
    raft: &RaftHandle,
    stats: &crate::info::StatsContext,
    tls_connector: Option<TlsConnector>,
    request: crate::protocol::Request,
    resp_version: &RespVersion,
) -> Frame {
    let crate::protocol::Request::Command(arguments) = &request;
    if arguments[0].eq_ignore_ascii_case(b"SCRIPT") {
        return crate::lua::script_command(arguments[1..].to_vec()).await;
    }
    let step = match crate::lua::eval_step(arguments) {
        Ok((_, step)) => step,
        Err(frame) => return frame,
    };
    let plan = crate::lua::ScriptPlan {
        request_id: new_client_request_id(),
        steps: vec![step],
        multi: false,
        proto: if *resp_version == RespVersion::Resp3 {
            3
        } else {
            2
        },
        watch_expectations: Vec::new(),
    };
    run_script_plan(raft, stats, tls_connector.clone(), plan).await
}

async fn run_script_plan(
    raft: &RaftHandle,
    stats: &crate::info::StatsContext,
    tls_connector: Option<TlsConnector>,
    plan: crate::lua::ScriptPlan,
) -> Frame {
    match crate::lua::run(raft, Some(stats), plan.clone()).await {
        Ok(crate::lua::ScriptOutcome::Applied(frame)) => frame,
        Ok(crate::lua::ScriptOutcome::Redirect(address)) => {
            match crate::raft::send_script_request(&address, plan, tls_connector).await {
                Ok(frame) => frame,
                Err(error) => crate::protocol::error_frame(error),
            }
        }
        Err(message) => Frame::error(message),
    }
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
    live: Option<&crate::raft::LiveState>,
    reads: Vec<crate::protocol::Request>,
    tls_connector: Option<TlsConnector>,
) -> Result<Vec<Frame>> {
    let mut frames = execute_read_run_once(raft, live, &reads, tls_connector.clone()).await?;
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

/// A run of reads, answered where the lease is. On the leader that is
/// here: one barrier for the run, then each read from the state. On a
/// follower the leader takes the whole run in one request, so a pipelined
/// run costs one round trip and not one a read.
async fn execute_read_run_once(
    raft: &RaftHandle,
    live: Option<&crate::raft::LiveState>,
    reads: &[crate::protocol::Request],
    tls_connector: Option<TlsConnector>,
) -> Result<Vec<Frame>> {
    let failed = |message: String| vec![crate::protocol::error_frame(message); reads.len()];
    let frames = match crate::raft::read_run(raft, live, reads).await {
        Ok(frames) => frames,
        Err(message) => {
            let Some(address) = message.strip_prefix("MOVED ") else {
                return Ok(failed(message));
            };
            match crate::raft::send_read_request(address, reads, tls_connector).await {
                Ok(frames) => frames,
                Err(error) => failed(error.to_string()),
            }
        }
    };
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

    use std::sync::atomic::Ordering;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio::time::timeout;

    use super::*;
    use crate::config::PeerSpec;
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

    /// Node ids no two test nodes share. Pub/sub is kept per node id, so two
    /// clusters in this process with a node of the same id would have that
    /// node's subscribers told of the other's publishes.
    static NEXT_NODE_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1_000);

    fn unique_node_id() -> u64 {
        NEXT_NODE_ID.fetch_add(1, Ordering::SeqCst)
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
        node_ids: Vec<u64>,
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
        let node_ids: Vec<u64> = (0..3).map(|_| unique_node_id()).collect();
        for node_id in &node_ids {
            let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            nodes.insert(
                *node_id,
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
            let node_id = node_ids[index];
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
stand_in_client(),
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
            node_ids,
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
                        return self
                            .node_ids
                            .iter()
                            .position(|node_id| *node_id == leader)
                            .expect("the leader is one of the nodes");
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("cluster should elect an agreed leader")
        }

        /// Wait until every node knows the whole cluster. One that has not
        /// heard from the leader yet does not know its peers: a publish
        /// there reaches its own subscribers and nowhere else.
        async fn known_cluster(&self) {
            let others = self.rafts.len() - 1;
            timeout(Duration::from_secs(30), async {
                while self
                    .rafts
                    .iter()
                    .any(|raft| crate::pubsub::PubSub::peer_addresses(raft).len() != others)
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("every node should learn the cluster");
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
        assert!(text.contains(&format!("leader_id:{}", cluster.node_ids[leader])));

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
    async fn a_message_reaches_a_subscriber_whatever_node_it_was_published_on() {
        let cluster = spawn_three_node_cluster("pubsub").await;
        cluster.known_cluster().await;
        let one = Frame::Integer(1);
        // One subscriber and one publisher on every node, all on one channel.
        let mut subscribers = Vec::new();
        let mut publishers = Vec::new();
        for address in &cluster.client_addrs {
            let mut stream = TcpStream::connect(address).await.unwrap();
            let mut frames = FrameReader::new();
            stream
                .write_all(&encode_command(&[b"SUBSCRIBE", b"news"]))
                .await
                .unwrap();
            assert_eq!(
                frames.next_frame(&mut stream).await,
                confirmed(b"subscribe", b"news", 1)
            );
            subscribers.push((stream, frames));
            let stream = TcpStream::connect(address).await.unwrap();
            publishers.push((stream, FrameReader::new()));
        }
        let message = |text: &str| told(&[b"message", b"news", text.as_bytes()]);
        let publish =
            |text: &str, channel: &[u8]| encode_command(&[b"PUBLISH", channel, text.as_bytes()]);

        // Published on each node in turn: the count is of that node's own
        // subscribers, as it is in a Redis cluster, and every subscriber
        // hears it once.
        for (node, (stream, answers)) in publishers.iter_mut().enumerate() {
            let text = format!("from-{node}");
            stream.write_all(&publish(&text, b"news")).await.unwrap();
            assert_eq!(answers.next_frame(stream).await, one);
            for (stream, frames) in &mut subscribers {
                assert_eq!(frames.next_frame(stream).await, message(&text));
            }
        }
        // A burst from one node reaches the others whole and in order.
        let count = 200;
        let mut burst = Vec::new();
        for index in 0..count {
            burst.extend(publish(&format!("burst-{index}"), b"news"));
        }
        {
            let (stream, answers) = &mut publishers[0];
            stream.write_all(&burst).await.unwrap();
            for _ in 0..count {
                assert_eq!(answers.next_frame(stream).await, one);
            }
        }
        for (stream, frames) in &mut subscribers {
            for index in 0..count {
                assert_eq!(
                    frames.next_frame(stream).await,
                    message(&format!("burst-{index}"))
                );
            }
        }
        // A shard channel is its node's own: told of it on another node,
        // nobody here hears a word.
        let (stream, frames) = &mut subscribers[1];
        stream
            .write_all(&encode_command(&[b"SSUBSCRIBE", b"shard"]))
            .await
            .unwrap();
        assert_eq!(
            frames.next_frame(stream).await,
            confirmed(b"ssubscribe", b"shard", 1)
        );
        let (elsewhere, answers) = &mut publishers[0];
        elsewhere
            .write_all(&encode_command(&[b"SMESSAGE", b"shard", b"not yours"]))
            .await
            .unwrap();
        assert_eq!(answers.next_frame(elsewhere).await, Frame::Integer(0));
        // PING answers first, and nothing of that message comes after it.
        stream.write_all(&encode_command(&[b"PING"])).await.unwrap();
        assert_eq!(frames.next_frame(stream).await, told(&[b"pong", b""]));
        let (here, answers) = &mut publishers[1];
        here.write_all(&encode_command(&[b"SMESSAGE", b"shard", b"mine"]))
            .await
            .unwrap();
        assert_eq!(answers.next_frame(here).await, one);
        assert_eq!(
            frames.next_frame(stream).await,
            told(&[b"smessage", b"shard", b"mine"])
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
            reply.starts_with(b"*1\r\n*2\r\n$1\r\ns\r\n*1\r\n"),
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
                stand_in_client(),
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
            &stand_in_client(),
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
            &stand_in_client(),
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
    fn hello_reads_versions_and_options_the_way_redis_does() {
        // A listed connection: the name SETNAME leaves is what gets checked.
        let listed = ClientState::new(
            Some(("127.0.0.1:1".to_string(), "127.0.0.1:2".to_string())),
            Arc::new(tokio::sync::Notify::new()),
        );
        let client = &listed;
        let id = client.id() as i64;
        let mut version = RespVersion::Resp2;
        let mut authenticated = true;
        let wrong = "WRONGPASS invalid username-password pair or user is disabled.";
        let not_a_number = "ERR Protocol version is not an integer or out of range";

        // Only an integer is a version, and a minus sign is still an integer.
        for text in ["x", "+3", "03", "3.0", "", "99999999999999999999"] {
            assert_eq!(
                hello_command(
                    &words(&["HELLO", text]),
                    client,
                    &mut version,
                    &mut authenticated,
                    None
                ),
                Frame::error(not_a_number),
                "{text:?}"
            );
        }
        for number in ["4", "1", "0", "-1"] {
            assert_eq!(
                hello_command(
                    &words(&["HELLO", number]),
                    client,
                    &mut version,
                    &mut authenticated,
                    None
                ),
                Frame::error("NOPROTO unsupported protocol version"),
                "{number}"
            );
        }
        assert_eq!((version, authenticated), (RespVersion::Resp2, true));

        // The option that went wrong is named by the word that went wrong.
        for (parts, option) in [
            (vec!["HELLO", "3", "AUTH", "default"], "AUTH"),
            (vec!["HELLO", "3", "SETNAME"], "SETNAME"),
            (vec!["HELLO", "3", "FOO"], "FOO"),
            (
                vec!["HELLO", "3", "SETNAME", "ok", "AUTH", "default"],
                "AUTH",
            ),
            (vec!["HELLO", "2", "extra"], "extra"),
        ] {
            assert_eq!(
                hello_command(
                    &words(&parts),
                    client,
                    &mut version,
                    &mut authenticated,
                    None
                ),
                Frame::error(format!("ERR Syntax error in HELLO option '{option}'")),
                "{parts:?}"
            );
        }
        assert_eq!(
            version,
            RespVersion::Resp2,
            "a refused HELLO changes nothing"
        );

        // A name is checked where it stands, and only kept once the whole
        // line holds.
        for name in ["a b", "a\tb", "a\nb", "a\u{0}b"] {
            assert_eq!(
                hello_command(
                    &words(&["HELLO", "3", "SETNAME", name]),
                    client,
                    &mut version,
                    &mut authenticated,
                    None
                ),
                Frame::error(BAD_CLIENT_TEXT),
                "{name:?}"
            );
        }
        assert_eq!(
            hello_command(
                &words(&["HELLO", "3", "SETNAME", "kept", "AUTH", "default"]),
                client,
                &mut version,
                &mut authenticated,
                None
            ),
            Frame::error("ERR Syntax error in HELLO option 'AUTH'")
        );
        assert!(
            client.name().is_empty(),
            "a HELLO that ends in an error sets no name"
        );

        // AUTH through HELLO is AUTH: default is the only user, and with
        // nothing configured it takes any password.
        let mut fresh = false;
        assert!(matches!(
            hello_command(
                &words(&["HELLO", "3", "AUTH", "default", "anything"]),
                client,
                &mut version,
                &mut fresh,
                None
            ),
            Frame::Map(_)
        ));
        assert_eq!((version, fresh), (RespVersion::Resp3, true));
        for parts in [
            vec!["HELLO", "3", "AUTH", "nobody", "anything"],
            vec!["HELLO", "3", "AUTH", "default", "wrong"],
        ] {
            assert_eq!(
                hello_command(
                    &words(&parts),
                    client,
                    &mut version,
                    &mut authenticated,
                    Some(b"secret")
                ),
                Frame::error(wrong),
                "{parts:?}"
            );
        }

        // The map carries the connection's own id and the protocol it now
        // speaks, and the name arrives with it.
        let response = hello_command(
            &words(&["HELLO", "3", "SETNAME", "via-hello"]),
            client,
            &mut version,
            &mut authenticated,
            None,
        );
        assert!(matches!(
            &response,
            Frame::Map(pairs)
                if pairs.contains(&(Frame::bulk_string("id"), Frame::Integer(id)))
                    && pairs.contains(&(Frame::bulk_string("proto"), Frame::Integer(3)))
        ));
        assert_eq!(client.name(), Bytes::from_static(b"via-hello"));

        // HELLO with no version reports the protocol and keeps it.
        let response = hello_command(
            &words(&["HELLO"]),
            client,
            &mut version,
            &mut authenticated,
            None,
        );
        assert!(matches!(
            &response,
            Frame::Map(pairs)
                if pairs.contains(&(Frame::bulk_string("proto"), Frame::Integer(3)))
        ));
        assert_eq!(version, RespVersion::Resp3);

        // On a server with a password, a connection that has not
        // authenticated yet is told how to.
        let mut fresh = false;
        assert_eq!(
            hello_command(
                &words(&["HELLO", "3"]),
                client,
                &mut version,
                &mut fresh,
                Some(b"secret")
            ),
            Frame::error(
                "NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time"
            )
        );
        assert!(!fresh);
        let response = hello_command(
            &words(&["HELLO", "3", "AUTH", "default", "secret"]),
            client,
            &mut version,
            &mut fresh,
            Some(b"secret"),
        );
        assert!(matches!(response, Frame::Map(_)) && fresh);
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
                stand_in_client(),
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
                Frame::error("WRONGPASS invalid username-password pair or user is disabled."),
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
            &stand_in_client(),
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
                    stand_in_client(),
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
                stand_in_client(),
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
                stand_in_client(),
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
                stand_in_client(),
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
                stand_in_client(),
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
                stand_in_client(),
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

    /// An address for the clients and one for raft that nothing else holds,
    /// for a test that runs the whole server.
    async fn two_free_ports() -> (SocketAddr, SocketAddr) {
        let client = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        let raft = loop {
            let bound = TcpListener::bind("127.0.0.1:0")
                .await
                .unwrap()
                .local_addr()
                .unwrap();
            if bound.port() != client.port() {
                break bound;
            }
        };
        (client, raft)
    }

    #[tokio::test]
    async fn a_dead_critical_task_takes_the_server_down_with_an_error() {
        let data_dir = unique_server_dir("fatal");
        let (client_addr, raft_addr) = two_free_ports().await;
        let config = Config {
            node_id: unique_node_id(),
            client_addr,
            raft_addr,
            data_dir: data_dir.clone(),
            ..Config::default()
        };
        // Whoever runs the node holds on to the shutdown signal, as the
        // binary does.
        let (_shutdown, shutdown_rx) = watch::channel(false);
        let server = Server::new(config, shutdown_rx).unwrap();
        let (fatal, stopped) = FatalSignal::channel();
        let task = tokio::spawn(server.serve(fatal.clone(), stopped));
        // Whichever task it was, the server goes down and says which one.
        fatal.raise("commit loop", "panicked");
        let error = timeout(Duration::from_secs(20), task)
            .await
            .expect("the server should stop")
            .expect("the server task should join")
            .expect_err("a dead critical task is an error, not a clean stop");
        assert_eq!(error.to_string(), "server error: commit loop panicked");
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[tokio::test]
    async fn a_shutdown_is_still_a_clean_stop() {
        let data_dir = unique_server_dir("clean-stop");
        let (client_addr, raft_addr) = two_free_ports().await;
        let config = Config {
            node_id: unique_node_id(),
            client_addr,
            raft_addr,
            data_dir: data_dir.clone(),
            ..Config::default()
        };
        let (shutdown, shutdown_rx) = watch::channel(false);
        let server = Server::new(config, shutdown_rx).unwrap();
        let (fatal, stopped) = FatalSignal::channel();
        let task = tokio::spawn(server.serve(fatal.clone(), stopped));
        // Asked before the node is even up: nothing that ends early counts.
        shutdown.send(true).unwrap();
        timeout(Duration::from_secs(20), task)
            .await
            .expect("the server should stop")
            .expect("the server task should join")
            .expect("a shutdown is not a fault");
        assert_eq!(fatal.reason(), None);
        let _ = std::fs::remove_dir_all(data_dir);
    }

    /// A cluster node whose only peer is nowhere: with no quorum it waits
    /// for a leader for as long as it runs.
    async fn node_without_a_quorum(name: &str) -> (Config, SocketAddr) {
        let data_dir = unique_server_dir(name);
        let (client_addr, raft_addr) = two_free_ports().await;
        let (gone, _) = two_free_ports().await;
        let node_id = unique_node_id();
        let config = Config {
            node_id,
            client_addr,
            raft_addr,
            data_dir: data_dir.clone(),
            ..Config::default()
        }
        .with_peers(&[
            PeerSpec::parse(&format!("{node_id}={raft_addr}/{client_addr}")).unwrap(),
            PeerSpec::parse(&format!("{}={gone}", node_id + 1)).unwrap(),
        ])
        .unwrap();
        (config, client_addr)
    }

    #[tokio::test]
    async fn a_node_without_a_quorum_still_stops_when_asked() {
        // It used to log the ctrl-c and then wait for a leader for ever.
        let (config, _client_addr) = node_without_a_quorum("no-quorum").await;
        let data_dir = config.data_dir.clone();
        let (shutdown, shutdown_rx) = watch::channel(false);
        let server = Server::new(config, shutdown_rx).unwrap();
        let (fatal, stopped) = FatalSignal::channel();
        let task = tokio::spawn(server.serve(fatal.clone(), stopped));
        // Long enough to be waiting for a leader that will not come.
        tokio::time::sleep(Duration::from_millis(500)).await;
        shutdown.send(true).unwrap();
        timeout(Duration::from_secs(20), task)
            .await
            .expect("a shutdown stops a node that has no quorum")
            .expect("the server task should join")
            .expect("waiting for a leader is not a fault");
        assert_eq!(fatal.reason(), None);
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[tokio::test]
    async fn a_node_without_a_quorum_goes_down_when_a_task_dies() {
        let (config, _client_addr) = node_without_a_quorum("no-quorum-fault").await;
        let data_dir = config.data_dir.clone();
        let (_shutdown, shutdown_rx) = watch::channel(false);
        let server = Server::new(config, shutdown_rx).unwrap();
        let (fatal, stopped) = FatalSignal::channel();
        let task = tokio::spawn(server.serve(fatal.clone(), stopped));
        tokio::time::sleep(Duration::from_millis(500)).await;
        fatal.raise("raft rpc listener", "failed: closed");
        let error = timeout(Duration::from_secs(20), task)
            .await
            .expect("the server should stop")
            .expect("the server task should join")
            .expect_err("a dead critical task is an error, not a clean stop");
        assert_eq!(
            error.to_string(),
            "server error: raft rpc listener failed: closed"
        );
        let _ = std::fs::remove_dir_all(data_dir);
    }

    #[tokio::test]
    async fn expireat_on_the_wire_keeps_a_key_with_a_future_deadline() {
        // A real server on the real clock, with the timestamps a client
        // sends: EXPIREAT counts seconds. Read as milliseconds they land in
        // 1970, and the key the client asked to keep was deleted instead.
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let data_dir = std::env::temp_dir().join(format!(
            "alias-cache-expireat-server-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        ));
        let config = Config {
            node_id: unique_node_id(),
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
                stand_in_client(),
            )
            .await
        });

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap();
        let (seconds, millis) = (now.as_secs(), now.as_millis());
        let in_seconds = |offset: i64| format!("{}", seconds as i64 + offset).into_bytes();
        let in_millis = format!("{}", millis + 60_000).into_bytes();
        let encode = |parts: &[&[u8]]| {
            let mut out = format!("*{}\r\n", parts.len()).into_bytes();
            for part in parts {
                out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
                out.extend_from_slice(part);
                out.extend_from_slice(b"\r\n");
            }
            out
        };
        let (soon, later, past) = (in_seconds(30), in_seconds(90), in_seconds(-5));
        let mut script = Vec::new();
        for parts in [
            vec![&b"SET"[..], &b"k"[..], &b"v"[..]],
            vec![&b"EXPIREAT"[..], &b"k"[..], &soon[..]],
            vec![&b"TTL"[..], &b"k"[..]],
            vec![&b"SET"[..], &b"j"[..], &b"v"[..], &b"EX"[..], &b"30"[..]],
            vec![&b"PEXPIREAT"[..], &b"j"[..], &in_millis[..]],
            vec![&b"TTL"[..], &b"j"[..]],
            vec![&b"EXPIREAT"[..], &b"j"[..], &later[..]],
            vec![&b"TTL"[..], &b"j"[..]],
            vec![&b"SET"[..], &b"gone"[..], &b"v"[..]],
            vec![&b"EXPIREAT"[..], &b"gone"[..], &past[..]],
            vec![&b"EXISTS"[..], &b"gone"[..]],
            vec![&b"GET"[..], &b"k"[..]],
        ] {
            script.extend(encode(&parts));
        }

        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(&script).await.unwrap();
        let mut reader = FrameReader::new();
        // A TTL in seconds rounds the milliseconds still left, so it comes
        // out at the deadline or one under it.
        for (step, seconds_left) in [
            ("SET", 0),
            ("EXPIREAT", 1),
            ("TTL", 30),
            ("SET", 0),
            ("PEXPIREAT", 1),
            ("TTL", 60),
            ("EXPIREAT", 1),
            ("TTL", 90),
            ("SET", 0),
            ("EXPIREAT", 1),
            ("EXISTS", 0),
            ("GET", 0),
        ] {
            let frame = reader.next_frame(&mut client).await;
            match (step, frame) {
                ("SET", Frame::SimpleString(reply)) => assert_eq!(reply, "OK"),
                ("EXPIREAT" | "PEXPIREAT", Frame::Integer(1)) => {}
                ("EXISTS", Frame::Integer(0)) => {}
                ("GET", Frame::BulkString(value)) => assert_eq!(value, "v"),
                ("TTL", Frame::Integer(left)) => {
                    assert!(
                        (seconds_left - 1..=seconds_left).contains(&left),
                        "a TTL of {left} s, expected {seconds_left} or one less"
                    );
                }
                (_, other) => panic!("unexpected reply to {step}: {other:?}"),
            }
        }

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
                stand_in_client(),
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
                    stand_in_client(),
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
            Frame::error("EXECABORT Transaction discarded because of previous errors.")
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
            Frame::error("EXECABORT Transaction discarded because of previous errors.")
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

        // A script is queued like any command and runs at EXEC in its
        // place, on the same state as the commands queued with it. Too few
        // arguments is caught when it is queued.
        assert_eq!(round(&mut client, &mut frames, &[b"MULTI"]).await, ok());
        assert_eq!(
            round(&mut client, &mut frames, &[b"EVAL", b"return 1"]).await,
            Frame::error("ERR wrong number of arguments for 'eval' command")
        );
        assert_eq!(
            round(&mut client, &mut frames, &[b"EXEC"]).await,
            Frame::error("EXECABORT Transaction discarded because of previous errors.")
        );
        assert_eq!(round(&mut client, &mut frames, &[b"MULTI"]).await, ok());
        let returns: &[&[u8]] = &[b"EVAL", b"return {true, false, 1 + 1}", b"0"];
        assert_eq!(round(&mut client, &mut frames, returns).await, queued);
        assert_eq!(
            round(&mut client, &mut frames, &[b"SET", b"k", b"from a command"]).await,
            queued
        );
        let writes: &[&[u8]] = &[
            b"EVAL",
            b"redis.call('SET', KEYS[1], 'from a script') return redis.call('GET', KEYS[1])",
            b"1",
            b"j",
        ];
        assert_eq!(round(&mut client, &mut frames, writes).await, queued);
        assert_eq!(
            round(&mut client, &mut frames, &[b"GET", b"j"]).await,
            queued
        );
        let unknown: &[&[u8]] = &[b"EVALSHA", b"nope", b"0"];
        assert_eq!(round(&mut client, &mut frames, unknown).await, queued);
        assert_eq!(
            round(&mut client, &mut frames, &[b"EXEC"]).await,
            Frame::Array(vec![
                Frame::Array(vec![Frame::Integer(1), Frame::Null, Frame::Integer(2)]),
                ok(),
                Frame::bulk_string("from a script"),
                Frame::bulk_string("from a script"),
                Frame::error("NOSCRIPT No matching script. Please use EVAL."),
            ])
        );
        assert_eq!(
            round(&mut client, &mut frames, &[b"GET", b"k"]).await,
            Frame::bulk_string("from a command")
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

    fn words(parts: &[&str]) -> Vec<Bytes> {
        parts
            .iter()
            .map(|part| Bytes::copy_from_slice(part.as_bytes()))
            .collect()
    }

    /// What CLIENT LIST and CLIENT INFO look like before the wire encodes them.
    fn verbatim(lines: &str) -> Frame {
        Frame::VerbatimString {
            format: Bytes::from_static(b"txt"),
            data: Bytes::from(lines.to_string()),
        }
    }

    /// The fields of a CLIENT LIST line.
    fn fields(line: &str) -> BTreeMap<String, String> {
        line.trim_end()
            .split(' ')
            .map(|field| {
                let (name, value) = field.split_once('=').expect("name=value");
                (name.to_string(), value.to_string())
            })
            .collect()
    }

    #[test]
    fn client_subcommands_answer_like_redis() {
        fn run(client: &ClientState, parts: &[&str]) -> Frame {
            client_command(&words(parts), client)
        }
        let listed = ClientState::new(
            Some(("10.0.0.7:7777".to_string(), "10.0.0.9:6379".to_string())),
            Arc::new(tokio::sync::Notify::new()),
        );
        let client = &listed;
        let id = client.id();
        assert!(id > 0, "a listed connection has an id");
        let ok = Frame::simple_string("OK");

        // The wrong shape of a subcommand is an arity error under the
        // container's name; a subcommand there is not gets named back.
        for (parts, expected) in [
            (
                vec!["CLIENT"],
                "ERR wrong number of arguments for 'client' command",
            ),
            (
                vec!["CLIENT", "FOO"],
                "ERR Unknown subcommand or wrong number of arguments for 'FOO'. Try CLIENT HELP.",
            ),
            // Named back the way it was written.
            (
                vec!["CLIENT", "nosuch"],
                "ERR Unknown subcommand or wrong number of arguments for 'nosuch'. Try CLIENT HELP.",
            ),
            (
                vec!["CLIENT", "ID", "x"],
                "ERR wrong number of arguments for 'client|id' command",
            ),
            (
                vec!["CLIENT", "getname", "x"],
                "ERR wrong number of arguments for 'client|getname' command",
            ),
            (
                vec!["CLIENT", "SETNAME"],
                "ERR wrong number of arguments for 'client|setname' command",
            ),
            (
                vec!["CLIENT", "SETNAME", "a", "b"],
                "ERR wrong number of arguments for 'client|setname' command",
            ),
            (
                vec!["CLIENT", "SETINFO", "LIB-NAME"],
                "ERR wrong number of arguments for 'client|setinfo' command",
            ),
            (
                vec!["CLIENT", "INFO", "x"],
                "ERR wrong number of arguments for 'client|info' command",
            ),
            (
                vec!["CLIENT", "NO-EVICT"],
                "ERR wrong number of arguments for 'client|no-evict' command",
            ),
            (
                vec!["CLIENT", "NO-EVICT", "on", "x"],
                "ERR wrong number of arguments for 'client|no-evict' command",
            ),
            (
                vec!["CLIENT", "NO-TOUCH"],
                "ERR wrong number of arguments for 'client|no-touch' command",
            ),
            (vec!["CLIENT", "NO-TOUCH", "bogus"], "ERR syntax error"),
            (vec!["CLIENT", "NO-EVICT", "bogus"], "ERR syntax error"),
            (
                vec!["CLIENT", "UNPAUSE", "x"],
                "ERR wrong number of arguments for 'client|unpause' command",
            ),
            (
                vec!["CLIENT", "SETINFO", "FOO", "x"],
                "ERR Unrecognized option 'FOO'",
            ),
            (
                vec!["CLIENT", "SETINFO", "LIB-NAME", "a b"],
                "ERR LIB-NAME cannot contain spaces, newlines or special characters.",
            ),
            (vec!["CLIENT", "SETNAME", "a b"], BAD_CLIENT_TEXT),
            (vec!["CLIENT", "SETNAME", "a\tb"], BAD_CLIENT_TEXT),
            (vec!["CLIENT", "SETNAME", "a\nb"], BAD_CLIENT_TEXT),
            (vec!["CLIENT", "SETNAME", "a\u{0}b"], BAD_CLIENT_TEXT),
            (vec!["CLIENT", "LIST", "x"], "ERR syntax error"),
            (vec!["CLIENT", "LIST", "TYPE"], "ERR syntax error"),
            (
                vec!["CLIENT", "LIST", "TYPE", "bogus"],
                "ERR Unknown client type 'bogus'",
            ),
            (vec!["CLIENT", "LIST", "ID"], "ERR syntax error"),
            (vec!["CLIENT", "LIST", "ID", "x"], "ERR Invalid client ID"),
            (
                vec!["CLIENT", "LIST", "TYPE", "normal", "x"],
                "ERR syntax error",
            ),
            (
                vec!["CLIENT", "LIST", "ID", "1", "TYPE", "normal"],
                // Every word after ID is an id.
                "ERR Invalid client ID",
            ),
        ] {
            assert_eq!(run(client, &parts), Frame::error(expected), "{parts:?}");
        }

        // A name is set, read back, and removed with an empty one.
        assert_eq!(run(client, &["CLIENT", "ID"]), Frame::Integer(id as i64));
        assert_eq!(run(client, &["CLIENT", "GETNAME"]), Frame::Null);
        assert_eq!(run(client, &["CLIENT", "SETNAME", "named"]), ok);
        assert_eq!(
            run(client, &["CLIENT", "GETNAME"]),
            Frame::bulk_string("named")
        );
        assert_eq!(run(client, &["CLIENT", "SETNAME", ""]), ok);
        assert_eq!(run(client, &["CLIENT", "GETNAME"]), Frame::Null);

        // The library fields are the client's to say, and an empty value
        // clears one.
        assert_eq!(
            run(client, &["CLIENT", "SETINFO", "LIB-NAME", "redis-py"]),
            ok
        );
        assert_eq!(run(client, &["CLIENT", "SETINFO", "lib-ver", "5.0.3"]), ok);
        assert_eq!(run(client, &["CLIENT", "SETINFO", "LIB-NAME", ""]), ok);
        assert_eq!(run(client, &["CLIENT", "UNPAUSE"]), ok);

        // NO-EVICT and NO-TOUCH are switches, read on the connection.
        for (subcommand, flag) in [
            ("NO-EVICT", &client.no_evict),
            ("NO-TOUCH", &client.no_touch),
        ] {
            assert!(!flag.load(Ordering::Relaxed));
            assert_eq!(run(client, &["CLIENT", subcommand, "on"]), ok);
            assert!(flag.load(Ordering::Relaxed));
            assert_eq!(run(client, &["CLIENT", subcommand, "OFF"]), ok);
            assert!(!flag.load(Ordering::Relaxed));
        }

        // CLIENT INFO is one line in the order Redis prints it, with the
        // command it answers already in it.
        client.note_command(
            &crate::protocol::Request::Command(words(&["CLIENT", "INFO"])),
            3,
            true,
        );
        let line = match run(client, &["CLIENT", "INFO"]) {
            Frame::VerbatimString { format, data } => {
                assert_eq!(format.as_ref(), b"txt");
                String::from_utf8(data.to_vec()).unwrap()
            }
            other => panic!("CLIENT INFO answers a verbatim string, got {other:?}"),
        };
        assert!(line.ends_with('\n'), "{line:?}");
        let shown = fields(&line);
        for (name, value) in [
            ("id", id.to_string()),
            ("addr", "10.0.0.7:7777".to_string()),
            ("laddr", "10.0.0.9:6379".to_string()),
            ("name", String::new()),
            ("cmd", "client|info".to_string()),
            ("resp", "3".to_string()),
            ("flags", "x".to_string()),
            ("multi", "0".to_string()),
            ("lib-name", String::new()),
            ("lib-ver", "5.0.3".to_string()),
        ] {
            assert_eq!(shown.get(name), Some(&value), "{name} in {line:?}");
        }
        assert!(
            line.starts_with(&format!(
                "id={id} addr=10.0.0.7:7777 laddr=10.0.0.9:6379 fd=-1 name= "
            )),
            "{line:?}"
        );

        // CLIENT LIST: by id in the order asked, a line per id that exists.
        let listed = match run(
            client,
            &[
                "CLIENT",
                "LIST",
                "ID",
                &id.to_string(),
                "999999",
                &id.to_string(),
            ],
        ) {
            Frame::VerbatimString { data, .. } => String::from_utf8(data.to_vec()).unwrap(),
            other => panic!("CLIENT LIST answers a verbatim string, got {other:?}"),
        };
        assert_eq!(listed.lines().count(), 2, "{listed:?}");
        assert!(listed.starts_with(&format!("id={id} addr=")), "{listed:?}");
        assert_eq!(
            run(client, &["CLIENT", "LIST", "ID", "999999"]),
            verbatim("")
        );
        assert_eq!(run(client, &["CLIENT", "LIST", "ID", "0"]), verbatim(""));
        // And whole, or by type: this connection is a normal one.
        for parts in [
            vec!["CLIENT", "LIST"],
            vec!["CLIENT", "LIST", "TYPE", "NORMAL"],
        ] {
            let shown = match run(client, &parts) {
                Frame::VerbatimString { data, .. } => String::from_utf8(data.to_vec()).unwrap(),
                other => panic!("{parts:?} answers a verbatim string, got {other:?}"),
            };
            assert!(
                shown
                    .lines()
                    .any(|line| line.starts_with(&format!("id={id} "))),
                "{parts:?}: {shown:?}"
            );
        }
        for kind in ["pubsub", "master", "replica"] {
            let shown = match run(client, &["CLIENT", "LIST", "TYPE", kind]) {
                Frame::VerbatimString { data, .. } => String::from_utf8(data.to_vec()).unwrap(),
                other => panic!("CLIENT LIST TYPE {kind} answers a verbatim string, got {other:?}"),
            };
            assert!(
                !shown.contains(&format!("id={id} ")),
                "a normal connection is no {kind}: {shown:?}"
            );
        }
    }

    /// Whether CLIENT KILL reached a connection.
    async fn told_to_close(client: &ClientState) -> bool {
        timeout(Duration::from_millis(50), client.killed())
            .await
            .is_ok()
    }

    #[tokio::test]
    async fn client_kill_names_connections_the_way_redis_does() {
        fn run(client: &ClientState, parts: &[&str]) -> Frame {
            client_command(&words(parts), client)
        }
        let stop = Arc::new(tokio::sync::Notify::new());
        // Two connections from one address, as behind a port-forwarding
        // proxy: only their local addresses tell them apart.
        let one = ClientState::new(
            Some(("10.0.0.1:1111".to_string(), "10.0.0.9:6379".to_string())),
            Arc::clone(&stop),
        );
        let two = ClientState::new(
            Some(("10.0.0.1:1111".to_string(), "10.0.0.9:6380".to_string())),
            stop,
        );
        let (one_id, two_id) = (one.id().to_string(), two.id().to_string());
        let ok = Frame::simple_string("OK");

        // What CLIENT KILL will not take.
        for (parts, expected) in [
            (vec!["CLIENT", "KILL"], "ERR syntax error"),
            // One bare word is the old form: an address nobody is at.
            (vec!["CLIENT", "KILL", "ID"], "ERR No such client"),
            (
                vec!["CLIENT", "KILL", "ID", "x"],
                "ERR client-id should be greater than 0",
            ),
            (
                vec!["CLIENT", "KILL", "ID", "0"],
                "ERR client-id should be greater than 0",
            ),
            (
                vec!["CLIENT", "KILL", "ID", "-1"],
                "ERR client-id should be greater than 0",
            ),
            (vec!["CLIENT", "KILL", "FOO", "bar"], "ERR syntax error"),
            (
                vec!["CLIENT", "KILL", "ID", "1", "TYPE"],
                "ERR syntax error",
            ),
            (
                vec!["CLIENT", "KILL", "SKIPME", "maybe"],
                "ERR syntax error",
            ),
            (
                vec!["CLIENT", "KILL", "TYPE", "bogus"],
                "ERR Unknown client type 'bogus'",
            ),
            (
                vec!["CLIENT", "KILL", "USER", "nobody"],
                "ERR No such user 'nobody'",
            ),
            (
                vec!["CLIENT", "KILL", "USER", "DEFAULT"],
                "ERR No such user 'DEFAULT'",
            ),
            (
                vec!["CLIENT", "KILL", "10.0.0.1:2222"],
                "ERR No such client",
            ),
        ] {
            assert_eq!(run(&one, &parts), Frame::error(expected), "{parts:?}");
        }
        assert!(!told_to_close(&one).await && !told_to_close(&two).await);

        // One address on its own is the form the command began with: OK
        // rather than a count, and the caller is fair game.
        assert_eq!(run(&one, &["CLIENT", "KILL", "10.0.0.1:1111"]), ok);
        assert!(told_to_close(&one).await);
        assert!(told_to_close(&two).await);

        // A filter form spares the caller unless SKIPME NO.
        assert_eq!(
            run(&one, &["CLIENT", "KILL", "ID", &one_id]),
            Frame::Integer(0)
        );
        assert!(!told_to_close(&one).await);
        assert_eq!(
            run(&one, &["CLIENT", "KILL", "ID", &one_id, "SKIPME", "no"]),
            Frame::Integer(1)
        );
        assert!(told_to_close(&one).await);
        assert_eq!(
            run(&one, &["CLIENT", "KILL", "ID", &two_id, "SKIPME", "yes"]),
            Frame::Integer(1)
        );
        assert!(told_to_close(&two).await);

        // Filters all have to hold: both addresses, an address and a type.
        assert_eq!(
            run(
                &one,
                &[
                    "CLIENT",
                    "KILL",
                    "ADDR",
                    "10.0.0.1:1111",
                    "LADDR",
                    "10.0.0.9:6380"
                ]
            ),
            Frame::Integer(1)
        );
        assert!(told_to_close(&two).await);
        assert_eq!(
            run(
                &one,
                &[
                    "CLIENT",
                    "KILL",
                    "ADDR",
                    "10.0.0.1:1111",
                    "LADDR",
                    "10.0.0.9:1"
                ]
            ),
            Frame::Integer(0)
        );
        assert!(!told_to_close(&two).await);
        assert_eq!(
            run(
                &one,
                &[
                    "CLIENT",
                    "KILL",
                    "TYPE",
                    "pubsub",
                    "ADDR",
                    "10.0.0.1:1111",
                    "SKIPME",
                    "no"
                ]
            ),
            Frame::Integer(0)
        );
        assert_eq!(
            run(
                &one,
                &[
                    "CLIENT",
                    "KILL",
                    "USER",
                    "default",
                    "TYPE",
                    "NORMAL",
                    "LADDR",
                    "10.0.0.9:6380"
                ]
            ),
            Frame::Integer(1)
        );
        assert!(told_to_close(&two).await);

        // A filter given twice: the last one is the one that counts.
        assert_eq!(
            run(&one, &["CLIENT", "KILL", "ID", &one_id, "ID", &two_id]),
            Frame::Integer(1)
        );
        assert!(told_to_close(&two).await);
        assert!(!told_to_close(&one).await);
    }

    /// A single node behind a few live connections.
    struct Connected {
        data_dir: std::path::PathBuf,
        stats: crate::info::StatsContext,
        streams: Vec<(TcpStream, FrameReader)>,
        shutdown: watch::Sender<bool>,
        task: tokio::task::JoinHandle<()>,
    }

    impl Connected {
        async fn open(
            name: &str,
            count: usize,
            stop_server: Option<Arc<tokio::sync::Notify>>,
        ) -> Self {
            let (shutdown_tx, shutdown_rx) = watch::channel(false);
            let config = Config {
                client_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
                raft_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
                node_id: unique_node_id(),
                data_dir: unique_server_dir(name),
                ..Config::default()
            };
            let listener = TcpListener::bind(config.client_addr).await.unwrap();
            let addr = listener.local_addr().unwrap();
            let shutdown = Arc::new(shutdown_rx);
            let serving_raft = Arc::new(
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
            let stats = crate::info::StatsContext::new(&config.data_dir, 0, None);
            let serving_stats = stats.clone();
            let stop_server = stop_server.unwrap_or_else(|| Arc::new(tokio::sync::Notify::new()));
            let task = tokio::spawn(async move {
                let mut handlers = Vec::new();
                for _ in 0..count {
                    let (stream, _) = listener.accept().await.unwrap();
                    let endpoints = stream
                        .peer_addr()
                        .ok()
                        .zip(stream.local_addr().ok())
                        .map(|(peer, local)| (peer.to_string(), local.to_string()));
                    let client = ClientState::new(endpoints, Arc::clone(&stop_server));
                    handlers.push(tokio::spawn(handle_raft_connection(
                        stream,
                        Arc::clone(&shutdown),
                        Arc::clone(&serving_raft),
                        limits,
                        sentinel_context.clone(),
                        None,
                        None,
                        serving_stats.clone(),
                        BatchCommitterHandle::direct(),
                        client,
                    )));
                }
                for handler in handlers {
                    let _ = handler.await;
                }
            });
            let mut streams = Vec::new();
            for _ in 0..count {
                let stream = TcpStream::connect(addr).await.unwrap();
                streams.push((stream, FrameReader::new()));
            }
            Self {
                data_dir: config.data_dir,
                stats,
                streams,
                shutdown: shutdown_tx,
                task,
            }
        }

        /// Send a command and read back just these bytes: for a reply the
        /// request decoder keeps no frame for, an empty array.
        async fn round_exact(&mut self, connection: usize, parts: &[&[u8]], expected: &[u8]) {
            let (stream, frames) = &mut self.streams[connection];
            assert!(frames.pending.is_empty(), "nothing is read out of turn");
            stream.write_all(&encode_command(parts)).await.unwrap();
            let mut got = Vec::with_capacity(expected.len());
            let mut byte = [0_u8; 1];
            while got.len() < expected.len() {
                let read = timeout(Duration::from_secs(5), stream.read(&mut byte))
                    .await
                    .unwrap()
                    .unwrap();
                assert_ne!(read, 0);
                got.push(byte[0]);
            }
            assert_eq!(got, expected);
        }

        /// The next frame a connection is sent, with nothing asked of it.
        async fn hear(&mut self, connection: usize) -> Frame {
            let (stream, frames) = &mut self.streams[connection];
            frames.next_frame(stream).await
        }

        /// Send one command on a connection and read its reply.
        async fn round(&mut self, connection: usize, parts: &[&[u8]]) -> Frame {
            let (stream, frames) = &mut self.streams[connection];
            stream.write_all(&encode_command(parts)).await.unwrap();
            frames.next_frame(stream).await
        }

        async fn finish(self) {
            // A connection that already ended took its receiver with it.
            let _ = self.shutdown.send(true);
            let _ = self.task.await;
            let _ = std::fs::remove_dir_all(&self.data_dir);
        }
    }

    fn bulk(part: &[u8]) -> Frame {
        Frame::BulkString(Bytes::copy_from_slice(part))
    }

    /// What a RESP2 connection is told as an array: a message.
    fn told(parts: &[&[u8]]) -> Frame {
        Frame::Array(parts.iter().map(|part| bulk(part)).collect())
    }

    /// A confirmation of a subscription or of its end: the kind, the name,
    /// and how many are left of that kind.
    fn confirmed(kind: &[u8], name: &[u8], count: i64) -> Frame {
        Frame::Array(vec![bulk(kind), bulk(name), Frame::Integer(count)])
    }

    fn text_of(frame: Frame) -> String {
        match frame {
            Frame::BulkString(data) => String::from_utf8(data.to_vec()).unwrap(),
            other => panic!("a bulk string, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_subscriber_hears_what_is_published_on_its_node() {
        let mut node = Connected::open("pubsub", 2, None).await;
        let one = Frame::Integer(1);
        let ok = Frame::simple_string("OK");
        assert_eq!(node.round(0, &[b"CLIENT", b"SETNAME", b"ps-sub"]).await, ok);
        assert_eq!(node.round(1, &[b"CLIENT", b"SETNAME", b"ps-pub"]).await, ok);
        // Each channel is confirmed with the count so far.
        assert_eq!(
            node.round(0, &[b"SUBSCRIBE", b"news", b"sport"]).await,
            confirmed(b"subscribe", b"news", 1)
        );
        assert_eq!(node.hear(0).await, confirmed(b"subscribe", b"sport", 2));
        let listing = text_of(node.round(1, &[b"CLIENT", b"LIST"]).await);
        for (name, expected) in [
            ("ps-sub", &["flags=P", "sub=2", "psub=0", "ssub=0"][..]),
            ("ps-pub", &["flags=N", "sub=0", "psub=0", "ssub=0"][..]),
        ] {
            let line = listing
                .lines()
                .find(|line| line.contains(&format!("name={name} ")))
                .unwrap_or_else(|| panic!("{listing:?}"));
            for field in expected {
                assert!(
                    line.split(' ').any(|found| found == *field),
                    "{field} is not in {line:?}"
                );
            }
        }
        // A reply to a subscriber is an array under RESP2, PING's included:
        // a bare PONG would read as a message.
        assert_eq!(node.round(0, &[b"PING"]).await, told(&[b"pong", b""]));
        assert_eq!(
            node.round(0, &[b"PING", b"hi"]).await,
            told(&[b"pong", b"hi"])
        );
        // The count is of the subscribers on this node, and a channel without
        // any is published to nobody.
        assert_eq!(node.round(1, &[b"PUBLISH", b"news", b"hello"]).await, one);
        assert_eq!(
            node.round(1, &[b"PUBLISH", b"nowhere", b"x"]).await,
            Frame::Integer(0)
        );
        assert_eq!(node.hear(0).await, told(&[b"message", b"news", b"hello"]));
        assert_eq!(
            node.round(1, &[b"PUBSUB", b"CHANNELS"]).await,
            Frame::Array(vec![bulk(b"news"), bulk(b"sport")])
        );
        assert_eq!(
            node.round(1, &[b"PUBSUB", b"NUMSUB", b"news", b"nowhere"])
                .await,
            Frame::Array(vec![
                bulk(b"news"),
                Frame::Integer(1),
                bulk(b"nowhere"),
                Frame::Integer(0)
            ])
        );
        assert_eq!(
            node.round(1, &[b"PUBSUB", b"NUMPAT"]).await,
            Frame::Integer(0)
        );
        // What is wrong with the shape of a command is said without running
        // anything.
        assert_eq!(
            node.round(1, &[b"PUBLISH", b"news"]).await,
            Frame::error("ERR wrong number of arguments for 'publish' command")
        );
        assert_eq!(
            node.round(1, &[b"SUBSCRIBE"]).await,
            Frame::error("ERR wrong number of arguments for 'subscribe' command")
        );
        assert_eq!(
            node.round(1, &[b"PUBSUB", b"BOGUS"]).await,
            Frame::error("ERR unknown subcommand 'BOGUS'. Try PUBSUB HELP.")
        );
        // Unsubscribing from everything names each channel as it goes.
        assert_eq!(
            node.round(0, &[b"UNSUBSCRIBE"]).await,
            confirmed(b"unsubscribe", b"news", 1)
        );
        assert_eq!(node.hear(0).await, confirmed(b"unsubscribe", b"sport", 0));
        node.round_exact(1, &[b"PUBSUB", b"CHANNELS"], b"*0\r\n")
            .await;
        // A pattern is told of the channel and the pattern it matched.
        assert_eq!(
            node.round(0, &[b"PSUBSCRIBE", b"n*"]).await,
            confirmed(b"psubscribe", b"n*", 1)
        );
        assert_eq!(node.round(1, &[b"PUBLISH", b"note", b"x"]).await, one);
        assert_eq!(
            node.hear(0).await,
            told(&[b"pmessage", b"n*", b"note", b"x"])
        );
        assert_eq!(
            node.round(1, &[b"PUBSUB", b"NUMPAT"]).await,
            Frame::Integer(1)
        );
        assert_eq!(
            node.round(0, &[b"PUNSUBSCRIBE"]).await,
            confirmed(b"punsubscribe", b"n*", 0)
        );
        // A shard channel counts on its own.
        assert_eq!(
            node.round(0, &[b"SSUBSCRIBE", b"shard"]).await,
            confirmed(b"ssubscribe", b"shard", 1)
        );
        assert_eq!(node.round(1, &[b"SMESSAGE", b"shard", b"m"]).await, one);
        assert_eq!(node.hear(0).await, told(&[b"smessage", b"shard", b"m"]));
        assert_eq!(
            node.round(1, &[b"PUBSUB", b"SHARDCHANNELS"]).await,
            Frame::Array(vec![bulk(b"shard")])
        );
        assert_eq!(
            node.round(1, &[b"PUBSUB", b"SHARDNUMSUB", b"shard"]).await,
            Frame::Array(vec![bulk(b"shard"), one])
        );
        node.finish().await;
    }

    #[tokio::test]
    async fn a_resp2_subscriber_runs_only_the_subscription_commands_until_it_resets() {
        let mut node = Connected::open("pubsub-gate", 2, None).await;
        let gate = |name: &str| {
            Frame::error(format!(
                "ERR Can't execute '{name}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
            ))
        };
        let echo = Frame::bulk_string("hi");
        assert_eq!(
            node.round(0, &[b"SUBSCRIBE", b"news"]).await,
            confirmed(b"subscribe", b"news", 1)
        );
        // What is wrong with the command is said first, the way Redis does.
        assert_eq!(
            node.round(0, &[b"GET"]).await,
            Frame::error("ERR wrong number of arguments for 'get' command")
        );
        assert_eq!(
            node.round(0, &[b"NOPE", b"a"]).await,
            Frame::error("ERR unknown command 'NOPE'")
        );
        assert_eq!(
            node.round(0, &[b"ECHO"]).await,
            Frame::error("ERR wrong number of arguments for 'echo' command")
        );
        let get: &[&[u8]] = &[b"GET", b"k"];
        let set: &[&[u8]] = &[b"SET", b"k", b"v"];
        let echo_args: &[&[u8]] = &[b"ECHO", b"hi"];
        let info: &[&[u8]] = &[b"INFO"];
        let multi: &[&[u8]] = &[b"MULTI"];
        for (parts, name) in [
            (get, "get"),
            (set, "set"),
            (echo_args, "echo"),
            (info, "info"),
            (multi, "multi"),
        ] {
            assert_eq!(node.round(0, parts).await, gate(name), "{name}");
        }
        // Nothing was run behind the gate: the key is not there once it lifts.
        assert_eq!(
            node.round(0, &[b"RESET"]).await,
            Frame::simple_string("RESET")
        );
        assert_eq!(node.round(0, &[b"ECHO", b"hi"]).await, echo);
        node.round_exact(0, &[b"PUBSUB", b"CHANNELS"], b"*0\r\n")
            .await;
        assert_eq!(
            node.round(0, &[b"GET", b"k"]).await,
            Frame::Null,
            "RESET left no subscription, so the gate is down"
        );
        // Dropping the last subscription lifts it too.
        assert_eq!(
            node.round(0, &[b"SUBSCRIBE", b"news"]).await,
            confirmed(b"subscribe", b"news", 1)
        );
        assert_eq!(
            node.round(0, &[b"UNSUBSCRIBE", b"news"]).await,
            confirmed(b"unsubscribe", b"news", 0)
        );
        assert_eq!(node.round(0, &[b"ECHO", b"hi"]).await, echo);
        // Pub/sub in a MULTI runs at EXEC, and takes its place in the answer.
        assert_eq!(node.round(1, &[b"MULTI"]).await, Frame::simple_string("OK"));
        // Queued like anything else, and wrong in the same way when its
        // shape is.
        assert_eq!(
            node.round(1, &[b"PUBLISH", b"news"]).await,
            Frame::error("ERR wrong number of arguments for 'publish' command")
        );
        assert_eq!(
            node.round(1, &[b"EXEC"]).await,
            Frame::error("EXECABORT Transaction discarded because of previous errors.")
        );
        assert_eq!(node.round(1, &[b"MULTI"]).await, Frame::simple_string("OK"));
        assert_eq!(
            node.round(1, &[b"PUBLISH", b"news", b"late"]).await,
            Frame::simple_string("QUEUED")
        );
        assert_eq!(
            node.round(1, &[b"EXEC"]).await,
            Frame::Array(vec![Frame::Integer(0)])
        );
        // A subscription queued in a MULTI runs at EXEC, and its
        // confirmations follow the answer as their own arrays, as Redis
        // writes them: the first is all the array of EXEC has room for.
        assert_eq!(node.round(0, &[b"MULTI"]).await, Frame::simple_string("OK"));
        assert_eq!(
            node.round(0, &[b"SUBSCRIBE", b"news", b"sport"]).await,
            Frame::simple_string("QUEUED")
        );
        assert_eq!(
            node.round(0, &[b"EXEC"]).await,
            Frame::Array(vec![confirmed(b"subscribe", b"news", 1)])
        );
        assert_eq!(node.hear(0).await, confirmed(b"subscribe", b"sport", 2));
        assert_eq!(
            node.round(1, &[b"PUBLISH", b"news", b"now"]).await,
            Frame::Integer(1)
        );
        assert_eq!(node.hear(0).await, told(&[b"message", b"news", b"now"]));
        node.finish().await;
    }

    #[tokio::test]
    async fn a_resp3_subscriber_is_sent_pushes_and_runs_anything() {
        let mut node = Connected::open("pubsub-resp3", 2, None).await;
        assert!(matches!(
            node.round(0, &[b"HELLO", b"3"]).await,
            Frame::Map(_)
        ));
        let push = |parts: &[&[u8]]| Frame::Push(parts.iter().map(|part| bulk(part)).collect());
        // A push is its own type on the wire, so a reply can be told from a
        // message, and so nothing is refused.
        assert_eq!(
            node.round(0, &[b"SUBSCRIBE", b"news"]).await,
            Frame::Push(vec![bulk(b"subscribe"), bulk(b"news"), Frame::Integer(1)])
        );
        assert_eq!(
            node.round(0, &[b"ECHO", b"hi"]).await,
            Frame::bulk_string("hi")
        );
        assert_eq!(
            node.round(0, &[b"PING"]).await,
            Frame::simple_string("PONG")
        );
        // In one batch with other commands, a confirmation is a reply in its
        // turn: after what was answered before it, before what comes after.
        let batch = [
            encode_command(&[b"SUBSCRIBE", b"sport"]),
            encode_command(&[b"ECHO", b"hi"]),
            encode_command(&[b"PING"]),
            encode_command(&[b"UNSUBSCRIBE", b"sport"]),
        ]
        .concat();
        node.streams[0].0.write_all(&batch).await.unwrap();
        assert_eq!(
            node.hear(0).await,
            Frame::Push(vec![bulk(b"subscribe"), bulk(b"sport"), Frame::Integer(2)])
        );
        assert_eq!(node.hear(0).await, Frame::bulk_string("hi"));
        assert_eq!(node.hear(0).await, Frame::simple_string("PONG"));
        assert_eq!(
            node.hear(0).await,
            Frame::Push(vec![
                bulk(b"unsubscribe"),
                bulk(b"sport"),
                Frame::Integer(1)
            ])
        );
        assert_eq!(
            node.round(1, &[b"PUBLISH", b"news", b"hello"]).await,
            Frame::Integer(1)
        );
        assert_eq!(node.hear(0).await, push(&[b"message", b"news", b"hello"]));
        node.finish().await;
    }

    /// Whether the server closed a connection: a read says EOF.
    async fn closed(stream: &mut TcpStream) -> bool {
        let mut byte = [0_u8; 1];
        matches!(
            timeout(Duration::from_secs(2), stream.read(&mut byte)).await,
            Ok(Ok(0))
        )
    }

    #[tokio::test]
    async fn client_list_and_kill_reach_other_connections() {
        let mut node = Connected::open("client-list-kill", 3, None).await;
        let id = match node.round(0, &[b"CLIENT", b"ID"]).await {
            Frame::Integer(id) => id,
            other => panic!("CLIENT ID answers an integer, got {other:?}"),
        };
        assert!(id > 0, "a served connection is listed");
        let id_text = id.to_string();
        let ok = Frame::simple_string("OK");
        assert_eq!(node.round(0, &[b"CLIENT", b"SETNAME", b"alpha"]).await, ok);

        // One connection by id: its line, name and all, and nothing else.
        let line = match node
            .round(1, &[b"CLIENT", b"LIST", b"ID", id_text.as_bytes()])
            .await
        {
            Frame::BulkString(data) => String::from_utf8(data.to_vec()).unwrap(),
            other => panic!("CLIENT LIST answers a bulk string on RESP2, got {other:?}"),
        };
        assert!(
            line.starts_with(&format!("id={id} addr=127.0.0.1:")),
            "{line:?}"
        );
        assert!(line.contains(" name=alpha "), "{line:?}");
        assert_eq!(line.matches("id=").count(), 1, "{line:?}");
        let address = line
            .split(' ')
            .find_map(|field| field.strip_prefix("addr="))
            .unwrap()
            .to_string();
        let listings: &[&[&[u8]]] = &[
            &[b"CLIENT", b"LIST"],
            &[b"CLIENT", b"LIST", b"TYPE", b"normal"],
        ];
        for parts in listings {
            let shown = match node.round(1, parts).await {
                Frame::BulkString(data) => String::from_utf8(data.to_vec()).unwrap(),
                other => panic!("{parts:?} answers a bulk string, got {other:?}"),
            };
            assert!(
                shown
                    .lines()
                    .any(|line| line.starts_with(&format!("id={id} "))),
                "{parts:?}: {shown:?}"
            );
        }
        assert_eq!(
            node.round(1, &[b"CLIENT", b"LIST", b"ID", b"999999"]).await,
            Frame::BulkString(Bytes::new())
        );
        assert_eq!(
            node.round(1, &[b"CLIENT", b"LIST", b"TYPE", b"bogus"])
                .await,
            Frame::error("ERR Unknown client type 'bogus'")
        );

        // CLIENT KILL closes the named connection: it reads EOF, and it
        // cannot be killed twice.
        assert_eq!(
            node.round(1, &[b"CLIENT", b"KILL", b"ADDR", address.as_bytes()])
                .await,
            Frame::Integer(1)
        );
        assert!(closed(&mut node.streams[0].0).await);
        // Its task has barely returned by the time the far end reads EOF.
        let spared = timeout(Duration::from_secs(2), async {
            loop {
                if node
                    .round(1, &[b"CLIENT", b"KILL", b"ID", id_text.as_bytes()])
                    .await
                    == Frame::Integer(0)
                {
                    break;
                }
            }
        })
        .await;
        assert!(spared.is_ok(), "a closed connection stops being listed");

        // The old form by the caller's own address, and SKIPME NO.
        let own = match node.round(1, &[b"CLIENT", b"INFO"]).await {
            Frame::BulkString(data) => fields(std::str::from_utf8(&data).unwrap()),
            other => panic!("CLIENT INFO answers a bulk string, got {other:?}"),
        };
        let own_id = own["id"].parse::<i64>().unwrap();
        assert_ne!(own_id, id, "connections are told apart");
        assert_eq!(
            node.round(1, &[b"CLIENT", b"KILL", own["addr"].as_bytes()])
                .await,
            ok
        );
        assert!(closed(&mut node.streams[1].0).await);
        let third = match node.round(2, &[b"CLIENT", b"ID"]).await {
            Frame::Integer(id) => id,
            other => panic!("CLIENT ID answers an integer, got {other:?}"),
        };
        assert_eq!(
            node.round(
                2,
                &[
                    b"CLIENT",
                    b"KILL",
                    b"ID",
                    third.to_string().as_bytes(),
                    b"SKIPME",
                    b"no"
                ]
            )
            .await,
            Frame::Integer(1)
        );
        assert!(closed(&mut node.streams[2].0).await);
        node.finish().await;
    }

    #[tokio::test]
    async fn scripts_answer_like_redis_scripts_on_the_wire() {
        let _turn = crate::lua::take_turns().await;
        let mut node = Connected::open("scripts-on-the-wire", 1, None).await;
        let ok = Frame::simple_string("OK");
        let bulk = Frame::bulk_string;

        // What a script returns, in the client's protocol.
        let both: &[&[u8]] = &[
            b"EVAL",
            b"return {true, false, 2.5, 'x', KEYS[1], ARGV[1]}",
            b"1",
            b"k",
            b"a",
        ];
        assert_eq!(
            node.round(0, both).await,
            Frame::Array(vec![
                Frame::Integer(1),
                Frame::Null,
                Frame::Integer(2),
                bulk("x"),
                bulk("k"),
                bulk("a"),
            ])
        );

        // A script reads what is there and what it wrote, and what it wrote
        // is there afterwards.
        let counter: &[&[u8]] = &[
            b"EVAL",
            b"redis.call('INCR', KEYS[1]) return redis.call('GET', KEYS[1])",
            b"1",
            b"hits",
        ];
        assert_eq!(node.round(0, &[b"SET", b"hits", b"41"]).await, ok);
        assert_eq!(node.round(0, counter).await, bulk("42"));
        assert_eq!(node.round(0, &[b"GET", b"hits"]).await, bulk("42"));

        // SCRIPT LOAD, then EVALSHA by the name it gave.
        let sha = match node.round(0, &[b"SCRIPT", b"LOAD", b"return 42"]).await {
            Frame::BulkString(sha) => sha,
            other => panic!("SCRIPT LOAD answers a bulk string, got {other:?}"),
        };
        assert_eq!(sha, "1fa00e76656cc152ad327c13fe365858fd7be306");
        let by_name: &[&[u8]] = &[b"EVALSHA", &sha, b"0"];
        assert_eq!(node.round(0, by_name).await, Frame::Integer(42));
        let noscript = Frame::error("NOSCRIPT No matching script. Please use EVAL.");
        assert_eq!(node.round(0, &[b"EVALSHA", b"nope", b"0"]).await, noscript);
        let present: &[&[u8]] = &[b"SCRIPT", b"EXISTS", &sha, b"nope"];
        assert_eq!(
            node.round(0, present).await,
            Frame::Array(vec![Frame::Integer(1), Frame::Integer(0)])
        );
        assert_eq!(node.round(0, &[b"SCRIPT", b"FLUSH"]).await, ok);
        assert_eq!(node.round(0, by_name).await, noscript);
        let debug: &[&[u8]] = &[b"SCRIPT", b"DEBUG", b"bogus"];
        assert_eq!(
            node.round(0, debug).await,
            Frame::error("ERR Use SCRIPT DEBUG YES/SYNC/NO")
        );
        let no_script: &[&[u8]] = &[b"SCRIPT"];
        assert_eq!(
            node.round(0, no_script).await,
            Frame::error("ERR wrong number of arguments for 'script' command")
        );

        // The answers to what will not run.
        let compile: &[&[u8]] = &[b"EVAL", b"return 1 +", b"0"];
        assert_eq!(
            node.round(0, compile).await,
            Frame::error(
                "ERR Error compiling script (new function): user_script:1: unexpected symbol near '<eof>'"
            )
        );
        let boom: &[&[u8]] = &[b"EVAL", b"error('boom')", b"0"];
        assert_eq!(
            node.round(0, boom).await,
            Frame::error(format!(
                "ERR Error running script (call to f_{}): @user_script:1: user_script:1: boom",
                crate::lua::script_name(b"error('boom')")
            ))
        );
        let config: &[&[u8]] = &[b"EVAL", b"return redis.call('CONFIG', 'GET', 'save')", b"0"];
        assert_eq!(
            node.round(0, config).await,
            Frame::error(format!(
                "ERR Error running script (call to f_{}): @user_script:1: @user_script: 1: This Redis command is not allowed from scripts",
                crate::lua::script_name(b"return redis.call('CONFIG', 'GET', 'save')")
            ))
        );
        let one: &[&[u8]] = &[b"EVAL", b"return 1"];
        assert_eq!(
            node.round(0, one).await,
            Frame::error("ERR wrong number of arguments for 'eval' command")
        );
        let not_a_number: &[&[u8]] = &[b"EVAL", b"return 1", b"x"];
        assert_eq!(
            node.round(0, not_a_number).await,
            Frame::error("ERR value is not an integer or out of range")
        );
        let negative: &[&[u8]] = &[b"EVAL", b"return 1", b"-1"];
        assert_eq!(
            node.round(0, negative).await,
            Frame::error("ERR Number of keys can't be negative")
        );
        let too_many: &[&[u8]] = &[b"EVAL", b"return 1", b"5", b"a", b"b"];
        assert_eq!(
            node.round(0, too_many).await,
            Frame::error("ERR Number of keys can't be greater than number of args")
        );

        // An error from the command itself carries no position inside the
        // script, and INFO is this node's to answer.
        let rename: &[&[u8]] = &[
            b"EVAL",
            b"return redis.call('RENAME', 'nope', 'nope2')",
            b"0",
        ];
        assert_eq!(
            node.round(0, rename).await,
            Frame::error(format!(
                "ERR Error running script (call to f_{}): @user_script:1: ERR no such key",
                crate::lua::script_name(b"return redis.call('RENAME', 'nope', 'nope2')")
            ))
        );
        let info: &[&[u8]] = &[
            b"EVAL",
            b"return redis.call('INFO', 'server', 'extra')",
            b"0",
        ];
        assert_eq!(
            node.round(0, info).await,
            Frame::error(format!(
                "ERR Error running script (call to f_{}): @user_script:1: ERR syntax error",
                crate::lua::script_name(b"return redis.call('INFO', 'server', 'extra')")
            ))
        );
        // The clock a script reads is its own.
        let clock: &[&[u8]] = &[
            b"EVAL",
            b"local t = redis.call('TIME') return #t == 2 and type(t[1])",
            b"0",
        ];
        assert_eq!(node.round(0, clock).await, bulk("string"));

        // For a RESP3 client a boolean stays a boolean, inside a MULTI too.
        let (stream, _) = &mut node.streams[0];
        let mut wire = encode_command(&[b"HELLO", b"3"]);
        wire.extend_from_slice(&encode_command(&[b"EVAL", b"return {true, false}", b"0"]));
        stream.write_all(&wire).await.unwrap();
        let mut raw = Vec::new();
        read_until(
            stream,
            &mut raw,
            b"*2\r\n#t\r\n#f\r\n",
            Duration::from_secs(2),
        )
        .await;
        let mut wire = encode_command(&[b"MULTI"]);
        wire.extend_from_slice(&encode_command(&[b"EVAL", b"return true", b"0"]));
        wire.extend_from_slice(&encode_command(&[b"EXEC"]));
        stream.write_all(&wire).await.unwrap();
        let mut raw = Vec::new();
        read_until(
            stream,
            &mut raw,
            b"+OK\r\n+QUEUED\r\n*1\r\n#t\r\n",
            Duration::from_secs(2),
        )
        .await;
        assert_eq!(raw, b"+OK\r\n+QUEUED\r\n*1\r\n#t\r\n".as_slice());
        node.finish().await;
    }

    #[tokio::test]
    async fn a_script_asked_of_a_follower_is_run_by_the_leader() {
        let _turn = crate::lua::take_turns().await;
        let cluster = spawn_three_node_cluster("script-follower").await;
        let leader = cluster.leader_index().await;
        let follower = (leader + 1) % 3;
        let mut conn = TcpStream::connect(cluster.client_addrs[follower])
            .await
            .unwrap();
        let mut frames = FrameReader::new();

        // A script with writes, asked of a follower: the leader runs it and
        // the follower answers with what the leader got.
        let script: &[&[u8]] = &[
            b"EVAL",
            b"redis.call('SET', KEYS[1], ARGV[1]) return redis.call('GET', KEYS[1])",
            b"1",
            b"handed",
            b"over",
        ];
        conn.write_all(&encode_command(script)).await.unwrap();
        assert_eq!(
            frames.next_frame(&mut conn).await,
            Frame::bulk_string("over")
        );

        // A script the follower has by name travels with its source, so the
        // leader can run what the client meant.
        let loaded =
            match round_on(&mut conn, &mut frames, &[b"SCRIPT", b"LOAD", b"return 42"]).await {
                Frame::BulkString(sha) => sha,
                other => panic!("SCRIPT LOAD answers a bulk string, got {other:?}"),
            };
        let by_name: &[&[u8]] = &[b"EVALSHA", &loaded, b"0"];
        assert_eq!(
            round_on(&mut conn, &mut frames, by_name).await,
            Frame::Integer(42)
        );

        // The same for a MULTI with a script in it.
        for parts in [
            encode_command(&[b"MULTI"]),
            encode_command(&[b"SET", b"queued", b"1"]),
            encode_command(&[
                b"EVAL",
                b"return redis.call('INCR', KEYS[1])",
                b"1",
                b"queued",
            ]),
            encode_command(&[b"EXEC"]),
        ] {
            conn.write_all(&parts).await.unwrap();
        }
        for expected in ["OK", "QUEUED", "QUEUED"] {
            assert_eq!(
                frames.next_frame(&mut conn).await,
                Frame::simple_string(expected)
            );
        }
        assert_eq!(
            frames.next_frame(&mut conn).await,
            Frame::Array(vec![Frame::simple_string("OK"), Frame::Integer(2)])
        );
        conn.write_all(&encode_command(&[b"MGET", b"handed", b"queued"]))
            .await
            .unwrap();
        assert_eq!(
            frames.next_frame(&mut conn).await,
            Frame::Array(vec![Frame::bulk_string("over"), Frame::bulk_string("2")])
        );
        cluster.shutdown().await;
    }

    /// One command on a connection that is not a `Connected` one.
    async fn round_on(stream: &mut TcpStream, frames: &mut FrameReader, parts: &[&[u8]]) -> Frame {
        stream.write_all(&encode_command(parts)).await.unwrap();
        frames.next_frame(stream).await
    }

    #[tokio::test]
    async fn connection_commands_wait_inside_multi_and_run_at_exec() {
        let _turn = crate::lua::take_turns().await;
        let mut node = Connected::open("multi-connection-commands", 1, None).await;
        let ok = Frame::simple_string("OK");
        let queued = Frame::simple_string("QUEUED");
        let id = match node.round(0, &[b"CLIENT", b"ID"]).await {
            Frame::Integer(id) => id,
            other => panic!("CLIENT ID answers an integer, got {other:?}"),
        };

        // What only this connection or node answers is queued like the
        // rest, and answers in its place.
        assert_eq!(node.round(0, &[b"MULTI"]).await, ok);
        let in_transaction: &[&[&[u8]]] = &[
            &[b"PING"],
            &[b"ECHO", b"hi"],
            &[b"SELECT", b"0"],
            &[b"TIME"],
            &[b"CLIENT", b"ID"],
            &[b"CLIENT", b"SETNAME", b"queued"],
            &[b"INFO"],
            &[b"CONFIG", b"GET", b"save"],
            &[b"SET", b"k", b"v"],
            &[b"GET", b"k"],
            &[b"LASTSAVE"],
            &[b"DBSIZE"],
        ];
        for parts in in_transaction {
            assert_eq!(node.round(0, parts).await, queued, "{parts:?}");
        }
        let replies = match node.round(0, &[b"EXEC"]).await {
            Frame::Array(replies) => replies,
            other => panic!("EXEC answers an array, got {other:?}"),
        };
        assert_eq!(replies.len(), 12, "{replies:?}");
        assert_eq!(replies[0], Frame::simple_string("PONG"));
        assert_eq!(replies[1], Frame::bulk_string("hi"));
        assert_eq!(replies[2], ok);
        match &replies[3] {
            Frame::Array(time) => {
                assert_eq!(time.len(), 2);
                for part in time {
                    match part {
                        Frame::BulkString(digits) => {
                            assert!(!digits.is_empty() && digits.iter().all(u8::is_ascii_digit))
                        }
                        other => panic!("TIME answers strings, got {other:?}"),
                    }
                }
            }
            other => panic!("TIME answers an array, got {other:?}"),
        }
        assert_eq!(replies[4], Frame::Integer(id));
        assert_eq!(replies[5], ok);
        match &replies[6] {
            Frame::BulkString(info) => assert!(info.starts_with(b"# Health")),
            other => panic!("INFO answers a bulk string, got {other:?}"),
        }
        assert_eq!(
            replies[7],
            Frame::Array(vec![Frame::bulk_string("save"), Frame::bulk_string("")])
        );
        assert_eq!(replies[8], ok);
        assert_eq!(replies[9], Frame::bulk_string("v"));
        assert!(matches!(replies[10], Frame::Integer(_)));
        assert!(matches!(replies[11], Frame::Integer(1)));
        assert_eq!(
            node.round(0, &[b"CLIENT", b"GETNAME"]).await,
            Frame::bulk_string("queued"),
            "the name arrives with EXEC, not before"
        );

        // A discarded transaction never ran them.
        assert_eq!(node.round(0, &[b"MULTI"]).await, ok);
        assert_eq!(
            node.round(0, &[b"CLIENT", b"SETNAME", b"later"]).await,
            queued
        );
        assert_eq!(node.round(0, &[b"DISCARD"]).await, ok);
        assert_eq!(
            node.round(0, &[b"CLIENT", b"GETNAME"]).await,
            Frame::bulk_string("queued")
        );

        // The wrong shape is reported when queued and dooms the transaction.
        let aborted = Frame::error("EXECABORT Transaction discarded because of previous errors.");
        let wrong_shape: &[(&[&[u8]], &str)] = &[
            (
                &[b"CLIENT", b"ID", b"x"],
                "ERR wrong number of arguments for 'client|id' command",
            ),
            (
                &[b"CLIENT", b"KILL"],
                "ERR wrong number of arguments for 'client|kill' command",
            ),
            (&[b"BGSAVE", b"x"], "ERR syntax error"),
            (
                &[b"LASTSAVE", b"x"],
                "ERR wrong number of arguments for 'lastsave' command",
            ),
            (
                &[b"TIME", b"x"],
                "ERR wrong number of arguments for 'time' command",
            ),
            (&[b"CLIENT", b"SETNAME", b"a b"], BAD_CLIENT_TEXT),
        ];
        for (parts, expected) in wrong_shape {
            assert_eq!(node.round(0, &[b"MULTI"]).await, ok);
            assert_eq!(
                node.round(0, parts).await,
                Frame::error(*expected),
                "{parts:?}"
            );
            assert_eq!(node.round(0, &[b"EXEC"]).await, aborted, "{parts:?}");
        }

        // A synchronous save and a shutdown have no place in a transaction.
        let not_in_a_transaction: &[&[&[u8]]] = &[&[b"SAVE"], &[b"SHUTDOWN", b"NOSAVE"]];
        for parts in not_in_a_transaction {
            assert_eq!(node.round(0, &[b"MULTI"]).await, ok);
            assert_eq!(
                node.round(0, parts).await,
                Frame::error("ERR Command not allowed inside a transaction"),
                "{parts:?}"
            );
            assert_eq!(node.round(0, &[b"EXEC"]).await, aborted);
        }
        assert_eq!(
            node.round(0, &[b"PING"]).await,
            Frame::simple_string("PONG")
        );

        // AUTH and HELLO are queued like the rest, and answer at EXEC.
        assert_eq!(node.round(0, &[b"MULTI"]).await, ok);
        assert_eq!(node.round(0, &[b"AUTH", b"default", b"x"]).await, queued);
        assert_eq!(node.round(0, &[b"PING"]).await, queued);
        assert_eq!(
            node.round(0, &[b"EXEC"]).await,
            Frame::Array(vec![
                Frame::simple_string("OK"),
                Frame::simple_string("PONG")
            ])
        );
        assert_eq!(node.round(0, &[b"MULTI"]).await, ok);
        assert_eq!(node.round(0, &[b"HELLO", b"2"]).await, queued);
        assert_eq!(node.round(0, &[b"PING"]).await, queued);
        let replies = match node.round(0, &[b"EXEC"]).await {
            Frame::Array(replies) => replies,
            other => panic!("EXEC answers an array, got {other:?}"),
        };
        assert_eq!(replies.len(), 2, "{replies:?}");
        assert!(matches!(&replies[0], Frame::Array(reply) if reply.len() == 14));
        assert_eq!(replies[1], Frame::simple_string("PONG"));
        assert_eq!(node.round(0, &[b"MULTI"]).await, ok);
        assert_eq!(
            node.round(0, &[b"AUTH"]).await,
            Frame::error("ERR wrong number of arguments for 'auth' command")
        );
        assert_eq!(node.round(0, &[b"EXEC"]).await, aborted);

        // RESET closes the transaction wherever it stands, and leaves a
        // fresh connection: RESP2, no name, nothing queued.
        assert_eq!(node.round(0, &[b"CLIENT", b"SETNAME", b"keep"]).await, ok);
        assert_eq!(node.round(0, &[b"MULTI"]).await, ok);
        assert_eq!(node.round(0, &[b"SET", b"reset-key", b"1"]).await, queued);
        assert_eq!(
            node.round(0, &[b"RESET"]).await,
            Frame::simple_string("RESET")
        );
        assert_eq!(
            node.round(0, &[b"EXEC"]).await,
            Frame::error("ERR EXEC without MULTI")
        );
        assert_eq!(
            node.round(0, &[b"EXISTS", b"reset-key"]).await,
            Frame::Integer(0)
        );
        assert_eq!(node.round(0, &[b"CLIENT", b"GETNAME"]).await, Frame::Null);
        assert_eq!(
            node.round(0, &[b"RESET", b"x"]).await,
            Frame::error("ERR wrong number of arguments for 'reset' command")
        );
        assert_eq!(
            node.round(0, &[b"RESET"]).await,
            Frame::simple_string("RESET")
        );

        // RESP3 goes with the rest: a missing key is the RESP2 null again.
        let (stream, _) = &mut node.streams[0];
        stream
            .write_all(b"*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n")
            .await
            .unwrap();
        let mut raw = Vec::new();
        read_until(stream, &mut raw, b"*0\r\n", Duration::from_secs(2)).await;
        assert!(raw.starts_with(b"%7\r\n"), "{raw:?}");
        stream.write_all(b"*1\r\n$5\r\nRESET\r\n").await.unwrap();
        let mut raw = Vec::new();
        read_until(stream, &mut raw, b"+RESET\r\n", Duration::from_secs(2)).await;
        stream
            .write_all(&encode_command(&[b"GET", b"missing"]))
            .await
            .unwrap();
        let mut raw = Vec::new();
        read_until(stream, &mut raw, b"$-1\r\n", Duration::from_secs(2)).await;
        // QUIT does not wait for EXEC: it closes the connection where it
        // stands.
        stream
            .write_all(&encode_command(&[b"MULTI"]))
            .await
            .unwrap();
        let mut raw = Vec::new();
        read_until(stream, &mut raw, b"+OK\r\n", Duration::from_secs(2)).await;
        stream.write_all(&encode_command(&[b"QUIT"])).await.unwrap();
        let mut raw = Vec::new();
        read_until(stream, &mut raw, b"+OK\r\n", Duration::from_secs(2)).await;
        assert!(closed(stream).await);
        node.finish().await;
    }

    #[tokio::test]
    async fn select_and_time_read_their_arguments_like_redis() {
        let mut node = Connected::open("select-time", 1, None).await;
        assert_eq!(
            node.round(0, &[b"SELECT", b"0"]).await,
            Frame::simple_string("OK")
        );
        assert_eq!(
            node.round(0, &[b"SELECT", b"00"]).await,
            Frame::error("ERR value is not an integer or out of range")
        );
        assert_eq!(
            node.round(0, &[b"SELECT", b"+0"]).await,
            Frame::error("ERR value is not an integer or out of range")
        );
        assert_eq!(
            node.round(0, &[b"SELECT", b"2147483648"]).await,
            Frame::error("ERR value is not an integer or out of range")
        );
        // A negative index is an index: there is no database -1 either.
        // Minus zero is still zero.
        assert_eq!(
            node.round(0, &[b"SELECT", b"-0"]).await,
            Frame::simple_string("OK")
        );
        for index in ["-1", "1"] {
            assert_eq!(
                node.round(0, &[b"SELECT", index.as_bytes()]).await,
                Frame::error("ERR DB index is out of range"),
                "{index}"
            );
        }
        assert_eq!(
            node.round(0, &[b"SELECT"]).await,
            Frame::error("ERR wrong number of arguments for 'select' command")
        );
        assert_eq!(
            node.round(0, &[b"SELECT", b"0", b"1"]).await,
            Frame::error("ERR wrong number of arguments for 'select' command")
        );
        assert_eq!(
            node.round(0, &[b"TIME", b"x"]).await,
            Frame::error("ERR wrong number of arguments for 'time' command")
        );
        let before = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        match node.round(0, &[b"TIME"]).await {
            Frame::Array(parts) => {
                assert_eq!(parts.len(), 2);
                let Frame::BulkString(seconds) = &parts[0] else {
                    panic!("{parts:?}")
                };
                let seconds: u64 = std::str::from_utf8(seconds).unwrap().parse().unwrap();
                assert!(seconds >= before, "{seconds} before {before}");
                let Frame::BulkString(micros) = &parts[1] else {
                    panic!("{parts:?}")
                };
                let micros: u32 = std::str::from_utf8(micros).unwrap().parse().unwrap();
                assert!(micros < 1_000_000);
            }
            other => panic!("TIME answers an array, got {other:?}"),
        }
        node.finish().await;
    }

    #[tokio::test]
    async fn shutdown_closes_the_connection_and_stops_the_server() {
        // Case and flags do not matter: what SHUTDOWN takes, it takes.
        let taken: &[&[&[u8]]] = &[
            &[b"SHUTDOWN"],
            &[b"shutdown", b"save"],
            &[b"SHUTDOWN", b"NOW", b"NOSAVE"],
        ];
        for parts in taken {
            let stop_server = Arc::new(tokio::sync::Notify::new());
            let mut node = Connected::open("shutdown", 1, Some(Arc::clone(&stop_server))).await;
            assert_eq!(
                node.round(0, &[b"SHUTDOWN", b"FOO"]).await,
                Frame::error("ERR syntax error")
            );
            assert_eq!(
                node.round(0, &[b"SHUTDOWN", b"NOSAVE", b"SAVE"]).await,
                Frame::error("ERR syntax error")
            );
            assert_eq!(
                node.round(0, &[b"SHUTDOWN", b"ABORT"]).await,
                Frame::error("ERR No shutdown in progress.")
            );
            assert!(
                timeout(Duration::from_millis(50), stop_server.notified())
                    .await
                    .is_err(),
                "{parts:?}: a refused SHUTDOWN stops nothing"
            );
            // No reply: the connection ends and the server is told to stop.
            let (stream, _) = &mut node.streams[0];
            stream.write_all(&encode_command(parts)).await.unwrap();
            assert!(
                timeout(Duration::from_secs(2), stop_server.notified())
                    .await
                    .is_ok(),
                "{parts:?}"
            );
            assert!(closed(&mut node.streams[0].0).await, "{parts:?}");
            node.finish().await;
        }
    }

    #[tokio::test]
    async fn save_writes_a_snapshot_and_lastsave_reports_it() {
        let mut node = Connected::open("save-lastsave", 1, None).await;
        let ok = Frame::simple_string("OK");
        let before = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        assert_eq!(
            node.round(0, &[b"LASTSAVE"]).await,
            Frame::Integer(0),
            "a node that never saved"
        );
        assert_eq!(
            node.round(0, &[b"SAVE", b"x"]).await,
            Frame::error("ERR wrong number of arguments for 'save' command")
        );
        assert_eq!(node.round(0, &[b"SAVE"]).await, ok);
        let saved = match node.round(0, &[b"LASTSAVE"]).await {
            Frame::Integer(seconds) => seconds,
            other => panic!("LASTSAVE answers an integer, got {other:?}"),
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        assert!(
            saved >= before && saved <= now,
            "saved at {saved}, now {now}"
        );
        assert_eq!(saved, crate::raft::last_snapshot_seconds(&node.data_dir));
        assert!(
            std::fs::metadata(node.data_dir.join("raft").join("snapshot"))
                .unwrap()
                .len()
                > 0,
            "the snapshot is on disk before SAVE answers"
        );

        // BGSAVE answers at once and writes behind the reply; one save runs
        // at a time.
        assert_eq!(
            node.round(0, &[b"BGSAVE", b"x"]).await,
            Frame::error("ERR syntax error")
        );
        assert_eq!(
            node.round(0, &[b"BGSAVE", b"schedule"]).await,
            Frame::simple_string("Background saving started")
        );
        let saving = Arc::clone(&node.stats.saving);
        timeout(Duration::from_secs(5), async {
            while saving.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(node.round(0, &[b"SAVE"]).await, ok);
        assert_eq!(
            node.round(0, &[b"LASTSAVE", b"x"]).await,
            Frame::error("ERR wrong number of arguments for 'lastsave' command")
        );
        assert!(crate::raft::last_snapshot_seconds(&node.data_dir) >= saved);
        node.finish().await;
    }
}
