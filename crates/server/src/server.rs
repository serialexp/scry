//! Ingest-server lifecycle: bind, accept, per-connection handshake +
//! Batch/Ping/Goodbye dispatch, graceful shutdown.
//!
//! The server owns the listener and the accept loop. The
//! [`DummyPipeline`] is passed in by the caller (so the same pipeline
//! can be shared with future background tasks). On shutdown the server
//! flushes the pipeline once before returning.

use anyhow::{Context, Result};
use scry_block::{
    BlockBuilder, DummyBlockBuilder, LogsBlockBuilder, MetricsBlockBuilder, ProfilesBlockBuilder,
    TracesBlockBuilder,
};
use scry_proto::{
    build,
    constants::{
        Signal, ACK_ACCEPTED, ACK_REJECTED, ACK_THROTTLED, DEFAULT_MAX_BATCH_BYTES,
        DEFAULT_MAX_INFLIGHT_BATCHES, DEFAULT_SUGGESTED_BATCH_BYTES, ERR_BAD_MATCHER,
        ERR_HELLO_REQUIRED, ERR_PROTOCOL_VERSION, ERR_SESSION_MISMATCH, GOODBYE_NORMAL,
        PROTOCOL_VERSION_V0, REJECT_BAD_SCHEMA, REJECT_BATCH_TOO_LARGE,
        REJECT_SIGNAL_NOT_ANNOUNCED, SIGNAL_BIT_LOGS, SIGNAL_BIT_METRICS, SIGNAL_BIT_PROFILES,
        SIGNAL_BIT_TRACES,
    },
    framing::{read_frame, write_frame, FrameError},
    generated::{FrameMsg, HelloOutput, LiveRecord},
    payload::{decode_batch_payload, PayloadDecodeError},
};
use std::{
    borrow::Cow,
    future::Future,
    net::SocketAddr,
    sync::atomic::{AtomicU64, Ordering},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncWriteExt, BufReader, BufWriter},
    net::{TcpListener, TcpStream},
    sync::{watch, Semaphore},
    task::JoinSet,
};

const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);
const COMMIT_FAILURE_RETRY_AFTER_MS: u32 = 500;

enum BatchError {
    Decode(anyhow::Error),
    Commit(anyhow::Error),
}
use tracing::{info, warn};
use uuid::Uuid;

use crate::live_ring::{LiveLogRecord, LiveRing, RetainingLogsAppender, RetainingLogsV2Appender};
use crate::pipeline::{DecodeFn, Pipeline, ShardedPipeline};
use crate::stats::ServerMetrics;
use crate::tail::{
    SubscriptionRegistry, TailPayload, TappingLogsAppender, TappingMetricsAppender,
    TappingMetricsV2Appender,
};

/// Per-subscriber live-tail delivery channel depth. Bounds how many
/// records can queue for a slow tail client before the ingest tap starts
/// dropping (best-effort — see [`crate::tail`]). A few thousand entries is
/// a fraction of a second of a busy stream; larger just delays the drop.
const TAIL_CHANNEL_CAP: usize = 4096;

/// Type alias for the Dummy storage pipeline. Same generic machinery
/// every signal uses; the type alias just spares call sites from
/// repeating the builder parameter.
pub type DummyPipeline = Pipeline<DummyBlockBuilder>;

/// Type alias for the Metrics storage pipeline. Same generic
/// machinery as Dummy — only the builder, the WAL signal subdir, and
/// the decode function differ.
pub type MetricsPipeline = Pipeline<MetricsBlockBuilder>;

/// Type alias for the Logs storage pipeline. Same generic machinery
/// as Dummy / Metrics; the LogsBlockBuilder owns the per-signal
/// parquet schema and postings layout.
pub type LogsPipeline = Pipeline<LogsBlockBuilder>;

/// Type alias for the Traces storage pipeline. The TracesBlockBuilder
/// owns the per-signal nested parquet schema (one row per span, with
/// native `List<Struct>` events/links); no postings (trace-by-id rides
/// row-group `trace_id` stats).
pub type TracesPipeline = Pipeline<TracesBlockBuilder>;

/// Type alias for the Profiles storage pipeline. The
/// ProfilesBlockBuilder stores one row per blob with the pprof bytes
/// verbatim in an opaque Binary column; no postings.
pub type ProfilesPipeline = Pipeline<ProfilesBlockBuilder>;

/// Sharded (per-connection-striped) variants of the storage
/// pipelines — what the server actually holds. See [`ShardedPipeline`].
pub type DummyShards = ShardedPipeline<DummyBlockBuilder>;
pub type MetricsShards = ShardedPipeline<MetricsBlockBuilder>;
pub type LogsShards = ShardedPipeline<LogsBlockBuilder>;
pub type TracesShards = ShardedPipeline<TracesBlockBuilder>;
pub type ProfilesShards = ShardedPipeline<ProfilesBlockBuilder>;

/// Canonical agent status accepted from one authenticated ingest connection.
#[derive(Clone, Debug)]
pub struct RemoteAgentStatus {
    pub instance_id: String,
    pub owner_token: Uuid,
    pub sequence: u64,
    pub snapshot: crate::StatusSnapshot,
}

/// Non-blocking sink for best-effort remote agent fleet accounting.
pub trait RemoteStatusRelay: Send + Sync + 'static {
    fn report(&self, status: RemoteAgentStatus);
    fn remove(&self, instance_id: &str, owner_token: Uuid);
}

const MAX_AGENT_STATUS_JSON_BYTES: usize = 64 * 1024;
const INGEST_HANDSHAKE_DEADLINE: Duration = Duration::from_secs(10);

#[inline]
fn negotiate_logs_v2(server_enabled: bool, peer_capabilities: u32) -> bool {
    server_enabled && peer_capabilities & scry_proto::constants::CAP_LOGS_V2 != 0
}

#[inline]
fn logs_payload_allowed(signal: Signal, payload: &[u8], logs_v2_negotiated: bool) -> bool {
    signal != Signal::Logs || !crate::decode::is_logs_v2(payload) || logs_v2_negotiated
}

/// Static configuration for a [`Server`]. Cheap to construct, cloned
/// into each spawned connection task.
#[derive(Clone, Debug)]
pub struct ServerConfig {
    /// `host:port` to bind. Anything `TcpListener::bind` accepts.
    pub listen_addr: String,
    /// Identifier announced to agents in `HelloAck.writer_id`. Human-
    /// readable; not parsed.
    pub writer_id: String,
    /// UUIDv7 used as the writer identity in block paths + WAL replay.
    /// One per process; reusing it across restarts is what allows the
    /// WAL to replay into the same writer's lineage.
    pub writer_uuid: Uuid,
    /// Advertise and accept the logs-v2 wire format when the peer also
    /// requests `CAP_LOGS_V2`. This is independent of protocol version.
    pub enable_logs_v2: bool,
}

/// The ingest server. Constructed with [`Server::new`], driven to
/// completion with [`Server::serve_with_shutdown`].
///
/// One [`ShardedPipeline`] per signal — at N=3 signals the three
/// `Option` fields are still clearer than a
/// `HashMap<Signal, Box<dyn ErasedPipeline>>`. Each signal's pipeline is
/// internally sharded (see [`ShardedPipeline`]) so the per-signal ingest
/// mutex is no longer a single contention point; a connection is pinned
/// to one shard by its session id.
pub struct Server {
    config: ServerConfig,
    dummy_pipeline: Option<ShardedPipeline<DummyBlockBuilder>>,
    metrics_pipeline: Option<ShardedPipeline<MetricsBlockBuilder>>,
    logs_pipeline: Option<ShardedPipeline<LogsBlockBuilder>>,
    traces_pipeline: Option<ShardedPipeline<TracesBlockBuilder>>,
    profiles_pipeline: Option<ShardedPipeline<ProfilesBlockBuilder>>,
    /// Optional process-global stats. When present, the ingest path
    /// bumps it at batch granularity and the connection count is
    /// tracked; the stats HTTP endpoint reads from the same `Arc`.
    metrics: Option<Arc<ServerMetrics>>,
    /// Maximum age of an open block before it's sealed regardless of
    /// size. `None` disables the time-based flush (size-only — the old
    /// behaviour). Set via [`Server::with_block_max_age`]. Without it a
    /// low-volume/idle signal never crosses the size threshold, so its
    /// records never seal and never become queryable.
    block_max_age: Option<Duration>,
    /// Process-local live-tail subscription registry, shared across every
    /// connection handler. Free when idle (the ingest tap gates on
    /// `subscriber_count() > 0`); populated by `Subscribe` frames. See
    /// [`crate::tail`] and D-050.
    tail: Arc<SubscriptionRegistry>,
    /// Optional retained recent-window ring — the *live source* for the
    /// merged history+live query (D-054). When present, the logs decode path
    /// collects each batch's entries and pushes them (tagged with their WAL
    /// shard+segment) so a `LiveQuery` can serve the last window from
    /// memory. `None` ⇒ live query disabled and zero cost on the logs path
    /// (byte-identical to pre-D-054). Only the logs signal feeds it.
    live_ring: Option<Arc<LiveRing>>,
    remote_status: Option<Arc<dyn RemoteStatusRelay>>,
    /// Long-lived ingest sessions shed immediately when this limit is reached.
    max_connections: usize,
}

impl Server {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: ServerConfig,
        dummy_pipeline: Option<ShardedPipeline<DummyBlockBuilder>>,
        metrics_pipeline: Option<ShardedPipeline<MetricsBlockBuilder>>,
        logs_pipeline: Option<ShardedPipeline<LogsBlockBuilder>>,
        traces_pipeline: Option<ShardedPipeline<TracesBlockBuilder>>,
        profiles_pipeline: Option<ShardedPipeline<ProfilesBlockBuilder>>,
    ) -> Self {
        Self {
            config,
            dummy_pipeline,
            metrics_pipeline,
            logs_pipeline,
            traces_pipeline,
            profiles_pipeline,
            metrics: None,
            block_max_age: None,
            tail: SubscriptionRegistry::new(),
            live_ring: None,
            remote_status: None,
            max_connections: 256,
        }
    }

    /// Attach a retained recent-window [`LiveRing`] as the live source for
    /// the merged history+live query (D-054). Builder-style so `new` keeps
    /// its signature; `None`/unset keeps the logs path byte-identical to
    /// pre-D-054. The same `Arc` is served by the `LiveQuery` endpoint.
    pub fn with_live_ring(mut self, ring: Option<Arc<LiveRing>>) -> Self {
        self.live_ring = ring;
        self
    }

    /// The process-local live-tail subscription registry. Exposed so a
    /// caller can observe `dropped_total()` / `subscriber_count()` for
    /// operator stats; the server wires it into every connection handler
    /// automatically.
    pub fn tail_registry(&self) -> Arc<SubscriptionRegistry> {
        self.tail.clone()
    }

    /// Attach process-global stats. Builder-style so `new` keeps its
    /// signature; pass the same `Arc<ServerMetrics>` that's handed to
    /// `serve_stats` so the endpoint and the ingest path share state.
    pub fn with_metrics(mut self, metrics: Arc<ServerMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn with_remote_status_relay(mut self, relay: Arc<dyn RemoteStatusRelay>) -> Self {
        self.remote_status = Some(relay);
        self
    }

    pub fn with_max_connections(mut self, max_connections: usize) -> Self {
        self.max_connections = max_connections.max(1);
        self
    }

    /// Seal any open block older than `max_age`, regardless of size, via
    /// a per-signal background ticker. Builder-style; `None`/unset keeps
    /// the size-only behaviour. This is what makes low-volume and idle
    /// signals queryable in a timely way (and bounds WAL growth /
    /// restart-replay cost). See [`Pipeline::flush_if_aged`].
    pub fn with_block_max_age(mut self, max_age: Option<Duration>) -> Self {
        self.block_max_age = max_age;
        self
    }

    /// Bind the listener, accept connections until `shutdown`
    /// completes, then flush the pipeline (if any) and return. The
    /// shutdown future is typically `tokio::signal::ctrl_c()`, but
    /// any `Future<Output = ()>` works — e.g. pass an `oneshot::Receiver`
    /// from a supervisor instead of the process-wide ctrl-c.
    pub async fn serve_with_shutdown<F>(self, shutdown: F) -> Result<()>
    where
        F: Future<Output = ()>,
    {
        let listener = TcpListener::bind(&self.config.listen_addr)
            .await
            .with_context(|| format!("binding {}", self.config.listen_addr))?;
        info!(
            addr = %self.config.listen_addr,
            writer_id = %self.config.writer_id,
            writer_uuid = %self.config.writer_uuid,
            "scry-server listening"
        );

        // Per-signal time-based flush tickers. Each seals its signal's
        // open block once it's older than `block_max_age`, so a trickle
        // of data still lands in the bucket promptly instead of waiting
        // for the size threshold. Aborted on shutdown; the final
        // `flush_all_shards` below drains whatever remains.
        let mut flushers: Vec<tokio::task::JoinHandle<()>> = Vec::new();
        if let Some(max_age) = self.block_max_age {
            if let Some(p) = self.dummy_pipeline.as_ref() {
                flushers.push(spawn_age_flusher(p, max_age, "dummy"));
            }
            if let Some(p) = self.metrics_pipeline.as_ref() {
                flushers.push(spawn_age_flusher(p, max_age, "metrics"));
            }
            if let Some(p) = self.logs_pipeline.as_ref() {
                flushers.push(spawn_age_flusher(p, max_age, "logs"));
            }
            if let Some(p) = self.traces_pipeline.as_ref() {
                flushers.push(spawn_age_flusher(p, max_age, "traces"));
            }
            if let Some(p) = self.profiles_pipeline.as_ref() {
                flushers.push(spawn_age_flusher(p, max_age, "profiles"));
            }
            info!(
                max_age_secs = max_age.as_secs(),
                "time-based block flush enabled"
            );
        }

        let next_session_id = Arc::new(AtomicU64::new(1));
        let config = Arc::new(self.config);
        let connection_permits = Arc::new(Semaphore::new(self.max_connections));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut conn_tasks: JoinSet<()> = JoinSet::new();

        {
            let accept_loop = async {
                loop {
                    while conn_tasks.try_join_next().is_some() {}
                    let (sock, peer) = listener.accept().await?;
                    let permit = match connection_permits.clone().try_acquire_owned() {
                        Ok(permit) => permit,
                        Err(_) => {
                            tokio::spawn(reject_overloaded_ingest(sock));
                            continue;
                        }
                    };
                    let session_id = next_session_id.fetch_add(1, Ordering::Relaxed);
                    let config = config.clone();
                    let dummy_pipeline = self.dummy_pipeline.clone();
                    let metrics_pipeline = self.metrics_pipeline.clone();
                    let logs_pipeline = self.logs_pipeline.clone();
                    let traces_pipeline = self.traces_pipeline.clone();
                    let profiles_pipeline = self.profiles_pipeline.clone();
                    let metrics = self.metrics.clone();
                    let tail = self.tail.clone();
                    let live_ring = self.live_ring.clone();
                    let remote_status = self.remote_status.clone();
                    let conn_shutdown = shutdown_rx.clone();
                    conn_tasks.spawn(async move {
                        let _permit = permit;
                        if let Err(e) = handle(
                            sock,
                            peer,
                            config,
                            session_id,
                            dummy_pipeline,
                            metrics_pipeline,
                            logs_pipeline,
                            traces_pipeline,
                            profiles_pipeline,
                            metrics,
                            tail,
                            live_ring,
                            remote_status,
                            conn_shutdown,
                        )
                        .await
                        {
                            warn!(peer = %peer, error = %e, "connection ended with error");
                        }
                    });
                }
                #[allow(unreachable_code)]
                Ok::<(), anyhow::Error>(())
            };

            tokio::select! {
                r = accept_loop => { r?; }
                _ = shutdown    => { info!("shutdown signalled; draining connections before flush"); }
            }
        }

        // Stop accepting new connections and signal active connection tasks to
        // finish their current batch and exit before we seal/flush shards.
        drop(listener);
        let _ = shutdown_tx.send(true);
        let drain_result = tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, async {
            while conn_tasks.join_next().await.is_some() {}
        })
        .await;
        if drain_result.is_err() {
            warn!(
                remaining = conn_tasks.len(),
                timeout_secs = SHUTDOWN_DRAIN_TIMEOUT.as_secs(),
                "ingest connections did not finish within shutdown drain timeout; aborting"
            );
            conn_tasks.abort_all();
            while conn_tasks.join_next().await.is_some() {}
        }

        // Stop the time-based flush tickers before the final drain so
        // they don't race the shutdown flush for the shard locks. Abort
        // is safe: a ticker only ever holds a shard lock briefly across
        // `flush_if_aged`, and dropping the task releases it; the WAL is
        // the source of truth for anything mid-flight.
        for h in &flushers {
            h.abort();
        }

        // Flush every active pipeline shard. Order doesn't matter; each
        // shard owns its own WAL + JoinSet of inflight uploads.
        if let Some(sharded) = self.dummy_pipeline.as_ref() {
            flush_all_shards(sharded, "dummy").await;
        }
        if let Some(sharded) = self.metrics_pipeline.as_ref() {
            flush_all_shards(sharded, "metrics").await;
        }
        if let Some(sharded) = self.logs_pipeline.as_ref() {
            flush_all_shards(sharded, "logs").await;
        }
        if let Some(sharded) = self.traces_pipeline.as_ref() {
            flush_all_shards(sharded, "traces").await;
        }
        if let Some(sharded) = self.profiles_pipeline.as_ref() {
            flush_all_shards(sharded, "profiles").await;
        }

        Ok(())
    }
}

/// Spawn a background ticker that seals each shard's open block once it
/// is older than `max_age` (see [`Pipeline::flush_if_aged`]). The check
/// runs every `max_age / 4` (clamped to 1..=30s), so a block is sealed
/// within roughly `max_age + max_age/4` of its first record. The
/// [`ShardedPipeline`] handle is a cheap `Arc` clone; the task loops
/// until aborted on shutdown.
fn spawn_age_flusher<B: BlockBuilder>(
    sharded: &ShardedPipeline<B>,
    max_age: Duration,
    signal: &'static str,
) -> tokio::task::JoinHandle<()> {
    let sharded = sharded.clone();
    let check = (max_age / 4).clamp(Duration::from_secs(1), Duration::from_secs(30));
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(check);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // The first tick fires immediately; skip it so we don't seal a
        // block that was just opened this instant.
        interval.tick().await;
        loop {
            interval.tick().await;
            for (k, shard) in sharded.shards().iter().enumerate() {
                let mut guard = shard.lock().await;
                match guard.flush_if_aged(max_age).await {
                    Ok(true) => info!(signal, shard = k, "time-based flush sealed block"),
                    Ok(false) => {}
                    Err(e) => warn!(signal, shard = k, error = %e, "time-based flush failed"),
                }
            }
        }
    })
}

/// Flush every shard of one signal's [`ShardedPipeline`] on shutdown,
/// logging per-shard outcomes. Each shard owns an independent WAL +
/// inflight-upload set, so they're flushed one after another.
async fn flush_all_shards<B: BlockBuilder>(sharded: &ShardedPipeline<B>, signal: &str) {
    for (k, shard) in sharded.shards().iter().enumerate() {
        let mut guard = shard.lock().await;
        match guard.flush().await {
            Ok(()) => info!(signal, shard = k, "final flush complete"),
            Err(e) => warn!(signal, shard = k, error = %e, "final flush failed"),
        }
    }
}

/// RAII guard that increments the live connection gauge on accept and
/// decrements it on drop — covering every early-return path through
/// `handle` (handshake rejections, EOF, errors) without scattering
/// `conn_close()` calls.
struct ConnGuard(Option<Arc<ServerMetrics>>);

impl ConnGuard {
    fn new(metrics: Option<Arc<ServerMetrics>>) -> Self {
        if let Some(m) = metrics.as_ref() {
            m.conn_open();
        }
        Self(metrics)
    }
}

impl Drop for ConnGuard {
    fn drop(&mut self) {
        if let Some(m) = self.0.as_ref() {
            m.conn_close();
        }
    }
}

#[derive(Default)]
struct Counters {
    batches: AtomicU64,
    metric_samples: AtomicU64,
    log_entries: AtomicU64,
    spans: AtomicU64,
    profile_blobs: AtomicU64,
    dummy_records: AtomicU64,
    payload_bytes_in: AtomicU64,  // compressed
    payload_bytes_out: AtomicU64, // decompressed
    rejected: AtomicU64,
}

#[allow(clippy::too_many_arguments)]
async fn reject_overloaded_ingest(sock: TcpStream) {
    let (_rd, wr) = sock.into_split();
    let mut wr = BufWriter::new(wr);
    let _ = write_frame(
        &mut wr,
        &build::error(
            scry_proto::constants::ERR_OVERLOADED,
            "ingest service is saturated; retry",
        ),
    )
    .await;
    let _ = wr.flush().await;
}

#[allow(clippy::too_many_arguments)]
async fn handle(
    sock: TcpStream,
    peer: SocketAddr,
    config: Arc<ServerConfig>,
    session_id: u64,
    dummy_sharded: Option<ShardedPipeline<DummyBlockBuilder>>,
    metrics_sharded: Option<ShardedPipeline<MetricsBlockBuilder>>,
    logs_sharded: Option<ShardedPipeline<LogsBlockBuilder>>,
    traces_sharded: Option<ShardedPipeline<TracesBlockBuilder>>,
    profiles_sharded: Option<ShardedPipeline<ProfilesBlockBuilder>>,
    metrics: Option<Arc<ServerMetrics>>,
    tail: Arc<SubscriptionRegistry>,
    live_ring: Option<Arc<LiveRing>>,
    remote_status: Option<Arc<dyn RemoteStatusRelay>>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    // Pin this connection to one shard per signal (by session id). All of
    // this connection's batches for a signal funnel through the same
    // shard's (WAL + builder + mutex) — stable WAL ordering for replay —
    // while different connections spread across shards, so the per-signal
    // ingest lock is N independent locks rather than one. The resolved
    // `Arc<Mutex<Pipeline>>` is what the rest of `handle` uses, exactly as
    // the unsharded pipeline did.
    let dummy_pipeline = dummy_sharded
        .as_ref()
        .map(|s| s.shard_for(session_id).clone());
    let metrics_pipeline = metrics_sharded
        .as_ref()
        .map(|s| s.shard_for(session_id).clone());
    let logs_pipeline = logs_sharded
        .as_ref()
        .map(|s| s.shard_for(session_id).clone());
    let traces_pipeline = traces_sharded
        .as_ref()
        .map(|s| s.shard_for(session_id).clone());
    let profiles_pipeline = profiles_sharded
        .as_ref()
        .map(|s| s.shard_for(session_id).clone());
    sock.set_nodelay(true)?;
    // Track this connection in the live gauge for as long as `handle`
    // runs, regardless of which path returns.
    let _conn_guard = ConnGuard::new(metrics.clone());
    let (rd, wr) = sock.into_split();
    let mut rd = BufReader::new(rd);
    let mut wr = BufWriter::new(wr);

    info!(%peer, session_id, writer_uuid = %config.writer_uuid, "accept");

    // ── Handshake ──────────────────────────────────────────────────────
    let first = match tokio::time::timeout(
        INGEST_HANDSHAKE_DEADLINE,
        read_frame::<scry_proto::Frame, _>(&mut rd),
    )
    .await
    {
        Ok(Ok(f)) => f,
        Ok(Err(e)) => {
            warn!(%peer, error = %e, "no frame before handshake");
            return Ok(());
        }
        Err(_) => {
            warn!(%peer, "ingest handshake timed out");
            return Ok(());
        }
    };
    let hello: HelloOutput = match first.msg {
        FrameMsg::Hello(h) => h,
        other => {
            let _ = write_frame(
                &mut wr,
                &build::error(ERR_HELLO_REQUIRED, "Hello required first"),
            )
            .await;
            let _ = wr.flush().await;
            warn!(%peer, kind = short_msg_name(&other), "non-Hello first frame");
            return Ok(());
        }
    };

    if !matches!(
        hello.protocol_version,
        PROTOCOL_VERSION_V0 | scry_proto::constants::PROTOCOL_VERSION_V2
    ) {
        let _ = write_frame(
            &mut wr,
            &build::error(
                ERR_PROTOCOL_VERSION,
                &format!(
                    "server supports ingest v1 and v2; agent asked for v{:#06x}",
                    hello.protocol_version
                ),
            ),
        )
        .await;
        let _ = wr.flush().await;
        warn!(%peer, ver = hello.protocol_version, "unsupported protocol version");
        return Ok(());
    }

    info!(
        %peer,
        session_id,
        agent_version = %hello.agent_version,
        hostname = %hello.hostname,
        signals = format!("{:#06b}", hello.signals),
        attrs = hello.resource_attrs.len(),
        "hello"
    );

    // Capabilities are negotiated independently of the envelope protocol
    // version. Both endpoints must opt in before a magic-v2 logs payload is
    // accepted.
    let logs_v2_negotiated = negotiate_logs_v2(config.enable_logs_v2, hello.capabilities);

    write_frame(
        &mut wr,
        &build::hello_ack(build::HelloAckArgs {
            protocol_version: hello.protocol_version,
            writer_id: &config.writer_id,
            session_id,
            capabilities: (if remote_status.is_some() {
                scry_proto::constants::CAP_AGENT_STATUS
            } else {
                0
            }) | (if hello.protocol_version
                == scry_proto::constants::PROTOCOL_VERSION_V2
            {
                scry_proto::constants::CAP_STRUCTURED_METRICS_V2
            } else {
                0
            }) | (if logs_v2_negotiated {
                scry_proto::constants::CAP_LOGS_V2
            } else {
                0
            }) | scry_proto::constants::CAP_STRUCTURED_METRICS_TAIL,
            suggested_batch_bytes: DEFAULT_SUGGESTED_BATCH_BYTES,
            max_batch_bytes: DEFAULT_MAX_BATCH_BYTES,
            max_inflight_batches: DEFAULT_MAX_INFLIGHT_BATCHES,
        }),
    )
    .await?;
    wr.flush().await?;

    // ── Message loop ───────────────────────────────────────────────────
    let counters = Counters::default();
    let signals_announced = hello.signals;
    let agent_boot_id = Uuid::from_slice(&hello.agent_id).ok();
    let agent_instance_id = format!("agent/{}", hello.hostname);
    let owner_token = Uuid::now_v7();
    let mut last_status_sequence = None;
    let mut graceful_goodbye = false;

    // Per-connection private scratch builders for the decode-out-of-lock
    // ingest path. Lazily initialised on the first batch of each signal:
    // we lock the pipeline once to grab its decode fn pointer + a fresh
    // scratch builder, then decode every subsequent batch into the
    // scratch with no lock held and merge it under the lock via
    // `ingest_decoded`. A connection can carry more than one signal, so
    // there's one slot per signal.
    let mut dummy_scratch: Option<(DecodeFn<DummyBlockBuilder>, DummyBlockBuilder)> = None;
    let mut metrics_scratch: Option<(DecodeFn<MetricsBlockBuilder>, MetricsBlockBuilder)> = None;
    let mut logs_scratch: Option<(DecodeFn<LogsBlockBuilder>, LogsBlockBuilder)> = None;
    let mut traces_scratch: Option<(DecodeFn<TracesBlockBuilder>, TracesBlockBuilder)> = None;
    let mut profiles_scratch: Option<(DecodeFn<ProfilesBlockBuilder>, ProfilesBlockBuilder)> = None;
    // Logs-v2 stamping/redaction streams borrowed wire values into these reusable
    // buffers. Keep one scratch per connection so batches do not allocate fresh
    // working storage for every record.
    let mut logs_v2_stamp_scratch = scry_proto::LogsV2StampScratch::default();

    loop {
        if *shutdown_rx.borrow() {
            info!(%peer, session_id, "closing ingest connection for shutdown");
            break;
        }
        let read_res = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => {
                info!(%peer, session_id, "closing ingest connection for shutdown");
                break;
            }
            res = read_frame::<scry_proto::Frame, _>(&mut rd) => res,
        };
        let frame = match read_res {
            Ok(f) => f,
            Err(FrameError::Io(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                info!(%peer, session_id, "peer closed");
                break;
            }
            Err(e) => {
                warn!(%peer, error = %e, "frame read failed");
                break;
            }
        };

        match frame.msg {
            FrameMsg::Batch(b) => {
                if b.session_id != session_id {
                    let _ = write_frame(
                        &mut wr,
                        &build::error(ERR_SESSION_MISMATCH, "session_id mismatch"),
                    )
                    .await;
                    let _ = wr.flush().await;
                    break;
                }

                let sig = Signal::from_u8(b.signal);
                // Dummy is v0.1-only and has no Hello.signals bit; we
                // accept it unconditionally as long as it decodes.
                // Every real signal must be in the announce mask.
                let announced_ok = match sig {
                    Some(Signal::Dummy) => true,
                    Some(Signal::Metrics) => signals_announced & SIGNAL_BIT_METRICS != 0,
                    Some(Signal::Logs) => signals_announced & SIGNAL_BIT_LOGS != 0,
                    Some(Signal::Traces) => signals_announced & SIGNAL_BIT_TRACES != 0,
                    Some(Signal::Profiles) => signals_announced & SIGNAL_BIT_PROFILES != 0,
                    None => false,
                };
                if !announced_ok {
                    counters.rejected.fetch_add(1, Ordering::Relaxed);
                    if let Some(m) = metrics.as_ref() {
                        m.add_rejected();
                    }
                    write_frame(
                        &mut wr,
                        &build::batch_ack(
                            session_id,
                            b.batch_id,
                            ACK_REJECTED,
                            0,
                            REJECT_SIGNAL_NOT_ANNOUNCED,
                            "signal not in Hello.signals",
                        ),
                    )
                    .await?;
                    wr.flush().await?;
                    continue;
                }

                if b.uncompressed_size > DEFAULT_MAX_BATCH_BYTES {
                    counters.rejected.fetch_add(1, Ordering::Relaxed);
                    if let Some(m) = metrics.as_ref() {
                        m.add_rejected();
                    }
                    write_frame(
                        &mut wr,
                        &build::batch_ack(
                            session_id,
                            b.batch_id,
                            ACK_REJECTED,
                            0,
                            REJECT_BATCH_TOO_LARGE,
                            "uncompressed_size > max_batch_bytes",
                        ),
                    )
                    .await?;
                    wr.flush().await?;
                    continue;
                }

                counters.batches.fetch_add(1, Ordering::Relaxed);
                counters
                    .payload_bytes_in
                    .fetch_add(b.payload.len() as u64, Ordering::Relaxed);
                if let Some(m) = metrics.as_ref() {
                    m.add_batch(b.payload.len() as u64);
                }

                let decompressed = match decode_batch_payload(
                    &b.payload,
                    b.compression,
                    b.uncompressed_size,
                    DEFAULT_MAX_BATCH_BYTES as usize,
                ) {
                    Ok(decoded) => decoded,
                    Err(e) => {
                        counters.rejected.fetch_add(1, Ordering::Relaxed);
                        if let Some(m) = metrics.as_ref() {
                            m.add_rejected();
                        }
                        let (code, message) = match &e {
                            PayloadDecodeError::TooLarge { .. } => (
                                REJECT_BATCH_TOO_LARGE,
                                "decoded payload exceeds max_batch_bytes",
                            ),
                            _ => (REJECT_BAD_SCHEMA, "invalid compressed payload"),
                        };
                        warn!(%peer, batch_id = b.batch_id, error = %e, "payload decompression rejected");
                        write_frame(
                            &mut wr,
                            &build::batch_ack(
                                session_id,
                                b.batch_id,
                                ACK_REJECTED,
                                0,
                                code,
                                message,
                            ),
                        )
                        .await?;
                        wr.flush().await?;
                        continue;
                    }
                };
                counters
                    .payload_bytes_out
                    .fetch_add(decompressed.len() as u64, Ordering::Relaxed);
                if let Some(m) = metrics.as_ref() {
                    m.add_bytes_out(decompressed.len() as u64);
                }

                let signal = sig.unwrap();
                let logs_v2 = signal == Signal::Logs && crate::decode::is_logs_v2(&decompressed);
                if !logs_payload_allowed(signal, &decompressed, logs_v2_negotiated) {
                    counters.rejected.fetch_add(1, Ordering::Relaxed);
                    if let Some(m) = metrics.as_ref() {
                        m.add_rejected();
                    }
                    write_frame(
                        &mut wr,
                        &build::batch_ack(
                            session_id,
                            b.batch_id,
                            ACK_REJECTED,
                            0,
                            REJECT_BAD_SCHEMA,
                            "logs v2 was not mutually negotiated",
                        ),
                    )
                    .await?;
                    wr.flush().await?;
                    continue;
                }

                // Sample one trusted receipt timestamp for this complete batch,
                // then validate, stamp, and scrub before the ordinary decoder,
                // live observers, WAL, or block builder can see logs-v2 bytes.
                // Logs-v1 and traces retain their shared redaction paths.
                let received_ns = if logs_v2 {
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .ok()
                        .and_then(|duration| u64::try_from(duration.as_nanos()).ok())
                        .filter(|timestamp| *timestamp != 0)
                } else {
                    None
                };
                let transformed: std::result::Result<Cow<'_, [u8]>, anyhow::Error> = match signal {
                    Signal::Logs if logs_v2 => received_ns
                        .ok_or_else(|| anyhow::anyhow!("invalid server receipt timestamp"))
                        .and_then(|received_ns| {
                            scry_proto::redact_and_stamp_logs_v2(
                                &decompressed,
                                received_ns,
                                scry_proto::LogsV2DecodeLimits::default(),
                                &mut logs_v2_stamp_scratch,
                            )
                            .map(Cow::Borrowed)
                            .map_err(anyhow::Error::from)
                        }),
                    Signal::Logs => scry_proto::redaction::redact_logs_v1(&decompressed)
                        .map_err(anyhow::Error::from),
                    Signal::Traces => scry_proto::redaction::redact_traces_v1(&decompressed)
                        .map_err(anyhow::Error::from),
                    Signal::Dummy | Signal::Metrics | Signal::Profiles => {
                        Ok(Cow::Borrowed(decompressed.as_slice()))
                    }
                };
                let transformed = match transformed {
                    Ok(payload) => payload,
                    Err(_) => {
                        counters.rejected.fetch_add(1, Ordering::Relaxed);
                        if let Some(m) = metrics.as_ref() {
                            m.add_rejected();
                        }
                        // Deliberately do not log the payload or redaction
                        // error: malformed input is attacker-controlled and
                        // the public rejection is fixed and bounded.
                        warn!(%peer, batch_id = b.batch_id, signal = b.signal, "payload redaction rejected");
                        write_frame(
                            &mut wr,
                            &build::batch_ack(
                                session_id,
                                b.batch_id,
                                ACK_REJECTED,
                                0,
                                REJECT_BAD_SCHEMA,
                                "payload redaction failed",
                            ),
                        )
                        .await?;
                        wr.flush().await?;
                        continue;
                    }
                };
                // Shadow the decompressed buffer for the entire downstream path
                // so every decode/live/WAL call consumes the exact stamped bytes.
                let decompressed = transformed;

                // Each signal that has a pipeline configured gets the
                // WAL+block path; the rest fall back to streaming
                // validate-and-count. Wire decode never materialises a
                // typed `*Batch` / per-record allocation — see
                // `scry_proto::streaming` and CLAUDE.md § Performance.
                let decode_result: std::result::Result<u64, BatchError> = match signal {
                    Signal::Dummy => {
                        if let Some(pipe) = dummy_pipeline.as_ref() {
                            if dummy_scratch.is_none() {
                                let g = pipe.lock().await;
                                dummy_scratch = Some((g.decode_fn(), g.new_scratch()));
                            }
                            let (decode_fn, scratch) = dummy_scratch.as_mut().unwrap();
                            // Phase 1: decode into private scratch, no lock held.
                            match decode_fn(&decompressed, scratch) {
                                Ok(n) => {
                                    // Phase 2: commit (WAL append + merge) under lock.
                                    let mut guard = pipe.lock().await;
                                    match guard.ingest_decoded(&decompressed, scratch).await {
                                        Ok(_seg) => Ok(n as u64),
                                        Err(e) => {
                                            scratch.reset();
                                            Err(BatchError::Commit(e))
                                        }
                                    }
                                }
                                Err(e) => {
                                    scratch.reset();
                                    Err(BatchError::Decode(e))
                                }
                            }
                        } else {
                            let mut counter = CountDummyAppender(0);
                            scry_proto::streaming::decode_dummy_batch_into(
                                &decompressed,
                                &mut counter,
                            )
                            .map(|_| counter.0)
                            .map_err(|e| BatchError::Decode(anyhow::anyhow!("DummyBatch: {e}")))
                        }
                    }
                    Signal::Metrics => {
                        if let Some(pipe) = metrics_pipeline.as_ref() {
                            if metrics_scratch.is_none() {
                                let g = pipe.lock().await;
                                metrics_scratch = Some((g.decode_fn(), g.new_scratch()));
                            }
                            let (decode_fn, scratch) = metrics_scratch.as_mut().unwrap();
                            // Phase 1: decode into private scratch, no lock held.
                            // The tail tap (D-065) optionally wraps the scratch
                            // to forward matching samples to live subscribers.
                            // Storage semantics are identical either way — the
                            // decorator only observes what flows into the
                            // scratch builder — so the block written is
                            // byte-identical to the untapped path. There is no
                            // live-ring equivalent here: D-054's merged query
                            // is logs-only.
                            let is_structured = decompressed
                                .get(..4)
                                .and_then(|bytes| bytes.try_into().ok())
                                .map(u32::from_be_bytes)
                                == Some(scry_proto::constants::METRICS_BATCH_V2_MAGIC);
                            let decoded = if is_structured && tail.subscriber_count() > 0 {
                                let mut tap = TappingMetricsV2Appender::new(
                                    scratch,
                                    tail.as_ref(),
                                    Signal::Metrics as u8,
                                )
                                .await;
                                scry_proto::streaming_v2::decode_metrics_batch_v2_into(
                                    &decompressed,
                                    scry_proto::streaming_v2::DecodeLimits::default(),
                                    &mut tap,
                                )
                                .map(|(_, points)| points as usize)
                                .map_err(|e| anyhow::anyhow!("MetricsBatchV2: {e}"))
                            } else if is_structured {
                                decode_fn(&decompressed, scratch)
                            } else if tail.subscriber_count() > 0 {
                                let mut tap = TappingMetricsAppender::new(
                                    scratch,
                                    tail.as_ref(),
                                    Signal::Metrics as u8,
                                )
                                .await;
                                scry_proto::streaming::decode_metrics_batch_into(
                                    &decompressed,
                                    &mut tap,
                                )
                                .map(|(_series, samples)| samples)
                                .map_err(|e| anyhow::anyhow!("MetricsBatch: {e}"))
                            } else {
                                decode_fn(&decompressed, scratch)
                            };
                            match decoded {
                                Ok(n) => {
                                    // Phase 2: commit (WAL append + merge) under lock.
                                    let mut guard = pipe.lock().await;
                                    match guard.ingest_decoded(&decompressed, scratch).await {
                                        Ok(_seg) => Ok(n as u64),
                                        Err(e) => {
                                            scratch.reset();
                                            Err(BatchError::Commit(e))
                                        }
                                    }
                                }
                                Err(e) => {
                                    scratch.reset();
                                    Err(BatchError::Decode(e))
                                }
                            }
                        } else {
                            // No metrics pipeline: validate + count records.
                            let is_structured = decompressed
                                .get(..4)
                                .and_then(|bytes| bytes.try_into().ok())
                                .map(u32::from_be_bytes)
                                == Some(scry_proto::constants::METRICS_BATCH_V2_MAGIC);
                            if is_structured {
                                struct CountV2(u64);
                                impl scry_proto::streaming_v2::MetricsV2Appender for CountV2 {
                                    fn descriptor(
                                        &mut self,
                                        _: &scry_proto::generated::MetricDescriptorV2,
                                    ) -> std::result::Result<(), String>
                                    {
                                        Ok(())
                                    }
                                    fn point(
                                        &mut self,
                                        _: &scry_proto::generated::MetricPointV2,
                                    ) -> std::result::Result<(), String>
                                    {
                                        self.0 += 1;
                                        Ok(())
                                    }
                                }
                                let mut counter = CountV2(0);
                                scry_proto::streaming_v2::decode_metrics_batch_v2_into(
                                    &decompressed,
                                    scry_proto::streaming_v2::DecodeLimits::default(),
                                    &mut counter,
                                )
                                .map(|_| counter.0)
                                .map_err(|e| {
                                    BatchError::Decode(anyhow::anyhow!("MetricsBatchV2: {e}"))
                                })
                            } else {
                                // Scalar live tail remains available for legacy points.
                                let mut counter = CountMetricsAppender::default();
                                let decoded = if tail.subscriber_count() > 0 {
                                    let mut tap = TappingMetricsAppender::new(
                                        &mut counter,
                                        tail.as_ref(),
                                        Signal::Metrics as u8,
                                    )
                                    .await;
                                    scry_proto::streaming::decode_metrics_batch_into(
                                        &decompressed,
                                        &mut tap,
                                    )
                                } else {
                                    scry_proto::streaming::decode_metrics_batch_into(
                                        &decompressed,
                                        &mut counter,
                                    )
                                };
                                decoded
                                    .map(|(_series, samples)| samples as u64)
                                    .map_err(|e| {
                                        BatchError::Decode(anyhow::anyhow!("MetricsBatch: {e}"))
                                    })
                            }
                        }
                    }
                    Signal::Logs => {
                        if let Some(pipe) = logs_pipeline.as_ref() {
                            if logs_scratch.is_none() {
                                let g = pipe.lock().await;
                                logs_scratch = Some((g.decode_fn(), g.new_scratch()));
                            }
                            let (decode_fn, scratch) = logs_scratch.as_mut().unwrap();
                            // Phase 1: decode into private scratch, no lock held.
                            // Two optional decorators can wrap the scratch:
                            //   - the live ring (D-054): a `RetainingLogsAppender`
                            //     collects this batch's entries so they can be
                            //     pushed (tagged with their WAL shard+segment) in
                            //     phase 2 — the live source for the merged query;
                            //   - the tail tap (D-050): forwards matching entries
                            //     to live-tail subscribers, nested *outside* the
                            //     retainer when both are active.
                            // Storage semantics are identical in every case — both
                            // decorators only observe entries flowing into the
                            // scratch builder. `into_records()` releases the
                            // scratch borrow before phase 2 re-uses it.
                            let tap_on = tail.subscriber_count() > 0;
                            let (decoded, live_records): (Result<usize>, Vec<LiveLogRecord>) =
                                if logs_v2 && (live_ring.is_some() || tap_on) {
                                    let mut retaining = RetainingLogsV2Appender::new(scratch);
                                    let decoded = scry_proto::decode_logs_batch_v2_into(
                                        &decompressed,
                                        scry_proto::LogsV2DecodeLimits::default(),
                                        &mut retaining,
                                    )
                                    .map(|records| records as usize)
                                    .map_err(|e| anyhow::anyhow!("LogsBatchV2: {e}"));
                                    (decoded, retaining.into_records())
                                } else if logs_v2 {
                                    // Preserve the allocation-free storage-only path.
                                    (decode_fn(&decompressed, scratch), Vec::new())
                                } else if live_ring.is_some() {
                                    let mut retaining = RetainingLogsAppender::new(scratch);
                                    let d = if tap_on {
                                        let mut tap = TappingLogsAppender::new(
                                            &mut retaining,
                                            tail.as_ref(),
                                            Signal::Logs as u8,
                                        )
                                        .await;
                                        scry_proto::streaming::decode_logs_batch_into(
                                            &decompressed,
                                            &mut tap,
                                        )
                                        .map_err(|e| anyhow::anyhow!("LogsBatch: {e}"))
                                    } else {
                                        scry_proto::streaming::decode_logs_batch_into(
                                            &decompressed,
                                            &mut retaining,
                                        )
                                        .map_err(|e| anyhow::anyhow!("LogsBatch: {e}"))
                                    };
                                    let recs = retaining.into_records();
                                    (d, recs)
                                } else if tap_on {
                                    let mut tap = TappingLogsAppender::new(
                                        scratch,
                                        tail.as_ref(),
                                        Signal::Logs as u8,
                                    )
                                    .await;
                                    let d = scry_proto::streaming::decode_logs_batch_into(
                                        &decompressed,
                                        &mut tap,
                                    )
                                    .map_err(|e| anyhow::anyhow!("LogsBatch: {e}"));
                                    (d, Vec::new())
                                } else {
                                    (decode_fn(&decompressed, scratch), Vec::new())
                                };
                            match decoded {
                                Ok(n) => {
                                    // Phase 2: commit (WAL append + merge) under lock.
                                    let mut guard = pipe.lock().await;
                                    match guard.ingest_decoded(&decompressed, scratch).await {
                                        Ok(seg) => {
                                            // Publication is deliberately after the
                                            // WAL append/merge transaction succeeds,
                                            // and never holds the pipeline lock while
                                            // snapshotting tail subscribers.
                                            let shard = guard.shard_index();
                                            drop(guard);
                                            if logs_v2 && tap_on {
                                                tail.publish_logs(
                                                    Signal::Logs as u8,
                                                    &live_records,
                                                )
                                                .await;
                                            }
                                            if let Some(ring) = live_ring.as_ref() {
                                                ring.push_stamped(live_records, shard, seg.0);
                                            }
                                            Ok(n as u64)
                                        }
                                        Err(e) => {
                                            scratch.reset();
                                            Err(BatchError::Commit(e))
                                        }
                                    }
                                }
                                Err(e) => {
                                    scratch.reset();
                                    Err(BatchError::Decode(e))
                                }
                            }
                        } else if logs_v2 {
                            // With no WAL, full decode success is the commit point.
                            // Avoid projection allocations when neither live surface
                            // can observe them.
                            if live_ring.is_some() || tail.subscriber_count() > 0 {
                                let mut counter = CountLogsV2Appender;
                                let mut retaining = RetainingLogsV2Appender::new(&mut counter);
                                match scry_proto::decode_logs_batch_v2_into(
                                    &decompressed,
                                    scry_proto::LogsV2DecodeLimits::default(),
                                    &mut retaining,
                                ) {
                                    Ok(records) => {
                                        let live_records = retaining.into_records();
                                        tail.publish_logs(Signal::Logs as u8, &live_records).await;
                                        if let Some(ring) = live_ring.as_ref() {
                                            // No WAL exists in this mode, so the
                                            // dedup tag remains the neutral (0, 0).
                                            ring.push_stamped(live_records, 0, 0);
                                        }
                                        Ok(records as u64)
                                    }
                                    Err(e) => {
                                        Err(BatchError::Decode(anyhow::anyhow!("LogsBatchV2: {e}")))
                                    }
                                }
                            } else {
                                let mut counter = CountLogsV2Appender;
                                scry_proto::decode_logs_batch_v2_into(
                                    &decompressed,
                                    scry_proto::LogsV2DecodeLimits::default(),
                                    &mut counter,
                                )
                                .map(|records| records as u64)
                                .map_err(|e| {
                                    BatchError::Decode(anyhow::anyhow!("LogsBatchV2: {e}"))
                                })
                            }
                        } else {
                            // No logs pipeline: validation is the commit point.
                            // Feed the already-redacted payload through the same
                            // live projection used by the WAL-backed path.
                            let mut counter = CountLogsAppender::default();
                            if live_ring.is_some() {
                                let mut retaining = RetainingLogsAppender::new(&mut counter);
                                let decoded = if tail.subscriber_count() > 0 {
                                    let mut tap = TappingLogsAppender::new(
                                        &mut retaining,
                                        tail.as_ref(),
                                        Signal::Logs as u8,
                                    )
                                    .await;
                                    scry_proto::streaming::decode_logs_batch_into(
                                        &decompressed,
                                        &mut tap,
                                    )
                                } else {
                                    scry_proto::streaming::decode_logs_batch_into(
                                        &decompressed,
                                        &mut retaining,
                                    )
                                };
                                match decoded {
                                    Ok(entries) => {
                                        if let Some(ring) = live_ring.as_ref() {
                                            ring.push_stamped(retaining.into_records(), 0, 0);
                                        }
                                        Ok(entries as u64)
                                    }
                                    Err(e) => {
                                        Err(BatchError::Decode(anyhow::anyhow!("LogsBatch: {e}")))
                                    }
                                }
                            } else {
                                let decoded = if tail.subscriber_count() > 0 {
                                    let mut tap = TappingLogsAppender::new(
                                        &mut counter,
                                        tail.as_ref(),
                                        Signal::Logs as u8,
                                    )
                                    .await;
                                    scry_proto::streaming::decode_logs_batch_into(
                                        &decompressed,
                                        &mut tap,
                                    )
                                } else {
                                    scry_proto::streaming::decode_logs_batch_into(
                                        &decompressed,
                                        &mut counter,
                                    )
                                };
                                decoded.map(|entries| entries as u64).map_err(|e| {
                                    BatchError::Decode(anyhow::anyhow!("LogsBatch: {e}"))
                                })
                            }
                        }
                    }
                    Signal::Traces => {
                        if let Some(pipe) = traces_pipeline.as_ref() {
                            if traces_scratch.is_none() {
                                let g = pipe.lock().await;
                                traces_scratch = Some((g.decode_fn(), g.new_scratch()));
                            }
                            let (decode_fn, scratch) = traces_scratch.as_mut().unwrap();
                            // Phase 1: decode into private scratch, no lock held.
                            match decode_fn(&decompressed, scratch) {
                                Ok(n) => {
                                    // Phase 2: commit (WAL append + merge) under lock.
                                    let mut guard = pipe.lock().await;
                                    match guard.ingest_decoded(&decompressed, scratch).await {
                                        Ok(_seg) => Ok(n as u64),
                                        Err(e) => {
                                            scratch.reset();
                                            Err(BatchError::Commit(e))
                                        }
                                    }
                                }
                                Err(e) => {
                                    scratch.reset();
                                    Err(BatchError::Decode(e))
                                }
                            }
                        } else {
                            // No traces pipeline: validate + count spans
                            // (resources/scopes are dictionary entries,
                            // not records — same accounting as the
                            // pipeline path).
                            let mut counter = CountTracesAppender::default();
                            scry_proto::streaming::decode_traces_batch_into(
                                &decompressed,
                                &mut counter,
                            )
                            .map(|spans| spans as u64)
                            .map_err(|e| BatchError::Decode(anyhow::anyhow!("TracesBatch: {e}")))
                        }
                    }
                    Signal::Profiles => {
                        if let Some(pipe) = profiles_pipeline.as_ref() {
                            if profiles_scratch.is_none() {
                                let g = pipe.lock().await;
                                profiles_scratch = Some((g.decode_fn(), g.new_scratch()));
                            }
                            let (decode_fn, scratch) = profiles_scratch.as_mut().unwrap();
                            // Phase 1: decode into private scratch, no lock held.
                            match decode_fn(&decompressed, scratch) {
                                Ok(n) => {
                                    // Phase 2: commit (WAL append + merge) under lock.
                                    let mut guard = pipe.lock().await;
                                    match guard.ingest_decoded(&decompressed, scratch).await {
                                        Ok(_seg) => Ok(n as u64),
                                        Err(e) => {
                                            scratch.reset();
                                            Err(BatchError::Commit(e))
                                        }
                                    }
                                }
                                Err(e) => {
                                    scratch.reset();
                                    Err(BatchError::Decode(e))
                                }
                            }
                        } else {
                            // No profiles pipeline: validate + count blobs.
                            let mut counter = CountProfilesAppender::default();
                            scry_proto::streaming::decode_profiles_batch_into(
                                &decompressed,
                                &mut counter,
                            )
                            .map(|blobs| blobs as u64)
                            .map_err(|e| BatchError::Decode(anyhow::anyhow!("ProfilesBatch: {e}")))
                        }
                    }
                };

                match decode_result {
                    Ok(records) => {
                        match signal {
                            Signal::Metrics => counters
                                .metric_samples
                                .fetch_add(records, Ordering::Relaxed),
                            Signal::Logs => {
                                counters.log_entries.fetch_add(records, Ordering::Relaxed)
                            }
                            Signal::Traces => counters.spans.fetch_add(records, Ordering::Relaxed),
                            Signal::Profiles => {
                                counters.profile_blobs.fetch_add(records, Ordering::Relaxed)
                            }
                            Signal::Dummy => {
                                counters.dummy_records.fetch_add(records, Ordering::Relaxed)
                            }
                        };
                        if let Some(m) = metrics.as_ref() {
                            m.add_records(signal, records);
                        }
                        write_frame(
                            &mut wr,
                            &build::batch_ack(session_id, b.batch_id, ACK_ACCEPTED, 0, 0, ""),
                        )
                        .await?;
                    }
                    Err(BatchError::Decode(e)) => {
                        counters.rejected.fetch_add(1, Ordering::Relaxed);
                        if let Some(m) = metrics.as_ref() {
                            m.add_rejected();
                        }
                        warn!(%peer, batch_id = b.batch_id, error = %e, "payload decode failed");
                        write_frame(
                            &mut wr,
                            &build::batch_ack(
                                session_id,
                                b.batch_id,
                                ACK_REJECTED,
                                0,
                                REJECT_BAD_SCHEMA,
                                "payload decode failed",
                            ),
                        )
                        .await?;
                    }
                    Err(BatchError::Commit(e)) => {
                        warn!(%peer, batch_id = b.batch_id, error = %e, "durable batch commit failed; instructing client to retry");
                        write_frame(
                            &mut wr,
                            &build::batch_ack(
                                session_id,
                                b.batch_id,
                                ACK_THROTTLED,
                                COMMIT_FAILURE_RETRY_AFTER_MS,
                                0,
                                "temporary storage failure; retry",
                            ),
                        )
                        .await?;
                    }
                }
                wr.flush().await?;
            }

            FrameMsg::AgentStatus(status) => {
                if status.session_id != session_id {
                    let _ = write_frame(
                        &mut wr,
                        &build::error(ERR_SESSION_MISMATCH, "session_id mismatch"),
                    )
                    .await;
                    let _ = wr.flush().await;
                    break;
                }
                if status.snapshot_json.len() > MAX_AGENT_STATUS_JSON_BYTES {
                    warn!(%peer, bytes = status.snapshot_json.len(), "agent status snapshot too large");
                    continue;
                }
                if last_status_sequence.is_some_and(|last| status.sequence <= last) {
                    tracing::debug!(%peer, session_id, sequence = status.sequence, "ignoring stale agent status");
                    continue;
                }
                let Some(boot_id) = agent_boot_id else {
                    warn!(%peer, "invalid agent id in Hello; ignoring agent status");
                    continue;
                };
                let Some(relay) = remote_status.as_ref() else {
                    continue;
                };
                match serde_json::from_str::<crate::StatusSnapshot>(&status.snapshot_json) {
                    Ok(mut snapshot) => {
                        snapshot.role = "agent".into();
                        snapshot.instance_id = agent_instance_id.clone();
                        snapshot.addr = hello.hostname.clone();
                        snapshot.version = hello.agent_version.clone();
                        snapshot.now_unix_ms = crate::stats::unix_ms_now();
                        if !snapshot.data.is_object() {
                            snapshot.data = serde_json::json!({});
                        }
                        let data = snapshot
                            .data
                            .as_object_mut()
                            .expect("object assigned above");
                        data.insert(
                            "boot_id".into(),
                            serde_json::Value::String(boot_id.to_string()),
                        );
                        relay.report(RemoteAgentStatus {
                            instance_id: agent_instance_id.clone(),
                            owner_token,
                            sequence: status.sequence,
                            snapshot,
                        });
                        last_status_sequence = Some(status.sequence);
                    }
                    Err(e) => warn!(%peer, error = %e, "invalid agent status snapshot"),
                }
            }

            FrameMsg::Ping(p) => {
                write_frame(&mut wr, &build::pong(p.nonce)).await?;
                wr.flush().await?;
            }

            FrameMsg::Goodbye(g) => {
                info!(%peer, session_id, reason = g.reason_code, msg = %g.message, "goodbye");
                // Echo a Goodbye back for symmetry, then close.
                let _ = write_frame(&mut wr, &build::goodbye(GOODBYE_NORMAL, "")).await;
                let _ = wr.flush().await;
                graceful_goodbye = true;
                break;
            }

            FrameMsg::Hello(_) => {
                let _ = write_frame(
                    &mut wr,
                    &build::error(ERR_HELLO_REQUIRED, "duplicate Hello"),
                )
                .await;
                let _ = wr.flush().await;
                break;
            }

            FrameMsg::Error(e) => {
                warn!(%peer, code = e.code, msg = %e.message, "agent sent Error frame");
                break;
            }

            FrameMsg::Subscribe(sub) => {
                // A live-tail subscription turns this connection into a
                // one-way delivery stream: we spray matching `TailRecord`s
                // down `wr` until the client hangs up (EOF/Goodbye) or the
                // registry channel closes. Best-effort — see `tail` + D-050.
                // Only logs and metrics have an ingest tap. Anything else
                // would register a subscriber that nothing ever feeds, so
                // refuse it rather than hold a silent connection open.
                if sub.signal != Signal::Logs as u8 && sub.signal != Signal::Metrics as u8 {
                    warn!(%peer, signal = sub.signal, "tail subscribe for an untailable signal");
                    let _ = write_frame(
                        &mut wr,
                        &build::error(
                            ERR_BAD_MATCHER,
                            "only the logs and metrics signals are tailable",
                        ),
                    )
                    .await;
                    let _ = wr.flush().await;
                    break;
                }
                let specs: Vec<String> = sub.matchers.into_iter().map(|m| m.spec).collect();
                let filter = match scry_match::LabelFilter::parse(&specs) {
                    Ok(f) => f,
                    Err(e) => {
                        warn!(%peer, error = %e, "bad Subscribe matcher");
                        let _ = write_frame(
                            &mut wr,
                            &build::error(ERR_BAD_MATCHER, &format!("bad matcher: {e}")),
                        )
                        .await;
                        let _ = wr.flush().await;
                        break;
                    }
                };
                info!(
                    %peer, session_id, signal = sub.signal,
                    matchers = filter.len(), "tail subscribe"
                );
                let structured_metrics =
                    hello.capabilities & scry_proto::constants::CAP_STRUCTURED_METRICS_TAIL != 0;
                let (sub_id, mut rx) = tail
                    .register_with_capabilities(
                        sub.signal,
                        filter,
                        TAIL_CHANNEL_CAP,
                        structured_metrics,
                    )
                    .await;

                loop {
                    tokio::select! {
                        item = rx.recv() => {
                            match item {
                                Some(it) => {
                                    // Each signal gets its own frame: a log
                                    // line is a body, a metric sample is a
                                    // float. See D-065 for why these are
                                    // siblings rather than one widened frame.
                                    let frame = match &it.payload {
                                        TailPayload::Log { severity, body, attributes } => {
                                            build::tail_record(build::TailRecordArgs {
                                                signal: it.signal,
                                                ts_unix_nano: it.ts_unix_nano,
                                                severity: *severity,
                                                labels: (*it.labels).clone(),
                                                body: body.clone(),
                                                attributes: attributes.clone(),
                                            })
                                        }
                                        TailPayload::Sample {
                                            metric_type,
                                            series_fingerprint,
                                            value,
                                        } => build::tail_sample(build::TailSampleArgs {
                                            signal: it.signal,
                                            ts_unix_nano: it.ts_unix_nano,
                                            metric_type: *metric_type,
                                            series_fingerprint: *series_fingerprint,
                                            value: *value,
                                            labels: (*it.labels).clone(),
                                        }),
                                        TailPayload::StructuredMetric {
                                            series_fingerprint,
                                            descriptor,
                                            point,
                                        } => build::tail_metric_point_v2(
                                            it.signal,
                                            *series_fingerprint,
                                            (*it.labels).clone(),
                                            (**descriptor).clone(),
                                            (**point).clone(),
                                        ),
                                    };
                                    if write_frame(&mut wr, &frame).await.is_err()
                                        || wr.flush().await.is_err()
                                    {
                                        break;
                                    }
                                }
                                // Registry dropped the sender (shutdown). Done.
                                None => break,
                            }
                        }
                        // Watch the read half so a client hangup / Goodbye
                        // deregisters promptly instead of leaking a sub.
                        r = read_frame::<scry_proto::Frame, _>(&mut rd) => {
                            match r {
                                Ok(f) => {
                                    if matches!(f.msg, FrameMsg::Goodbye(_)) {
                                        break;
                                    }
                                    // Ignore any other frame on a tail conn.
                                }
                                Err(_) => break, // EOF or framing error → hangup
                            }
                        }
                    }
                }
                tail.deregister(sub_id).await;
                info!(%peer, session_id, "tail unsubscribe");
                break;
            }

            FrameMsg::LiveQuery(lq) => {
                // Merged-query live snapshot (D-054): reply with the retained
                // recent records matching the predicate, each tagged with its
                // WAL (shard, seg) so the query daemon can dedup against the
                // catalog high-water. Exactly one `LiveBatch`, then close.
                //
                // Logs only in v1. An ingester with no live ring (live disabled
                // or a non-logs query) still answers — with an empty batch —
                // so the daemon's fan-in never blocks on a silent peer.
                let is_logs = lq.signal == Signal::Logs as u8;
                let specs: Vec<String> = lq.matchers.into_iter().map(|m| m.spec).collect();
                let filter = match scry_match::LabelFilter::parse(&specs) {
                    Ok(f) => f,
                    Err(e) => {
                        warn!(%peer, error = %e, "bad LiveQuery matcher");
                        let _ = write_frame(
                            &mut wr,
                            &build::error(ERR_BAD_MATCHER, &format!("bad matcher: {e}")),
                        )
                        .await;
                        let _ = wr.flush().await;
                        break;
                    }
                };
                let ts_min = lq.ts_min_unix_nano;
                let ts_max = lq.ts_max_unix_nano;
                let needle = lq.body_contains;

                let records: Vec<LiveRecord> = match (is_logs, live_ring.as_ref()) {
                    (true, Some(ring)) => {
                        let snapshot = ring.collect(|r| {
                            if ts_min != 0 && r.ts_unix_nano < ts_min {
                                return false;
                            }
                            if ts_max != 0 && r.ts_unix_nano > ts_max {
                                return false;
                            }
                            if !needle.is_empty() && !r.body.contains(&needle) {
                                return false;
                            }
                            filter.keeps(&r.labels)
                        });
                        snapshot
                            .into_iter()
                            .map(|r| LiveRecord {
                                wal_shard: r.wal_shard,
                                wal_seg: r.wal_seg,
                                ts_unix_nano: r.ts_unix_nano,
                                severity: r.severity,
                                labels: (*r.labels).clone(),
                                body: r.body,
                                attributes: r.attributes,
                            })
                            .collect()
                    }
                    _ => Vec::new(),
                };
                info!(
                    %peer, session_id, signal = lq.signal,
                    records = records.len(), "live query"
                );
                let frame = build::live_batch(config.writer_uuid.into_bytes(), records);
                let _ = write_frame(&mut wr, &frame).await;
                let _ = wr.flush().await;
                break;
            }

            other => {
                tracing::debug!(%peer, kind = short_msg_name(&other), "ignoring agent frame");
            }
        }
    }

    if graceful_goodbye && last_status_sequence.is_some() {
        if let Some(relay) = remote_status.as_ref() {
            relay.remove(&agent_instance_id, owner_token);
        }
    }

    let summary = format!(
        "session_id={} batches={} samples={} log_entries={} spans={} profiles={} dummy={} \
         bytes_in={} bytes_out={} rejected={}",
        session_id,
        counters.batches.load(Ordering::Relaxed),
        counters.metric_samples.load(Ordering::Relaxed),
        counters.log_entries.load(Ordering::Relaxed),
        counters.spans.load(Ordering::Relaxed),
        counters.profile_blobs.load(Ordering::Relaxed),
        counters.dummy_records.load(Ordering::Relaxed),
        counters.payload_bytes_in.load(Ordering::Relaxed),
        counters.payload_bytes_out.load(Ordering::Relaxed),
        counters.rejected.load(Ordering::Relaxed),
    );
    info!(%peer, "{}", summary);

    let _ = tokio::time::timeout(Duration::from_millis(200), wr.shutdown()).await;
    Ok(())
}

/// Trivial [`scry_proto::streaming::DummyAppender`] that just counts
/// records and discards the bytes. Used by the no-storage path so we
/// still validate the wire format on every Dummy batch.
struct CountDummyAppender(u64);

impl scry_proto::streaming::DummyAppender for CountDummyAppender {
    #[inline]
    fn append_raw(&mut self, _ts: u64, _key: &[u8], _value: &[u8]) {
        self.0 += 1;
    }
}

/// Counter-only `MetricsAppender` for the no-metrics-pipeline case.
/// Series observations are dropped wholesale; only sample counts are
/// kept to match what the configured-pipeline path reports back
/// (`samples = records`).
#[derive(Default)]
struct CountMetricsAppender {
    samples: u64,
}

impl scry_proto::streaming::MetricsAppender for CountMetricsAppender {
    #[inline]
    fn observe_series(
        &mut self,
        _fingerprint: u64,
        _metric_type: u8,
        _labels: Vec<(Vec<u8>, Vec<u8>)>,
    ) {
    }
    #[inline]
    fn append_sample(&mut self, _fingerprint: u64, _ts_unix_nano: u64, _value: f64) {
        self.samples += 1;
    }
}

/// Counter-only `LogsAppender` for the no-logs-pipeline case.
/// Stream observations are dropped; only entry counts are kept to
/// match the configured-pipeline path's accounting
/// (`entries = records`).
#[derive(Default)]
struct CountLogsAppender {
    entries: u64,
}

impl scry_proto::streaming::LogsAppender for CountLogsAppender {
    #[inline]
    fn observe_stream(&mut self, _fingerprint: u64, _labels: Vec<(Vec<u8>, Vec<u8>)>) {}
    #[inline]
    fn append_entry(
        &mut self,
        _fingerprint: u64,
        _ts_unix_nano: u64,
        _severity: u8,
        _body: Vec<u8>,
        _attributes: Vec<(Vec<u8>, Vec<u8>)>,
    ) {
        self.entries += 1;
    }
}

/// Counter-only `LogsV2Appender` for storage-less validation.
#[derive(Default)]
struct CountLogsV2Appender;

impl scry_proto::LogsV2Appender for CountLogsV2Appender {
    fn record(
        &mut self,
        _record: scry_proto::CanonicalLogRecord<'_>,
    ) -> std::result::Result<(), String> {
        Ok(())
    }
}

/// Counter-only `TracesAppender` for the no-traces-pipeline case.
/// Spans are counted; resources/scopes are dictionary entries and the
/// per-span data is discarded — matching the configured-pipeline path's
/// accounting (`spans = records`).
#[derive(Default)]
struct CountTracesAppender {
    spans: u64,
}

impl scry_proto::streaming::TracesAppender for CountTracesAppender {
    #[inline]
    fn append_span(&mut self, _span: &scry_proto::streaming::DecodedSpan<'_>) {
        self.spans += 1;
    }
}

/// Counter-only `ProfilesAppender` for the no-profiles-pipeline case.
#[derive(Default)]
struct CountProfilesAppender {
    blobs: u64,
}

impl scry_proto::streaming::ProfilesAppender for CountProfilesAppender {
    #[inline]
    fn append_blob(
        &mut self,
        _ts_unix_nano: u64,
        _duration_nano: u64,
        _labels: Vec<(Vec<u8>, Vec<u8>)>,
        _format: u8,
        _data: Vec<u8>,
    ) {
        self.blobs += 1;
    }
}

fn short_msg_name(m: &FrameMsg) -> &'static str {
    match m {
        FrameMsg::Hello(_) => "Hello",
        FrameMsg::HelloAck(_) => "HelloAck",
        FrameMsg::Batch(_) => "Batch",
        FrameMsg::BatchAck(_) => "BatchAck",
        FrameMsg::FlowControl(_) => "FlowControl",
        FrameMsg::AgentStatus(_) => "AgentStatus",
        FrameMsg::Ping(_) => "Ping",
        FrameMsg::Pong(_) => "Pong",
        FrameMsg::Goodbye(_) => "Goodbye",
        FrameMsg::Error(_) => "Error",
        FrameMsg::Subscribe(_) => "Subscribe",
        FrameMsg::TailRecord(_) => "TailRecord",
        FrameMsg::TailSample(_) => "TailSample",
        FrameMsg::TailMetricPointV2(_) => "TailMetricPointV2",
        FrameMsg::LiveQuery(_) => "LiveQuery",
        FrameMsg::LiveBatch(_) => "LiveBatch",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn logs_v2_handshake_requires_both_endpoints() {
        let cap = scry_proto::constants::CAP_LOGS_V2;
        assert!(!negotiate_logs_v2(false, 0));
        assert!(!negotiate_logs_v2(false, cap));
        assert!(!negotiate_logs_v2(true, 0));
        assert!(negotiate_logs_v2(true, cap));
    }

    #[test]
    fn logs_v2_capability_is_protocol_version_independent() {
        let cap = scry_proto::constants::CAP_LOGS_V2;
        for _protocol_version in [
            scry_proto::constants::PROTOCOL_VERSION_V0,
            scry_proto::constants::PROTOCOL_VERSION_V2,
        ] {
            assert!(negotiate_logs_v2(true, cap));
        }
    }

    #[test]
    fn magic_v2_logs_rejected_without_negotiation_and_accepted_with_it() {
        let payload = scry_proto::constants::LOGS_BATCH_V2_MAGIC.to_be_bytes();
        assert!(!logs_payload_allowed(Signal::Logs, &payload, false));
        assert!(logs_payload_allowed(Signal::Logs, &payload, true));
        assert!(logs_payload_allowed(Signal::Metrics, &payload, false));
    }

    #[test]
    fn legacy_logs_remain_accepted_on_negotiated_session() {
        assert!(logs_payload_allowed(Signal::Logs, &[0, 0, 0, 0], true));
    }

    async fn handshake_and_send_logs_v2(
        server_enabled: bool,
        peer_capabilities: u32,
        protocol_version: u16,
        raw_version: u16,
    ) -> (scry_proto::HelloAck, scry_proto::BatchAck) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (socket, peer) = listener.accept().await.unwrap();
            handle(
                socket,
                peer,
                Arc::new(ServerConfig {
                    listen_addr: addr.to_string(),
                    writer_id: "test-writer".into(),
                    writer_uuid: Uuid::now_v7(),
                    enable_logs_v2: server_enabled,
                }),
                42,
                None,
                None,
                None,
                None,
                None,
                None,
                SubscriptionRegistry::new(),
                None,
                None,
                watch::channel(false).1,
            )
            .await
            .unwrap();
        });

        let mut client = TcpStream::connect(addr).await.unwrap();
        write_frame(
            &mut client,
            &build::hello(build::HelloArgs {
                protocol_version,
                agent_id: [0; 16],
                agent_version: "test",
                hostname: "test-host",
                signals: SIGNAL_BIT_LOGS,
                capabilities: peer_capabilities,
                resource_attrs: Vec::new(),
            }),
        )
        .await
        .unwrap();
        client.flush().await.unwrap();
        let ack = match read_frame::<scry_proto::Frame, _>(&mut client)
            .await
            .unwrap()
            .msg
        {
            FrameMsg::HelloAck(ack) => ack,
            other => panic!("expected HelloAck, got {}", short_msg_name(&other)),
        };

        // A valid empty v2 envelope exercises negotiation and dispatch without
        // depending on a particular typed record fixture.
        let mut payload = Vec::new();
        payload.extend_from_slice(&scry_proto::constants::LOGS_BATCH_V2_MAGIC.to_be_bytes());
        payload.extend_from_slice(&raw_version.to_be_bytes());
        payload.extend_from_slice(&0u32.to_be_bytes());
        write_frame(
            &mut client,
            &build::batch(build::BatchArgs {
                session_id: ack.session_id,
                batch_id: 7,
                signal: Signal::Logs as u8,
                ts_min_unix_nano: 0,
                ts_max_unix_nano: 0,
                record_count: 0,
                compression: scry_proto::constants::COMPRESSION_NONE,
                uncompressed_size: payload.len() as u32,
                payload,
            }),
        )
        .await
        .unwrap();
        client.flush().await.unwrap();
        let batch_ack = match read_frame::<scry_proto::Frame, _>(&mut client)
            .await
            .unwrap()
            .msg
        {
            FrameMsg::BatchAck(ack) => ack,
            other => panic!("expected BatchAck, got {}", short_msg_name(&other)),
        };
        drop(client);
        server_task.await.unwrap();
        (ack, batch_ack)
    }

    #[tokio::test]
    async fn no_pipeline_live_path_observes_redacted_logs_v1() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let ring = LiveRing::new(Duration::from_secs(60), 1024 * 1024);
        let server_ring = ring.clone();
        let server_task = tokio::spawn(async move {
            let (socket, peer) = listener.accept().await.unwrap();
            handle(
                socket,
                peer,
                Arc::new(ServerConfig {
                    listen_addr: addr.to_string(),
                    writer_id: "test-writer".into(),
                    writer_uuid: Uuid::now_v7(),
                    enable_logs_v2: false,
                }),
                42,
                None,
                None,
                None,
                None,
                None,
                None,
                SubscriptionRegistry::new(),
                Some(server_ring),
                None,
                watch::channel(false).1,
            )
            .await
            .unwrap();
        });

        let mut client = TcpStream::connect(addr).await.unwrap();
        write_frame(
            &mut client,
            &build::hello(build::HelloArgs {
                protocol_version: PROTOCOL_VERSION_V0,
                agent_id: [0; 16],
                agent_version: "test",
                hostname: "test-host",
                signals: SIGNAL_BIT_LOGS,
                capabilities: 0,
                resource_attrs: Vec::new(),
            }),
        )
        .await
        .unwrap();
        client.flush().await.unwrap();
        let hello_ack = match read_frame::<scry_proto::Frame, _>(&mut client)
            .await
            .unwrap()
            .msg
        {
            FrameMsg::HelloAck(ack) => ack,
            other => panic!("expected HelloAck, got {}", short_msg_name(&other)),
        };

        let secret = "must-not-reach-live";
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64;
        let payload = scry_proto::LogsBatch {
            streams: vec![scry_proto::LogStream {
                fingerprint: 1,
                labels: vec![scry_proto::LabelPair {
                    key: "service".into(),
                    value: "api".into(),
                }],
                entries: vec![scry_proto::LogEntry {
                    ts_unix_nano: now,
                    severity: 9,
                    // Free-text fields are intentionally not scrubbed.
                    body: secret.into(),
                    attributes: vec![scry_proto::LabelPair {
                        key: "http.request.header.Authorization".into(),
                        value: secret.into(),
                    }],
                }],
            }],
        }
        .encode()
        .unwrap();
        write_frame(
            &mut client,
            &build::batch(build::BatchArgs {
                session_id: hello_ack.session_id,
                batch_id: 8,
                signal: Signal::Logs as u8,
                ts_min_unix_nano: now,
                ts_max_unix_nano: now,
                record_count: 1,
                compression: scry_proto::constants::COMPRESSION_NONE,
                uncompressed_size: payload.len() as u32,
                payload,
            }),
        )
        .await
        .unwrap();
        client.flush().await.unwrap();
        let ack = match read_frame::<scry_proto::Frame, _>(&mut client)
            .await
            .unwrap()
            .msg
        {
            FrameMsg::BatchAck(ack) => ack,
            other => panic!("expected BatchAck, got {}", short_msg_name(&other)),
        };
        assert_eq!(ack.status, ACK_ACCEPTED);

        let records = ring.collect(|_| true);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].body, secret);
        assert_eq!(records[0].attributes.len(), 1);
        assert_eq!(
            records[0].attributes[0].value,
            scry_proto::redaction::REDACTED
        );

        drop(client);
        server_task.await.unwrap();
    }

    #[tokio::test]
    async fn handshake_advertises_and_accepts_logs_v2_only_when_mutual() {
        let cap = scry_proto::constants::CAP_LOGS_V2;

        // Use protocol v1 to prove the capability does not depend on v2.
        let (hello_ack, batch_ack) = handshake_and_send_logs_v2(
            true,
            cap,
            PROTOCOL_VERSION_V0,
            scry_proto::constants::LOGS_RAW_VERSION_V1,
        )
        .await;
        assert_ne!(hello_ack.capabilities & cap, 0);
        assert_eq!(batch_ack.status, ACK_ACCEPTED);

        for (server_enabled, peer_capabilities) in [(false, cap), (true, 0)] {
            let (hello_ack, batch_ack) = handshake_and_send_logs_v2(
                server_enabled,
                peer_capabilities,
                scry_proto::constants::PROTOCOL_VERSION_V2,
                scry_proto::constants::LOGS_RAW_VERSION_V1,
            )
            .await;
            assert_eq!(hello_ack.capabilities & cap, 0);
            assert_eq!(batch_ack.status, ACK_REJECTED);
            assert_eq!(batch_ack.reason_code, REJECT_BAD_SCHEMA);
            assert!(batch_ack.message.contains("not mutually negotiated"));
        }

        let (hello_ack, batch_ack) = handshake_and_send_logs_v2(
            true,
            cap,
            scry_proto::constants::PROTOCOL_VERSION_V2,
            scry_proto::constants::LOGS_RAW_VERSION_V2,
        )
        .await;
        assert_ne!(hello_ack.capabilities & cap, 0);
        assert_eq!(batch_ack.status, ACK_REJECTED);
        assert_eq!(batch_ack.reason_code, REJECT_BAD_SCHEMA);
        assert!(batch_ack.message.contains("redaction"));
    }
}
