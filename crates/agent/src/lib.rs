//! scry-agent — Kubernetes log-collection agent.
//!
//! Discovers pods on this node, tails CRI logs, scrapes Prometheus metrics,
//! pulls CPU pprof from explicitly opted-in pods, and ships all enabled signals
//! over the native binschema wire to a scry ingest server.

// The status report is one large `json!` object.
#![recursion_limit = "256"]

use scry_duration::parse_duration;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use clap::Parser;
use scry_proto::{
    build,
    constants::{
        Signal, ACK_ACCEPTED, ACK_THROTTLED, COMPRESSION_ZSTD, SIGNAL_BIT_LOGS, SIGNAL_BIT_METRICS,
        SIGNAL_BIT_PROFILES,
    },
    generated::{
        LogEntry, LogStream, LogsBatch, MetricSample, MetricsBatch, ProfileBlob, ProfilesBatch,
        SeriesDictEntry,
    },
    redaction::redact_logs_v1,
    LabelPair,
};
use tokio::sync::{mpsc, watch};
use tracing::{info, warn};
use uuid::Uuid;

mod config;
mod cri;
mod discovery;
mod profile;
mod promparse;
mod scrape;
mod status;
mod stream;

use cri::RawLog;
use scry_client::Client;
use status::{AgentRuntimeStats, SnapshotInputs};

const ZSTD_LEVEL: i32 = 3;
const LOG_QUEUE_CAPACITY: usize = 256;
const FILTER_CACHE_CAPACITY: usize = 4096;
const MAX_ENRICH_CACHE_ENTRY_BYTES: usize = 4096;
const INGEST_IO_TIMEOUT: Duration = Duration::from_secs(10);
// A waiting scrape holds its whole page, up to `scrape::MAX_SCRAPE_BODY_BYTES`.
// Keep only a few behind the batcher so upstream trouble cannot pile them up.
const METRICS_QUEUE_CAPACITY: usize = 2;
const PROFILE_QUEUE_CAPACITY: usize = 2;
const METRIC_SAMPLE_WIRE_BYTES: usize = 24;
const SERIES_WIRE_FIXED_BYTES: usize = 11; // fingerprint + type + label count
const LABEL_WIRE_FIXED_BYTES: usize = 3; // key length + value length
const STATUS_INTERVAL: Duration = Duration::from_secs(5);

/// CLI arguments for the `scry agent` subcommand.
#[derive(Parser, Debug)]
#[command(about = "Kubernetes logs, Prometheus metrics, and pprof collection agent")]
pub struct Args {
    /// Ingest server address (host:port).
    #[arg(long, env = "SCRY_SERVER_ADDR", default_value = "127.0.0.1:4000")]
    server_addr: String,

    /// This node's name (used as the `node` stream label and the pod-watch
    /// field selector). In-cluster, wire it from the downward API.
    #[arg(long, env = "NODE_NAME")]
    node_name: Option<String>,

    /// This node's IP, used only to interpolate `${NODE_IP}` in the kubelet
    /// scrape address. In-cluster, wire it from the downward API
    /// (`fieldRef: status.hostIP`).
    #[arg(long, env = "NODE_IP")]
    node_ip: Option<String>,

    /// Root of the CRI pod-log tree.
    #[arg(long, default_value = "/var/log/pods")]
    logs_root: PathBuf,

    /// Disable the Kubernetes pod watch (ship with path-derived labels only).
    /// Useful for local testing against a fake log tree.
    #[arg(long)]
    no_discovery: bool,

    /// Replay existing log files from the start instead of beginning at EOF.
    /// Off in production (we don't want history on every restart); handy for
    /// pointing at a static fixture tree.
    #[arg(long)]
    from_start: bool,

    /// Flush a batch once it reaches this many entries.
    #[arg(long, default_value_t = 5000)]
    batch_max_lines: u32,

    /// Flush a batch once its uncompressed payload estimate reaches this many bytes.
    #[arg(long, default_value_t = 1024 * 1024)]
    batch_max_bytes: usize,

    /// Maximum time a partial batch waits before being flushed.
    #[arg(long, value_parser = parse_duration, default_value = "5s")]
    flush_interval: Duration,

    /// How often to poll each tailed file for new bytes.
    #[arg(long, value_parser = parse_duration, default_value = "1s")]
    poll_interval: Duration,

    /// How often to rescan `logs_root` for new/removed container log files.
    #[arg(long, value_parser = parse_duration, default_value = "5s")]
    scan_interval: Duration,

    /// Path to the TOML processing-pipeline config (usually a k8s
    /// ConfigMap-mounted file). Read once at startup; restart the DaemonSet to
    /// apply a change. Owns the per-signal `keep`, label maps, static labels,
    /// JSON extraction, and metric relabeling. When set, the global `--keep`
    /// flag is rejected (move it into the file's `[logs]`/`[metrics] keep`).
    #[arg(long, env = "SCRY_AGENT_CONFIG")]
    config: Option<PathBuf>,

    /// Keep-only label allow-list (repeatable). A log stream is shipped only if
    /// it matches ALL `--keep` matchers; everything else is dropped at the node
    /// before it goes on the wire. Omit to ship everything (the default).
    ///
    /// Each matcher is `key=value` | `key!=value` | `key=~regex` | `key!~regex`
    /// (regex is whole-string-anchored; values may be double-quoted). Matches
    /// against stream labels: `namespace`, `pod`, `container`, `node`, and pod
    /// labels exposed as `k8s_<key>` — e.g. `--keep 'namespace=~"prod-.*"'
    /// --keep k8s_app=api`. An absent label is treated as empty.
    ///
    /// The same allow-list is applied to scraped metric series (matched against
    /// their full label set, including `job`/`instance`/`__name__`).
    #[arg(long = "keep")]
    keep: Vec<String>,

    /// Static Prometheus scrape target URL (repeatable), e.g.
    /// `--scrape-target http://127.0.0.1:9100/metrics`. Scraped in addition to
    /// any pods discovered via `prometheus.io/scrape` annotations.
    #[arg(long = "scrape-target")]
    scrape_target: Vec<String>,

    /// Bearer token presented to every static scrape target. Prefer
    /// `@/path/to/file` (read from a file) over passing the secret on argv.
    #[arg(long)]
    scrape_bearer: Option<String>,

    /// `job` label for static scrape targets (discovered targets derive `job`
    /// from pod labels).
    #[arg(long, default_value = "scrape")]
    scrape_default_job: String,

    /// How often to scrape each target.
    #[arg(long, value_parser = parse_duration, default_value = "15s")]
    scrape_interval: Duration,

    /// Per-scrape HTTP timeout.
    #[arg(long, value_parser = parse_duration, default_value = "10s")]
    scrape_timeout: Duration,
}

/// Run the log-collection / scrape agent until ctrl-c.
pub async fn run(args: Args) -> Result<()> {
    // Config owns the processing pipeline; flags own runtime. Without --config,
    // the global --keep flag is synthesized into a degenerate per-signal config.
    let (log_pipeline, metric_pipeline, profile_config) =
        config::resolve(args.config.as_deref(), &args.keep)?;
    if profile_config.enabled && args.no_discovery {
        anyhow::bail!(
            "[profiles].enabled=true requires Kubernetes discovery; remove --no-discovery"
        );
    }
    if let Some(path) = &args.config {
        info!(config = %path.display(), "loaded agent pipeline config");
    }
    if !log_pipeline.keep.is_empty() {
        info!(
            matchers = log_pipeline.keep.len(),
            "logs keep-only allow-list active"
        );
    }
    if !metric_pipeline.keep.is_empty() {
        info!(
            matchers = metric_pipeline.keep.len(),
            "metrics keep-only allow-list active"
        );
    }

    let hostname = hostname_string();
    let node = args.node_name.clone().unwrap_or_else(|| hostname.clone());
    let agent_id = *Uuid::now_v7().as_bytes();

    // ── Shared state + shutdown ────────────────────────────────────────
    let registry = discovery::new_registry();
    let target_registry = discovery::new_target_registry();
    let profile_target_registry = discovery::new_profile_target_registry();
    let profile_stats = Arc::new(profile::ProfileStats::default());
    let scrape_stats = Arc::new(scrape::ScrapeStats::default());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (log_tx, mut log_rx) = mpsc::channel::<RawLog>(LOG_QUEUE_CAPACITY);
    let (metrics_tx, mut metrics_rx) =
        mpsc::channel::<scrape::ScrapeResult>(METRICS_QUEUE_CAPACITY);
    let (profiles_tx, mut profiles_rx) = mpsc::channel::<ProfileBlob>(PROFILE_QUEUE_CAPACITY);

    // Config-driven pod-label SD jobs + kubelet scraping (shared by the
    // enable-decision, the pod watch, and the scheduler).
    let scrape_pods = Arc::new(metric_pipeline.scrape_pods.clone());
    let kubelet_cfg = metric_pipeline.kubelet.clone();
    let kubelet_enabled = kubelet_cfg.as_ref().is_some_and(|k| k.enabled);

    // Metrics scraping is active when there are static targets, kubelet scraping
    // is on, a pod-SD job is configured, or the pod watch is on (so
    // `prometheus.io/scrape` annotations can be honored).
    let mut metrics_enabled = !args.no_discovery
        || !args.scrape_target.is_empty()
        || kubelet_enabled
        || !scrape_pods.is_empty();

    // Pod-label SD needs the watch; warn if it's configured but discovery is off.
    if args.no_discovery && !scrape_pods.is_empty() {
        warn!(
            jobs = scrape_pods.len(),
            "[[metrics.scrape_pods]] configured but --no-discovery is set; pod-label SD is inert"
        );
    }

    // ── Discovery: pod watch (optional) + filesystem scan ──────────────
    let watcher_handle = if args.no_discovery {
        info!("pod discovery disabled; using path-derived labels only");
        None
    } else {
        Some(discovery::spawn_pod_watcher(
            node.clone(),
            registry.clone(),
            target_registry.clone(),
            profile_target_registry.clone(),
            scrape_pods.clone(),
            shutdown_rx.clone(),
        ))
    };

    let scanner_handle = discovery::spawn_log_scanner(
        args.logs_root.clone(),
        args.from_start,
        args.poll_interval,
        args.scan_interval,
        log_tx.clone(),
        shutdown_rx.clone(),
    );
    drop(log_tx); // only the scanner's tailers should keep the channel alive

    // ── Metrics: scrape scheduler (optional) ───────────────────────────
    let scheduler_handle = if metrics_enabled {
        let pool = Arc::new(scrape::ClientPool::new(args.scrape_timeout));
        let bearer = resolve_bearer(args.scrape_bearer.clone())?;
        let mut static_targets =
            build_static_targets(&args.scrape_target, &args.scrape_default_job, &node, bearer);
        if let Some(kubelet) = &kubelet_cfg {
            if kubelet.enabled {
                let kubelet_targets =
                    build_kubelet_targets(kubelet, &node, args.node_ip.as_deref())?;
                info!(
                    targets = kubelet_targets.len(),
                    address = %kubelet.address,
                    "kubelet scraping enabled"
                );
                static_targets.extend(kubelet_targets);
            }
        }
        info!(
            static_targets = static_targets.len(),
            discovery = !args.no_discovery,
            "metrics scraping enabled"
        );
        Some(discovery::spawn_scrape_scheduler(
            target_registry.clone(),
            static_targets,
            pool,
            args.scrape_interval,
            args.scan_interval,
            metrics_tx.clone(),
            shutdown_rx.clone(),
            metric_pipeline.static_labels.clone(),
            metric_pipeline.label_map.clone(),
            Arc::clone(&scrape_stats),
        ))
    } else {
        None
    };
    drop(metrics_tx); // only the scheduler's scrape tasks keep the channel alive

    // ── Profiles: pod-selected pprof pull scheduler (optional) ─────────
    let profile_scheduler_handle = if profile_config.enabled {
        let http = reqwest::Client::builder()
            .timeout(profile_config.timeout)
            .build()
            .context("building pprof HTTP client")?;
        info!(
            interval_secs = profile_config.interval.as_secs(),
            duration_secs = profile_config.duration.as_secs(),
            "pprof pulling enabled"
        );
        Some(profile::spawn_scheduler(
            profile_target_registry.clone(),
            http,
            profile_config.interval,
            profile_config.duration,
            profile_config.max_body_bytes,
            args.scan_interval,
            profile_config.static_labels.clone(),
            profiles_tx.clone(),
            profile_stats.clone(),
            shutdown_rx.clone(),
        ))
    } else {
        None
    };
    drop(profiles_tx);

    // ── Connect ────────────────────────────────────────────────────────
    let signals = signal_mask(metrics_enabled, profile_config.enabled);
    let mut conn = tokio::time::timeout(
        INGEST_IO_TIMEOUT,
        Client::connect(
            &args.server_addr,
            agent_id,
            &node,
            signals,
            vec![
                LabelPair {
                    key: "service".into(),
                    value: "scry-agent".into(),
                },
                LabelPair {
                    key: "node".into(),
                    value: node.clone(),
                },
            ],
        ),
    )
    .await
    .context("ingest handshake timed out")??;

    // ── Signal → watch, observable from both the batcher loop and a flush
    // stuck mid-reconnect (so SIGTERM can't be swallowed by a backoff sleep).
    let (sig_tx, sig_rx) = watch::channel(false);
    tokio::spawn(async move {
        shutdown_signal().await;
        info!("shutdown signal received");
        let _ = sig_tx.send(true);
    });
    let mut main_sig = sig_rx.clone();
    let mut flush_sig = sig_rx;

    // ── Batcher loop ───────────────────────────────────────────────────
    let mut pending = Pending::default();
    let mut metrics_pending = MetricsPending::default();
    // Per-fingerprint keep/drop decision, so the (possibly regex) allow-list
    // runs once per distinct stream rather than once per line. Lives across
    // flushes (Pending is drained each flush); a stream's labels — and thus its
    // fingerprint — are stable, so the cached decision stays valid. Logs and
    // metrics keep separate caches (distinct fingerprint spaces).
    let mut keep_cache: HashMap<u64, bool> = HashMap::new();
    let mut metrics_keep_cache: HashMap<u64, bool> = HashMap::new();
    // Enriched (fingerprint, labels) cached by base fingerprint, used only when
    // the log pipeline enriches but JSON does not add labels — then the enriched
    // label set is stable per stream, so we rebuild the BTreeMap once per stream
    // instead of once per line. When JSON adds labels the fingerprint varies per
    // line and this cache is bypassed.
    let mut enrich_cache: HashMap<u64, (u64, Vec<LabelPair>)> = HashMap::new();
    let mut dropped: u64 = 0;
    let mut metrics_dropped: u64 = 0;
    let mut batch_id: u64 = 0;
    let mut metrics_batch_id: u64 = 0;
    let mut profiles_batch_id: u64 = 0;
    let mut runtime_stats = AgentRuntimeStats::default();
    let mut status_sequence = 0_u64;
    let mut flush_timer = tokio::time::interval(args.flush_interval);
    flush_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut status_timer = tokio::time::interval(STATUS_INTERVAL);
    status_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut shutting_down = false;
    while !shutting_down {
        tokio::select! {
            maybe = log_rx.recv() => {
                match maybe {
                    Some(rec) => {
                        ingest(&mut pending, &registry, &node, rec, &log_pipeline, &mut keep_cache, &mut enrich_cache, &mut dropped).await;
                        if pending.record_count >= args.batch_max_lines
                            || pending.approx_bytes >= args.batch_max_bytes
                        {
                            flush(&mut conn, &mut pending, &mut batch_id, &mut runtime_stats, &mut flush_sig).await?;
                        }
                    }
                    None => {
                        // All tailers gone (shouldn't happen until shutdown).
                        break;
                    }
                }
            }
            maybe = profiles_rx.recv(), if profile_config.enabled => {
                if let Some(blob) = maybe {
                    flush_profile(
                        &mut conn,
                        blob,
                        &mut profiles_batch_id,
                        &mut runtime_stats,
                        &mut flush_sig,
                    ).await?;
                }
            }
            maybe = metrics_rx.recv(), if metrics_enabled => {
                match maybe {
                    Some(result) => {
                        ingest_metrics(
                            &mut conn,
                            &mut metrics_pending,
                            result,
                            &metric_pipeline.keep,
                            &mut metrics_keep_cache,
                            &mut metrics_dropped,
                            args.batch_max_lines,
                            args.batch_max_bytes,
                            &mut metrics_batch_id,
                            &mut runtime_stats,
                            &mut flush_sig,
                        ).await?;
                    }
                    None => {
                        // Scheduler gone; disable the arm so we don't spin.
                        metrics_enabled = false;
                    }
                }
            }
            _ = flush_timer.tick() => {
                flush(&mut conn, &mut pending, &mut batch_id, &mut runtime_stats, &mut flush_sig).await?;
                flush_metrics(&mut conn, &mut metrics_pending, &mut metrics_batch_id, &mut runtime_stats, &mut flush_sig).await?;
            }
            _ = status_timer.tick() => {
                if conn.supports_agent_status() {
                    status_sequence += 1;
                    let snapshot = runtime_stats.snapshot(SnapshotInputs {
                        node: &node,
                        server_addr: &args.server_addr,
                        log_pending_records: pending.record_count,
                        log_pending_bytes: pending.approx_bytes,
                        metric_pending_samples: metrics_pending.record_count,
                        metric_pending_bytes: metrics_pending.approx_bytes,
                        log_queue_remaining: log_rx.capacity(),
                        metric_queue_remaining: metrics_rx.capacity(),
                        profile_queue_remaining: profiles_rx.capacity(),
                        log_dropped: dropped,
                        metric_dropped: metrics_dropped,
                        profile_pull_failures: profile_stats.pull_failures.load(std::sync::atomic::Ordering::Relaxed),
                        profile_backpressure_drops: profile_stats.backpressure_drops.load(std::sync::atomic::Ordering::Relaxed),
                        profile_targets: profile_target_registry.read().await.len(),
                        scrape: &scrape_stats,
                    }).to_string();
                    let sent = tokio::time::timeout(
                        INGEST_IO_TIMEOUT,
                        conn.send_agent_status(status_sequence, &snapshot),
                    )
                    .await
                    .context("agent status send timed out")
                    .and_then(|result| result);
                    if let Err(e) = sent {
                        runtime_stats.status_send_failures += 1;
                        warn!(error = %e, "agent status report failed");
                    }
                }
            }
            _ = main_sig.changed() => {
                shutting_down = true;
            }
        }
    }

    // ── Drain + graceful close ─────────────────────────────────────────
    let _ = shutdown_tx.send(true);
    while let Ok(rec) = log_rx.try_recv() {
        ingest(
            &mut pending,
            &registry,
            &node,
            rec,
            &log_pipeline,
            &mut keep_cache,
            &mut enrich_cache,
            &mut dropped,
        )
        .await;
        if pending.record_count >= args.batch_max_lines
            || pending.approx_bytes >= args.batch_max_bytes
        {
            flush(
                &mut conn,
                &mut pending,
                &mut batch_id,
                &mut runtime_stats,
                &mut flush_sig,
            )
            .await?;
        }
    }
    while let Ok(blob) = profiles_rx.try_recv() {
        flush_profile(
            &mut conn,
            blob,
            &mut profiles_batch_id,
            &mut runtime_stats,
            &mut flush_sig,
        )
        .await?;
    }
    while let Ok(result) = metrics_rx.try_recv() {
        ingest_metrics(
            &mut conn,
            &mut metrics_pending,
            result,
            &metric_pipeline.keep,
            &mut metrics_keep_cache,
            &mut metrics_dropped,
            args.batch_max_lines,
            args.batch_max_bytes,
            &mut metrics_batch_id,
            &mut runtime_stats,
            &mut flush_sig,
        )
        .await?;
    }
    flush(
        &mut conn,
        &mut pending,
        &mut batch_id,
        &mut runtime_stats,
        &mut flush_sig,
    )
    .await?;
    flush_metrics(
        &mut conn,
        &mut metrics_pending,
        &mut metrics_batch_id,
        &mut runtime_stats,
        &mut flush_sig,
    )
    .await?;
    // Best-effort Goodbye: if the upstream is down at shutdown the socket is
    // dead and there's nothing to gracefully close.
    let goodbye = tokio::time::timeout(INGEST_IO_TIMEOUT, conn.shutdown("agent shutdown")).await;
    if let Err(e) = goodbye
        .context("graceful goodbye timed out")
        .and_then(|result| result)
    {
        warn!(error = %e, "graceful goodbye failed (upstream likely down)");
    }

    if let Some(h) = watcher_handle {
        let _ = h.await;
    }
    if let Some(h) = scheduler_handle {
        let _ = h.await;
    }
    if let Some(h) = profile_scheduler_handle {
        let _ = h.await;
    }
    let _ = scanner_handle.await;
    info!(
        batches = batch_id,
        metrics_batches = metrics_batch_id,
        profile_batches = profiles_batch_id,
        dropped_by_filter = dropped,
        metrics_dropped_by_filter = metrics_dropped,
        "agent done"
    );
    Ok(())
}

/// A batch under construction: one `LogStream` per fingerprint.
#[derive(Default)]
struct Pending {
    streams: HashMap<u64, LogStream>,
    record_count: u32,
    approx_bytes: usize,
    ts_min: u64,
    ts_max: u64,
}

impl Pending {
    fn reset(&mut self) {
        self.streams.clear();
        self.record_count = 0;
        self.approx_bytes = 0;
        self.ts_min = 0;
        self.ts_max = 0;
    }
}

/// A metrics batch under construction: a deduplicated series dictionary plus the
/// samples that reference it. `record_count` counts samples (the batch's record
/// unit), matching the wire `Batch.record_count` semantics for metrics.
#[derive(Default)]
struct MetricsPending {
    series: HashMap<u64, SeriesDictEntry>,
    samples: Vec<MetricSample>,
    record_count: u32,
    approx_bytes: usize,
    ts_min: u64,
    ts_max: u64,
}

impl MetricsPending {
    /// Add one sample, and its series unless this batch already has it.
    fn push(&mut self, series: SeriesDictEntry, series_bytes: usize, sample: MetricSample) {
        if let std::collections::hash_map::Entry::Vacant(slot) =
            self.series.entry(sample.fingerprint)
        {
            slot.insert(series);
            self.approx_bytes = self.approx_bytes.saturating_add(series_bytes);
        }
        if self.record_count == 0 {
            self.ts_min = sample.ts_unix_nano;
            self.ts_max = sample.ts_unix_nano;
        } else {
            self.ts_min = self.ts_min.min(sample.ts_unix_nano);
            self.ts_max = self.ts_max.max(sample.ts_unix_nano);
        }
        self.approx_bytes = self.approx_bytes.saturating_add(METRIC_SAMPLE_WIRE_BYTES);
        self.record_count += 1;
        self.samples.push(sample);
    }

    fn reset(&mut self) {
        self.series.clear();
        self.samples.clear();
        self.record_count = 0;
        self.approx_bytes = 0;
        self.ts_min = 0;
        self.ts_max = 0;
    }
}

/// Fold one tailed log line into the pending batch.
///
/// Records whose stream labels don't pass the keep-only allow-list are dropped
/// here — before any batch state is touched — so they never go on the wire. The
/// keep/drop decision is cached per fingerprint (`keep_cache`) to keep the
/// allow-list off the per-line hot path.
#[allow(clippy::too_many_arguments)]
async fn ingest(
    pending: &mut Pending,
    registry: &discovery::PodRegistry,
    node: &str,
    rec: RawLog,
    pipeline: &config::LogPipeline,
    keep_cache: &mut HashMap<u64, bool>,
    enrich_cache: &mut HashMap<u64, (u64, Vec<LabelPair>)>,
    dropped: &mut u64,
) {
    // Stream identity comes from the CRI path + pod labels (registry). Hold the
    // read guard only long enough to build the base labels — JSON parsing and
    // enrichment happen after it's dropped so a slow parse can't block the watch.
    let (base_fp, base_labels) = {
        let guard = registry.read().await;
        stream::stream_labels(&rec.pod, node, guard.get(&rec.pod.uid))
    };

    // Stream is Copy; capture the cheap scalars before the body is moved.
    let stream_name = rec.stream.name();
    let severity = rec.stream.severity();
    let ts = rec.ts_unix_nano;

    // Resolve final (fingerprint, labels, attributes, body). The no-op pipeline
    // path is byte-identical to the pre-config behavior.
    let (fp, labels, attributes, body) = if pipeline.enriches() {
        // Parse the JSON body once, only when extraction needs it.
        let parsed = if pipeline.needs_json() {
            serde_json::from_str::<serde_json::Value>(&rec.body).ok()
        } else {
            None
        };
        let obj = parsed.as_ref().and_then(|v| v.as_object());

        let (fp, labels) = if pipeline.json_adds_labels() {
            // JSON labels vary per line → fingerprint isn't cacheable per stream.
            stream::enrich_labels(&base_labels, pipeline, obj)
        } else if let Some(cached) = enrich_cache.get(&base_fp) {
            cached.clone()
        } else {
            let enriched = stream::enrich_labels(&base_labels, pipeline, None);
            if enrich_cache.len() < FILTER_CACHE_CAPACITY
                && label_memory_bytes(&enriched.1) <= MAX_ENRICH_CACHE_ENTRY_BYTES
            {
                enrich_cache.insert(base_fp, enriched.clone());
            }
            enriched
        };
        let (attrs, body) = stream::enrich_entry(stream_name, rec.body, pipeline, obj);
        (fp, labels, attrs, body)
    } else {
        (
            base_fp,
            base_labels,
            vec![LabelPair {
                key: "stream".into(),
                value: stream_name.into(),
            }],
            rec.body,
        )
    };

    if !pipeline.keep.is_empty() {
        let keep = if pipeline.json_adds_labels() {
            pipeline.keep.keeps(&labels)
        } else {
            cached_keep(keep_cache, &pipeline.keep, fp, &labels)
        };
        if !keep {
            *dropped += 1;
            // Sparse heartbeat so operators can see the filter cutting volume
            // without flooding the log on every dropped line.
            if dropped.is_multiple_of(100_000) {
                info!(
                    dropped = *dropped,
                    "dropping log streams not matching keep allow-list"
                );
            }
            return;
        }
    }

    if pending.record_count == 0 {
        pending.ts_min = ts;
        pending.ts_max = ts;
    } else {
        pending.ts_min = pending.ts_min.min(ts);
        pending.ts_max = pending.ts_max.max(ts);
    }
    pending.approx_bytes += body.capacity() + 48 + label_memory_bytes(&attributes);
    pending.record_count += 1;

    let entry = LogEntry {
        ts_unix_nano: ts,
        severity,
        body,
        attributes,
    };

    pending
        .streams
        .entry(fp)
        .or_insert_with(|| {
            pending.approx_bytes += label_memory_bytes(&labels) + 128;
            LogStream {
                fingerprint: fp,
                labels,
                entries: Vec::new(),
            }
        })
        .entries
        .push(entry);
}

fn label_memory_bytes(labels: &[LabelPair]) -> usize {
    std::mem::size_of_val(labels)
        + labels
            .iter()
            .map(|pair| pair.key.capacity() + pair.value.capacity())
            .sum::<usize>()
}

fn cached_keep(
    cache: &mut HashMap<u64, bool>,
    keep: &scry_match::LabelFilter,
    fingerprint: u64,
    labels: &[LabelPair],
) -> bool {
    if let Some(kept) = cache.get(&fingerprint) {
        return *kept;
    }
    let kept = keep.keeps(labels);
    if cache.len() < FILTER_CACHE_CAPACITY {
        cache.insert(fingerprint, kept);
    }
    kept
}

/// Fold one scrape result into bounded metrics batches.
///
/// A single kubelet/cAdvisor scrape can be much larger than the configured batch
/// limit. Its page is parsed one sample at a time and batches flush in between,
/// so only the page and one batch are ever in memory. Each batch repeats the
/// series entries it references. Series whose labels don't pass the keep-only
/// allow-list are dropped before batch state is touched.
#[allow(clippy::too_many_arguments)]
async fn ingest_metrics(
    conn: &mut Client,
    pending: &mut MetricsPending,
    result: scrape::ScrapeResult,
    keep_filter: &scry_match::LabelFilter,
    keep_cache: &mut HashMap<u64, bool>,
    dropped: &mut u64,
    max_records: u32,
    max_bytes: usize,
    batch_id: &mut u64,
    runtime_stats: &mut AgentRuntimeStats,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let mut samples = result.samples();
    for (series, sample) in samples.by_ref() {
        if !keep_filter.is_empty()
            && !cached_keep(keep_cache, keep_filter, series.fingerprint, &series.labels)
        {
            *dropped += 1;
            if dropped.is_multiple_of(100_000) {
                info!(
                    dropped = *dropped,
                    "dropping metric series not matching keep allow-list"
                );
            }
            continue;
        }

        let series_bytes = approx_series_bytes(&series);
        let next_bytes = if pending.series.contains_key(&sample.fingerprint) {
            METRIC_SAMPLE_WIRE_BYTES
        } else {
            series_bytes.saturating_add(METRIC_SAMPLE_WIRE_BYTES)
        };
        if metrics_batch_would_overflow(pending, next_bytes, max_records, max_bytes) {
            flush_metrics(conn, pending, batch_id, runtime_stats, shutdown).await?;
        }
        pending.push(series, series_bytes, sample);
    }
    if samples.skipped() > 0 {
        runtime_stats.malformed_metric_lines += samples.skipped();
        warn!(target = %result.target.url, skipped = samples.skipped(), "skipped malformed metric lines");
    }
    Ok(())
}

fn approx_series_bytes(series: &SeriesDictEntry) -> usize {
    series
        .labels
        .iter()
        .fold(SERIES_WIRE_FIXED_BYTES, |size, label| {
            size.saturating_add(
                LABEL_WIRE_FIXED_BYTES
                    .saturating_add(label.key.len())
                    .saturating_add(label.value.len()),
            )
        })
}

fn metrics_batch_would_overflow(
    pending: &MetricsPending,
    next_bytes: usize,
    max_records: u32,
    max_bytes: usize,
) -> bool {
    pending.record_count > 0
        && (pending.record_count >= max_records
            || pending.approx_bytes.saturating_add(next_bytes) > max_bytes)
}

fn encode_redacted_logs(batch: LogsBatch) -> Result<Vec<u8>> {
    let payload = scry_proto::validate::encode_logs_batch_checked(&batch)
        .context("validating and encoding LogsBatch")?;
    Ok(redact_logs_v1(&payload)
        .context("redacting generated LogsBatch")?
        .into_owned())
}

/// Encode + compress the pending batch and ship it, reconnecting with capped
/// exponential backoff if the ingest server has gone away (e.g. a rolling
/// restart). No-op when empty.
///
/// Logs are at-most-once, so when `shutdown` is signalled mid-reconnect we
/// abandon the in-flight batch rather than block process termination behind a
/// dead upstream.
async fn flush(
    conn: &mut Client,
    pending: &mut Pending,
    batch_id: &mut u64,
    runtime_stats: &mut AgentRuntimeStats,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    if pending.record_count == 0 {
        return Ok(());
    }
    let streams: Vec<LogStream> = pending.streams.drain().map(|(_, v)| v).collect();
    let record_count = pending.record_count;
    let (ts_min, ts_max) = (pending.ts_min, pending.ts_max);

    let payload = match encode_redacted_logs(LogsBatch { streams }) {
        Ok(payload) => payload,
        Err(error) => {
            warn!(%error, records = record_count, "dropping unencodable log batch");
            pending.reset();
            return Ok(());
        }
    };
    let uncompressed_size = payload.len() as u32;
    let compressed = zstd::encode_all(payload.as_slice(), ZSTD_LEVEL)
        .expect("zstd encode_all is infallible on Vec input");
    let compressed_size = compressed.len();

    // The session id changes on every reconnect, so `send_batch_stamped`
    // stamps the live one into the frame on each attempt — build a placeholder.
    let mut frame = build::batch(build::BatchArgs {
        session_id: 0,
        batch_id: *batch_id,
        signal: Signal::Logs.as_u8(),
        ts_min_unix_nano: ts_min,
        ts_max_unix_nano: ts_max,
        record_count,
        compression: COMPRESSION_ZSTD,
        uncompressed_size,
        payload: compressed,
    });

    if ship_frame(conn, &mut frame, runtime_stats, shutdown).await? {
        runtime_stats.record_log_batch(record_count, uncompressed_size, compressed_size);
        info!(
            batch_id = *batch_id,
            records = record_count,
            "shipped log batch"
        );
        *batch_id += 1;
    }
    pending.reset();
    Ok(())
}

/// Encode + compress the pending metrics batch and ship it. Same reconnect /
/// at-most-once semantics as [`flush`]; no-op when empty.
async fn flush_metrics(
    conn: &mut Client,
    pending: &mut MetricsPending,
    batch_id: &mut u64,
    runtime_stats: &mut AgentRuntimeStats,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    if pending.record_count == 0 {
        return Ok(());
    }
    let mut series: Vec<SeriesDictEntry> = pending.series.drain().map(|(_, v)| v).collect();
    for s in &mut series {
        for pair in &mut s.labels {
            scry_proto::validate::sanitize_label_pair(pair);
        }
    }
    let samples = std::mem::take(&mut pending.samples);
    let record_count = pending.record_count;
    let (ts_min, ts_max) = (pending.ts_min, pending.ts_max);

    let series_count = series.len();
    let encode_started = Instant::now();
    let payload =
        match scry_proto::validate::encode_metrics_batch_checked(&MetricsBatch { series, samples })
        {
            Ok(payload) => payload,
            Err(error) => {
                warn!(%error, records = record_count, "dropping unencodable metrics batch");
                pending.reset();
                return Ok(());
            }
        };
    let uncompressed_size = payload.len() as u32;
    let compressed = zstd::encode_all(payload.as_slice(), ZSTD_LEVEL)
        .expect("zstd encode_all is infallible on Vec input");
    let compressed_size = compressed.len();
    let encode_elapsed = encode_started.elapsed();

    let mut frame = build::batch(build::BatchArgs {
        session_id: 0,
        batch_id: *batch_id,
        signal: Signal::Metrics.as_u8(),
        ts_min_unix_nano: ts_min,
        ts_max_unix_nano: ts_max,
        record_count,
        compression: COMPRESSION_ZSTD,
        uncompressed_size,
        payload: compressed,
    });

    let send_started = Instant::now();
    if ship_frame(conn, &mut frame, runtime_stats, shutdown).await? {
        runtime_stats.record_metric_batch(record_count, uncompressed_size, compressed_size);
        info!(
            batch_id = *batch_id,
            series = series_count,
            samples = record_count,
            uncompressed_bytes = uncompressed_size,
            compressed_bytes = compressed_size,
            encode_ms = encode_elapsed.as_millis(),
            send_ms = send_started.elapsed().as_millis(),
            "shipped metrics batch"
        );
        *batch_id += 1;
    }
    pending.reset();
    Ok(())
}

fn signal_mask(metrics: bool, profiles: bool) -> u8 {
    SIGNAL_BIT_LOGS
        | if metrics { SIGNAL_BIT_METRICS } else { 0 }
        | if profiles { SIGNAL_BIT_PROFILES } else { 0 }
}

fn build_profile_frame(mut blob: ProfileBlob, batch_id: u64) -> (scry_proto::Frame, u32, usize) {
    for pair in &mut blob.labels {
        scry_proto::validate::sanitize_label_pair(pair);
    }
    let ts_min = blob.ts_unix_nano;
    let ts_max = blob.ts_unix_nano.saturating_add(blob.duration_nano);
    let payload = scry_proto::validate::encode_profiles_batch_checked(&ProfilesBatch {
        samples: vec![blob],
    })
    .expect("sanitized single-blob ProfilesBatch fits wire limits");
    let uncompressed_size = payload.len() as u32;
    let compressed = zstd::encode_all(payload.as_slice(), ZSTD_LEVEL)
        .expect("zstd encode_all is infallible on Vec input");
    let compressed_size = compressed.len();
    let frame = build::batch(build::BatchArgs {
        session_id: 0,
        batch_id,
        signal: Signal::Profiles.as_u8(),
        ts_min_unix_nano: ts_min,
        ts_max_unix_nano: ts_max,
        record_count: 1,
        compression: COMPRESSION_ZSTD,
        uncompressed_size,
        payload: compressed,
    });
    (frame, uncompressed_size, compressed_size)
}

/// Ship one bounded pprof blob per native batch so profiles never accumulate in
/// the main loop. Profiles inherit the agent's reconnect-aware at-most-once path.
async fn flush_profile(
    conn: &mut Client,
    blob: ProfileBlob,
    batch_id: &mut u64,
    runtime_stats: &mut AgentRuntimeStats,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (mut frame, uncompressed_size, compressed_size) = build_profile_frame(blob, *batch_id);
    if ship_frame(conn, &mut frame, runtime_stats, shutdown).await? {
        runtime_stats.record_profile_batch(1, uncompressed_size, compressed_size);
        info!(batch_id = *batch_id, "shipped profile batch");
        *batch_id += 1;
    }
    Ok(())
}

/// Send a built batch frame and wait for its server `BatchAck`, retrying
/// throttled batches and reconnecting with capped exponential backoff if the
/// ingest server has gone away. Returns `Ok(true)` once accepted, `Ok(false)` if
/// the server permanently rejected the batch or `shutdown` fired mid-retry.
async fn ship_frame(
    conn: &mut Client,
    frame: &mut scry_proto::Frame,
    runtime_stats: &mut AgentRuntimeStats,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<bool> {
    let mut backoff = Duration::from_millis(200);
    loop {
        match tokio::time::timeout(INGEST_IO_TIMEOUT, conn.send_batch_confirmed(frame))
            .await
            .context("ingest batch send timed out")
            .and_then(|result| result)
        {
            Ok(ack) if ack.status == ACK_ACCEPTED => return Ok(true),
            Ok(ack) if ack.status == ACK_THROTTLED => {
                warn!(
                    batch_id = ack.batch_id,
                    retry_after_ms = ack.retry_after_ms,
                    msg = %ack.message,
                    "ingest throttled batch; retrying"
                );
                if *shutdown.borrow() {
                    warn!("shutdown during throttle retry; dropping in-flight batch");
                    return Ok(false);
                }
                let delay = if ack.retry_after_ms > 0 {
                    Duration::from_millis((ack.retry_after_ms as u64).clamp(100, 30_000))
                } else {
                    let d = backoff;
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                    d
                };
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            return Ok(false);
                        }
                    }
                    _ = tokio::time::sleep(delay) => {}
                }
                continue;
            }
            Ok(ack) => {
                warn!(
                    batch_id = ack.batch_id,
                    status = ack.status,
                    reason_code = ack.reason_code,
                    msg = %ack.message,
                    "ingest rejected batch; dropping"
                );
                return Ok(false);
            }
            Err(e) => {
                warn!(error = %e, "batch send failed; reconnecting to ingest server");
            }
        }
        // Re-establish the session, backing off between failed attempts, then
        // loop back to re-stamp + resend the same frame.
        loop {
            if *shutdown.borrow() {
                warn!("shutdown during reconnect; dropping in-flight batch");
                return Ok(false);
            }
            runtime_stats.reconnect_attempts += 1;
            let reconnect = tokio::select! {
                _ = shutdown.changed() => return Ok(false),
                result = tokio::time::timeout(INGEST_IO_TIMEOUT, conn.reconnect()) => result,
            };
            match reconnect
                .context("ingest reconnect timed out")
                .and_then(|result| result)
            {
                Ok(()) => {
                    runtime_stats.reconnect_successes += 1;
                    info!("reconnected to ingest server");
                    break;
                }
                Err(re) => {
                    warn!(error = %re, "reconnect attempt failed; will retry");
                    tokio::select! {
                        _ = shutdown.changed() => {}
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                }
            }
        }
    }
}

/// Resolve on SIGINT or (on unix) SIGTERM — the latter is what Kubernetes
/// sends on pod termination.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(e) => {
                warn!(error = %e, "cannot install SIGTERM handler");
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn hostname_string() -> String {
    std::env::var("HOSTNAME")
        .ok()
        .or_else(|| {
            std::fs::read_to_string("/etc/hostname")
                .ok()
                .map(|s| s.trim().to_string())
        })
        .unwrap_or_else(|| "unknown".into())
}

/// Resolve a `--scrape-bearer` argument: a literal token, or `@/path` to read
/// the token from a file (re-read per scrape, so rotation is followed). Prefer
/// the file form so the secret never appears in argv / process listings.
fn resolve_bearer(arg: Option<String>) -> Result<Option<scrape::BearerSource>> {
    match arg {
        None => Ok(None),
        Some(s) => match s.strip_prefix('@') {
            Some(path) => Ok(Some(scrape::BearerSource::File(PathBuf::from(path)))),
            None => Ok(Some(scrape::BearerSource::Literal(s))),
        },
    }
}

/// Build [`scrape::ScrapeTarget`]s for the static `--scrape-target` URLs. Each
/// carries `job` (the configured default), `instance` (host:port parsed from the
/// URL), and `node`, mirroring the discovered-target label convention.
fn build_static_targets(
    urls: &[String],
    job: &str,
    node: &str,
    bearer: Option<scrape::BearerSource>,
) -> Vec<scrape::ScrapeTarget> {
    urls.iter()
        .map(|url| scrape::ScrapeTarget {
            url: url.clone(),
            labels: vec![
                LabelPair {
                    key: "job".into(),
                    value: job.to_string(),
                },
                LabelPair {
                    key: "instance".into(),
                    value: instance_from_url(url),
                },
                LabelPair {
                    key: "node".into(),
                    value: node.to_string(),
                },
            ],
            bearer: bearer.clone(),
            tls: Default::default(),
            // Static labels + relabel map are applied uniformly to all targets
            // by the scrape scheduler (see discovery::stamp_target).
            label_map: Default::default(),
        })
        .collect()
}

/// Build the kubelet scrape targets: one per enabled endpoint (`/metrics/cadvisor`
/// → `job=cadvisor`, `/metrics` → `job=kubelet`), each carrying the kubelet TLS
/// profile and a file-backed bearer source (re-read per scrape for SA-token
/// rotation). The address template is interpolated with `${NODE_IP}`/`${NODE_NAME}`.
fn build_kubelet_targets(
    cfg: &config::KubeletConfig,
    node: &str,
    node_ip: Option<&str>,
) -> Result<Vec<scrape::ScrapeTarget>> {
    let base = resolve_kubelet_address(&cfg.address, node_ip, node)?;
    let base = base.trim_end_matches('/');
    let bearer = scrape::BearerSource::File(cfg.bearer_file.clone());
    let mut targets = Vec::new();
    let mut push = |path: &str, job: &str| {
        let url = format!("{base}{path}");
        targets.push(scrape::ScrapeTarget {
            url: url.clone(),
            labels: vec![
                LabelPair {
                    key: "job".into(),
                    value: job.to_string(),
                },
                LabelPair {
                    key: "instance".into(),
                    value: instance_from_url(&url),
                },
                LabelPair {
                    key: "node".into(),
                    value: node.to_string(),
                },
            ],
            bearer: Some(bearer.clone()),
            tls: cfg.tls.clone(),
            label_map: Default::default(),
        });
    };
    if cfg.cadvisor {
        push("/metrics/cadvisor", "cadvisor");
    }
    if cfg.kubelet {
        push("/metrics", "kubelet");
    }
    Ok(targets)
}

/// Interpolate `${NODE_IP}` / `${NODE_NAME}` in a kubelet address template.
/// Errors if a referenced token has no value (e.g. `${NODE_IP}` used but
/// `--node-ip`/`NODE_IP` is unset).
fn resolve_kubelet_address(template: &str, node_ip: Option<&str>, node: &str) -> Result<String> {
    let mut out = template.to_string();
    if out.contains("${NODE_IP}") {
        let ip = node_ip.filter(|s| !s.is_empty()).ok_or_else(|| {
            anyhow::anyhow!(
                "kubelet address {template:?} references ${{NODE_IP}} but --node-ip/NODE_IP is unset"
            )
        })?;
        out = out.replace("${NODE_IP}", ip);
    }
    if out.contains("${NODE_NAME}") {
        if node.is_empty() {
            anyhow::bail!(
                "kubelet address {template:?} references ${{NODE_NAME}} but the node name is empty"
            );
        }
        out = out.replace("${NODE_NAME}", node);
    }
    Ok(out)
}

/// Extract the `host:port` authority from a URL for the `instance` label.
fn instance_from_url(url: &str) -> String {
    let after_scheme = url.split("://").nth(1).unwrap_or(url);
    after_scheme
        .split('/')
        .next()
        .unwrap_or(after_scheme)
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scrape::{BearerSource, TlsProfile};

    fn label(t: &scrape::ScrapeTarget, key: &str) -> Option<String> {
        t.labels
            .iter()
            .find(|p| p.key == key)
            .map(|p| p.value.clone())
    }

    #[test]
    fn generated_logs_are_redacted_without_scanning_bodies() {
        let payload = encode_redacted_logs(LogsBatch {
            streams: vec![LogStream {
                fingerprint: 1,
                labels: vec![LabelPair {
                    key: "service.name".into(),
                    value: "api".into(),
                }],
                entries: vec![LogEntry {
                    ts_unix_nano: 7,
                    severity: 9,
                    body: "password=visible-in-free-text".into(),
                    attributes: vec![
                        LabelPair {
                            key: "Authorization".into(),
                            value: "Bearer secret".into(),
                        },
                        LabelPair {
                            key: "request.id".into(),
                            value: "ordinary".into(),
                        },
                    ],
                }],
            }],
        })
        .unwrap();
        let decoded = LogsBatch::decode(&payload).unwrap();
        let entry = &decoded.streams[0].entries[0];
        assert_eq!(entry.body, "password=visible-in-free-text");
        assert_eq!(entry.attributes[0].value, scry_proto::redaction::REDACTED);
        assert_eq!(entry.attributes[1].value, "ordinary");
    }

    #[test]
    fn profile_signal_is_advertised_only_when_enabled() {
        assert_eq!(signal_mask(false, false), SIGNAL_BIT_LOGS);
        assert_eq!(
            signal_mask(true, true),
            SIGNAL_BIT_LOGS | SIGNAL_BIT_METRICS | SIGNAL_BIT_PROFILES
        );
        assert_eq!(
            signal_mask(false, true),
            SIGNAL_BIT_LOGS | SIGNAL_BIT_PROFILES
        );
    }

    #[test]
    fn profile_frame_is_a_single_lossless_profiles_batch() {
        let blob = ProfileBlob {
            ts_unix_nano: 100,
            duration_nano: 25,
            labels: vec![LabelPair {
                key: "pod".into(),
                value: "api-1".into(),
            }],
            format: 1,
            data: vec![0x1f, 0x8b, 1, 2],
        };
        let (frame, uncompressed, _) = build_profile_frame(blob.clone(), 7);
        let scry_proto::generated::FrameMsg::Batch(batch) = frame.msg else {
            panic!("expected batch frame");
        };
        assert_eq!(batch.signal, Signal::Profiles.as_u8());
        assert_eq!(batch.batch_id, 7);
        assert_eq!(batch.record_count, 1);
        assert_eq!((batch.ts_min_unix_nano, batch.ts_max_unix_nano), (100, 125));
        let decoded = zstd::decode_all(batch.payload.as_slice()).unwrap();
        assert_eq!(decoded.len(), uncompressed as usize);
        assert_eq!(ProfilesBatch::decode(&decoded).unwrap().samples, vec![blob]);
    }

    #[test]
    fn metrics_byte_estimate_includes_series_labels() {
        let series = SeriesDictEntry {
            fingerprint: 1,
            metric_type: 0,
            labels: vec![
                LabelPair {
                    key: "__name__".into(),
                    value: "container_cpu_usage_seconds_total".into(),
                },
                LabelPair {
                    key: "container".into(),
                    value: "api".into(),
                },
            ],
        };

        let expected = SERIES_WIRE_FIXED_BYTES
            + LABEL_WIRE_FIXED_BYTES
            + "__name__".len()
            + "container_cpu_usage_seconds_total".len()
            + LABEL_WIRE_FIXED_BYTES
            + "container".len()
            + "api".len();
        assert_eq!(approx_series_bytes(&series), expected);
    }

    #[test]
    fn metrics_batch_limits_are_checked_before_adding_a_sample() {
        let pending = MetricsPending {
            record_count: 5_000,
            approx_bytes: 120_000,
            ..MetricsPending::default()
        };
        assert!(metrics_batch_would_overflow(
            &pending,
            METRIC_SAMPLE_WIRE_BYTES,
            5_000,
            usize::MAX
        ));

        let pending = MetricsPending {
            record_count: 1,
            approx_bytes: 100,
            ..MetricsPending::default()
        };
        assert!(metrics_batch_would_overflow(&pending, 51, 5_000, 150));
        assert!(!metrics_batch_would_overflow(&pending, 50, 5_000, 150));
    }

    #[test]
    fn one_oversized_metric_is_allowed_into_an_empty_batch() {
        let pending = MetricsPending::default();
        assert!(!metrics_batch_would_overflow(
            &pending, 10_000, 5_000, 1_000
        ));
    }

    #[test]
    fn resolve_kubelet_address_interpolates_node_ip() {
        let got = resolve_kubelet_address("https://${NODE_IP}:10250", Some("10.0.0.7"), "n1")
            .expect("ip set");
        assert_eq!(got, "https://10.0.0.7:10250");
    }

    #[test]
    fn resolve_kubelet_address_interpolates_node_name() {
        let got = resolve_kubelet_address("https://${NODE_NAME}:10250", None, "node-1")
            .expect("name set");
        assert_eq!(got, "https://node-1:10250");
    }

    #[test]
    fn resolve_kubelet_address_errors_when_node_ip_missing() {
        assert!(resolve_kubelet_address("https://${NODE_IP}:10250", None, "n1").is_err());
        // Empty string counts as missing.
        assert!(resolve_kubelet_address("https://${NODE_IP}:10250", Some(""), "n1").is_err());
    }

    #[test]
    fn resolve_kubelet_address_passes_literal_through() {
        let got = resolve_kubelet_address("https://127.0.0.1:9999", None, "n1").expect("literal");
        assert_eq!(got, "https://127.0.0.1:9999");
    }

    fn kubelet_cfg(cadvisor: bool, kubelet: bool) -> config::KubeletConfig {
        config::KubeletConfig {
            enabled: true,
            address: "https://${NODE_IP}:10250".into(),
            cadvisor,
            kubelet,
            bearer_file: PathBuf::from("/var/run/secrets/kubernetes.io/serviceaccount/token"),
            tls: TlsProfile {
                insecure_skip_verify: true,
                ca_file: None,
            },
        }
    }

    #[test]
    fn build_kubelet_targets_emits_both_endpoints() {
        let cfg = kubelet_cfg(true, true);
        let targets = build_kubelet_targets(&cfg, "n1", Some("10.0.0.7")).expect("targets");
        assert_eq!(targets.len(), 2);

        let cadvisor = &targets[0];
        assert_eq!(cadvisor.url, "https://10.0.0.7:10250/metrics/cadvisor");
        assert_eq!(label(cadvisor, "job").as_deref(), Some("cadvisor"));
        assert_eq!(
            label(cadvisor, "instance").as_deref(),
            Some("10.0.0.7:10250")
        );
        assert_eq!(label(cadvisor, "node").as_deref(), Some("n1"));
        assert!(cadvisor.tls.insecure_skip_verify);
        match &cadvisor.bearer {
            Some(BearerSource::File(p)) => {
                assert_eq!(p, &cfg.bearer_file);
            }
            other => panic!("expected file bearer, got {other:?}"),
        }

        let kubelet = &targets[1];
        assert_eq!(kubelet.url, "https://10.0.0.7:10250/metrics");
        assert_eq!(label(kubelet, "job").as_deref(), Some("kubelet"));
    }

    #[test]
    fn build_kubelet_targets_honors_endpoint_toggles() {
        let only_cadvisor =
            build_kubelet_targets(&kubelet_cfg(true, false), "n1", Some("1.2.3.4")).unwrap();
        assert_eq!(only_cadvisor.len(), 1);
        assert_eq!(label(&only_cadvisor[0], "job").as_deref(), Some("cadvisor"));

        let only_kubelet =
            build_kubelet_targets(&kubelet_cfg(false, true), "n1", Some("1.2.3.4")).unwrap();
        assert_eq!(only_kubelet.len(), 1);
        assert_eq!(label(&only_kubelet[0], "job").as_deref(), Some("kubelet"));

        let none =
            build_kubelet_targets(&kubelet_cfg(false, false), "n1", Some("1.2.3.4")).unwrap();
        assert!(none.is_empty());
    }

    #[test]
    fn build_kubelet_targets_errors_without_node_ip() {
        assert!(build_kubelet_targets(&kubelet_cfg(true, true), "n1", None).is_err());
    }

    #[test]
    fn resolve_bearer_file_form_is_lazy() {
        match resolve_bearer(Some("@/some/path".into())).unwrap() {
            Some(BearerSource::File(p)) => assert_eq!(p, PathBuf::from("/some/path")),
            other => panic!("expected file bearer, got {other:?}"),
        }
    }

    #[test]
    fn resolve_bearer_literal_form() {
        match resolve_bearer(Some("tok123".into())).unwrap() {
            Some(BearerSource::Literal(s)) => assert_eq!(s, "tok123"),
            other => panic!("expected literal bearer, got {other:?}"),
        }
        assert!(resolve_bearer(None).unwrap().is_none());
    }

    /// An ingest server that accepts every batch and returns the decoded metrics
    /// batches once the agent disconnects.
    async fn accept_metrics(listener: tokio::net::TcpListener) -> Vec<MetricsBatch> {
        use scry_proto::constants::PROTOCOL_VERSION_V0;
        use scry_proto::framing::{read_frame, write_frame};
        use scry_proto::generated::{Frame, FrameMsg};
        use tokio::io::{AsyncWriteExt, BufReader, BufWriter};

        let (sock, _) = listener.accept().await.unwrap();
        let (rd, wr) = sock.into_split();
        let (mut rd, mut wr) = (BufReader::new(rd), BufWriter::new(wr));
        let mut batches = Vec::new();
        while let Ok(frame) = read_frame::<Frame, _>(&mut rd).await {
            let reply = match frame.msg {
                FrameMsg::Hello(_) => build::hello_ack(build::HelloAckArgs {
                    protocol_version: PROTOCOL_VERSION_V0,
                    writer_id: "test-writer",
                    session_id: 77,
                    capabilities: 0,
                    suggested_batch_bytes: 1024 * 1024,
                    max_batch_bytes: 4 * 1024 * 1024,
                    max_inflight_batches: 16,
                }),
                FrameMsg::Batch(batch) => {
                    let payload = zstd::decode_all(batch.payload.as_slice()).unwrap();
                    batches.push(MetricsBatch::decode(&payload).unwrap());
                    build::batch_ack(77, batch.batch_id, ACK_ACCEPTED, 0, 0, "")
                }
                _ => continue,
            };
            write_frame(&mut wr, &reply).await.unwrap();
            wr.flush().await.unwrap();
        }
        batches
    }

    /// Send one page through the batcher, with the default batch limits.
    async fn ship_page(page: &str, keep: &[String]) -> (Vec<MetricsBatch>, u64) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(accept_metrics(listener));
        let mut conn = Client::connect(&addr, [1; 16], "host", SIGNAL_BIT_METRICS, vec![])
            .await
            .unwrap();
        let (_tx, mut shutdown) = watch::channel(false);
        let mut pending = MetricsPending::default();
        let mut stats = AgentRuntimeStats::default();
        let (mut dropped, mut batch_id) = (0, 0);
        ingest_metrics(
            &mut conn,
            &mut pending,
            scrape::ScrapeResult::from_page(scrape::ScrapeTarget::default(), Some(page), 7),
            &scry_match::LabelFilter::parse(keep).unwrap(),
            &mut HashMap::new(),
            &mut dropped,
            5000,
            1024 * 1024,
            &mut batch_id,
            &mut stats,
            &mut shutdown,
        )
        .await
        .unwrap();
        flush_metrics(
            &mut conn,
            &mut pending,
            &mut batch_id,
            &mut stats,
            &mut shutdown,
        )
        .await
        .unwrap();
        drop(conn);
        (server.await.unwrap(), dropped)
    }

    /// `series` histogram buckets with labels as long as an API server's.
    fn histogram_page(series: usize) -> String {
        use std::fmt::Write;
        let mut page = String::from("# TYPE apiserver_request_duration_seconds histogram\n");
        for i in 0..series {
            writeln!(
                page,
                "apiserver_request_duration_seconds_bucket{{component=\"apiserver\",\
                 dry_run=\"\",group=\"discovery.k8s.io\",resource=\"resource-{}\",\
                 scope=\"namespace\",subresource=\"\",verb=\"LIST\",version=\"v1\",\
                 le=\"{}\"}} {i}",
                i / 24,
                i % 24,
            )
            .unwrap();
        }
        page
    }

    #[tokio::test]
    async fn a_large_page_ships_every_sample_once_in_bounded_batches() {
        let page = histogram_page(35_000);
        let (batches, dropped) = ship_page(&page, &[]).await;
        assert_eq!(dropped, 0);

        let mut values = Vec::new();
        for batch in &batches {
            let known: std::collections::HashSet<u64> =
                batch.series.iter().map(|s| s.fingerprint).collect();
            assert_eq!(known.len(), batch.series.len(), "series repeat in a batch");
            assert!(batch.samples.len() <= 5000);
            assert!(batch.encode().unwrap().len() <= 1024 * 1024 + 1024);
            for sample in &batch.samples {
                assert!(known.contains(&sample.fingerprint));
                values.push(sample.value);
            }
        }
        // The page, then `up` and `scrape_duration_seconds`.
        let expected: Vec<f64> = (0..35_000).map(f64::from).chain([1.0, 0.01]).collect();
        assert_eq!(values, expected);
    }

    #[tokio::test]
    async fn a_series_with_several_samples_is_listed_once() {
        let (batches, _) = ship_page("g 1 1000\ng 2 2000\nbroken\n", &[]).await;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].series.len(), 3);
        assert_eq!(batches[0].samples.len(), 4);
    }

    #[tokio::test]
    async fn the_keep_filter_drops_samples_while_the_page_is_read() {
        let page = histogram_page(6_000) + "wanted 5\n";
        let (batches, dropped) = ship_page(&page, &["__name__=~\"wanted|up\"".into()]).await;
        assert_eq!(dropped, 6_001);
        let values: Vec<f64> = batches
            .iter()
            .flat_map(|b| b.samples.iter().map(|s| s.value))
            .collect();
        assert_eq!(values, [5.0, 1.0]);
    }

    /// Time and peak memory for the largest page accepted, or for the page saved
    /// at `SCRAPE_PAGE`:
    /// `cargo test --release -p scry-agent largest_page -- --ignored --nocapture`
    #[tokio::test]
    #[ignore = "measurement, run in release"]
    async fn largest_page_cost() {
        let rss = || {
            std::fs::read_to_string("/proc/self/status")
                .unwrap()
                .lines()
                .filter(|l| l.starts_with("VmHWM") || l.starts_with("VmRSS"))
                .map(str::to_owned)
                .collect::<Vec<_>>()
        };
        let page = match std::env::var("SCRAPE_PAGE") {
            Ok(path) => std::fs::read_to_string(path).unwrap(),
            Err(_) => {
                let mut page = histogram_page(60_000);
                page.truncate(scrape::MAX_SCRAPE_BODY_BYTES);
                page
            }
        };
        let result =
            scrape::ScrapeResult::from_page(scrape::ScrapeTarget::default(), Some(&page), 7);
        println!("page of {} bytes; {:?}", page.len(), rss());
        let started = Instant::now();
        let samples = result.samples().count();
        println!(
            "read {samples} samples in {:?}; {:?}",
            started.elapsed(),
            rss()
        );
        drop(result);
        let started = Instant::now();
        let (batches, _) = ship_page(&page, &[]).await;
        println!(
            "shipped {} batches in {:?}; {:?} (including the test server's decoded copy)",
            batches.len(),
            started.elapsed(),
            rss()
        );
    }

    #[tokio::test]
    async fn ship_frame_retries_throttled_ack_and_drops_rejected_ack() {
        use scry_proto::constants::{ACK_REJECTED, PROTOCOL_VERSION_V0, REJECT_BAD_SCHEMA};
        use scry_proto::framing::{read_frame, write_frame};
        use scry_proto::generated::{Frame, FrameMsg};
        use tokio::io::{AsyncWriteExt, BufReader, BufWriter};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();

        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let (rd, wr) = sock.into_split();
            let mut rd = BufReader::new(rd);
            let mut wr = BufWriter::new(wr);

            let hello = read_frame::<Frame, _>(&mut rd).await.unwrap();
            assert!(matches!(hello.msg, FrameMsg::Hello(_)));
            write_frame(
                &mut wr,
                &build::hello_ack(build::HelloAckArgs {
                    protocol_version: PROTOCOL_VERSION_V0,
                    writer_id: "test-writer",
                    session_id: 77,
                    capabilities: 0,
                    suggested_batch_bytes: 1024 * 1024,
                    max_batch_bytes: 4 * 1024 * 1024,
                    max_inflight_batches: 16,
                }),
            )
            .await
            .unwrap();
            wr.flush().await.unwrap();

            // Batch 1 attempt 1 -> ACK_THROTTLED
            let FrameMsg::Batch(b1_a) = read_frame::<Frame, _>(&mut rd).await.unwrap().msg else {
                panic!("expected first batch");
            };
            write_frame(
                &mut wr,
                &build::batch_ack(77, b1_a.batch_id, ACK_THROTTLED, 100, 0, "busy"),
            )
            .await
            .unwrap();
            wr.flush().await.unwrap();

            // Batch 1 attempt 2 (retried!) -> ACK_ACCEPTED
            let FrameMsg::Batch(b1_b) = read_frame::<Frame, _>(&mut rd).await.unwrap().msg else {
                panic!("expected retried batch");
            };
            assert_eq!(b1_a.batch_id, b1_b.batch_id);
            write_frame(
                &mut wr,
                &build::batch_ack(77, b1_b.batch_id, ACK_ACCEPTED, 0, 0, ""),
            )
            .await
            .unwrap();
            wr.flush().await.unwrap();

            // Batch 2 -> ACK_REJECTED
            let FrameMsg::Batch(b2) = read_frame::<Frame, _>(&mut rd).await.unwrap().msg else {
                panic!("expected second batch");
            };
            write_frame(
                &mut wr,
                &build::batch_ack(77, b2.batch_id, ACK_REJECTED, 0, REJECT_BAD_SCHEMA, "bad"),
            )
            .await
            .unwrap();
            wr.flush().await.unwrap();
        });

        let mut conn = Client::connect(&addr, [1; 16], "host", SIGNAL_BIT_LOGS, vec![])
            .await
            .unwrap();
        let mut stats = AgentRuntimeStats::default();
        let (_tx, mut rx) = watch::channel(false);

        let mut f1 = build::batch(build::BatchArgs {
            session_id: 0,
            batch_id: 1,
            signal: Signal::Logs.as_u8(),
            ts_min_unix_nano: 1,
            ts_max_unix_nano: 1,
            record_count: 1,
            compression: COMPRESSION_ZSTD,
            uncompressed_size: 4,
            payload: vec![1, 2, 3, 4],
        });
        assert!(ship_frame(&mut conn, &mut f1, &mut stats, &mut rx)
            .await
            .unwrap());

        let mut f2 = build::batch(build::BatchArgs {
            session_id: 0,
            batch_id: 2,
            signal: Signal::Logs.as_u8(),
            ts_min_unix_nano: 2,
            ts_max_unix_nano: 2,
            record_count: 1,
            compression: COMPRESSION_ZSTD,
            uncompressed_size: 4,
            payload: vec![5, 6, 7, 8],
        });
        assert!(!ship_frame(&mut conn, &mut f2, &mut stats, &mut rx)
            .await
            .unwrap());

        server.await.unwrap();
    }
}
