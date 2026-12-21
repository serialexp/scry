//! Fan-out core: a decoded batch plus the set of downstream sinks it is offered
//! to.
//!
//! Every inbound path — the foreign HTTP handlers ([`crate::otlp`],
//! [`crate::pyroscope`], [`crate::promwrite`]) and the native wire listener
//! ([`crate::wire`]) — decodes its request into a typed `*Batch` and hands it to
//! [`AppState`], which offers it to every configured [`SinkHandle`] whose signal
//! mask accepts it.
//!
//! Scry delivery requires an ingest acknowledgement before the gateway ACKs
//! an inbound request. Other destinations use independent best-effort queues.

use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::Duration;

use scry_proto::{
    constants::{SIGNAL_BIT_LOGS, SIGNAL_BIT_METRICS, SIGNAL_BIT_PROFILES, SIGNAL_BIT_TRACES},
    generated::{LogsBatch, MetricsBatch, MetricsBatchV2, ProfilesBatch, TracesBatch},
    redaction::{redact_logs_v1, redact_logs_v2, redact_traces_v1, LogsV2RedactionScratch},
    LogsV2DecodeLimits,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};
use tracing::warn;

use crate::metrics::{GatewayMetrics, GatewaySignal, QueueSnapshot, SinkKind};

pub(crate) const DELIVERY_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy)]
pub(crate) struct DeliveryUnavailable;

impl std::fmt::Display for DeliveryUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("scry ingest is unavailable")
    }
}

impl std::error::Error for DeliveryUnavailable {}

pub(crate) fn http_delivery_error(error: anyhow::Error) -> (axum::http::StatusCode, String) {
    if error.is::<DeliveryUnavailable>() {
        return (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            error.to_string(),
        );
    }
    tracing::warn!(%error, "invalid ingest batch");
    (axum::http::StatusCode::BAD_REQUEST, "invalid batch".into())
}

#[derive(Debug)]
pub(crate) enum DeliveryError {
    Unavailable,
    Rejected(String),
}

pub(crate) struct RequiredDelivery {
    pub item: Fanout,
    pub receipt: oneshot::Sender<Result<(), DeliveryError>>,
}

enum SinkQueue {
    BestEffort(mpsc::Sender<Fanout>),
    Required(mpsc::Sender<RequiredDelivery>),
}

impl SinkQueue {
    fn capacity(&self) -> usize {
        match self {
            Self::BestEffort(tx) => tx.capacity(),
            Self::Required(tx) => tx.capacity(),
        }
    }
}

/// Every signal a sink could consume. The scry sink accepts this; the
/// Loki/OpenSearch sinks accept only [`SIGNAL_BIT_LOGS`].
pub const ACCEPT_ALL: u8 =
    SIGNAL_BIT_METRICS | SIGNAL_BIT_LOGS | SIGNAL_BIT_TRACES | SIGNAL_BIT_PROFILES;

/// One canonical logs-v2 payload and the frame metadata derived while mapping it.
/// The payload is already validated and ready for compression by the Scry sink.
#[derive(Debug)]
pub struct CanonicalLogsBatch {
    pub payload: Vec<u8>,
    pub record_count: u32,
    pub ts_min: u64,
    pub ts_max: u64,
}

/// A log batch's shared fan-out representation.
///
/// Every origin provides the v1 compatibility projection consumed by Loki and
/// OpenSearch. Lossless OTLP intake additionally carries canonical logs-v2 bytes
/// for Scry; native-v1 and Loki intake deliberately do not fabricate that fidelity.
#[derive(Debug)]
pub struct LogsFanout {
    pub projection: LogsBatch,
    pub canonical: Option<CanonicalLogsBatch>,
}

impl LogsFanout {
    pub fn v1(projection: LogsBatch) -> Self {
        Self {
            projection,
            canonical: None,
        }
    }
}

/// A decoded batch ready to fan out. `Arc` so every sink shares one copy rather
/// than deep-cloning the payload once per destination.
#[derive(Clone)]
pub enum Fanout {
    Logs(Arc<LogsFanout>),
    Metrics(Arc<MetricsBatch>),
    StructuredMetrics(Arc<MetricsBatchV2>),
    Traces(Arc<TracesBatch>),
    Profiles(Arc<ProfilesBatch>),
}

impl Fanout {
    /// The `SIGNAL_BIT_*` this item belongs to.
    fn signal_bit(&self) -> u8 {
        match self {
            Fanout::Logs(_) => SIGNAL_BIT_LOGS,
            Fanout::Metrics(_) | Fanout::StructuredMetrics(_) => SIGNAL_BIT_METRICS,
            Fanout::Traces(_) => SIGNAL_BIT_TRACES,
            Fanout::Profiles(_) => SIGNAL_BIT_PROFILES,
        }
    }

    pub fn signal(&self) -> GatewaySignal {
        match self {
            Fanout::Logs(_) => GatewaySignal::Logs,
            Fanout::Metrics(_) | Fanout::StructuredMetrics(_) => GatewaySignal::Metrics,
            Fanout::Traces(_) => GatewaySignal::Traces,
            Fanout::Profiles(_) => GatewaySignal::Profiles,
        }
    }
}

/// A handle to one downstream destination: a bounded queue feeding a worker
/// task, the signal mask it accepts, and a dropped-item counter.
pub struct SinkHandle {
    name: String,
    kind: Option<SinkKind>,
    /// OR-combined `SIGNAL_BIT_*` this sink consumes; other signals are skipped
    /// at offer time so e.g. a traces batch never wakes the Loki worker.
    accepts: u8,
    queue: SinkQueue,
    queue_capacity: usize,
    dropped: Arc<AtomicU64>,
    metrics: Option<Arc<GatewayMetrics>>,
}

impl SinkHandle {
    /// Best-effort enqueue: returns immediately. On a full or closed queue the
    /// item is dropped and the per-sink `dropped` counter is bumped (logged on a
    /// sparse cadence so a sustained outage doesn't spam).
    fn enqueue<T>(
        &self,
        tx: &mpsc::Sender<T>,
        item: T,
        signal: GatewaySignal,
    ) -> Result<(), DeliveryUnavailable> {
        match tx.try_send(item) {
            Ok(()) => {
                if let (Some(metrics), Some(kind)) = (&self.metrics, self.kind) {
                    metrics.enqueued(kind, signal);
                }
                Ok(())
            }
            Err(error) => {
                if let (Some(metrics), Some(kind)) = (&self.metrics, self.kind) {
                    match error {
                        mpsc::error::TrySendError::Full(_) => metrics.dropped_full(kind, signal),
                        mpsc::error::TrySendError::Closed(_) => {
                            metrics.dropped_closed(kind, signal)
                        }
                    }
                }
                let n = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
                if n == 1 || n.is_multiple_of(1000) {
                    warn!(sink = %self.name, dropped = n, "sink queue unavailable");
                }
                Err(DeliveryUnavailable)
            }
        }
    }

    /// Total batches dropped at enqueue because the queue was full/closed.
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}

/// Spawn a sink worker over a bounded queue and return its [`SinkHandle`].
///
/// `worker` is handed the queue's receiver and runs until the queue closes
/// (every [`SinkHandle`] dropped). Concrete sinks expose an
/// `async fn run(self, rx)` and are spawned as `spawn_sink(name, mask, cap,
/// |rx| sink.run(rx))`.
pub fn spawn_sink<F, Fut>(name: impl Into<String>, accepts: u8, cap: usize, worker: F) -> SinkHandle
where
    F: FnOnce(mpsc::Receiver<Fanout>) -> Fut,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    spawn_sink_instrumented(name, accepts, cap, None, worker)
}

pub fn spawn_sink_instrumented<F, Fut>(
    name: impl Into<String>,
    accepts: u8,
    cap: usize,
    metrics: Option<Arc<GatewayMetrics>>,
    worker: F,
) -> SinkHandle
where
    F: FnOnce(mpsc::Receiver<Fanout>) -> Fut,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let name = name.into();
    let kind = SinkKind::from_name(&name);
    assert!(
        metrics.is_none() || kind.is_some(),
        "instrumented sinks use a canonical kind name"
    );
    let queue_capacity = cap.max(1);
    let (tx, rx) = mpsc::channel::<Fanout>(queue_capacity);
    let dropped = Arc::new(AtomicU64::new(0));
    tokio::spawn(worker(rx));
    SinkHandle {
        name,
        kind,
        accepts,
        queue: SinkQueue::BestEffort(tx),
        queue_capacity,
        dropped,
        metrics,
    }
}

pub(crate) fn spawn_required_sink<F, Fut>(
    capacity: usize,
    metrics: Option<Arc<GatewayMetrics>>,
    worker: F,
) -> SinkHandle
where
    F: FnOnce(mpsc::Receiver<RequiredDelivery>) -> Fut,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let queue_capacity = capacity.max(1);
    let (tx, rx) = mpsc::channel(queue_capacity);
    tokio::spawn(worker(rx));
    SinkHandle {
        name: "scry".into(),
        kind: Some(SinkKind::Scry),
        accepts: ACCEPT_ALL,
        queue: SinkQueue::Required(tx),
        queue_capacity,
        dropped: Arc::new(AtomicU64::new(0)),
        metrics,
    }
}

/// The fan-out state shared by every inbound path. Cheap to clone (one `Arc`).
#[derive(Clone)]
pub struct AppState {
    sinks: Arc<Vec<SinkHandle>>,
    metrics: Option<Arc<GatewayMetrics>>,
}

impl AppState {
    pub fn new(sinks: Vec<SinkHandle>) -> Self {
        Self {
            sinks: Arc::new(sinks),
            metrics: None,
        }
    }

    pub fn with_metrics(sinks: Vec<SinkHandle>, metrics: Arc<GatewayMetrics>) -> Self {
        Self {
            sinks: Arc::new(sinks),
            metrics: Some(metrics),
        }
    }

    pub fn metrics(&self) -> Option<&Arc<GatewayMetrics>> {
        self.metrics.as_ref()
    }

    /// Offer one item to every sink whose mask accepts its signal. The `Arc` is
    /// cloned per accepting sink (a refcount bump, not a payload copy).
    async fn fan(&self, item: Fanout) -> anyhow::Result<()> {
        let bit = item.signal_bit();
        let signal = item.signal();
        for sink in self.sinks.iter().filter(|s| s.accepts & bit != 0) {
            if let SinkQueue::Required(tx) = &sink.queue {
                let (receipt, result) = oneshot::channel();
                sink.enqueue(
                    tx,
                    RequiredDelivery {
                        item: item.clone(),
                        receipt,
                    },
                    signal,
                )?;
                match timeout(DELIVERY_TIMEOUT, result)
                    .await
                    .map_err(|_| DeliveryUnavailable)?
                    .map_err(|_| DeliveryUnavailable)?
                {
                    Ok(()) => {}
                    Err(DeliveryError::Unavailable) => return Err(DeliveryUnavailable.into()),
                    Err(DeliveryError::Rejected(reason)) => {
                        return Err(anyhow::anyhow!("upstream rejected batch: {reason}"));
                    }
                }
            }
        }
        // Offer to independent destinations only after Scry accepted the batch.
        // An upstream retry otherwise duplicates delivery to those destinations.
        for sink in self.sinks.iter().filter(|s| s.accepts & bit != 0) {
            if let SinkQueue::BestEffort(tx) = &sink.queue {
                let _ = sink.enqueue(tx, item.clone(), signal);
            }
        }
        Ok(())
    }

    pub async fn offer_logs(&self, batch: LogsBatch) -> anyhow::Result<()> {
        self.offer_logs_fanout(LogsFanout::v1(batch)).await
    }

    pub async fn offer_logs_fanout(&self, mut batch: LogsFanout) -> anyhow::Result<()> {
        let record_count = batch
            .canonical
            .as_ref()
            .map(|canonical| u64::from(canonical.record_count))
            .unwrap_or_else(|| {
                batch
                    .projection
                    .streams
                    .iter()
                    .map(|stream| stream.entries.len() as u64)
                    .sum()
            });
        if record_count == 0 {
            return Ok(());
        }

        // This is the single gateway boundary shared by foreign adapters and the
        // native wire. Redact both representations before any sink can observe the
        // batch, so Scry and compatibility sinks cannot diverge.
        let projection = batch
            .projection
            .encode()
            .expect("typed LogsBatch encoding is infallible");
        batch.projection = LogsBatch::decode(&redact_logs_v1(&projection)?)?;
        if let Some(canonical) = &mut batch.canonical {
            let mut scratch = LogsV2RedactionScratch::default();
            canonical.payload = redact_logs_v2(
                &canonical.payload,
                LogsV2DecodeLimits::default(),
                &mut scratch,
            )?
            .into_owned();
        }

        if let Some(metrics) = &self.metrics {
            metrics.add_records(GatewaySignal::Logs, record_count);
        }
        self.fan(Fanout::Logs(Arc::new(batch))).await
    }

    pub async fn offer_metrics(&self, batch: MetricsBatch) -> anyhow::Result<()> {
        if batch.samples.is_empty() {
            return Ok(());
        }
        if let Some(metrics) = &self.metrics {
            metrics.add_records(GatewaySignal::Metrics, batch.samples.len() as u64);
        }
        self.fan(Fanout::Metrics(Arc::new(batch))).await
    }

    pub async fn offer_structured_metrics(&self, batch: MetricsBatchV2) -> anyhow::Result<()> {
        if batch.points.is_empty() {
            return Ok(());
        }
        if let Some(metrics) = &self.metrics {
            metrics.add_records(GatewaySignal::Metrics, batch.points.len() as u64);
        }
        self.fan(Fanout::StructuredMetrics(Arc::new(batch))).await
    }

    pub async fn offer_traces(&self, batch: TracesBatch) -> anyhow::Result<()> {
        if batch.spans.is_empty() {
            return Ok(());
        }
        let span_count = batch.spans.len() as u64;
        let payload = batch
            .encode()
            .expect("typed TracesBatch encoding is infallible");
        let batch = TracesBatch::decode(&redact_traces_v1(&payload)?)?;
        if let Some(metrics) = &self.metrics {
            metrics.add_records(GatewaySignal::Traces, span_count);
        }
        self.fan(Fanout::Traces(Arc::new(batch))).await
    }

    pub async fn offer_profiles(&self, batch: ProfilesBatch) -> anyhow::Result<()> {
        if batch.samples.is_empty() {
            return Ok(());
        }
        if let Some(metrics) = &self.metrics {
            metrics.add_records(GatewaySignal::Profiles, batch.samples.len() as u64);
        }
        self.fan(Fanout::Profiles(Arc::new(batch))).await
    }

    /// The configured sinks (for startup logging / introspection).
    pub fn sinks(&self) -> &[SinkHandle] {
        &self.sinks
    }

    pub fn queue_snapshots(&self) -> Vec<QueueSnapshot> {
        self.sinks
            .iter()
            .filter_map(|sink| {
                Some(QueueSnapshot {
                    kind: sink.kind?,
                    depth: sink.queue_capacity.saturating_sub(sink.queue.capacity()),
                    capacity: sink.queue_capacity,
                })
            })
            .collect()
    }
}
