//! Merge memory measurement: the admission estimate against what a merge
//! actually allocates, on production-shaped metrics or logs blocks.
//!
//! Admission charges every merge an itemised estimate ([`MergeEstimate`]) and
//! refuses one that does not fit the non-DataFusion budget. On gothab (2026-12)
//! that refused ~99% of metrics merges, with estimates of 280-820 MiB, while
//! the whole compactor pod's working set peaked under 400 MiB once merges were
//! admitted. This harness tells whether the estimate is accurate, and which
//! component is not.
//!
//! The blocks mimic Prometheus remote-write ingest: every row carries its full
//! descriptor, with all series labels as resource attributes, and the main
//! parquet is written without dictionaries.
//!
//! Run deliberately, in release, on a quiet machine:
//!
//! ```text
//! cargo test --release -p scry-compact --test merge_memory -- --ignored --nocapture
//! ```
//!
//! Logs blocks mimic request logs: most of a body is random identifiers, which
//! is what fills a gothab block's body bloom with ~140,000 distinct trigrams.
//!
//! Environment knobs (defaults approximate a gothab L0 metrics block):
//! `SIGNAL` `metrics` or `logs` (`metrics`), `ROWS` rows per L0 block (148000), `SERIES` distinct series per block
//! (6000), `LABELS` resource labels per series (12), `INPUTS` fan-in (8),
//! `LEVELS` how many merge levels to measure (2: L0->L1, then L1->L2 over
//! `INPUTS` L1 blocks), `ENVELOPE_MIB` compaction envelope (8192),
//! `GET_LATENCY_MS` delay added to every read request (0; about 20 for a remote
//! object store), which shows what a merge's number of requests costs.
//!
//! Peaks are jemalloc's `stats.allocated`, sampled every millisecond on a
//! separate thread, above the level just before the merge started. A sampled
//! peak can miss a sub-millisecond spike, so it is a lower bound.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::{
    local::LocalFileSystem, path::Path, CopyOptions, GetOptions, GetResult, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, Result as StoreResult,
};
use scry_block::{BlockBuilder, BlockBuilderConfig, LogsBlockBuilder, MetricsBlockBuilder};
use scry_catalog::Catalog;
use scry_compact::{
    compact_partition, estimate_merge, plan_catalog, CompactConfig, CompactResources,
    PartitionOutcome, ResourceConfig,
};
use scry_proto::generated::{
    DoubleValueV2Input, LabelPair, MetricDescriptorV2, MetricNumberV2, MetricNumberV2Value,
    MetricPointV2, MetricPointV2Value, ScalarPointV2Input,
};
use scry_proto::streaming::LogsAppender;
use scry_proto::streaming_v2::MetricsV2Appender;
use tempfile::TempDir;
use tikv_jemalloc_ctl::{epoch, stats};
use uuid::Uuid;

#[global_allocator]
static ALLOCATOR: scry_alloc::Jemalloc = scry_alloc::Jemalloc;

const MIB: f64 = 1024.0 * 1024.0;
const BUCKET: &str = "merge-memory";

fn env_or(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn allocated() -> u64 {
    epoch::advance().expect("advance jemalloc epoch");
    stats::allocated::read().expect("read jemalloc allocated") as u64
}

/// Counts read requests, and delays each one like a remote object store would.
#[derive(Debug)]
struct RemoteReads {
    inner: LocalFileSystem,
    latency: Duration,
    gets: AtomicU64,
}

impl std::fmt::Display for RemoteReads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RemoteReads")
    }
}

#[async_trait]
impl ObjectStore for RemoteReads {
    async fn put_opts(&self, p: &Path, v: PutPayload, o: PutOptions) -> StoreResult<PutResult> {
        self.inner.put_opts(p, v, o).await
    }

    async fn put_multipart_opts(
        &self,
        p: &Path,
        o: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }

    async fn get_opts(&self, p: &Path, o: GetOptions) -> StoreResult<GetResult> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        if !self.latency.is_zero() {
            tokio::time::sleep(self.latency).await;
        }
        self.inner.get_opts(p, o).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, o: CopyOptions) -> StoreResult<()> {
        self.inner.copy_opts(from, to, o).await
    }
}

/// Samples jemalloc's live allocation every millisecond and keeps the max.
struct PeakSampler {
    peak: Arc<AtomicU64>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl PeakSampler {
    fn start() -> Self {
        let peak = Arc::new(AtomicU64::new(allocated()));
        let stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let (peak, stop) = (peak.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    peak.fetch_max(allocated(), Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(1));
                }
            })
        };
        Self {
            peak,
            stop,
            thread: Some(thread),
        }
    }

    fn finish(mut self) -> u64 {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.take().unwrap().join().unwrap();
        self.peak.load(Ordering::Relaxed).max(allocated())
    }
}

/// A Kubernetes-flavoured label set: the long, unique-per-container values
/// (`id`, `image`, `pod`) are what make undictionaried rows expensive.
fn series_labels(series: usize, labels: usize) -> Vec<LabelPair> {
    let pod = format!("gothab-worker-{:08x}-{:05x}", series / 40, series % 40);
    let candidates = [
        ("container", format!("worker-{}", series % 7)),
        (
            "id",
            format!(
                "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod{:032x}.slice/\
                 cri-containerd-{:064x}.scope",
                series / 40,
                series
            ),
        ),
        (
            "image",
            format!(
                "docker.io/serialexp/gothab-worker@sha256:{:064x}",
                series % 13
            ),
        ),
        (
            "instance",
            format!("10.42.{}.{}:10250", series % 2, series % 250),
        ),
        ("job", "kubernetes-nodes-cadvisor".to_string()),
        ("name", format!("{:064x}", series)),
        ("namespace", format!("ns-{}", series % 5)),
        ("node", format!("app-{}", series % 2 + 1)),
        ("pod", pod),
        ("cpu", format!("cpu{}", series % 12)),
        ("device", format!("/dev/nvme{}n1", series % 3)),
        ("interface", format!("eth{}", series % 2)),
        ("le", format!("{}", (series % 11) as f64 * 0.25)),
        ("quantile", format!("0.{}", series % 10)),
    ];
    let mut out: Vec<LabelPair> = candidates
        .into_iter()
        .take(labels)
        .map(|(key, value)| LabelPair {
            key: key.into(),
            value,
        })
        .collect();
    out.sort_by(|a, b| a.key.cmp(&b.key));
    out
}

const METRIC_NAMES: [&str; 6] = [
    "container_memory_working_set_bytes",
    "container_cpu_usage_seconds_total",
    "container_network_receive_bytes_total",
    "container_fs_reads_bytes_total",
    "kube_pod_container_status_restarts_total",
    "node_filesystem_avail_bytes",
];

async fn build_l0(
    store: &Arc<dyn ObjectStore>,
    catalog: &Catalog,
    writer: Uuid,
    block: usize,
    rows: usize,
    series: usize,
    labels: usize,
) {
    let mut builder = MetricsBlockBuilder::new(writer, BlockBuilderConfig::default());
    builder.begin_batch().unwrap();
    for s in 0..series {
        builder
            .descriptor(&MetricDescriptorV2 {
                id: s as u32,
                name: METRIC_NAMES[s % METRIC_NAMES.len()].into(),
                description: String::new(),
                unit: String::new(),
                metric_kind: 1,
                temporality: 2,
                monotonic: 1,
                resource_attrs: series_labels(s, labels),
                scope_name: String::new(),
                scope_version: String::new(),
                scope_attrs: vec![],
            })
            .unwrap();
    }
    let base_ts = 1_797_000_000_000_000_000u64 + block as u64 * 60_000_000_000;
    for row in 0..rows {
        let s = row % series;
        let ts = base_ts + (row / series) as u64 * 15_000_000_000;
        builder
            .point(&MetricPointV2 {
                value: MetricPointV2Value::ScalarPointV2(
                    ScalarPointV2Input {
                        descriptor_id: s as u32,
                        start_unix_nano: 0,
                        ts_unix_nano: ts,
                        flags: 0,
                        attributes: vec![],
                        exemplars: vec![],
                        number: MetricNumberV2 {
                            value: MetricNumberV2Value::DoubleValueV2(
                                DoubleValueV2Input {
                                    value: (row * 31 % 977) as f64,
                                }
                                .into(),
                            ),
                        },
                    }
                    .into(),
                ),
            })
            .unwrap();
    }
    let meta = builder
        .finish_and_upload(store.as_ref())
        .await
        .unwrap()
        .expect("block uploaded");
    catalog.insert_block(&meta).unwrap();
}

async fn build_l0_logs(
    store: &Arc<dyn ObjectStore>,
    catalog: &Catalog,
    writer: Uuid,
    block: usize,
    rows: usize,
    streams: usize,
    labels: usize,
) {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut state = 0x9e37_79b9_7f4a_7c15u64 ^ (block as u64 + 1);
    let mut builder = LogsBlockBuilder::new(writer, BlockBuilderConfig::default());
    for s in 0..streams {
        let labels = series_labels(s, labels)
            .into_iter()
            .map(|l| (l.key.as_bytes().to_vec(), l.value.into_bytes()))
            .collect();
        builder.observe_stream(s as u64 + 1, labels);
    }
    let base_ts = 1_797_000_000_000_000_000u64 + block as u64 * 60_000_000_000;
    for row in 0..rows {
        let mut body =
            format!("method=GET path=/api/v1/repos status=200 row={row} id=").into_bytes();
        for _ in 0..200 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            body.push(ALPHABET[(state >> 58) as usize]);
        }
        builder.append_entry(
            (row % streams) as u64 + 1,
            base_ts + row as u64 * 1_000_000,
            9,
            body,
            vec![],
        );
    }
    let meta = builder
        .finish_and_upload(store.as_ref())
        .await
        .unwrap()
        .expect("block uploaded");
    catalog.insert_block(&meta).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "memory measurement; run deliberately in release"]
async fn merge_memory_against_estimate() {
    let signal = std::env::var("SIGNAL").unwrap_or_else(|_| "metrics".into());
    let rows = env_or("ROWS", 148_000);
    let series = env_or("SERIES", 6_000);
    let labels = env_or("LABELS", 12);
    let inputs = env_or("INPUTS", 8);
    let levels = env_or("LEVELS", 2).max(1);
    let envelope = env_or("ENVELOPE_MIB", 8192) as u64 * 1024 * 1024;

    let tmp = TempDir::new().unwrap();
    std::fs::create_dir_all(tmp.path().join("bucket")).unwrap();
    let reads = Arc::new(RemoteReads {
        inner: LocalFileSystem::new_with_prefix(tmp.path().join("bucket")).unwrap(),
        latency: Duration::from_millis(env_or("GET_LATENCY_MS", 0) as u64),
        gets: AtomicU64::new(0),
    });
    let store: Arc<dyn ObjectStore> = reads.clone();
    let catalog = Catalog::open(&tmp.path().join("catalog.sqlite"), BUCKET).unwrap();
    let writer = Uuid::now_v7();

    // Enough L0 blocks for `levels` full levels of fan-in.
    let l0_blocks = inputs.pow(levels as u32 - 1) * inputs;
    eprintln!("building {l0_blocks} L0 blocks: {rows} rows, {series} series, {labels} labels each");
    for block in 0..l0_blocks {
        match signal.as_str() {
            "metrics" => build_l0(&store, &catalog, writer, block, rows, series, labels).await,
            "logs" => build_l0_logs(&store, &catalog, writer, block, rows, series, labels).await,
            other => panic!("SIGNAL must be metrics or logs, not {other}"),
        }
    }
    let sample = catalog.list_blocks().unwrap();
    let l0_bytes: u64 = sample.iter().map(|e| e.meta.byte_size).sum();
    eprintln!(
        "L0 average: {:.2} MiB on disk, {} rows",
        l0_bytes as f64 / sample.len() as f64 / MIB,
        rows
    );

    let catalog = Arc::new(std::sync::Mutex::new(catalog));
    let mut config = ResourceConfig::from_envelope(envelope);
    config.spill_dir = Some(tmp.path().join("spill"));
    let resources = CompactResources::new(config).unwrap();
    let policy = CompactConfig {
        fanout: inputs,
        signal_filter: Some(signal.clone()),
        ..CompactConfig::default()
    };

    eprintln!(
        "\n{:<7} {:>10} {:>10} {:>10} {:>7} {:>8} {:>6}  breakdown",
        "merge", "estimate", "measured", "out MiB", "ratio", "seconds", "gets"
    );
    loop {
        let plans = plan_catalog(&catalog.lock().unwrap(), &policy)
            .unwrap()
            .merges;
        let Some(plan) = plans.into_iter().next() else {
            break;
        };
        let level = plan.input_level;
        let estimate = estimate_merge(
            &store,
            &signal,
            &plan.inputs,
            &BlockBuilderConfig::default(),
            &resources,
        )
        .await
        .unwrap();
        let before = allocated();
        let gets_before = reads.gets.load(Ordering::Relaxed);
        let started = Instant::now();
        let sampler = PeakSampler::start();
        let outcome = compact_partition(
            &plan,
            store.clone(),
            &catalog,
            BUCKET,
            writer,
            &policy,
            &BlockBuilderConfig::default(),
            &scry_block::AlwaysValid,
            &scry_block::NoopSink,
            &resources,
        )
        .await
        .unwrap_or_else(|error| panic!("{error:#}"));
        let elapsed = started.elapsed();
        let peak = sampler.finish().saturating_sub(before);
        let bytes_out = match outcome {
            PartitionOutcome::Merged { bytes_out, .. } => bytes_out,
            PartitionOutcome::Aborted => panic!("merge aborted"),
        };
        eprintln!(
            "L{}->L{:<2} {:>9.1}M {:>9.1}M {:>10.2} {:>6.1}x {:>8.2} {:>6}  {estimate}",
            level,
            level + 1,
            estimate.total() as f64 / MIB,
            peak as f64 / MIB,
            bytes_out as f64 / MIB,
            estimate.total() as f64 / peak.max(1) as f64,
            elapsed.as_secs_f64(),
            reads.gets.load(Ordering::Relaxed) - gets_before,
        );
        if level + 1 >= levels as u32 {
            // Only one merge at the top measured level exists; stop there.
            let remaining = catalog
                .lock()
                .unwrap()
                .list_blocks()
                .unwrap()
                .iter()
                .filter(|e| e.level == level)
                .count();
            if remaining < inputs {
                break;
            }
        }
    }
}
