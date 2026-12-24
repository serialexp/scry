//! How long queries take when every object-store request is slow.
//!
//! Builds metrics blocks with many row groups, and many small traces blocks, in
//! memory, then runs the web UI's kinds of query against them through a store that delays each GET, and
//! prints time, requests and bytes per query: once with nothing cached, and
//! once more with whatever the first run left behind. Then how much memory the
//! process used for both at its peak, on top of what it had before.
//!
//! ```text
//! cargo run --release -p scry-query --example scan_latency -- [--latency-ms 100] [--blocks 6]
//! ```

use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use clap::Parser;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as OsResult,
};
use scry_block::{BlockBuilder, BlockBuilderConfig, MetricsBlockBuilder, TracesBlockBuilder};
use scry_catalog::Catalog;
use scry_objstore::PooledStore;
use scry_proto::streaming::{DecodedSpan, MetricsAppender, TracesAppender};
use scry_query::{
    list_metrics_candidates, list_traces_candidates, register_metrics_table_from_candidates,
    register_traces_table_from_candidates, FooterCache, PostingsCache, Query,
};
use uuid::Uuid;

#[derive(Parser)]
struct Args {
    /// Delay before each GET is answered.
    #[arg(long, default_value_t = 100)]
    latency_ms: u64,
    /// Transfer rate of each GET.
    #[arg(long, default_value_t = 50)]
    mib_per_sec: u64,
    #[arg(long, default_value_t = 6)]
    blocks: u64,
    #[arg(long, default_value_t = 2000)]
    series: u64,
    /// Samples per series in each block.
    #[arg(long, default_value_t = 1000)]
    points: u64,
    #[arg(long, default_value_t = 50_000)]
    row_group_rows: usize,
    #[arg(long, default_value_t = 60)]
    trace_blocks: u64,
    /// Spans in each traces block.
    #[arg(long, default_value_t = 20_000)]
    spans: u64,
    /// CPUs the queries may use, as in production.
    #[arg(long, default_value_t = 2)]
    partitions: usize,
}

#[derive(Debug)]
struct SlowStore {
    inner: InMemory,
    latency: Duration,
    bytes_per_sec: u64,
    gets: AtomicU64,
    bytes: AtomicU64,
}

impl std::fmt::Display for SlowStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SlowStore")
    }
}

#[async_trait]
impl ObjectStore for SlowStore {
    async fn put_opts(&self, l: &Path, p: PutPayload, o: PutOptions) -> OsResult<PutResult> {
        self.inner.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(
        &self,
        l: &Path,
        o: PutMultipartOptions,
    ) -> OsResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &Path, o: GetOptions) -> OsResult<GetResult> {
        let result = self.inner.get_opts(l, o).await?;
        let bytes = result.range.end - result.range.start;
        self.gets.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
        let transfer = Duration::from_secs_f64(bytes as f64 / self.bytes_per_sec as f64);
        tokio::time::sleep(self.latency + transfer).await;
        Ok(result)
    }
    async fn get_ranges(&self, l: &Path, ranges: &[Range<u64>]) -> OsResult<Vec<Bytes>> {
        self.inner.get_ranges(l, ranges).await
    }
    fn delete_stream(
        &self,
        l: BoxStream<'static, OsResult<Path>>,
    ) -> BoxStream<'static, OsResult<Path>> {
        self.inner.delete_stream(l)
    }
    fn list(&self, p: Option<&Path>) -> BoxStream<'static, OsResult<ObjectMeta>> {
        self.inner.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> OsResult<ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, a: &Path, b: &Path, o: CopyOptions) -> OsResult<()> {
        self.inner.copy_opts(a, b, o).await
    }
}

const STEP: u64 = 15_000_000_000;
const START: u64 = 1_700_000_000_000_000_000;

fn block(args: &Args, index: u64) -> MetricsBlockBuilder {
    let mut block = MetricsBlockBuilder::new(
        Uuid::now_v7(),
        BlockBuilderConfig {
            row_group_size: args.row_group_rows,
            max_rows: u64::MAX,
            target_bytes: u64::MAX,
            ..BlockBuilderConfig::default()
        },
    );
    let first = START + index * args.points * STEP;
    for series in 0..args.series {
        // Fingerprints are hashes, so the series of a metric are spread out.
        let fp = (series + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let label = |k: &str, v: String| (k.as_bytes().to_vec(), v.into_bytes());
        block.observe_series(
            fp,
            1,
            vec![
                label("__name__", format!("metric_{}", series / 40)),
                label("node", format!("node_{}", series % 10)),
                label("series", format!("{series}")),
            ],
        );
        let mut noise = fp;
        for point in 0..args.points {
            noise ^= noise << 13;
            noise ^= noise >> 7;
            noise ^= noise << 17;
            block.append_sample(fp, first + point * STEP + noise % 1000, noise as f64);
        }
    }
    block
}

/// Spans in traces of ten, one in fifty of the service `rare`, and the id of
/// the last trace.
fn trace_block(args: &Args, index: u64) -> (TracesBlockBuilder, [u8; 16]) {
    let config = BlockBuilderConfig {
        max_rows: u64::MAX,
        target_bytes: u64::MAX,
        ..BlockBuilderConfig::default()
    };
    let mut block = TracesBlockBuilder::new(Uuid::now_v7(), config);
    let mut noise = (index + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut next = || {
        noise ^= noise << 13;
        noise ^= noise >> 7;
        noise ^= noise << 17;
        noise
    };
    let label = |k: &str, v: &str| (k.as_bytes().to_vec(), v.as_bytes().to_vec());
    let resources = ["common", "rare"].map(|name| [label("service.name", name)]);
    let mut id = [0; 16];
    for span in 0..args.spans {
        if span % 10 == 0 {
            id = (u128::from(next()) << 64 | u128::from(next())).to_be_bytes();
        }
        let start = START + span * 1_000_000;
        block.append_span(&DecodedSpan {
            trace_id: &id,
            span_id: &next().to_be_bytes(),
            parent_span_id: None,
            resource_labels: &resources[usize::from(next() % 50 == 0)],
            scope_name: b"",
            scope_version: b"",
            name: b"operation",
            kind: 1,
            start_unix_nano: start,
            end_unix_nano: start + next() % 1_000_000_000,
            status_code: 0,
            status_message: b"",
            attributes: &[label("request", &format!("{:x}{:x}", next(), next()))],
            events: &[],
            links: &[],
        });
    }
    (block, id)
}

/// Resident memory now and at its peak since the last call, in MiB.
fn memory() -> Result<(u64, u64)> {
    let status = std::fs::read_to_string("/proc/self/status")?;
    let field = |name: &str| -> Result<u64> {
        let line = status.lines().find_map(|line| line.strip_prefix(name));
        let kib = line.and_then(|line| line.split_whitespace().next());
        Ok(kib.context("no such field")?.parse::<u64>()? >> 10)
    };
    let memory = (field("VmRSS:")?, field("VmHWM:")?);
    std::fs::write("/proc/self/clear_refs", "5")?;
    Ok(memory)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let slow = Arc::new(SlowStore {
        inner: InMemory::new(),
        latency: Duration::from_millis(args.latency_ms),
        bytes_per_sec: args.mib_per_sec * 1024 * 1024,
        gets: AtomicU64::new(0),
        bytes: AtomicU64::new(0),
    });
    let dir = tempfile::tempdir()?;
    let catalog = Catalog::open(&dir.path().join("catalog.sqlite"), "bench")?;
    let mut stored = 0;
    for index in 0..args.blocks {
        let meta = block(&args, index)
            .finish_and_upload(&slow.inner)
            .await?
            .context("empty block")?;
        stored += meta.byte_size;
        catalog.insert_block(&meta)?;
    }
    let mut stored_traces = 0;
    let mut trace = None;
    for index in 0..args.trace_blocks {
        let (block, id) = trace_block(&args, index);
        let meta = block
            .finish_and_upload(&slow.inner)
            .await?
            .context("empty block")?;
        stored_traces += meta.byte_size;
        catalog.insert_block(&meta)?;
        trace = Some(id);
    }
    println!(
        "{} metrics blocks of {} rows, {} MiB in all; {} traces blocks of {} spans, {} MiB in \
         all; {} ms per GET",
        args.blocks,
        args.series * args.points,
        stored >> 20,
        args.trace_blocks,
        args.spans,
        stored_traces >> 20,
        args.latency_ms
    );

    let chart = "SELECT CAST(date_bin(INTERVAL '5 minutes', to_timestamp_nanos(ts_unix_nano)) \
                 AS BIGINT) AS b, series_fingerprint AS fp, avg(value) AS v FROM metrics \
                 WHERE point IS NULL GROUP BY fp, b ORDER BY b";
    let legend = "SELECT labels['series'] AS s, count(*) FROM metrics GROUP BY s";
    let count = "SELECT count(*) FROM metrics";
    let spans = "SELECT * FROM traces";
    let slowest = "SELECT trace_id, MAX(end_unix_nano) - MIN(start_unix_nano) AS duration \
                   FROM traces GROUP BY trace_id ORDER BY duration DESC LIMIT 100";
    let end = START + args.blocks * args.points * STEP;
    let recent = Some(end - args.points * STEP / 4);
    println!(
        "{:<34} {:>8} {:>6} {:>8}   {:>8} {:>6} {:>8}   {:>8}",
        "query", "cold ms", "GETs", "KiB", "warm ms", "GETs", "KiB", "peak MiB"
    );
    for (name, matcher, ts_min, with_labels, sql) in [
        ("one series", Some(("series", "123")), None, false, chart),
        (
            "one metric (40 series)",
            Some(("__name__", "metric_7")),
            None,
            false,
            chart,
        ),
        (
            "one metric, recent",
            Some(("__name__", "metric_7")),
            recent,
            false,
            chart,
        ),
        (
            "one metric, legend",
            Some(("__name__", "metric_7")),
            None,
            true,
            legend,
        ),
        (
            "one node (200 series)",
            Some(("node", "node_3")),
            None,
            false,
            chart,
        ),
        ("everything, recent", None, recent, false, chart),
        ("count everything", None, None, false, count),
        ("traces: one by id", None, None, false, spans),
        (
            "traces: slowest, rare service",
            Some(("service.name", "rare")),
            None,
            false,
            slowest,
        ),
        ("traces: slowest", None, None, false, slowest),
    ] {
        let traces = name.starts_with("traces");
        let query = Query {
            matchers: matcher
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ts_min,
            with_labels,
            trace_id: trace.filter(|_| sql == spans),
            ..Query::default()
        };
        let postings = PostingsCache::with_budget_bytes(256 << 20);
        let config = SessionConfig::new()
            .with_target_partitions(args.partitions)
            .with_extension(Arc::new(FooterCache::default()));
        let mut line = format!("{name:<34}");
        let mut answers = Vec::new();
        let (before, _) = memory()?;
        for _ in 0..2 {
            slow.gets.store(0, Ordering::Relaxed);
            slow.bytes.store(0, Ordering::Relaxed);
            let started = Instant::now();
            let ctx = SessionContext::new_with_config(config.clone());
            let store = Arc::new(PooledStore::new(slow.clone()));
            if traces {
                let blocks = list_traces_candidates(&catalog, &query)?;
                register_traces_table_from_candidates(&ctx, blocks, store, None, &query).await?;
            } else {
                let blocks = list_metrics_candidates(&catalog, &query)?;
                register_metrics_table_from_candidates(
                    &ctx,
                    blocks,
                    store,
                    Some(&postings),
                    &query,
                )
                .await?;
            }
            let batches = ctx.sql(sql).await?.collect().await?;
            answers.push(batches.iter().map(|b| b.num_rows()).sum::<usize>());
            line += &format!(
                " {:>8} {:>6} {:>8}  ",
                started.elapsed().as_millis(),
                slow.gets.load(Ordering::Relaxed),
                slow.bytes.load(Ordering::Relaxed) >> 10
            );
        }
        anyhow::ensure!(answers[0] == answers[1], "answers differ between runs");
        let (_, peak) = memory()?;
        println!(
            "{line} {:>8}   ({} rows)",
            peak.saturating_sub(before),
            answers[0]
        );
    }
    Ok(())
}
