//! Reading the rows of blocks: always the right ones, in few requests.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use datafusion::arrow::array::AsArray;
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{Float64Type, UInt64Type};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as OsResult,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use scry_block::{
    block_path, BlockBuilder, BlockBuilderConfig, BlockMeta, MetricsBlockBuilder,
    TracesBlockBuilder,
};
use scry_catalog::{Catalog, CatalogEntry};
use scry_proto::streaming::{DecodedSpan, MetricsAppender, TracesAppender};
use scry_query::{
    list_metrics_candidates, list_traces_candidates, register_metrics_table_from_candidates,
    register_traces_table_from_candidates, FooterCache, PostingsCache, Query,
};
use tempfile::TempDir;
use uuid::Uuid;

/// Counts the reads of data files, and those under way at a time.
#[derive(Debug, Default)]
struct CountingStore {
    inner: InMemory,
    reads: Mutex<Vec<Path>>,
    bytes: AtomicUsize,
    in_flight: AtomicUsize,
    peak: AtomicUsize,
}

impl CountingStore {
    fn take_reads(&self) -> usize {
        std::mem::take(&mut *self.reads.lock().unwrap()).len()
    }
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingStore")
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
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
        if !l.as_ref().ends_with(".postings.parquet") {
            self.reads.lock().unwrap().push(l.clone());
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(now, Ordering::SeqCst);
            // Let every read that can start now do so before this one ends.
            for _ in 0..200 {
                tokio::task::yield_now().await;
            }
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
        }
        let result = self.inner.get_opts(l, o).await?;
        let length = (result.range.end - result.range.start) as usize;
        self.bytes.fetch_add(length, Ordering::SeqCst);
        Ok(result)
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

    async fn copy_opts(&self, from: &Path, to: &Path, o: CopyOptions) -> OsResult<()> {
        self.inner.copy_opts(from, to, o).await
    }
}

fn labels(pairs: &[(&str, &str)]) -> Vec<(Vec<u8>, Vec<u8>)> {
    pairs
        .iter()
        .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
        .collect()
}

/// A repeatable source of numbers without a pattern.
struct Noise(u64);

impl Noise {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % limit
    }
}

/// Write a block again, cut up into this many rows per row group and page.
async fn recut(store: &dyn ObjectStore, meta: &mut BlockMeta, group: usize, page: usize) {
    let path = Path::from(block_path(
        &meta.signal,
        meta.ts_min_unix_nano,
        meta.writer_id,
        meta.uuid,
        "parquet",
    ));
    let old: Bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(old).unwrap();
    let schema = reader.schema().clone();
    let rows: Vec<_> = reader.build().unwrap().map(Result::unwrap).collect();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(group))
        .set_data_page_row_count_limit(page)
        .set_write_batch_size(page)
        .build();
    let mut new = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut new, schema.clone(), Some(props)).unwrap();
    writer
        .write(&concat_batches(&schema, &rows).unwrap())
        .unwrap();
    writer.close().unwrap();
    meta.byte_size = new.len() as u64;
    store.put(&path, new.into()).await.unwrap();
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Sample {
    series: u64,
    ts: u64,
    value: f64,
}

const SERIES: u64 = 60;

/// Fingerprints cover the whole range, so that half are negative if misread.
fn fingerprint(series: u64) -> u64 {
    (series + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

struct Fixture {
    store: Arc<CountingStore>,
    blocks: Vec<CatalogEntry>,
    samples: Vec<Sample>,
}

/// Blocks cut up as asked, in `(row group, page)` rows, of consecutive times.
/// Even series are in the group `even`; the last is in the first block only.
async fn fixture(cuts: &[(usize, usize)], points: u64) -> Fixture {
    let store = Arc::new(CountingStore::default());
    let tmp = TempDir::new().unwrap();
    let catalog = Catalog::open(&tmp.path().join("cat.sqlite"), "test").unwrap();
    let mut noise = Noise(7);
    let mut samples = Vec::new();
    for (index, &(group, page)) in cuts.iter().enumerate() {
        let mut block = MetricsBlockBuilder::new(Uuid::now_v7(), BlockBuilderConfig::default());
        for series in 0..SERIES {
            if series == SERIES - 1 && index > 0 {
                continue;
            }
            let fp = fingerprint(series);
            let parity = if series % 2 == 0 { "even" } else { "odd" };
            let name = series.to_string();
            block.observe_series(fp, 1, labels(&[("series", &name), ("group", parity)]));
            for point in 0..points {
                let ts = 1_000 + (index as u64 * points + point) * 10 + noise.below(10);
                let value = noise.below(100) as f64;
                block.append_sample(fp, ts, value);
                samples.push(Sample { series, ts, value });
            }
        }
        let mut meta = block
            .finish_and_upload(&store.inner)
            .await
            .unwrap()
            .unwrap();
        recut(&store.inner, &mut meta, group, page).await;
        catalog.insert_block(&meta).unwrap();
    }
    let blocks = list_metrics_candidates(&catalog, &Query::default()).unwrap();
    assert_eq!(blocks.len(), cuts.len());
    Fixture {
        store,
        blocks,
        samples,
    }
}

impl Fixture {
    async fn session(
        &self,
        config: &SessionConfig,
        postings: &PostingsCache,
        query: &Query,
    ) -> SessionContext {
        let ctx = SessionContext::new_with_config(config.clone());
        register_metrics_table_from_candidates(
            &ctx,
            self.blocks.clone(),
            self.store.clone(),
            Some(postings),
            query,
        )
        .await
        .unwrap();
        ctx
    }

    /// Run a query that selects fingerprints, times and values.
    async fn rows(&self, ctx: &SessionContext, sql: &str) -> Vec<(u64, u64, f64)> {
        let mut rows = Vec::new();
        for batch in ctx.sql(sql).await.unwrap().collect().await.unwrap() {
            let fps = batch.column(0).as_primitive::<UInt64Type>();
            let times = batch.column(1).as_primitive::<UInt64Type>();
            let values = batch.column(2).as_primitive::<Float64Type>();
            rows.extend(
                (0..batch.num_rows()).map(|i| (fps.value(i), times.value(i), values.value(i))),
            );
        }
        rows
    }
}

#[tokio::test]
async fn finds_exactly_the_wanted_rows_however_a_block_is_cut_up() {
    let points = 20;
    let cuts = [
        (1_000_000, 1_000_000),
        (1_000_000, 7),
        (333, 10),
        (41, 41),
        (5, 3),
    ];
    let data = fixture(&cuts, points).await;
    let end = 1_000 + cuts.len() as u64 * points * 10;
    let mut noise = Noise(11);

    let matchers = [
        None,
        Some(("series", "3")),
        Some(("series", "59")),
        // More values than DataFusion prunes by.
        Some(("group", "even")),
    ];
    for round in 0..80 {
        let matcher = matchers[round % matchers.len()];
        let start = 1_000 + noise.below(end - 1_000);
        let ts_min = (noise.below(3) > 0).then_some(start);
        let ts_max = (noise.below(3) > 0).then(|| start + noise.below(end));
        let above = (noise.below(3) == 0).then(|| noise.below(100) as f64);
        let query = Query {
            matchers: matcher
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ts_min,
            ts_max,
            ..Query::default()
        };
        let mut expected: Vec<_> = data
            .samples
            .iter()
            .filter(|sample| match matcher {
                None => true,
                Some(("group", _)) => sample.series % 2 == 0,
                Some((_, series)) => sample.series.to_string() == series,
            })
            .filter(|sample| ts_min.is_none_or(|min| sample.ts >= min))
            .filter(|sample| ts_max.is_none_or(|max| sample.ts <= max))
            .filter(|sample| above.is_none_or(|above| sample.value > above))
            .map(|sample| (sample.ts, fingerprint(sample.series), sample.value))
            .collect();
        expected.sort_by(|a, b| a.partial_cmp(b).unwrap());

        // Batches smaller and larger than pages, and blocks read whole or in
        // several parts at once.
        let mut config = SessionConfig::new()
            .with_batch_size([4, 64, 8192][noise.below(3) as usize])
            .with_target_partitions(1 + noise.below(4) as usize)
            .with_repartition_file_min_size(noise.below(2) as usize * 1_000_000);
        if noise.below(2) == 0 {
            config = config.with_extension(Arc::new(FooterCache::with_budget_bytes(
                [0, 1 << 20][noise.below(2) as usize],
            )));
        }
        let postings = PostingsCache::with_budget_bytes(1 << 20);
        let ctx = data.session(&config, &postings, &query).await;
        let filter = above.map_or(String::new(), |above| format!("WHERE value > {above:?}"));
        let context = format!("round {round}: {query:?} {filter}");

        let select = "SELECT series_fingerprint, ts_unix_nano, value FROM metrics";
        for order in ["", "ORDER BY ts_unix_nano, series_fingerprint, value"] {
            // The second time from the footer cache, if there is one.
            let mut rows: Vec<_> = data
                .rows(&ctx, &format!("{select} {filter} {order}"))
                .await
                .into_iter()
                .map(|(fp, ts, value)| (ts, fp, value))
                .collect();
            if order.is_empty() {
                rows.sort_by(|a, b| a.partial_cmp(b).unwrap());
            }
            assert_eq!(rows, expected, "{context} {order}");
        }

        let limit = 1 + noise.below(50) as usize;
        let some = data
            .rows(&ctx, &format!("{select} {filter} LIMIT {limit}"))
            .await;
        assert_eq!(some.len(), limit.min(expected.len()), "{context}");
        assert!(some
            .iter()
            .all(|&(fp, ts, value)| expected.contains(&(ts, fp, value))));

        let latest = data
            .rows(
                &ctx,
                &format!("{select} {filter} ORDER BY ts_unix_nano DESC LIMIT {limit}"),
            )
            .await;
        let times: Vec<_> = latest.iter().map(|&(_, ts, _)| ts).collect();
        let expected: Vec<_> = expected.iter().rev().take(limit).map(|row| row.0).collect();
        assert_eq!(times, expected, "{context}");
    }
}

/// Although filters read one column after the other, for each row group.
#[tokio::test]
async fn a_block_is_read_in_one_request_and_its_footer_once() {
    let data = fixture(&[(600, 20), (600, 20)], 50).await;
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .with_extension(Arc::new(FooterCache::default()));
    let postings = PostingsCache::with_budget_bytes(1 << 20);
    let sql = "SELECT count(*), sum(value) FROM metrics WHERE point IS NULL AND value > 3";
    let query = |matcher: (&str, &str)| Query {
        matchers: vec![(matcher.0.into(), matcher.1.into())],
        ts_min: Some(1_100),
        ..Query::default()
    };

    let run = async |query: Query| {
        let ctx = data.session(&config, &postings, &query).await;
        let rows = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        (rows, data.store.take_reads())
    };
    // One for the end of the file and one for the page index, then the data.
    // The parts lie close together, so a request spans them.
    let (first, cold) = run(query(("group", "even"))).await;
    assert_eq!(cold, 2 * 3);
    let (again, warm) = run(query(("group", "even"))).await;
    assert_eq!(warm, 2);
    assert_eq!(first, again);

    // The other half needs page indexes of no other row groups, at most.
    let (_, other) = run(query(("group", "odd"))).await;
    assert!(other <= 2 * 2, "{other}");

    // Out of the time range, or in one of the blocks only.
    let (_, none) = run(Query {
        ts_min: Some(1_000_000),
        ..query(("group", "even"))
    })
    .await;
    assert_eq!(none, 0);
    let (_, one) = run(query(("series", "59"))).await;
    assert_eq!(one, 1);
}

#[tokio::test]
async fn counting_all_rows_reads_no_data() {
    let data = fixture(&[(600, 20), (1_000, 20)], 50).await;
    let config = SessionConfig::new().with_extension(Arc::new(FooterCache::default()));
    let postings = PostingsCache::with_budget_bytes(1 << 20);
    for (query, reads) in [
        (Query::default(), 2),
        // Bounds that every row group is within.
        (
            Query {
                ts_min: Some(1),
                ts_max: Some(u64::MAX / 2),
                ..Query::default()
            },
            0,
        ),
    ] {
        let ctx = data.session(&config, &postings, &query).await;
        let rows = ctx
            .sql("SELECT count(*) AS c FROM metrics")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let counted = rows[0]
            .column(0)
            .as_primitive::<datafusion::arrow::datatypes::Int64Type>();
        assert_eq!(counted.value(0) as usize, data.samples.len());
        assert_eq!(data.store.take_reads(), reads);
    }
}

#[tokio::test]
async fn few_blocks_are_open_at_a_time_and_all_get_their_turn() {
    let data = fixture(&vec![(100, 10); 50], 4).await;
    let config = SessionConfig::new().with_extension(Arc::new(FooterCache::default()));
    let postings = PostingsCache::with_budget_bytes(1 << 20);
    let query = Query::default();
    let sql = "SELECT series_fingerprint, ts_unix_nano, value FROM metrics ORDER BY ts_unix_nano";
    let ctx = data.session(&config, &postings, &query).await;
    assert_eq!(data.rows(&ctx, sql).await.len(), data.samples.len());

    data.store.peak.store(0, Ordering::SeqCst);
    assert_eq!(data.rows(&ctx, sql).await.len(), data.samples.len());
    let peak = data.store.peak.load(Ordering::SeqCst);
    assert!((2..=16).contains(&peak), "{peak}");
}

/// Statistics say of such a row group that no value differs from the wanted
/// one. That does not mean that every row has it.
#[tokio::test]
async fn rows_without_a_value_do_not_match_it() {
    let store = Arc::new(InMemory::new());
    let mut block = TracesBlockBuilder::new(Uuid::now_v7(), BlockBuilderConfig::default());
    for (id, service) in [(1u8, Some("api")), (2, None), (3, Some("api"))] {
        let resource: Vec<_> = service
            .iter()
            .flat_map(|name| labels(&[("service.name", name)]))
            .collect();
        block.append_span(&DecodedSpan {
            trace_id: &[id; 16],
            span_id: &[id; 8],
            parent_span_id: None,
            resource_labels: &resource,
            scope_name: b"",
            scope_version: b"",
            name: b"op",
            kind: 1,
            start_unix_nano: 1_000,
            end_unix_nano: 2_000,
            status_code: 0,
            status_message: b"",
            attributes: &[],
            events: &[],
            links: &[],
        });
    }
    let meta = block
        .finish_and_upload(store.as_ref())
        .await
        .unwrap()
        .unwrap();
    let tmp = TempDir::new().unwrap();
    let catalog = Catalog::open(&tmp.path().join("cat.sqlite"), "test").unwrap();
    catalog.insert_block(&meta).unwrap();
    let query = Query {
        matchers: vec![("service.name".into(), "api".into())],
        ..Query::default()
    };
    let ctx = SessionContext::new();
    let blocks = list_traces_candidates(&catalog, &query).unwrap();
    register_traces_table_from_candidates(&ctx, blocks, store, None, &query)
        .await
        .unwrap();
    let rows = ctx
        .sql("SELECT start_unix_nano, service_name AS s FROM traces")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        pretty_format_batches(&rows).unwrap().to_string(),
        "\
+-----------------+-----+
| start_unix_nano | s   |
+-----------------+-----+
| 1000            | api |
| 1000            | api |
+-----------------+-----+"
    );
}

/// One block per call, of `spans` spans with traces of their own and a long
/// attribute that does not compress. Every tenth is of the service `rare`.
fn trace_block(noise: &mut Noise, spans: u64) -> (TracesBlockBuilder, [u8; 16]) {
    let mut block = TracesBlockBuilder::new(Uuid::now_v7(), BlockBuilderConfig::default());
    let mut id = [0; 16];
    for span in 0..spans {
        let half = |noise: &mut Noise| noise.below(u64::MAX).to_be_bytes();
        id = [half(noise), half(noise)].concat().try_into().unwrap();
        let text: String = (0..16)
            .map(|_| format!("{:016x}", noise.below(u64::MAX)))
            .collect();
        let service = if span % 10 == 0 { "rare" } else { "common" };
        block.append_span(&DecodedSpan {
            trace_id: &id,
            span_id: &half(noise),
            parent_span_id: None,
            resource_labels: &labels(&[("service.name", service)]),
            scope_name: b"",
            scope_version: b"",
            name: b"op",
            kind: 1,
            start_unix_nano: 1_000 + span,
            end_unix_nano: 2_000 + span,
            status_code: 0,
            status_message: b"",
            attributes: &labels(&[("text", &text)]),
            events: &[],
            links: &[],
        });
    }
    (block, id)
}

/// Nearly every block may hold a trace, going by its statistics, but only one
/// does. Reading all columns of all blocks for that would be a waste, while
/// for a query that needs them all it saves requests.
#[tokio::test]
async fn columns_are_read_early_only_while_that_pays_off() {
    let blocks = 60;
    let store = Arc::new(CountingStore::default());
    let tmp = TempDir::new().unwrap();
    let catalog = Catalog::open(&tmp.path().join("cat.sqlite"), "test").unwrap();
    let mut noise = Noise(5);
    let mut stored = 0;
    let mut wanted = [0; 16];
    for _ in 0..blocks {
        let (block, id) = trace_block(&mut noise, 1_000);
        let meta = block
            .finish_and_upload(&store.inner)
            .await
            .unwrap()
            .unwrap();
        stored += meta.byte_size as usize;
        catalog.insert_block(&meta).unwrap();
        wanted = id;
    }

    let config = SessionConfig::new()
        .with_target_partitions(2)
        .with_extension(Arc::new(FooterCache::default()));
    let run = async |query: Query| {
        let mut last = (0, 0, 0);
        // The second time, the footers are cached.
        for _ in 0..2 {
            store.take_reads();
            store.bytes.store(0, Ordering::SeqCst);
            let ctx = SessionContext::new_with_config(config.clone());
            let candidates = list_traces_candidates(&catalog, &query).unwrap();
            register_traces_table_from_candidates(&ctx, candidates, store.clone(), None, &query)
                .await
                .unwrap();
            let rows = ctx.sql("SELECT * FROM traces").await.unwrap();
            let rows = rows.collect().await.unwrap();
            last = (
                rows.iter().map(|batch| batch.num_rows()).sum(),
                store.take_reads(),
                store.bytes.load(Ordering::SeqCst),
            );
        }
        last
    };

    let (rows, reads, bytes) = run(Query {
        trace_id: Some(wanted),
        ..Query::default()
    })
    .await;
    assert_eq!(rows, 1);
    // The block with the trace may take a second round, of several requests.
    assert!(reads <= blocks + 10, "{reads}");
    assert!(bytes < stored / 2, "{bytes} of {stored}");

    let (rows, reads, _) = run(Query {
        ts_min: Some(1_500),
        ..Query::default()
    })
    .await;
    assert_eq!(rows, blocks * 500);
    assert!(reads <= blocks, "{reads}");
}

/// Every row group may have a wanted row, but one in ten does.
#[tokio::test]
async fn rows_are_right_after_guessing_wrong() {
    let blocks = 20;
    let store = Arc::new(CountingStore::default());
    let tmp = TempDir::new().unwrap();
    let catalog = Catalog::open(&tmp.path().join("cat.sqlite"), "test").unwrap();
    let mut noise = Noise(3);
    let mut stored = 0;
    for _ in 0..blocks {
        let (block, _) = trace_block(&mut noise, 4_000);
        let mut meta = block
            .finish_and_upload(&store.inner)
            .await
            .unwrap()
            .unwrap();
        recut(&store.inner, &mut meta, 400, 100).await;
        stored += meta.byte_size as usize;
        catalog.insert_block(&meta).unwrap();
    }
    let config = SessionConfig::new()
        .with_target_partitions(2)
        .with_extension(Arc::new(FooterCache::default()));
    let ctx = SessionContext::new_with_config(config);
    let query = Query::default();
    let candidates = list_traces_candidates(&catalog, &query).unwrap();
    register_traces_table_from_candidates(&ctx, candidates, store.clone(), None, &query)
        .await
        .unwrap();
    let run = async |table: &str| {
        store.bytes.store(0, Ordering::SeqCst);
        let sql = format!("SELECT * FROM {table} WHERE start_unix_nano = 1007 ORDER BY span_id");
        let rows = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        assert_eq!(
            rows.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            blocks
        );
        let bytes = store.bytes.load(Ordering::SeqCst);
        (pretty_format_batches(&rows).unwrap().to_string(), bytes)
    };
    // The limit keeps the filter from the scan, which then reads all there is.
    let (expected, _) = run("(SELECT * FROM traces LIMIT 1000000)").await;
    let (found, bytes) = run("traces").await;
    assert_eq!(found, expected);
    assert!(bytes < stored * 3 / 4, "{bytes} of {stored}");
}
