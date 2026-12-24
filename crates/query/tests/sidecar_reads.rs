//! What a query reads from object storage before it scans anything: how many
//! requests, which objects, and how many at a time. A cold query's wait is
//! made of these round trips.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as OsResult,
};
use scry_block::{
    block_path, BlockBuilder, BlockBuilderConfig, LogsBlockBuilder, MetricsBlockBuilder,
};
use scry_catalog::{Catalog, CatalogEntry};
use scry_proto::streaming::{LogsAppender, MetricsAppender};
use scry_query::{
    build_logs_table_from_candidates, build_metrics_table_from_candidates, list_logs_candidates,
    list_metrics_candidates, PostingsCache, PostingsCacheConfig, Query,
};
use tempfile::TempDir;
use uuid::Uuid;

/// Records every read, and holds each one until `width` are waiting together.
/// Reads issued one after the other never get there and run into the timeout.
#[derive(Debug)]
struct RecordingStore {
    inner: InMemory,
    reads: Mutex<Vec<String>>,
    gate: tokio::sync::Barrier,
    in_flight: AtomicUsize,
    peak: AtomicUsize,
}

impl RecordingStore {
    fn new(inner: InMemory, width: usize) -> Arc<Self> {
        Arc::new(Self {
            inner,
            reads: Mutex::default(),
            gate: tokio::sync::Barrier::new(width),
            in_flight: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        })
    }

    fn reads(&self) -> Vec<String> {
        self.reads.lock().unwrap().clone()
    }
}

impl std::fmt::Display for RecordingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RecordingStore")
    }
}

#[async_trait]
impl ObjectStore for RecordingStore {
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
        self.reads.lock().unwrap().push(l.to_string());
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        self.gate.wait().await;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        self.inner.get_opts(l, o).await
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

/// `blocks` metrics blocks. Every one has the series `down`; all but the
/// earliest also have `up`.
async fn metrics_fixture(blocks: u64) -> (InMemory, Vec<CatalogEntry>) {
    let store = InMemory::new();
    let tmp = TempDir::new().unwrap();
    let catalog = Catalog::open(&tmp.path().join("cat.sqlite"), "test").unwrap();
    for i in 0..blocks {
        let mut block = MetricsBlockBuilder::new(Uuid::now_v7(), BlockBuilderConfig::default());
        block.observe_series(1, 1, labels(&[("__name__", "down"), ("env", "prod")]));
        block.append_sample(1, 1_000 + i, 0.0);
        if i > 0 {
            block.observe_series(2, 1, labels(&[("__name__", "up"), ("env", "prod")]));
            block.append_sample(2, 1_000 + i, 1.0);
        }
        let meta = block.finish_and_upload(&store).await.unwrap().unwrap();
        catalog.insert_block(&meta).unwrap();
    }
    let candidates = list_metrics_candidates(&catalog, &Query::default()).unwrap();
    assert_eq!(candidates.len() as u64, blocks);
    (store, candidates)
}

async fn copy_of(from: &InMemory) -> InMemory {
    let to = InMemory::new();
    let objects: Vec<ObjectMeta> = from.list(None).try_collect().await.unwrap();
    for object in objects {
        let read = from.get(&object.location).await.unwrap();
        let bytes = read.bytes().await.unwrap();
        to.put(&object.location, bytes.into()).await.unwrap();
    }
    to
}

fn up() -> Query {
    Query {
        matchers: vec![("__name__".into(), "up".into())],
        with_labels: true,
        ..Query::default()
    }
}

/// A hang guard: see [`RecordingStore`].
async fn or_hang<T>(work: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(30), work)
        .await
        .expect("sidecars were not read concurrently")
}

#[tokio::test]
async fn each_postings_index_is_one_request_and_blocks_are_read_together() {
    let (store, candidates) = metrics_fixture(8).await;
    let store = RecordingStore::new(store, 8);
    let cache = PostingsCache::new(PostingsCacheConfig::default());

    // The second round is answered by the cache, without further reads.
    for round in 0..2 {
        let table = or_hang(build_metrics_table_from_candidates(
            candidates.clone(),
            store.clone(),
            Some(&cache),
            &up(),
        ))
        .await
        .unwrap();

        let reads = store.reads();
        assert_eq!(reads.len(), 8, "round {round}: {reads:?}");
        assert!(reads.iter().all(|path| path.ends_with(".postings.parquet")));

        let kept: Vec<Uuid> = table.blocks().iter().map(|b| b.entry.meta.uuid).collect();
        let with_up: Vec<Uuid> = candidates
            .iter()
            .filter(|c| c.meta.ts_min_unix_nano > 1_000)
            .map(|c| c.meta.uuid)
            .collect();
        assert_eq!(kept, with_up, "candidate order kept, block without up gone");
        for block in table.blocks() {
            assert_eq!(block.fp_set.as_ref().unwrap().as_slice(), [2]);
        }
    }
}

#[tokio::test]
async fn fills_stay_within_their_count_and_byte_limits() {
    const ONE_MIB: usize = 1024 * 1024;
    let (store, candidates) = metrics_fixture(6).await;
    let mut unknown_size = candidates.clone();
    for entry in &mut unknown_size {
        entry.meta.postings_size_bytes = None;
    }
    for (name, candidates, fills, bytes, peak) in [
        ("count", candidates.clone(), 2, ONE_MIB, 2),
        ("sidecars above the byte limit", candidates, 6, 1, 1),
        ("unknown size", unknown_size, 6, ONE_MIB, 1),
    ] {
        let recording = RecordingStore::new(copy_of(&store).await, peak);
        let cache = PostingsCache::new(PostingsCacheConfig {
            max_concurrent_fills: fills,
            max_fill_bytes: bytes,
            ..Default::default()
        });
        or_hang(build_metrics_table_from_candidates(
            candidates,
            recording.clone(),
            Some(&cache),
            &up(),
        ))
        .await
        .unwrap();
        assert_eq!(recording.reads().len(), 6, "{name}");
        assert_eq!(recording.peak.load(Ordering::SeqCst), peak, "{name}");
    }
}

#[tokio::test]
async fn metrics_without_matchers_or_labels_read_no_sidecar() {
    let (store, candidates) = metrics_fixture(3).await;
    let store = RecordingStore::new(store, 1);
    let table =
        build_metrics_table_from_candidates(candidates, store.clone(), None, &Query::default())
            .await
            .unwrap();
    assert_eq!(table.blocks().len(), 3);
    assert_eq!(store.reads(), Vec::<String>::new());
}

#[tokio::test]
async fn a_missing_index_fails_matching_but_not_the_label_join() {
    let (store, candidates) = metrics_fixture(3).await;
    let meta = &candidates[1].meta;
    let missing = Path::from(block_path(
        &meta.signal,
        meta.ts_min_unix_nano,
        meta.writer_id,
        meta.uuid,
        "postings.parquet",
    ));
    store.delete(&missing).await.unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(store);

    let matched =
        build_metrics_table_from_candidates(candidates.clone(), store.clone(), None, &up()).await;
    assert!(matched.is_err());

    let everything = Query {
        with_labels: true,
        ..Query::default()
    };
    let table = build_metrics_table_from_candidates(candidates, store, None, &everything)
        .await
        .unwrap();
    assert_eq!(table.blocks().len(), 3);
}

#[tokio::test]
async fn logs_blocks_are_read_together_too() {
    let store = InMemory::new();
    let tmp = TempDir::new().unwrap();
    let catalog = Catalog::open(&tmp.path().join("cat.sqlite"), "test").unwrap();
    for i in 0..4 {
        let mut block = LogsBlockBuilder::new(Uuid::now_v7(), BlockBuilderConfig::default());
        block.observe_stream(1, labels(&[("service", "api")]));
        block.append_entry(1, 1_000 + i, 9, b"hello world".to_vec(), Vec::new());
        let meta = block.finish_and_upload(&store).await.unwrap().unwrap();
        catalog.insert_block(&meta).unwrap();
    }
    let query = Query {
        body_contains: Some("hello".into()),
        ..Query::default()
    };
    let candidates = list_logs_candidates(&catalog, &query).unwrap();
    let store = RecordingStore::new(store, 4);
    let table = or_hang(build_logs_table_from_candidates(
        candidates,
        store.clone(),
        None,
        None,
        &query,
    ))
    .await
    .unwrap();
    assert_eq!(table.blocks().len(), 4);

    let reads = store.reads();
    let count = |suffix: &str| reads.iter().filter(|path| path.ends_with(suffix)).count();
    assert_eq!(count(".body.bloom"), 4);
    assert_eq!(count(".postings.parquet"), 4);
    assert_eq!(reads.len(), 8, "{reads:?}");
}
