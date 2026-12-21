//! Focused regression tests for compaction under constrained resource envelopes.

use std::{sync::Arc, time::Duration};

use arrow::array::{Array, FixedSizeBinaryArray, UInt64Array};
use bytes::Bytes;
use futures::StreamExt;
use object_store::{memory::InMemory, path::Path as ObjPath, ObjectStore, ObjectStoreExt};
use scry_block::postings::{decode_postings, encode_postings};
use scry_block::{
    block_path, BlockBuilder, BlockBuilderConfig, LogsBlockBuilder, MetricsBlockBuilder,
    TracesBlockBuilder,
};
use scry_catalog::Catalog;
use scry_compact::{compact_once, CompactConfig, CompactResources, ResourceConfig};
use scry_proto::streaming::{DecodedSpan, LogsAppender, MetricsAppender, TracesAppender};
use tempfile::TempDir;
use uuid::Uuid;

const MIB: u64 = 1024 * 1024;
const BUCKET: &str = "test";

#[tokio::test]
async fn trace_l2_runs_merge_in_global_order_without_an_external_sort() {
    const BLOCKS: u64 = 8;
    const ROWS: u64 = 12_000;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let tmp = TempDir::new().unwrap();
    let catalog = Catalog::open(&tmp.path().join("catalog.sqlite"), BUCKET).unwrap();
    let writer = Uuid::now_v7();
    for block in 0..BLOCKS {
        let mut builder = TracesBlockBuilder::new(writer, block_cfg());
        for row in (0..ROWS).rev() {
            let trace_id = (row / 4 + 1).to_be_bytes();
            let mut id = [0; 16];
            id[8..].copy_from_slice(&trace_id);
            let start = 1_000_000 + row * BLOCKS + block;
            builder.append_span(&DecodedSpan {
                trace_id: &id,
                span_id: &start.to_be_bytes(),
                parent_span_id: None,
                resource_labels: &[],
                scope_name: b"test",
                scope_version: b"1",
                name: b"checkout",
                kind: 0,
                start_unix_nano: start,
                end_unix_nano: start + 100,
                status_code: 0,
                status_message: b"",
                attributes: &[],
                events: &[],
                links: &[],
            });
        }
        let mut meta = builder
            .finish_and_upload(store.as_ref())
            .await
            .unwrap()
            .unwrap();
        meta.level = 2;
        let encoded = serde_json::to_vec(&meta).unwrap();
        meta.meta_json_size_bytes = Some(encoded.len() as u64);
        store
            .put(&sidecar_path(&meta, "meta.json"), encoded.into())
            .await
            .unwrap();
        catalog.insert_block(&meta).unwrap();
    }
    let catalog = Arc::new(std::sync::Mutex::new(catalog));
    let mut config = ResourceConfig::from_envelope(512 * MIB);
    config.datafusion_memory_bytes = 4 * MIB;
    let resources = CompactResources::new(config.clone()).unwrap();
    let report = compact_once(
        store.clone(),
        &catalog,
        BUCKET,
        &CompactConfig::default(),
        &block_cfg(),
        resources.clone(),
    )
    .await
    .unwrap();
    assert_eq!(report.merges, 1, "{report:?}");
    assert_eq!(report.blocks_in as u64, BLOCKS);
    let output = catalog
        .lock()
        .unwrap()
        .list_blocks()
        .unwrap()
        .pop()
        .unwrap()
        .meta;
    assert_eq!(output.level, 3);
    let bytes = store
        .get(&sidecar_path(&output, "parquet"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let batches = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
        .unwrap()
        .build()
        .unwrap();
    let mut previous = ([0; 16], 0);
    let mut count = 0;
    for batch in batches {
        let batch = batch.unwrap();
        let ids = batch
            .column_by_name("trace_id")
            .unwrap()
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap();
        let starts = batch
            .column_by_name("start_unix_nano")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            let next = (ids.value(row).try_into().unwrap(), starts.value(row));
            assert!(previous < next);
            previous = next;
            count += 1;
        }
    }
    assert_eq!(count, BLOCKS * ROWS);
    assert!(resources.telemetry().datafusion_peak_bytes as u64 <= config.datafusion_memory_bytes);
    assert_eq!(resources.telemetry().sampled_spill_peak_bytes, 0);
}

#[tokio::test]
async fn eight_metrics_blocks_merge_compressed_postings_under_a_tight_datafusion_pool() {
    const SERIES_PER_INPUT: u64 = 12_000;
    const BLOCKS: usize = 8;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let tmp = TempDir::new().unwrap();
    let catalog = Catalog::open(&tmp.path().join("catalog.sqlite"), BUCKET).unwrap();
    let writer = Uuid::now_v7();
    let mut expected = Vec::with_capacity(BLOCKS * SERIES_PER_INPUT as usize);
    for block in 0..BLOCKS as u64 {
        let mut builder = MetricsBlockBuilder::new(writer, block_cfg());
        for series in 0..SERIES_PER_INPUT {
            let id = block * SERIES_PER_INPUT + series + 1;
            let fp = id.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            builder.observe_series(
                fp,
                1,
                vec![
                    (b"__name__".to_vec(), b"requests_total".to_vec()),
                    (
                        b"instance".to_vec(),
                        format!("node-{}", series % 256).into_bytes(),
                    ),
                ],
            );
            builder.append_sample(fp, 1_000_000 + id, series as f64);
            expected.push(fp);
        }
        let meta = builder
            .finish_and_upload(store.as_ref())
            .await
            .unwrap()
            .unwrap();
        assert!(meta.postings_size_bytes.unwrap() > 100_000);
        catalog.insert_block(&meta).unwrap();
    }
    expected.sort_unstable();
    let catalog = Arc::new(std::sync::Mutex::new(catalog));
    let mut config = ResourceConfig::from_envelope(512 * MIB);
    config.datafusion_memory_bytes = 4 * MIB;
    let resources = CompactResources::new(config.clone()).unwrap();
    let policy = CompactConfig {
        signal_filter: Some("metrics".into()),
        ..CompactConfig::default()
    };
    let plan = scry_compact::plan_catalog(&catalog.lock().unwrap(), &policy)
        .unwrap()
        .merges
        .pop()
        .unwrap();
    assert_eq!(plan.inputs.len(), BLOCKS);
    let outcome = scry_compact::compact_partition(
        &plan,
        store.clone(),
        &catalog,
        BUCKET,
        writer,
        &policy,
        &block_cfg(),
        &scry_block::AlwaysValid,
        &scry_block::NoopSink,
        &resources,
    )
    .await
    .unwrap_or_else(|error| panic!("{error:#}"));
    assert!(matches!(
        outcome,
        scry_compact::PartitionOutcome::Merged { .. }
    ));
    let output = catalog
        .lock()
        .unwrap()
        .list_blocks()
        .unwrap()
        .pop()
        .unwrap()
        .meta;
    assert_eq!(output.row_count, BLOCKS as u64 * SERIES_PER_INPUT);
    assert_eq!(output.level, 1);
    let bytes = store
        .get(&sidecar_path(&output, "postings.parquet"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let posting = decode_postings(bytes)
        .unwrap()
        .into_iter()
        .find(|(key, _)| key.0 == "__name__" && key.1 == "requests_total")
        .unwrap();
    assert_eq!(posting.1, expected);
    let telemetry = resources.telemetry();
    assert!(telemetry.weighted_peak_bytes <= config.non_datafusion_memory_bytes);
    assert!(telemetry.datafusion_peak_bytes as u64 <= config.datafusion_memory_bytes);
    assert_eq!(telemetry.sampled_spill_peak_bytes, 0);
}

fn block_cfg() -> BlockBuilderConfig {
    BlockBuilderConfig {
        max_rows: 1_000_000,
        target_bytes: 128 * 1024 * 1024,
        row_group_size: 1_000,
        ..Default::default()
    }
}

fn compact_cfg() -> CompactConfig {
    CompactConfig {
        fanout: 2,
        max_level: 1,
        grace: Duration::ZERO,
        signal_filter: Some("logs".into()),
        parallelism: 1,
    }
}

fn constrained(timeout: Duration) -> Arc<CompactResources> {
    CompactResources::new(ResourceConfig {
        envelope_bytes: 128 * MIB,
        datafusion_memory_bytes: 64 * MIB,
        // 32 MiB covers fixed merge overhead (~14 MiB) plus the 4 MiB fallback
        // meta estimate per input (2 inputs × 4 MiB = 8 MiB) with room for
        // scan-phase sidecars.
        non_datafusion_memory_bytes: 32 * MIB,
        spill_bytes: 64 * MIB,
        spill_page_cache_headroom_bytes: 8 * MIB,
        spill_dir: None,
        allow_memory_backed_spill: true,
        output_buffer_bytes: 5 * MIB as usize,
        parquet_writer_memory_bytes: MIB as usize,
        max_waiters: 2,
        admission_timeout: timeout,
    })
    .unwrap()
}

async fn fixture(
    bodies: [&str; 2],
) -> (
    Arc<dyn ObjectStore>,
    Arc<std::sync::Mutex<Catalog>>,
    TempDir,
) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = Uuid::now_v7();
    let tmp = TempDir::new().unwrap();
    let catalog = Catalog::open(&tmp.path().join("catalog.sqlite"), BUCKET).unwrap();
    for (i, body) in bodies.into_iter().enumerate() {
        let mut builder = LogsBlockBuilder::new(writer, block_cfg());
        let fp = i as u64 + 1;
        builder.observe_stream(fp, vec![(b"service".to_vec(), b"api".to_vec())]);
        builder.append_entry(
            fp,
            1_000_000 + i as u64,
            9,
            body.as_bytes().to_vec(),
            vec![],
        );
        let meta = builder
            .finish_and_upload(store.as_ref())
            .await
            .unwrap()
            .unwrap();
        assert!(catalog.insert_block(&meta).unwrap());
    }
    (store, Arc::new(std::sync::Mutex::new(catalog)), tmp)
}

async fn meta_count(store: &Arc<dyn ObjectStore>) -> usize {
    let mut objects = store.list(None);
    let mut count = 0;
    while let Some(object) = objects.next().await {
        if object.unwrap().location.as_ref().ends_with("meta.json") {
            count += 1;
        }
    }
    count
}

fn sidecar_path(meta: &scry_block::BlockMeta, suffix: &str) -> ObjPath {
    ObjPath::from(block_path(
        &meta.signal,
        meta.ts_min_unix_nano,
        meta.writer_id,
        meta.uuid,
        suffix,
    ))
}

#[tokio::test]
async fn large_input_meta_does_not_block_compaction() {
    let (store, catalog, _tmp) = fixture(["first", "second"]).await;
    let input = catalog.lock().unwrap().list_blocks().unwrap()[0].clone();
    let path = sidecar_path(&input.meta, "meta.json");
    let mut json = store
        .get(&path)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap()
        .to_vec();
    // JSON permits trailing whitespace. Keep the sidecar semantically valid while
    // making it large. The admission estimate now includes catalog-tracked
    // `meta_json_size_bytes`, so the budget is correctly sized to accommodate
    // realistically-large meta files. A production metrics meta.json routinely
    // reaches 1–3 MiB due to all_fingerprints and series_types arrays.
    //
    // After inflating the on-disk sidecar we must also update the catalog entry's
    // `meta_json_size_bytes` so the admission estimate matches reality — otherwise
    // the budget is derived from the original small size and the fetch fails.
    json.resize(json.len() + MIB as usize, b' ');
    let inflated_size = json.len() as u64;
    store.put(&path, Bytes::from(json).into()).await.unwrap();

    // Re-insert the block with the updated meta_json_size_bytes so the admission
    // estimate includes the inflated size.
    {
        let cat = catalog.lock().unwrap();
        cat.delete_blocks(&[input.meta.uuid]).unwrap();
        let mut updated_meta = input.meta.clone();
        updated_meta.meta_json_size_bytes = Some(inflated_size);
        cat.insert_block(&updated_meta).unwrap();
    }

    let resources = constrained(Duration::from_secs(1));
    let report = compact_once(
        store.clone(),
        &catalog,
        BUCKET,
        &compact_cfg(),
        &block_cfg(),
        resources.clone(),
    )
    .await
    .expect("large input metadata should not prevent compaction");
    assert_eq!(report.merges, 1, "merge should succeed despite large meta");
    assert_eq!(report.resource_failed, 0);
    assert_eq!(resources.telemetry().weighted_running_bytes, 0);
}

#[tokio::test]
async fn oversized_uncompressed_postings_row_group_fails_preflight() {
    let (store, catalog, _tmp) = fixture(["first", "second"]).await;
    let mut input = catalog.lock().unwrap().list_blocks().unwrap()[0].clone();
    // Record the actual compressed size in the catalog. Preflight must still
    // defer this pathological row from its measured Parquet shape, before any
    // row is decoded or output is staged.
    let entries = vec![(
        ("service".to_owned(), "api".to_owned()),
        (0..700_000).collect(),
    )];
    let bytes = encode_postings(&entries, &block_cfg().postings_writer_props().unwrap()).unwrap();
    input.meta.postings_size_bytes = Some(bytes.len() as u64);
    store
        .put(&sidecar_path(&input.meta, "postings.parquet"), bytes.into())
        .await
        .unwrap();
    {
        let catalog = catalog.lock().unwrap();
        catalog.delete_blocks(&[input.meta.uuid]).unwrap();
        catalog.insert_block(&input.meta).unwrap();
    }

    let resources = constrained(Duration::from_secs(1));
    let report = compact_once(
        store.clone(),
        &catalog,
        BUCKET,
        &compact_cfg(),
        &block_cfg(),
        resources.clone(),
    )
    .await
    .expect("postings row-group preflight is a report outcome");
    assert_eq!(report.merges, 0);
    assert_eq!(report.resource_failed, 1);
    assert_eq!(meta_count(&store).await, 2, "no output committed");
    assert_eq!(catalog.lock().unwrap().list_blocks().unwrap().len(), 2);
    assert_eq!(resources.telemetry().weighted_running_bytes, 0);
    assert_eq!(resources.telemetry().admissions, 0);
    let rejected = resources.telemetry().rejected;

    // The refusal is permanent for this envelope, so the next pass skips the
    // identical plan before reading its footers or requesting admission.
    let again = compact_once(
        store.clone(),
        &catalog,
        BUCKET,
        &compact_cfg(),
        &block_cfg(),
        resources.clone(),
    )
    .await
    .unwrap();
    assert_eq!(again.merges, 0);
    assert_eq!(again.resource_failed, 1, "still reported as deferred");
    assert_eq!(
        resources.telemetry().rejected,
        rejected,
        "admission not retried"
    );
}

#[tokio::test]
async fn default_envelope_admits_a_real_merge_without_starvation() {
    let (store, catalog, _tmp) =
        fixture(["first ordinary log body", "second ordinary log body"]).await;
    let resources = CompactResources::new(ResourceConfig::default()).unwrap();
    let report = tokio::time::timeout(
        Duration::from_secs(20),
        compact_once(
            store,
            &catalog,
            BUCKET,
            &compact_cfg(),
            &block_cfg(),
            resources.clone(),
        ),
    )
    .await
    .expect("default admission must not starve")
    .unwrap();

    assert_eq!(report.merges, 1);
    assert_eq!(report.resource_failed, 0);
    assert_eq!(resources.telemetry().weighted_running_bytes, 0);
}

#[tokio::test]
async fn admission_deferral_does_not_abort_pass_and_next_pass_recovers() {
    let (store, catalog, _tmp) = fixture(["first", "second"]).await;
    let resources = constrained(Duration::from_millis(20));
    // Hold enough capacity that the merge estimate (~14 MiB fixed + meta +
    // postings) can't fit in whatever remains of the 32 MiB budget. 24 MiB
    // leaves only 8 MiB free, which is less than fixed overhead alone.
    let all = resources.admit(24 * MIB).await.unwrap();

    let deferred = compact_once(
        store.clone(),
        &catalog,
        BUCKET,
        &compact_cfg(),
        &block_cfg(),
        resources.clone(),
    )
    .await
    .expect("resource deferral is a report outcome, not a pass error");
    assert_eq!(deferred.merges, 0);
    assert_eq!(deferred.resource_failed, 1);
    assert_eq!(meta_count(&store).await, 2, "no output committed");

    drop(all);
    let recovered = compact_once(
        store,
        &catalog,
        BUCKET,
        &compact_cfg(),
        &block_cfg(),
        resources.clone(),
    )
    .await
    .unwrap();
    assert_eq!(recovered.merges, 1);
    assert_eq!(recovered.resource_failed, 0);
    assert_eq!(resources.telemetry().weighted_running_bytes, 0);
}

/// Build the same shape and cardinality as an ordinary noise-spewer logs run.
async fn ordinary_logs_fixture(
    rows_per_block: usize,
) -> (
    Arc<dyn ObjectStore>,
    Arc<std::sync::Mutex<Catalog>>,
    TempDir,
) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = Uuid::now_v7();
    let tmp = TempDir::new().unwrap();
    let catalog = Catalog::open(&tmp.path().join("catalog.sqlite"), BUCKET).unwrap();
    let mut random = 0x1234_5678_9abc_def0u64;

    for block in 0..2 {
        let mut builder = LogsBlockBuilder::new(writer, block_cfg());
        let fp = block as u64 + 1;
        builder.observe_stream(fp, vec![(b"service".to_vec(), b"api".to_vec())]);
        for row in 0..rows_per_block {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            let body = format!(
                "request {:08x} processed in {}ms",
                random as u32,
                random % 500 + 1
            );
            builder.append_entry(
                fp,
                1_000_000 + (block * rows_per_block + row) as u64,
                9,
                body.into_bytes(),
                vec![],
            );
        }
        let meta = builder
            .finish_and_upload(store.as_ref())
            .await
            .unwrap()
            .unwrap();
        assert!(catalog.insert_block(&meta).unwrap());
    }
    (store, Arc::new(std::sync::Mutex::new(catalog)), tmp)
}

#[tokio::test]
async fn ordinary_logs_merge_has_enough_bloom_working_memory() {
    let (store, catalog, _tmp) = ordinary_logs_fixture(12_000).await;
    let resources = CompactResources::new(ResourceConfig::from_envelope(512 * MIB)).unwrap();

    let report = compact_once(
        store,
        &catalog,
        BUCKET,
        &compact_cfg(),
        &block_cfg(),
        resources.clone(),
    )
    .await
    .unwrap();

    assert_eq!(report.merges, 1, "report: {report:?}");
    assert_eq!(report.resource_failed, 0, "report: {report:?}");
    assert_eq!(catalog.lock().unwrap().list_blocks().unwrap().len(), 1);
    assert_eq!(resources.telemetry().weighted_running_bytes, 0);
}

/// Produce many mostly-distinct trigrams without relying on randomness.
fn high_cardinality_body(seed: usize) -> String {
    let mut out = String::with_capacity(180_000);
    for i in 0..30_000usize {
        out.push_str(&format!("{seed:x}{i:05x}"));
    }
    out
}

#[tokio::test]
async fn body_bloom_limit_is_controlled_resource_failure_without_committed_output() {
    let a = high_cardinality_body(10);
    let b = high_cardinality_body(11);
    let (store, catalog, _tmp) = fixture([&a, &b]).await;
    let resources = constrained(Duration::from_secs(1));
    // Wider grams make sequential textual input high-cardinality while keeping
    // the fixture small and deterministic (byte trigrams have a small alphabet).
    let mut bloom_cfg = block_cfg();
    bloom_cfg.bloom_ngram = 12;

    let report = compact_once(
        store.clone(),
        &catalog,
        BUCKET,
        &compact_cfg(),
        &bloom_cfg,
        resources.clone(),
    )
    .await
    .expect("sidecar exhaustion must not abort the standalone pass");
    assert_eq!(report.merges, 0);
    assert_eq!(report.resource_failed, 1);
    assert_eq!(
        meta_count(&store).await,
        2,
        "failed merge must not commit meta.json"
    );
    assert_eq!(catalog.lock().unwrap().list_blocks().unwrap().len(), 2);
    assert_eq!(resources.telemetry().weighted_running_bytes, 0);
}

/// A planned merge whose full input set never fits the envelope must not be
/// refused forever: it merges the smallest inputs that fit, supersedes only
/// those, and leaves the larger inputs live for a later merge.
#[tokio::test]
async fn oversized_plan_merges_the_smallest_inputs_that_fit() {
    const BLOCKS: u64 = 8;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let tmp = TempDir::new().unwrap();
    let catalog = Catalog::open(&tmp.path().join("catalog.sqlite"), BUCKET).unwrap();
    let writer = Uuid::now_v7();
    for block in 0..BLOCKS {
        // Strictly growing sizes make the planner's smallest-first order exact.
        let mut builder = MetricsBlockBuilder::new(writer, block_cfg());
        for series in 0..(block + 1) * 2_000 {
            let fp = (block * 100_000 + series + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            builder.observe_series(
                fp,
                1,
                vec![
                    (b"__name__".to_vec(), b"requests_total".to_vec()),
                    (b"pod".to_vec(), format!("pod-{series}").into_bytes()),
                ],
            );
            builder.append_sample(fp, 1_000_000 + block * 100_000 + series, series as f64);
        }
        let meta = builder
            .finish_and_upload(store.as_ref())
            .await
            .unwrap()
            .unwrap();
        catalog.insert_block(&meta).unwrap();
    }
    let catalog = Arc::new(std::sync::Mutex::new(catalog));
    let policy = CompactConfig {
        fanout: BLOCKS as usize,
        max_level: 1,
        grace: Duration::ZERO,
        signal_filter: Some("metrics".into()),
        parallelism: 1,
    };
    let plan = scry_compact::plan_catalog(&catalog.lock().unwrap(), &policy)
        .unwrap()
        .merges
        .pop()
        .unwrap();
    assert_eq!(plan.inputs.len(), BLOCKS as usize);

    // Cost each prefix under an envelope that admits everything, then size the
    // budget so the four smallest fit and a fifth does not.
    let roomy = CompactResources::new(ResourceConfig::from_envelope(4096 * MIB)).unwrap();
    let mut totals = Vec::new();
    for prefix in 1..=plan.inputs.len() {
        let estimate =
            scry_compact::estimate_merge(&store, "metrics", &plan.inputs[..prefix], prefix, &roomy)
                .await
                .unwrap();
        assert_eq!(estimate.inputs, prefix);
        totals.push(estimate.total());
    }
    assert!(
        totals.windows(2).all(|pair| pair[0] < pair[1]),
        "{totals:?}"
    );
    let budget = totals[3].div_ceil(MIB) * MIB;
    assert!(totals[4] > budget, "a fifth input must not fit: {totals:?}");

    let mut config = ResourceConfig::from_envelope(4096 * MIB);
    config.non_datafusion_memory_bytes = budget;
    let resources = CompactResources::new(config).unwrap();
    let fitted = scry_compact::estimate_merge(
        &store,
        "metrics",
        &plan.inputs,
        scry_compact::MIN_MERGE_INPUTS,
        &resources,
    )
    .await
    .unwrap();
    assert_eq!(fitted.inputs, 4, "{fitted}");

    let report = compact_once(
        store.clone(),
        &catalog,
        BUCKET,
        &policy,
        &block_cfg(),
        resources.clone(),
    )
    .await
    .unwrap();
    assert_eq!(report.merges, 1, "{report:?}");
    assert_eq!(report.blocks_in, 4, "{report:?}");
    assert_eq!(report.resource_failed, 0, "{report:?}");
    assert_eq!(report.reaped, 4, "{report:?}");

    let live = catalog.lock().unwrap().list_blocks().unwrap();
    let merged: Vec<_> = live.iter().filter(|entry| entry.level == 1).collect();
    assert_eq!(merged.len(), 1);
    assert_eq!(
        merged[0].meta.row_count,
        (1..=4).map(|block| block * 2_000).sum::<u64>()
    );
    let mut left: Vec<_> = live
        .iter()
        .filter(|entry| entry.level == 0)
        .map(|entry| entry.meta.uuid)
        .collect();
    let mut largest: Vec<_> = plan.inputs[4..]
        .iter()
        .map(|entry| entry.meta.uuid)
        .collect();
    left.sort();
    largest.sort();
    assert_eq!(left, largest, "the four largest inputs stay live");
    assert_eq!(resources.telemetry().weighted_running_bytes, 0);
}
