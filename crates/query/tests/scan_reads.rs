//! What a query reads from the data files: only the columns it needs.

use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, BinaryArray, Float64Array, Int64Array, RecordBatch, UInt32Array, UInt64Array,
    UInt8Array,
};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::physical_plan::{collect, ExecutionPlan};
use datafusion::prelude::SessionContext;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ArrowWriter;
use scry_block::{
    block_path, BlockBuilder, BlockBuilderConfig, LogsBlockBuilder, MetricsBlockBuilder,
};
use scry_catalog::{Catalog, CatalogEntry};
use scry_proto::generated::{
    IntegerValueV2Input, MetricDescriptorV2, MetricNumberV2, MetricNumberV2Value, MetricPointV2,
    MetricPointV2Value, ScalarPointV2Input,
};
use scry_proto::streaming::{LogsAppender, MetricsAppender};
use scry_proto::streaming_v2::MetricsV2Appender;
use scry_query::{
    list_logs_candidates, list_metrics_candidates, register_logs_table_from_candidates,
    register_metrics_table_from_candidates, Query,
};
use tempfile::TempDir;
use uuid::Uuid;

fn labels(pairs: &[(&str, &str)]) -> Vec<(Vec<u8>, Vec<u8>)> {
    pairs
        .iter()
        .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
        .collect()
}

async fn upload(block: impl BlockBuilder, store: &InMemory) -> (TempDir, Catalog) {
    let tmp = TempDir::new().unwrap();
    let catalog = Catalog::open(&tmp.path().join("cat.sqlite"), "test").unwrap();
    let meta = Box::new(block)
        .finish_and_upload(store)
        .await
        .unwrap()
        .unwrap();
    catalog.insert_block(&meta).unwrap();
    (tmp, catalog)
}

/// The columns the plan's scans produce, before any join or projection.
fn scanned(plan: &Arc<dyn ExecutionPlan>) -> Vec<String> {
    match plan.children().first() {
        Some(child) => scanned(child),
        None => plan
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect(),
    }
}

async fn run(ctx: &SessionContext, sql: &str) -> (Vec<String>, String) {
    let plan = ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let batches = collect(plan.clone(), ctx.task_ctx()).await.unwrap();
    let rows = pretty_format_batches(&batches).unwrap().to_string();
    (scanned(&plan), rows)
}

#[tokio::test]
async fn labels_of_log_lines_are_joined_without_reading_the_lines() {
    let store = InMemory::new();
    let mut block = LogsBlockBuilder::new(Uuid::now_v7(), BlockBuilderConfig::default());
    block.observe_stream(1, labels(&[("pod", "a")]));
    block.observe_stream(2, labels(&[("pod", "b")]));
    for (stream, ts) in [(1, 10), (1, 11), (2, 12)] {
        block.append_entry(stream, ts, 9, b"hello world".to_vec(), Vec::new());
    }
    let (_tmp, catalog) = upload(block, &store).await;
    let candidates: Vec<CatalogEntry> = list_logs_candidates(&catalog, &Query::default()).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(store);

    for (query, sql, columns, rows) in [
        (
            Query::default(),
            "SELECT labels['pod'] AS v, count(*) AS c FROM logs GROUP BY v ORDER BY v",
            vec!["stream_fingerprint"],
            "\
+---+---+
| v | c |
+---+---+
| a | 2 |
| b | 1 |
+---+---+",
        ),
        // Columns in another order than the file's, filters on others still.
        (
            Query {
                ts_min: Some(11),
                body_contains: Some("world".into()),
                ..Query::default()
            },
            "SELECT severity, labels['pod'] AS v, ts_unix_nano FROM logs ORDER BY ts_unix_nano",
            vec!["stream_fingerprint", "ts_unix_nano", "severity"],
            "\
+----------+---+--------------+
| severity | v | ts_unix_nano |
+----------+---+--------------+
| 9        | a | 11           |
| 9        | b | 12           |
+----------+---+--------------+",
        ),
        (
            Query {
                body_contains: Some("world".into()),
                ..Query::default()
            },
            "SELECT count(*) AS c FROM logs",
            vec![],
            "\
+---+
| c |
+---+
| 3 |
+---+",
        ),
    ] {
        let ctx = SessionContext::new();
        register_logs_table_from_candidates(
            &ctx,
            candidates.clone(),
            store.clone(),
            None,
            None,
            &query,
        )
        .await
        .unwrap();
        let (read, answer) = run(&ctx, sql).await;
        assert_eq!(read, columns, "{sql}");
        assert_eq!(answer, rows, "{sql}");
    }
}

#[tokio::test]
async fn series_names_are_joined_without_reading_descriptors_or_points() {
    let store = InMemory::new();
    let mut block = MetricsBlockBuilder::new(Uuid::now_v7(), BlockBuilderConfig::default());
    block.observe_series(7, 1, labels(&[("__name__", "up"), ("job", "api")]));
    block.append_sample(7, 10, 1.0);
    let (_tmp, catalog) = upload(block, &store).await;
    let candidates = list_metrics_candidates(&catalog, &Query::default()).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(store);

    let ctx = SessionContext::new();
    let query = Query {
        with_labels: true,
        ..Query::default()
    };
    register_metrics_table_from_candidates(&ctx, candidates, store, None, &query)
        .await
        .unwrap();
    let (read, rows) = run(
        &ctx,
        "SELECT value, labels['job'] AS job, series_fingerprint AS fp FROM metrics LIMIT 5",
    )
    .await;
    assert_eq!(read, ["series_fingerprint", "value"]);
    assert_eq!(
        rows,
        "\
+-------+-----+----+
| value | job | fp |
+-------+-----+----+
| 1.0   | api | 7  |
+-------+-----+----+"
    );
}

fn structured(ts: u64, value: i64) -> (MetricDescriptorV2, MetricPointV2) {
    let descriptor = MetricDescriptorV2 {
        id: 1,
        name: "requests".into(),
        description: String::new(),
        unit: "1".into(),
        metric_kind: 1,
        temporality: 2,
        monotonic: 1,
        resource_attrs: vec![],
        scope_name: String::new(),
        scope_version: String::new(),
        scope_attrs: vec![],
    };
    let point = MetricPointV2 {
        value: MetricPointV2Value::ScalarPointV2(
            ScalarPointV2Input {
                descriptor_id: 1,
                start_unix_nano: 1,
                ts_unix_nano: ts,
                flags: 0,
                attributes: vec![],
                exemplars: vec![],
                number: MetricNumberV2 {
                    value: MetricNumberV2Value::IntegerValueV2(
                        IntegerValueV2Input { value }.into(),
                    ),
                },
            }
            .into(),
        ),
    };
    (descriptor, point)
}

/// Store `batch` as a metrics block of an older schema version.
async fn put_old_block(
    store: &InMemory,
    like: &CatalogEntry,
    version: u32,
    batch: RecordBatch,
) -> CatalogEntry {
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let mut entry = like.clone();
    entry.meta.uuid = Uuid::now_v7();
    entry.meta.schema_version = version;
    entry.meta.byte_size = bytes.len() as u64;
    let meta = &entry.meta;
    let path = block_path(
        "metrics",
        meta.ts_min_unix_nano,
        meta.writer_id,
        meta.uuid,
        "parquet",
    );
    store.put(&Path::from(path), bytes.into()).await.unwrap();
    entry
}

/// Charts ask for `point IS NULL`, and `point` is most of a block.
#[tokio::test]
async fn telling_plain_samples_from_structured_points_reads_no_points() {
    let store = InMemory::new();
    let mut block = MetricsBlockBuilder::new(Uuid::now_v7(), BlockBuilderConfig::default());
    block.observe_series(7, 1, labels(&[("__name__", "up")]));
    block.append_sample(7, 10, 1.0);
    let (descriptor, point) = structured(11, 2);
    block.descriptor(&descriptor).unwrap();
    block.point(&point).unwrap();
    let (_tmp, catalog) = upload(block, &store).await;
    let current = list_metrics_candidates(&catalog, &Query::default())
        .unwrap()
        .remove(0);

    let u64s = |v: &[u64]| Arc::new(UInt64Array::from(v.to_vec())) as ArrayRef;
    let v1 = RecordBatch::try_from_iter([
        ("series_fingerprint", u64s(&[7])),
        ("ts_unix_nano", u64s(&[20])),
        ("value", Arc::new(Float64Array::from(vec![4.0])) as ArrayRef),
    ])
    .unwrap();
    let (descriptor, point) = structured(31, 16);
    let (descriptor, point) = (descriptor.encode().unwrap(), point.encode().unwrap());
    let v2 = RecordBatch::try_from_iter_with_nullable([
        ("series_fingerprint", u64s(&[7, 8]), false),
        ("ts_unix_nano", u64s(&[30, 31]), false),
        (
            "value",
            Arc::new(Float64Array::from(vec![8.0, 16.0])) as ArrayRef,
            true,
        ),
        (
            "descriptor_id",
            Arc::new(UInt32Array::from(vec![None, Some(1)])),
            true,
        ),
        (
            "metric_kind",
            Arc::new(UInt8Array::from(vec![None, Some(1)])),
            true,
        ),
        (
            "scalar_i64",
            Arc::new(Int64Array::from(vec![None, Some(16)])),
            true,
        ),
        (
            "scalar_f64",
            Arc::new(Float64Array::from(vec![None::<f64>, None])),
            true,
        ),
        (
            "descriptor",
            Arc::new(BinaryArray::from(vec![None, Some(descriptor.as_slice())])),
            true,
        ),
        (
            "point",
            Arc::new(BinaryArray::from(vec![None, Some(point.as_slice())])),
            true,
        ),
    ])
    .unwrap();
    let store_v1 = put_old_block(&store, &current, 1, v1).await;
    let store_v2 = put_old_block(&store, &current, 2, v2).await;
    let store: Arc<dyn ObjectStore> = Arc::new(store);

    for (filter, reads, only_current, every_version) in [
        ("point IS NULL", vec!["value"], "1.0", "13.0"),
        ("point IS NOT NULL", vec!["value"], "2.0", "18.0"),
        ("NOT (point IS NULL)", vec!["value"], "2.0", "18.0"),
        // Anything else about the point still has to look at it.
        (
            "point IS NULL OR value > 1",
            vec!["value", "point"],
            "3.0",
            "31.0",
        ),
    ] {
        let sql = format!("SELECT CAST(sum(value) AS VARCHAR) AS v FROM metrics WHERE {filter}");
        let answer = |v: &str| {
            let rule = "-".repeat(v.len() + 2);
            let pad = " ".repeat(v.len() - 1);
            format!("+{rule}+\n| v{pad} |\n+{rule}+\n| {v} |\n+{rule}+")
        };
        for (blocks, expected) in [
            (vec![current.clone()], only_current),
            (
                vec![current.clone(), store_v1.clone(), store_v2.clone()],
                every_version,
            ),
        ] {
            let ctx = SessionContext::new();
            register_metrics_table_from_candidates(
                &ctx,
                blocks,
                store.clone(),
                None,
                &Query::default(),
            )
            .await
            .unwrap();
            let (read, rows) = run(&ctx, &sql).await;
            assert_eq!(read, reads, "{sql}");
            assert_eq!(rows, answer(expected), "{sql}");
        }
    }
}
