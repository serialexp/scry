//! What a query reads from the data files: only the columns it needs.

use std::sync::Arc;

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::physical_plan::{collect, ExecutionPlan};
use datafusion::prelude::SessionContext;
use object_store::memory::InMemory;
use object_store::ObjectStore;
use scry_block::{BlockBuilder, BlockBuilderConfig, LogsBlockBuilder, MetricsBlockBuilder};
use scry_catalog::{Catalog, CatalogEntry};
use scry_proto::streaming::{LogsAppender, MetricsAppender};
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
