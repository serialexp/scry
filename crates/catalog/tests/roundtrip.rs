//! Catalog tests: schema init, insert idempotency, listing, and
//! reconcile against an in-memory object store.

use bytes::Bytes;
use object_store::{
    memory::InMemory, path::Path as ObjPath, ObjectStore, ObjectStoreExt, PutPayload,
};
use rusqlite::Connection;
use scry_block::BlockMeta;
use scry_catalog::{Catalog, CATALOG_SCHEMA_VERSION};
use tempfile::TempDir;
use uuid::Uuid;

fn meta(uuid: Uuid, writer: Uuid, ts_min: u64, rows: u64) -> BlockMeta {
    BlockMeta {
        uuid,
        signal: "dummy".into(),
        writer_id: writer,
        ts_min_unix_nano: ts_min,
        ts_max_unix_nano: ts_min + 10_000_000_000,
        row_count: rows,
        byte_size: rows * 64,
        schema_version: 1,
        level: 0,
        producer_version: "test".into(),
        label_fingerprint_bloom: None,
        has_postings: false,
        postings_size_bytes: None,
        series_types: None,
        all_fingerprints: None,
        has_body_bloom: false,
        body_bloom_size_bytes: None,
        meta_json_size_bytes: None,
        wal_seg_max: None,
        wal_shard: None,
        compacted_from: Vec::new(),
    }
}

#[test]
fn compaction_inputs_select_smallest_live_blocks_with_matching_schema() {
    let tmp = TempDir::new().unwrap();
    let catalog = Catalog::open(&tmp.path().join("catalog.sqlite"), "test").unwrap();
    let writer = Uuid::now_v7();
    let mut blocks = (1..=5)
        .map(|size| meta(Uuid::now_v7(), writer, 1000, size))
        .collect::<Vec<_>>();
    blocks[1].schema_version = 2;
    blocks[2].level = 3;
    for block in &blocks {
        catalog.insert_block(block).unwrap();
    }
    catalog.mark_deleted(&[blocks[0].uuid], 1, 2).unwrap();
    let chosen = catalog.compaction_inputs(2, 3, Some("dummy")).unwrap();
    assert_eq!(
        chosen
            .iter()
            .map(|entry| entry.meta.uuid)
            .collect::<Vec<_>>(),
        vec![blocks[3].uuid, blocks[4].uuid]
    );
    assert!(catalog
        .all_blocks_live(chosen.iter().map(|entry| entry.meta.uuid))
        .unwrap());
    assert!(!catalog.all_blocks_live([blocks[0].uuid]).unwrap());
    assert!(catalog
        .compaction_inputs(2, 3, Some("logs"))
        .unwrap()
        .is_empty());
}

#[test]
#[ignore = "production-sized catalog benchmark"]
fn bench_compaction_candidates_at_production_scale() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("catalog.sqlite");
    let catalog = Catalog::open(&path, "test").unwrap();
    let fixture = Connection::open(&path).unwrap();
    fixture
        .execute_batch(
            "WITH RECURSIVE numbers(n) AS (
             VALUES (1) UNION ALL SELECT n + 1 FROM numbers WHERE n < 270701
         )
         INSERT INTO blocks (uuid, bucket, signal, date, writer_id, level,
                             ts_min, ts_max, row_count, byte_size, schema_version)
         SELECT printf('00000000-0000-4000-8000-%012x', n), 'test',
                CASE WHEN n % 20 = 0 THEN 'logs' ELSE 'metrics' END,
                date('2026-01-01', printf('+%d days', n % 7)),
                '00000000-0000-4000-8000-000000000001',
                CASE WHEN n > 268050 THEN 1 ELSE 0 END,
                n, n, 100000, 256000 + n % 1700, 1
         FROM numbers",
        )
        .unwrap();
    drop(fixture);
    let started = std::time::Instant::now();
    let selected = catalog.compaction_inputs(8, 3, None).unwrap();
    eprintln!(
        "270,701 live catalog rows, {} candidates, planning {:?}",
        selected.len(),
        started.elapsed()
    );
    assert_eq!(selected.len(), 2 * 7 * 2 * 8);
}

/// D-054: inserting a block advances the persistent WAL high-water
/// atomically, monotonically, and per-`(writer, signal, shard)`; and the
/// `wal_seg_max`/`wal_shard` columns round-trip through `list_blocks`.
#[test]
fn wal_watermark_advances_monotonically_per_instance() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();
    let ts = 1_700_000_000_000_000_000;

    let with_wm = |seg: u64, shard: u32| {
        let mut m = meta(Uuid::now_v7(), writer, ts, 10);
        m.signal = "logs".into();
        m.wal_seg_max = Some(seg);
        m.wal_shard = Some(shard);
        m
    };

    // No blocks yet → absent (treated as 0 by the dedup).
    assert_eq!(cat.get_watermark(writer, "logs", 0).unwrap(), None);

    // First block on shard 0 at seg 5 sets the high-water.
    cat.insert_block(&with_wm(5, 0)).unwrap();
    assert_eq!(cat.get_watermark(writer, "logs", 0).unwrap(), Some(5));

    // A later (higher) segment advances it.
    cat.insert_block(&with_wm(9, 0)).unwrap();
    assert_eq!(cat.get_watermark(writer, "logs", 0).unwrap(), Some(9));

    // An out-of-order (lower) segment must NOT roll it back.
    cat.insert_block(&with_wm(7, 0)).unwrap();
    assert_eq!(cat.get_watermark(writer, "logs", 0).unwrap(), Some(9));

    // A different shard is an independent instance.
    assert_eq!(cat.get_watermark(writer, "logs", 3).unwrap(), None);
    cat.insert_block(&with_wm(2, 3)).unwrap();
    assert_eq!(cat.get_watermark(writer, "logs", 3).unwrap(), Some(2));
    assert_eq!(cat.get_watermark(writer, "logs", 0).unwrap(), Some(9));

    // A different signal is independent too.
    assert_eq!(cat.get_watermark(writer, "metrics", 0).unwrap(), None);

    // The columns round-trip through the catalog.
    let rows = cat.list_blocks().unwrap();
    let one = rows
        .iter()
        .find(|r| r.meta.wal_seg_max == Some(5) && r.meta.wal_shard == Some(0))
        .expect("seg=5 shard=0 block present with watermark columns");
    assert_eq!(one.meta.wal_shard, Some(0));

    // Direct advance_watermark is also monotonic (used by convergence).
    cat.advance_watermark(writer, "logs", 0, 4).unwrap();
    assert_eq!(cat.get_watermark(writer, "logs", 0).unwrap(), Some(9));
    cat.advance_watermark(writer, "logs", 0, 42).unwrap();
    assert_eq!(cat.get_watermark(writer, "logs", 0).unwrap(), Some(42));
}

#[test]
fn open_creates_schema_and_is_empty() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("cat.sqlite");
    let cat = Catalog::open(&path, "scry-dev").unwrap();
    assert_eq!(cat.block_count().unwrap(), 0);
    assert!(cat.list_blocks().unwrap().is_empty());
    assert_eq!(cat.bucket(), "scry-dev");
    drop(cat);

    let conn = Connection::open(path).unwrap();
    let version: u32 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, CATALOG_SCHEMA_VERSION);
}

#[test]
fn open_upgrades_v1_blocks_table_before_stamping_current_version() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("cat.sqlite");
    let conn = Connection::open(&path).unwrap();
    let live = Uuid::now_v7();
    let input = Uuid::now_v7();
    let output = Uuid::now_v7();
    let writer = Uuid::now_v7();
    conn.execute_batch(&format!(
        r#"
        PRAGMA foreign_keys = ON;
        CREATE TABLE blocks (
          uuid TEXT PRIMARY KEY, bucket TEXT NOT NULL, signal TEXT NOT NULL,
          date TEXT NOT NULL, writer_id TEXT NOT NULL, level INTEGER NOT NULL DEFAULT 0,
          ts_min INTEGER NOT NULL, ts_max INTEGER NOT NULL, row_count INTEGER NOT NULL,
          byte_size INTEGER NOT NULL, postings_size_bytes INTEGER,
          has_postings INTEGER NOT NULL DEFAULT 0, body_bloom_size_bytes INTEGER,
          has_body_bloom INTEGER NOT NULL DEFAULT 0, schema_version INTEGER NOT NULL,
          fingerprint BLOB, superseded_by TEXT REFERENCES blocks(uuid), deleted_at INTEGER
        );
        INSERT INTO blocks VALUES
          ('{live}', 'scry-dev', 'logs', '2023-11-14', '{writer}', 0,
           1, 2, 10, 100, NULL, 0, NULL, 0, 1, NULL, NULL, NULL),
          ('{output}', 'scry-dev', 'logs', '2023-11-14', '{writer}', 1,
           1, 2, 10, 100, NULL, 0, NULL, 0, 1, NULL, NULL, NULL),
          ('{input}', 'scry-dev', 'logs', '2023-11-14', '{writer}', 0,
           1, 2, 10, 100, NULL, 0, NULL, 0, 1, NULL, '{output}', NULL);
        PRAGMA user_version = 1;
        "#
    ))
    .unwrap();
    drop(conn);

    let cat = Catalog::open(&path, "scry-dev").unwrap();
    let live_rows = cat.list_blocks().unwrap();
    assert_eq!(live_rows.len(), 2);
    assert!(live_rows.iter().any(|entry| entry.meta.uuid == live));
    assert!(live_rows.iter().any(|entry| entry.meta.uuid == output));
    assert_eq!(cat.list_pending_reaps(0).unwrap().len(), 1);
    assert_eq!(cat.list_pending_reaps(0).unwrap()[0].entry.meta.uuid, input);
    drop(cat);

    let conn = Connection::open(path).unwrap();
    let columns: Vec<String> = conn
        .prepare("PRAGMA table_info(blocks)")
        .unwrap()
        .query_map([], |row| row.get(1))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert!(columns.iter().any(|name| name == "wal_seg_max"));
    assert!(columns.iter().any(|name| name == "wal_shard"));
    assert!(columns.iter().any(|name| name == "superseded"));
    let foreign_keys: usize = conn
        .prepare("PRAGMA foreign_key_list(blocks)")
        .unwrap()
        .query_map([], |_| Ok(()))
        .unwrap()
        .count();
    assert_eq!(foreign_keys, 0, "v3 removes the self-referential FK");
    let version: u32 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, CATALOG_SCHEMA_VERSION);
}

#[test]
fn reopen_preserves_rows() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("cat.sqlite");
    let writer = Uuid::now_v7();
    let uuid = Uuid::now_v7();
    {
        let cat = Catalog::open(&path, "scry-dev").unwrap();
        assert!(cat
            .insert_block(&meta(uuid, writer, 1_700_000_000_000_000_000, 100))
            .unwrap());
    }
    let cat = Catalog::open(&path, "scry-dev").unwrap();
    assert_eq!(cat.block_count().unwrap(), 1);
    let rows = cat.list_blocks().unwrap();
    assert_eq!(rows[0].meta.uuid, uuid);
    assert_eq!(rows[0].meta.row_count, 100);
    assert_eq!(rows[0].bucket, "scry-dev");
    assert_eq!(rows[0].level, 0);
    assert_eq!(rows[0].date, "2023-11-14"); // ts_min derived
}

#[test]
fn insert_is_idempotent_on_uuid() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();
    let uuid = Uuid::now_v7();
    let m = meta(uuid, writer, 1_700_000_000_000_000_000, 100);
    assert!(cat.insert_block(&m).unwrap(), "first insert is new");
    // Re-inserting the same uuid is a no-op (returns false) — blocks
    // are immutable, the existing row wins.
    assert!(!cat.insert_block(&m).unwrap(), "second insert is a no-op");
    assert_eq!(cat.block_count().unwrap(), 1);
}

#[test]
fn list_orders_by_date_then_ts_min() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();
    // Three blocks across two days; ensure they come back in
    // ascending ts_min order.
    let day1_early = 1_700_000_000_000_000_000;
    let day1_late = day1_early + 3_600_000_000_000;
    let day2 = day1_early + 86_400_000_000_000;
    cat.insert_block(&meta(Uuid::now_v7(), writer, day2, 30))
        .unwrap();
    cat.insert_block(&meta(Uuid::now_v7(), writer, day1_early, 10))
        .unwrap();
    cat.insert_block(&meta(Uuid::now_v7(), writer, day1_late, 20))
        .unwrap();
    let rows = cat.list_blocks().unwrap();
    let counts: Vec<u64> = rows.iter().map(|r| r.meta.row_count).collect();
    assert_eq!(counts, vec![10, 20, 30]);
}

#[test]
fn get_block_returns_none_for_unknown() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    assert!(cat.get_block(Uuid::now_v7()).unwrap().is_none());
}

#[test]
fn insert_honours_meta_level() {
    // The compactor writes blocks at level > 0; the level must survive
    // the insert (and a reconcile, which goes through insert_block too)
    // rather than being reset to 0.
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();
    let uuid = Uuid::now_v7();
    let mut m = meta(uuid, writer, 1_700_000_000_000_000_000, 100);
    m.level = 2;
    cat.insert_block(&m).unwrap();
    let rows = cat.list_blocks().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].level, 2);
    assert_eq!(rows[0].meta.level, 2);
}

#[test]
fn lineage_replay_is_order_independent_and_resolves_intermediate() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();
    let ts = 1_700_000_000_000_000_000;
    let leaf = Uuid::now_v7();
    let intermediate = Uuid::now_v7();
    let terminal = Uuid::now_v7();

    let mut b17 = meta(terminal, writer, ts, 10);
    b17.level = 2;
    b17.compacted_from = vec![leaf, intermediate];
    b17.compacted_from.sort_unstable();
    cat.insert_block(&b17).unwrap();

    let mut b9 = meta(intermediate, writer, ts, 10);
    b9.level = 1;
    b9.compacted_from = vec![leaf];
    cat.insert_block(&b9).unwrap();
    cat.insert_block(&meta(leaf, writer, ts, 10)).unwrap();

    assert_eq!(
        cat.resolve_terminal(leaf).unwrap(),
        scry_catalog::TerminalResolution::Unique(terminal)
    );
    assert_eq!(
        cat.resolve_terminal(intermediate).unwrap(),
        scry_catalog::TerminalResolution::Unique(terminal)
    );
    let live = cat.list_blocks().unwrap();
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].meta.uuid, terminal);
}

#[test]
fn incomparable_lineage_claims_fail_closed_as_fork() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();
    let ts = 1_700_000_000_000_000_000;
    let leaf = Uuid::now_v7();
    for _ in 0..2 {
        let mut output = meta(Uuid::now_v7(), writer, ts, 10);
        output.level = 1;
        output.compacted_from = vec![leaf];
        cat.insert_block(&output).unwrap();
    }
    assert!(matches!(
        cat.resolve_terminal(leaf).unwrap(),
        scry_catalog::TerminalResolution::Fork(ids) if ids.len() == 2
    ));
}

#[test]
fn stable_partition_pruning_keeps_extant_terminal_claims_only() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();
    let ts = 1_700_000_000_000_000_000;
    let leaf = Uuid::now_v7();
    let intermediate = Uuid::now_v7();
    let terminal = Uuid::now_v7();

    let mut middle = meta(intermediate, writer, ts, 1);
    middle.level = 1;
    middle.compacted_from = vec![leaf];
    cat.insert_block(&middle).unwrap();

    let mut top = meta(terminal, writer, ts, 1);
    top.level = 2;
    top.compacted_from = vec![leaf, intermediate];
    cat.insert_block(&top).unwrap();
    assert_eq!(cat.lineage_row_count().unwrap(), 3);

    let date = scry_catalog::date_dir(ts);
    assert_eq!(
        cat.prune_lineage_partition("dummy", &date, &[terminal])
            .unwrap(),
        1,
        "only the edge whose descendant sidecar disappeared is stale"
    );
    assert_eq!(cat.lineage_row_count().unwrap(), 2);
    assert_eq!(
        cat.resolve_terminal(leaf).unwrap(),
        scry_catalog::TerminalResolution::Unique(terminal)
    );
    assert_eq!(
        cat.resolve_terminal(intermediate).unwrap(),
        scry_catalog::TerminalResolution::Unique(terminal)
    );
}

#[test]
fn superseded_blocks_drop_out_of_list_blocks() {
    // The compaction supersede → delete lifecycle: once inputs point at
    // their merged replacement they must vanish from the query set, and
    // delete_blocks then drops the rows entirely.
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();
    let ts = 1_700_000_000_000_000_000;

    let in_a = Uuid::now_v7();
    let in_b = Uuid::now_v7();
    cat.insert_block(&meta(in_a, writer, ts, 10)).unwrap();
    cat.insert_block(&meta(in_b, writer, ts, 20)).unwrap();

    // Merged block at the next level, then supersede the two inputs.
    let merged = Uuid::now_v7();
    let mut merged_meta = meta(merged, writer, ts, 30);
    merged_meta.level = 1;
    cat.insert_block(&merged_meta).unwrap();
    cat.mark_superseded(&[in_a, in_b], merged).unwrap();
    let pending = cat.list_pending_reaps(0).unwrap();
    assert_eq!(pending.len(), 2, "both inputs are durable pending reaps");

    // Queries now see only the merged block; the inputs are hidden but
    // their rows still exist (grace window) — block_count counts them.
    let live = cat.list_blocks().unwrap();
    assert_eq!(live.len(), 1, "only the merged block is live");
    assert_eq!(live[0].meta.uuid, merged);
    assert_eq!(live[0].level, 1);

    // After the objects are deleted, drop the input rows.
    cat.delete_blocks(&[in_a, in_b]).unwrap();
    assert_eq!(cat.list_blocks().unwrap().len(), 1);
    assert!(cat.get_block(in_a).unwrap().is_none());
    assert!(cat.get_block(in_b).unwrap().is_none());
    assert!(cat.get_block(merged).unwrap().is_some());
}

#[test]
fn marked_deleted_blocks_drop_out_of_list_blocks() {
    // The retention reaper soft-deletes via `mark_deleted` so queries
    // stop listing a block before its objects are removed (the grace
    // window). `get_block` still finds the row until `delete_blocks`.
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();
    let ts = 1_700_000_000_000_000_000;

    let a = Uuid::now_v7();
    let b = Uuid::now_v7();
    cat.insert_block(&meta(a, writer, ts, 10)).unwrap();
    cat.insert_block(&meta(b, writer, ts, 20)).unwrap();
    assert_eq!(cat.list_blocks().unwrap().len(), 2);

    // Soft-delete A: it leaves the live set immediately, but the row
    // (and so block_count) still exists during the grace window.
    cat.mark_deleted(&[a], ts + 1, ts + 1).unwrap();
    let live = cat.list_blocks().unwrap();
    assert_eq!(live.len(), 1, "marked block is hidden from queries");
    assert_eq!(live[0].meta.uuid, b);
    assert!(
        cat.get_block(a).unwrap().is_some(),
        "row survives until delete_blocks"
    );

    // Hard delete drops the row.
    cat.delete_blocks(&[a]).unwrap();
    assert!(cat.get_block(a).unwrap().is_none());
    assert_eq!(cat.list_blocks().unwrap().len(), 1);
}

/// A soft-deleted block stays discoverable as *pending deletion work*
/// until its durable grace deadline passes — and then indefinitely, until
/// something actually reaps it.
///
/// This is what makes an interrupted grace window recoverable. Before the
/// deadline was persisted, a crash mid-grace left the row invisible to
/// `list_blocks` (deleted) and to the planner (never re-selected), so its
/// objects leaked forever.
#[test]
fn pending_deletions_appear_only_once_their_grace_has_elapsed() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();
    let ts = 1_700_000_000_000_000_000;

    let a = Uuid::now_v7();
    cat.insert_block(&meta(a, writer, ts, 10)).unwrap();

    let deleted_at = ts + 1;
    let eligible_at = deleted_at + 600_000_000_000; // +600s grace
    cat.mark_deleted(&[a], deleted_at, eligible_at).unwrap();

    // Mid-grace: hidden from queries, but not yet reapable.
    assert!(cat.list_blocks().unwrap().is_empty());
    assert!(
        cat.list_pending_deletions(eligible_at - 1)
            .unwrap()
            .is_empty(),
        "a block inside its grace window must not be reaped yet"
    );

    // At the deadline it becomes eligible (boundary is inclusive).
    let due = cat.list_pending_deletions(eligible_at).unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].meta.uuid, a);

    // It stays pending across restarts/passes until actually reaped —
    // the property the old in-process sleep could not provide.
    assert_eq!(
        cat.list_pending_deletions(eligible_at + 1_000_000_000)
            .unwrap()
            .len(),
        1,
        "pending work must persist until it is done"
    );

    cat.delete_blocks(&[a]).unwrap();
    assert!(cat.list_pending_deletions(u64::MAX).unwrap().is_empty());
}

/// Re-staging a block already awaiting deletion never shortens the grace
/// window a concurrent reader may be relying on, and never rewrites the
/// original `deleted_at`.
#[test]
fn restaging_a_pending_deletion_only_extends_its_grace() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();
    let ts = 1_700_000_000_000_000_000;

    let a = Uuid::now_v7();
    cat.insert_block(&meta(a, writer, ts, 10)).unwrap();

    let first_eligible = ts + 1_000;
    cat.mark_deleted(&[a], ts, first_eligible).unwrap();

    // An earlier deadline must not win.
    cat.mark_deleted(&[a], ts + 500, first_eligible - 500)
        .unwrap();
    assert!(
        cat.list_pending_deletions(first_eligible - 1)
            .unwrap()
            .is_empty(),
        "a re-stage must not pull the deadline earlier"
    );

    // A later one does.
    let later = first_eligible + 5_000;
    cat.mark_deleted(&[a], ts + 600, later).unwrap();
    assert!(
        cat.list_pending_deletions(later - 1).unwrap().is_empty(),
        "the extended deadline should now apply"
    );
    assert_eq!(cat.list_pending_deletions(later).unwrap().len(), 1);
}

#[tokio::test]
async fn reconcile_walks_bucket_and_upserts_sidecars() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());

    // Plant three sidecars in the bucket. Also drop a non-sidecar
    // object and one malformed sidecar — they should be observed
    // (malformed → failed; non-meta.json → ignored entirely).
    let writer = Uuid::now_v7();
    let metas: Vec<BlockMeta> = (0..3)
        .map(|i| {
            meta(
                Uuid::now_v7(),
                writer,
                1_700_000_000_000_000_000 + i * 86_400_000_000_000,
                10 * (i + 1),
            )
        })
        .collect();
    for m in &metas {
        let path = ObjPath::from(scry_block::block_path(
            &m.signal,
            m.ts_min_unix_nano,
            m.writer_id,
            m.uuid,
            "meta.json",
        ));
        let body = serde_json::to_vec_pretty(m).unwrap();
        store.put(&path, PutPayload::from(body)).await.unwrap();
    }
    // Decoy parquet — should be ignored by the reconciler.
    store
        .put(
            &ObjPath::from("dummy/2025/01/01/abc/def.parquet"),
            PutPayload::from(Bytes::from_static(b"not a sidecar")),
        )
        .await
        .unwrap();
    // Malformed telemetry sidecar — should bump `failed`.
    store
        .put(
            &ObjPath::from("dummy/2025/01/01/abc/bad.meta.json"),
            PutPayload::from(Bytes::from_static(b"{not-json")),
        )
        .await
        .unwrap();
    // Control-plane objects can use the same suffix but must be classified
    // before any GET or BlockMeta parse attempt.
    for path in [
        "_catalog/decoy.meta.json",
        "_scry/errors/v1/projections/commit.meta.json",
        "_scry/alerts/v1/rules/rule.meta.json",
    ] {
        store
            .put(
                &ObjPath::from(path),
                PutPayload::from(Bytes::from_static(b"{not-block-meta")),
            )
            .await
            .unwrap();
    }

    let report = cat.reconcile_from_bucket(store.as_ref()).await.unwrap();
    assert_eq!(report.seen, 4, "three good + one malformed sidecar = 4");
    assert_eq!(report.inserted, 3);
    assert_eq!(report.already_present, 0);
    assert_eq!(report.failed, 1);
    assert_eq!(cat.block_count().unwrap(), 3);

    // Second reconcile pass: everything is `already_present`, nothing
    // newly inserted. Idempotency under repeated bootstrap.
    let again = cat.reconcile_from_bucket(store.as_ref()).await.unwrap();
    assert_eq!(again.inserted, 0);
    assert_eq!(again.already_present, 3);
    assert_eq!(again.failed, 1);
}

/// An `InMemory` store that can end its listing with an error after `n`
/// entries — exactly how a paginated `object_store` listing fails: the stream
/// yields what it has, then one error, then ends — and can fail GETs of one
/// path with a chosen error.
#[derive(Debug)]
struct FaultyStore {
    inner: InMemory,
    list_error_after: Option<usize>,
    get_error: Option<(String, MakeError)>,
}

/// Builds the injected error for a failing GET from its path.
type MakeError = fn(String) -> object_store::Error;

impl FaultyStore {
    fn new(inner: InMemory) -> Self {
        Self {
            inner,
            list_error_after: None,
            get_error: None,
        }
    }
}

impl std::fmt::Display for FaultyStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FaultyStore")
    }
}

fn generic_error(path: String) -> object_store::Error {
    object_store::Error::Generic {
        store: "FaultyStore",
        source: format!("injected failure for {path}").into(),
    }
}

fn not_found_error(path: String) -> object_store::Error {
    object_store::Error::NotFound {
        path,
        source: "injected 404".into(),
    }
}

#[async_trait::async_trait]
impl ObjectStore for FaultyStore {
    async fn put_opts(
        &self,
        p: &ObjPath,
        v: PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(p, v, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &ObjPath,
        o: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(
        &self,
        p: &ObjPath,
        o: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if let Some((path, make)) = &self.get_error {
            if path == p.as_ref() {
                return Err(make(path.clone()));
            }
        }
        self.inner.get_opts(p, o).await
    }
    fn delete_stream(
        &self,
        p: futures::stream::BoxStream<'static, object_store::Result<ObjPath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjPath>> {
        self.inner.delete_stream(p)
    }
    fn list(
        &self,
        p: Option<&ObjPath>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        use futures::StreamExt;
        let inner = self.inner.list(p);
        match self.list_error_after {
            None => inner,
            Some(n) => inner
                .take(n)
                .chain(futures::stream::once(async {
                    Err(generic_error("list page 2".into()))
                }))
                .boxed(),
        }
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&ObjPath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(
        &self,
        f: &ObjPath,
        t: &ObjPath,
        o: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(f, t, o).await
    }
    async fn rename_opts(
        &self,
        f: &ObjPath,
        t: &ObjPath,
        o: object_store::RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(f, t, o).await
    }
}

async fn upload_meta(store: &InMemory, m: &BlockMeta) -> String {
    let path = scry_block::block_path(
        &m.signal,
        m.ts_min_unix_nano,
        m.writer_id,
        m.uuid,
        "meta.json",
    );
    store
        .put(
            &ObjPath::from(path.as_str()),
            PutPayload::from(serde_json::to_vec(m).unwrap()),
        )
        .await
        .unwrap();
    path
}

#[tokio::test]
async fn reconcile_fails_when_the_listing_fails_part_way() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let inner = InMemory::new();
    let writer = Uuid::now_v7();
    for i in 0..3u64 {
        upload_meta(
            &inner,
            &meta(Uuid::now_v7(), writer, 1_700_000_000_000_000_000 + i, 10),
        )
        .await;
    }
    let mut store = FaultyStore::new(inner);
    // The first "page" arrives, then the listing fails. Before the fix this
    // logged a warning and returned Ok, reporting a truncated bucket as a
    // complete one to callers that then compact and stage deletions.
    store.list_error_after = Some(1);
    let error = cat.reconcile_from_bucket(&store).await.unwrap_err();
    assert!(
        format!("{error:#}").contains("listing is incomplete"),
        "{error:#}"
    );
}

#[tokio::test]
async fn reconcile_reports_unfetchable_sidecars_as_incomplete_but_not_vanished_ones() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let inner = InMemory::new();
    let writer = Uuid::now_v7();
    let good = meta(Uuid::now_v7(), writer, 1_700_000_000_000_000_000, 10);
    let flaky = meta(Uuid::now_v7(), writer, 1_700_000_000_000_000_001, 10);
    upload_meta(&inner, &good).await;
    let flaky_path = upload_meta(&inner, &flaky).await;
    let mut store = FaultyStore::new(inner);

    // A transient GET failure: listed, committed, but not applied.
    store.get_error = Some((flaky_path.clone(), generic_error));
    let report = cat.reconcile_from_bucket(&store).await.unwrap();
    assert_eq!(report.inserted, 1);
    assert_eq!(report.unapplied, 1);
    assert_eq!(report.failed, 0);
    assert!(!report.is_complete());
    let refusal = report.ensure_complete("compact").unwrap_err().to_string();
    assert!(refusal.contains("refusing to compact"), "{refusal}");

    // A 404 means a peer deleted it between LIST and GET: gone, not a gap.
    store.get_error = Some((flaky_path, not_found_error));
    let report = cat.reconcile_from_bucket(&store).await.unwrap();
    assert_eq!(report.unapplied, 0);
    assert!(report.is_complete());
    report.ensure_complete("compact").unwrap();

    // Healthy again: the block lands.
    store.get_error = None;
    let report = cat.reconcile_from_bucket(&store).await.unwrap();
    assert_eq!(report.inserted, 1);
    assert!(report.is_complete());
    assert!(cat.has_block(flaky.uuid).unwrap());
}

fn pairs(items: &[(&str, &str)]) -> Vec<(String, String)> {
    items
        .iter()
        .map(|(n, v)| (n.to_string(), v.to_string()))
        .collect()
}

#[test]
fn label_cache_warm_enumerate_and_reap() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let a = Uuid::now_v7();
    let b = Uuid::now_v7();
    let cold = Uuid::now_v7();

    // Nothing warmed yet.
    assert!(cat.warmed_blocks(&[a, b, cold]).unwrap().is_empty());

    // Warm two blocks with overlapping + distinct labels.
    cat.upsert_block_labels(a, &pairs(&[("service", "api"), ("env", "prod")]))
        .unwrap();
    cat.upsert_block_labels(b, &pairs(&[("service", "web"), ("env", "prod")]))
        .unwrap();

    let warmed = cat.warmed_blocks(&[a, b, cold]).unwrap();
    assert!(warmed.contains(&a) && warmed.contains(&b) && !warmed.contains(&cold));

    // Names: union across a+b, deduped + sorted.
    assert_eq!(
        cat.distinct_label_names(&[a, b]).unwrap(),
        vec!["env".to_string(), "service".to_string()]
    );
    // Values scoped to blocks: querying only `a` sees only its service value.
    assert_eq!(
        cat.distinct_label_values("service", &[a]).unwrap(),
        vec!["api"]
    );
    // Across both, deduped + sorted.
    assert_eq!(
        cat.distinct_label_values("service", &[a, b]).unwrap(),
        vec!["api".to_string(), "web".to_string()]
    );
    assert_eq!(
        cat.distinct_label_values("env", &[a, b]).unwrap(),
        vec!["prod"]
    );
    // Empty candidate set → empty result (no panic on IN ()).
    assert!(cat.distinct_label_names(&[]).unwrap().is_empty());

    // Idempotent re-warm doesn't duplicate.
    cat.upsert_block_labels(a, &pairs(&[("service", "api"), ("env", "prod")]))
        .unwrap();
    assert_eq!(
        cat.distinct_label_values("service", &[a]).unwrap(),
        vec!["api"]
    );

    // Deleting a block reaps its label rows + warmed marker.
    cat.delete_blocks(&[a]).unwrap();
    assert!(!cat.warmed_blocks(&[a]).unwrap().contains(&a));
    assert_eq!(
        cat.distinct_label_values("service", &[a]).unwrap(),
        Vec::<String>::new()
    );
    // b is untouched.
    assert_eq!(
        cat.distinct_label_values("service", &[b]).unwrap(),
        vec!["web"]
    );
}

#[test]
fn label_cache_warms_a_label_less_block() {
    // A block with zero labels must still be recorded as warmed, so the
    // metadata handler doesn't rescan its postings on every request.
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let u = Uuid::now_v7();
    cat.upsert_block_labels(u, &[]).unwrap();
    assert!(cat.warmed_blocks(&[u]).unwrap().contains(&u));
    assert!(cat.distinct_label_names(&[u]).unwrap().is_empty());
}

#[test]
fn label_prewarm_selects_only_live_overlapping_unwarmed_postings_blocks() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();

    let make = |signal: &str, start: u64, postings: bool| {
        let mut m = meta(Uuid::now_v7(), writer, start, 1);
        m.signal = signal.to_string();
        m.has_postings = postings;
        m.postings_size_bytes = postings.then_some(123);
        m
    };
    let old = make("metrics", 100, true); // ts_max=10_000_000_100
    let recent = make("metrics", 20_000_000_000, true);
    let newest = make("metrics", 30_000_000_000, true);
    let logs = make("logs", 25_000_000_000, true);
    let no_postings = make("metrics", 25_000_000_000, false);
    let retired = make("metrics", 27_000_000_000, true);
    for m in [&old, &recent, &newest, &logs, &no_postings, &retired] {
        cat.insert_block(m).unwrap();
    }
    cat.upsert_block_labels(recent.uuid, &pairs(&[("env", "prod")]))
        .unwrap();
    cat.mark_superseded(&[retired.uuid], newest.uuid).unwrap();

    // Inclusive overlap, signal, postings, liveness and warmed-state filters all
    // apply; newest blocks are returned first and the caller can bound work.
    let got = cat
        .list_unwarmed_postings_blocks("metrics", Some(20_000_000_000), Some(40_000_000_000), 10)
        .unwrap();
    assert_eq!(
        got.iter().map(|e| e.meta.uuid).collect::<Vec<_>>(),
        vec![newest.uuid]
    );
    assert!(cat
        .list_unwarmed_postings_blocks("metrics", None, None, 0)
        .unwrap()
        .is_empty());
    let bounded = cat
        .list_unwarmed_postings_blocks("metrics", None, None, 1)
        .unwrap();
    assert_eq!(bounded[0].meta.uuid, newest.uuid);
}

#[test]
fn persisted_label_pairs_are_scoped_to_signal_and_live_blocks() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();
    let mut metrics = meta(Uuid::now_v7(), writer, 100, 1);
    metrics.signal = "metrics".into();
    metrics.has_postings = true;
    let mut logs = meta(Uuid::now_v7(), writer, 200, 1);
    logs.signal = "logs".into();
    logs.has_postings = true;
    let mut retired = meta(Uuid::now_v7(), writer, 300, 1);
    retired.signal = "metrics".into();
    retired.has_postings = true;
    for m in [&metrics, &logs, &retired] {
        cat.insert_block(m).unwrap();
    }
    cat.upsert_block_labels(metrics.uuid, &pairs(&[("service", "api"), ("env", "prod")]))
        .unwrap();
    cat.upsert_block_labels(logs.uuid, &pairs(&[("service", "worker")]))
        .unwrap();
    cat.upsert_block_labels(retired.uuid, &pairs(&[("gone", "yes")]))
        .unwrap();
    cat.mark_superseded(&[retired.uuid], metrics.uuid).unwrap();

    let loaded = cat
        .load_block_label_pairs("metrics", &[metrics.uuid, logs.uuid, retired.uuid])
        .unwrap();
    assert_eq!(loaded.len(), 2);
    assert!(loaded.iter().all(|p| p.block_uuid == metrics.uuid));
    assert_eq!(
        loaded
            .iter()
            .map(|p| (p.name.as_str(), p.value.as_str()))
            .collect::<Vec<_>>(),
        vec![("env", "prod"), ("service", "api")]
    );
    assert!(cat
        .load_block_label_pairs("metrics", &[])
        .unwrap()
        .is_empty());
}

#[test]
fn poll_cursor_absent_then_advances_monotonically() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();

    // No cursor yet for an unseen partition.
    assert_eq!(
        cat.get_cursor("metrics", writer, "2026-05-30").unwrap(),
        None
    );

    // First observation sets it.
    let u1 = Uuid::now_v7();
    cat.advance_cursor("metrics", writer, "2026-05-30", u1)
        .unwrap();
    assert_eq!(
        cat.get_cursor("metrics", writer, "2026-05-30").unwrap(),
        Some(u1)
    );

    // A newer (lexically-greater, since v7) UUID advances the cursor.
    let u2 = Uuid::now_v7();
    assert!(u2 > u1, "v7 UUIDs minted later sort greater");
    cat.advance_cursor("metrics", writer, "2026-05-30", u2)
        .unwrap();
    assert_eq!(
        cat.get_cursor("metrics", writer, "2026-05-30").unwrap(),
        Some(u2)
    );

    // Re-applying an older observation is a no-op (monotonic high-water mark).
    cat.advance_cursor("metrics", writer, "2026-05-30", u1)
        .unwrap();
    assert_eq!(
        cat.get_cursor("metrics", writer, "2026-05-30").unwrap(),
        Some(u2),
        "an out-of-order older UUID must not roll the cursor backward"
    );
}

#[test]
fn poll_cursors_are_keyed_per_signal_writer_date_and_listed() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let w1 = Uuid::now_v7();
    let w2 = Uuid::now_v7();

    cat.advance_cursor("metrics", w1, "2026-05-30", Uuid::now_v7())
        .unwrap();
    cat.advance_cursor("logs", w1, "2026-05-30", Uuid::now_v7())
        .unwrap();
    cat.advance_cursor("metrics", w2, "2026-05-30", Uuid::now_v7())
        .unwrap();
    cat.advance_cursor("metrics", w1, "2026-05-29", Uuid::now_v7())
        .unwrap();

    // Distinct keys → four independent cursors.
    let mut cursors = cat.list_cursors().unwrap();
    assert_eq!(cursors.len(), 4);

    // Each is individually retrievable; a different key is absent.
    assert!(cat
        .get_cursor("metrics", w1, "2026-05-30")
        .unwrap()
        .is_some());
    assert!(cat
        .get_cursor("traces", w1, "2026-05-30")
        .unwrap()
        .is_none());

    // list_cursors round-trips the (signal, writer, date) tuples.
    cursors.sort();
    assert!(cursors.contains(&("logs".to_string(), w1, "2026-05-30".to_string())));
    assert!(cursors.contains(&("metrics".to_string(), w2, "2026-05-30".to_string())));

    // list_cursor_heads carries the same keys plus each high-water UUID.
    let heads = cat.list_cursor_heads().unwrap();
    assert_eq!(heads.len(), 4);
    for head in heads {
        assert_eq!(
            cat.get_cursor(&head.signal, head.writer_id, &head.date)
                .unwrap(),
            Some(head.highest)
        );
    }
}

/// A WAL-recovery block's UUID is a content hash in v4 shape. It must never
/// become a cursor's high-water mark: it usually sorts after every v7 UUID the
/// writer will mint, so the cursor would jump past all of them.
#[test]
fn only_v7_uuids_move_a_cursor_and_a_legacy_v4_cursor_heals() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("cat.sqlite");
    let cat = Catalog::open(&path, "scry-dev").unwrap();
    let writer = Uuid::now_v7();
    let v4_high = Uuid::parse_str("f0000000-0000-4000-8000-000000000000").unwrap();

    cat.advance_cursor("logs", writer, "2026-05-30", v4_high)
        .unwrap();
    assert_eq!(
        cat.get_cursor("logs", writer, "2026-05-30").unwrap(),
        None,
        "a v4 UUID does not create a cursor"
    );
    let v7 = Uuid::now_v7();
    cat.advance_cursor("logs", writer, "2026-05-30", v7)
        .unwrap();
    cat.advance_cursor("logs", writer, "2026-05-30", v4_high)
        .unwrap();
    assert_eq!(
        cat.get_cursor("logs", writer, "2026-05-30").unwrap(),
        Some(v7),
        "a v4 UUID does not advance one either, though it sorts higher"
    );

    // A catalog written before the rule may already hold a v4 high-water
    // mark. The next v7 observation replaces it despite sorting lower.
    Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE poll_cursors SET highest_uuid = ?1",
            [v4_high.to_string()],
        )
        .unwrap();
    let next = Uuid::now_v7();
    assert!(next < v4_high);
    cat.advance_cursor("logs", writer, "2026-05-30", next)
        .unwrap();
    assert_eq!(
        cat.get_cursor("logs", writer, "2026-05-30").unwrap(),
        Some(next)
    );
}

#[test]
fn has_block_sees_every_row_regardless_of_liveness() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();
    let live = meta(Uuid::now_v7(), writer, 1_700_000_000_000_000_000, 10);
    let hidden = meta(Uuid::now_v7(), writer, 1_700_000_000_000_000_001, 10);
    cat.insert_block(&live).unwrap();
    cat.insert_block(&hidden).unwrap();
    cat.mark_deleted(&[hidden.uuid], 1, 2).unwrap();

    assert!(cat.has_block(live.uuid).unwrap());
    assert!(cat.has_block(hidden.uuid).unwrap(), "soft-deleted is known");
    assert!(!cat.has_block(Uuid::now_v7()).unwrap());
}

/// Lineage learned from the *bucket* (a merged block's `compacted_from`, as
/// `reconcile_from_bucket` replays it) hides the inputs from queries but does
/// **not** schedule their objects for deletion — `list_pending_reaps` requires
/// a `reap_eligible_at`, which only `mark_superseded` or an explicit staging
/// call sets.
///
/// This is the crash-recovery shape: a merge PUT its `meta.json` (the commit
/// point) and died before publishing. Whoever reconciles next must stage the
/// recovered inputs, or their objects leak with nothing left to notice them.
#[test]
fn lineage_recovered_from_the_bucket_needs_explicit_reap_staging() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();
    let ts = 1_700_000_000_000_000_000;

    let in_a = Uuid::now_v7();
    let in_b = Uuid::now_v7();
    cat.insert_block(&meta(in_a, writer, ts, 10)).unwrap();
    cat.insert_block(&meta(in_b, writer, ts, 20)).unwrap();

    // The merged block arrives carrying its ancestry, exactly as a sidecar
    // read back off the bucket would.
    let merged = Uuid::now_v7();
    let mut merged_meta = meta(merged, writer, ts, 30);
    merged_meta.level = 1;
    merged_meta.compacted_from = {
        let mut v = vec![in_a, in_b];
        v.sort_unstable();
        v
    };
    cat.insert_block(&merged_meta).unwrap();

    // Query correctness is already right: inputs are hidden, merged is live.
    let live = cat.list_blocks().unwrap();
    assert_eq!(live.len(), 1, "inputs superseded by lineage");
    assert_eq!(live[0].meta.uuid, merged);

    // But physical cleanup is not scheduled — the leak.
    assert!(
        cat.list_pending_reaps(u64::MAX).unwrap().is_empty(),
        "lineage alone must not schedule deletion"
    );

    // Staging is what closes the gap.
    let staged = cat.stage_unstaged_superseded(ts).unwrap();
    assert_eq!(staged, 2, "both recovered inputs staged");
    let mut pending: Vec<Uuid> = cat
        .list_pending_reaps(ts)
        .unwrap()
        .into_iter()
        .map(|p| p.entry.meta.uuid)
        .collect();
    pending.sort_unstable();
    let mut expect = vec![in_a, in_b];
    expect.sort_unstable();
    assert_eq!(pending, expect);

    // Idempotent: a second staging pass must not move an existing deadline.
    assert_eq!(
        cat.stage_unstaged_superseded(ts + 10_000).unwrap(),
        0,
        "already-staged rows keep their original deadline"
    );
    assert_eq!(cat.list_pending_reaps(ts).unwrap().len(), 2);
}

/// `live_block_stats` must agree with the two scans it replaces, and must
/// count the same rows `list_blocks` returns.
///
/// The trap this pins: status counting a *different* set than queries read. If
/// the predicate here ever drifts from `list_blocks`, the reported catalog size
/// stops describing the catalog anyone is actually querying — and it would
/// drift silently, because both numbers still look plausible on their own.
#[test]
fn live_block_stats_matches_the_scans_it_replaces() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();
    let ts = 1_700_000_000_000_000_000;

    // Three L0 blocks of 10 rows, two L1 of 100, one L2 of 1000.
    let at_level = |level: u32, rows: u64| {
        let mut m = meta(Uuid::now_v7(), writer, ts, rows);
        m.level = level;
        cat.insert_block(&m).unwrap();
        m.uuid
    };
    let l0: Vec<Uuid> = (0..3).map(|_| at_level(0, 10)).collect();
    let l1: Vec<Uuid> = (0..2).map(|_| at_level(1, 100)).collect();
    at_level(2, 1000);

    let stats = cat.live_block_stats().unwrap();
    assert_eq!(stats.blocks, 6);
    assert_eq!(stats.rows, 3 * 10 + 2 * 100 + 1000);
    assert_eq!(
        stats
            .by_level
            .iter()
            .map(|l| (l.level, l.blocks, l.rows, l.bytes))
            .collect::<Vec<_>>(),
        vec![
            (0, 3, 30, 3 * 10 * 64),
            (1, 2, 200, 2 * 100 * 64),
            (2, 1, 1000, 1000 * 64),
        ],
        "levels ascending, each carrying its own blocks, rows, and bytes"
    );
    assert_eq!(stats.blocks as usize, cat.block_count().unwrap());
    assert_eq!(stats.rows, cat.live_row_count().unwrap());

    // A superseded block leaves the live set the moment it is superseded,
    // before any object is reaped.
    let merged = Uuid::now_v7();
    cat.mark_superseded(&l0, merged).unwrap();
    let stats = cat.live_block_stats().unwrap();
    assert_eq!(stats.blocks, 3, "the three superseded L0 blocks are gone");
    assert_eq!(stats.rows, 2 * 100 + 1000);
    assert!(
        !stats.by_level.iter().any(|l| l.level == 0),
        "a level with no live blocks is absent, not a zero row"
    );

    // So does a soft-deleted one, while its grace window runs.
    cat.mark_deleted(&l1[..1], ts, ts + 600_000_000_000)
        .unwrap();
    let stats = cat.live_block_stats().unwrap();
    assert_eq!(stats.blocks, 2);
    assert_eq!(stats.blocks as usize, cat.block_count().unwrap());
    assert_eq!(stats.rows, cat.live_row_count().unwrap());
    assert_eq!(
        stats.blocks as usize,
        cat.list_blocks().unwrap().len(),
        "status counts exactly what a query would read"
    );
}

/// `list_source_blocks` filters by signal, schema version, applies cursor
/// pagination and LIMIT, and excludes deleted/superseded blocks.
#[test]
fn list_source_blocks_filters_paginates_and_excludes_non_live() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "test-bucket").unwrap();
    let writer = Uuid::from_u128(0x11);

    let logs_v3 = |uuid_val: u128, ts_min: u64| {
        let mut m = meta(Uuid::from_u128(uuid_val), writer, ts_min, 10);
        m.signal = "logs".into();
        m.schema_version = 3;
        m
    };
    let metrics_v1 = |uuid_val: u128, ts_min: u64| {
        let mut m = meta(Uuid::from_u128(uuid_val), writer, ts_min, 10);
        m.signal = "metrics".into();
        m.schema_version = 1;
        m
    };
    let logs_v2 = |uuid_val: u128, ts_min: u64| {
        let mut m = meta(Uuid::from_u128(uuid_val), writer, ts_min, 10);
        m.signal = "logs".into();
        m.schema_version = 2;
        m
    };

    // Insert a mix of signals and schema versions. Use ts_min values that
    // map to different dates so ordering is exercised.
    let day1: u64 = 1_700_000_000_000_000_000; // 2023-11-14
    let day2: u64 = 1_700_100_000_000_000_000; // 2023-11-16

    // 3 logs-v3 blocks across 2 dates
    let a = logs_v3(0xA0, day1);
    let b = logs_v3(0xB0, day1 + 1_000_000_000);
    let c = logs_v3(0xC0, day2);
    // 1 metrics block, 1 logs-v2 block — should never appear
    let m = metrics_v1(0xD0, day1);
    let old = logs_v2(0xE0, day1);

    for block in [&a, &b, &c, &m, &old] {
        cat.insert_block(block).unwrap();
    }

    // Unfiltered: all 3 logs-v3 blocks returned, ordered by (date, uuid)
    let all = cat.list_source_blocks("logs", 3, None, 100).unwrap();
    assert_eq!(all.len(), 3);
    assert_eq!(all[0].meta.uuid, a.uuid);
    assert_eq!(all[1].meta.uuid, b.uuid);
    assert_eq!(all[2].meta.uuid, c.uuid);

    // LIMIT works
    let page = cat.list_source_blocks("logs", 3, None, 2).unwrap();
    assert_eq!(page.len(), 2);
    assert_eq!(page[0].meta.uuid, a.uuid);
    assert_eq!(page[1].meta.uuid, b.uuid);

    // Cursor pagination: after the second block, only the third is returned
    let cursor = format!("{}/{}", page[1].date, page[1].meta.uuid);
    let next = cat
        .list_source_blocks("logs", 3, Some(&cursor), 100)
        .unwrap();
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].meta.uuid, c.uuid);

    // Cursor past the last entry: returns nothing (caller wraps)
    let last_cursor = format!("{}/{}", next[0].date, next[0].meta.uuid);
    let empty = cat
        .list_source_blocks("logs", 3, Some(&last_cursor), 100)
        .unwrap();
    assert!(empty.is_empty());

    // Empty cursor string behaves like None (starts from beginning)
    let from_start = cat.list_source_blocks("logs", 3, Some(""), 100).unwrap();
    assert_eq!(from_start.len(), 3);

    // Superseded blocks are excluded
    cat.stage_superseded(&[a.uuid], c.uuid, 0).unwrap();
    let after_supersede = cat.list_source_blocks("logs", 3, None, 100).unwrap();
    assert_eq!(after_supersede.len(), 2);
    assert!(after_supersede.iter().all(|e| e.meta.uuid != a.uuid));

    // Deleted blocks are excluded
    let ts = day2 + 1_000_000_000;
    cat.mark_deleted(&[b.uuid], ts, ts + 600_000_000_000)
        .unwrap();
    let after_delete = cat.list_source_blocks("logs", 3, None, 100).unwrap();
    assert_eq!(after_delete.len(), 1);
    assert_eq!(after_delete[0].meta.uuid, c.uuid);

    // Different signal filter
    let metrics = cat.list_source_blocks("metrics", 1, None, 100).unwrap();
    assert_eq!(metrics.len(), 1);
    assert_eq!(metrics[0].meta.uuid, m.uuid);
}

/// Scale measurement for the full walk's `meta_json_size_bytes` backfill, at
/// roughly gothab's catalog size (188k rows, nearly all pre-v0.24). Run
/// deliberately in release:
/// `cargo test --release -p scry-catalog --test roundtrip -- --ignored --nocapture backfill_scale`.
/// `BACKFILL_ROWS` overrides the row count. Prints timings; asserts counts.
#[test]
#[ignore = "scale measurement; run deliberately in release"]
fn backfill_scale() {
    let rows: usize = std::env::var("BACKFILL_ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200_000);
    let tmp = TempDir::new().unwrap();
    let catalog = Catalog::open(&tmp.path().join("catalog.sqlite"), "test").unwrap();
    let writer = Uuid::now_v7();
    let started = std::time::Instant::now();
    let uuids: Vec<Uuid> = (0..rows)
        .map(|i| {
            let m = meta(Uuid::now_v7(), writer, 1_000 + i as u64, 10);
            catalog.insert_block(&m).unwrap();
            m.uuid
        })
        .collect();
    eprintln!("insert {rows} rows: {:?}", started.elapsed());

    let started = std::time::Instant::now();
    let missing = catalog.uuids_missing_meta_json_size().unwrap();
    eprintln!("uuids_missing_meta_json_size: {:?}", started.elapsed());
    assert_eq!(missing.len(), rows);

    let sizes: Vec<(Uuid, u64)> = uuids.iter().map(|u| (*u, 300_000)).collect();
    let started = std::time::Instant::now();
    let mut filled = 0;
    let mut slowest = std::time::Duration::ZERO;
    for chunk in sizes.chunks(4096) {
        let t = std::time::Instant::now();
        filled += catalog.backfill_meta_json_sizes(chunk).unwrap();
        slowest = slowest.max(t.elapsed());
    }
    eprintln!(
        "backfill {filled} rows: {:?} total, slowest 4096-row chunk (one catalog lock hold) {slowest:?}",
        started.elapsed()
    );
    assert_eq!(filled, rows);

    let started = std::time::Instant::now();
    assert!(catalog.uuids_missing_meta_json_size().unwrap().is_empty());
    eprintln!(
        "converged uuids_missing_meta_json_size: {:?}",
        started.elapsed()
    );
}

#[test]
fn distinct_labels_chunk_over_large_block_sets() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let mut ids = Vec::with_capacity(650);
    for i in 0..650 {
        let u = Uuid::now_v7();
        ids.push(u);
        if i == 0 || i == 649 {
            cat.upsert_block_labels(
                u,
                &pairs(&[("service", &format!("svc-{i}")), (&format!("k-{i}"), "v")]),
            )
            .unwrap();
        }
    }

    assert_eq!(
        cat.distinct_label_names(&ids).unwrap(),
        vec!["k-0", "k-649", "service"]
    );
    assert_eq!(
        cat.distinct_label_values("service", &ids).unwrap(),
        vec!["svc-0", "svc-649"]
    );
}

#[test]
fn out_of_order_ancestor_insert_marks_superseded_by_and_stages() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();
    let ancestor = meta(Uuid::now_v7(), writer, 1_000_000_000, 10);
    let mut descendant = meta(Uuid::now_v7(), writer, 1_000_000_000, 10);
    descendant.level = 1;
    descendant.compacted_from = vec![ancestor.uuid];

    // Descendant arrives in catalog before ancestor (e.g. during out-of-order reconciliation).
    cat.insert_block(&descendant).unwrap();
    cat.insert_block(&ancestor).unwrap();

    // Active query must not return the already-superseded ancestor.
    let active = cat.list_blocks().unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].meta.uuid, descendant.uuid);

    // stage_unstaged_superseded must stage the ancestor with its descendant's UUID.
    let staged = cat.stage_unstaged_superseded(5_000).unwrap();
    assert_eq!(staged, 1);
    let due = cat.list_pending_reaps(5_000).unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].entry.meta.uuid, ancestor.uuid);
    assert_eq!(due[0].output_uuid, descendant.uuid);
}

#[test]
fn compaction_inputs_populates_compacted_from_from_block_lineage() {
    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();
    let writer = Uuid::now_v7();

    let a1 = Uuid::from_u128(10);
    let a2 = Uuid::from_u128(20);
    let b1 = Uuid::from_u128(30);

    let mut m1 = meta(Uuid::now_v7(), writer, 1_000_000_000, 10);
    m1.level = 1;
    m1.compacted_from = vec![a1, a2];
    let mut m2 = meta(Uuid::now_v7(), writer, 1_000_000_000, 10);
    m2.level = 1;
    m2.compacted_from = vec![b1];

    cat.insert_block(&m1).unwrap();
    cat.insert_block(&m2).unwrap();

    let inputs = cat.compaction_inputs(2, 3, Some("dummy")).unwrap();
    assert_eq!(inputs.len(), 2);
    let by_uuid: std::collections::HashMap<Uuid, Vec<Uuid>> = inputs
        .into_iter()
        .map(|e| (e.meta.uuid, e.meta.compacted_from))
        .collect();
    assert_eq!(by_uuid.get(&m1.uuid), Some(&vec![a1, a2]));
    assert_eq!(by_uuid.get(&m2.uuid), Some(&vec![b1]));
}

#[test]
fn dashboard_index_upsert_list_reconcile_and_delete() {
    use scry_catalog::DashboardIndexEntry;
    use std::collections::HashSet;

    let tmp = TempDir::new().unwrap();
    let cat = Catalog::open(&tmp.path().join("cat.sqlite"), "scry-dev").unwrap();

    let d1 = DashboardIndexEntry {
        id: "svc-overview".into(),
        name: "Service Overview".into(),
        folder: "Services".into(),
        description: "RED metrics".into(),
        panel_count: 4,
        updated_at_ms: 1_700_000_000_000,
        etag: "\"e1\"".into(),
    };
    let d2 = DashboardIndexEntry {
        id: "cluster-health".into(),
        name: "Cluster Health".into(),
        folder: "Infra".into(),
        description: String::new(),
        panel_count: 2,
        updated_at_ms: 1_700_000_001_000,
        etag: "\"e2\"".into(),
    };
    cat.upsert_dashboard(&d1).unwrap();
    cat.upsert_dashboard(&d2).unwrap();

    // Ordered by folder ASC, name ASC, id ASC.
    let listed = cat.list_dashboards().unwrap();
    assert_eq!(listed, vec![d2.clone(), d1.clone()]);

    // Reconcile updates d1 and removes d2 when absent from present_ids.
    let mut d1_v2 = d1.clone();
    d1_v2.panel_count = 6;
    d1_v2.etag = "\"e1-v2\"".into();
    let present: HashSet<String> = [d1_v2.id.clone()].into_iter().collect();
    cat.reconcile_dashboards(&[d1_v2.clone()], &present)
        .unwrap();
    assert_eq!(cat.list_dashboards().unwrap(), vec![d1_v2]);

    assert!(cat.delete_dashboard("svc-overview").unwrap());
    assert!(!cat.delete_dashboard("svc-overview").unwrap());
    assert!(cat.list_dashboards().unwrap().is_empty());
}
