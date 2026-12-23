//! SQLite-backed catalog of scry blocks.
//!
//! The catalog is **derived state** (`ARCHITECTURE.md § The catalog`):
//! the source of truth for "which blocks exist" is the object-storage
//! bucket. The catalog is just a queryable mirror of the sidecars,
//! kept up to date in two ways:
//!
//! - **Online**: writers call [`Catalog::insert_block`] after each
//!   successful upload. This is the hot path during normal operation.
//! - **Offline**: [`Catalog::reconcile_from_bucket`] walks the bucket
//!   and upserts every sidecar it finds. Used at startup, after a
//!   crash, or by `scry-list` to bootstrap an empty catalog from a
//!   shared bucket.
//!
//! ## v0.1 scope
//!
//! The on-disk schema is **the** full schema from
//! `ARCHITECTURE.md § The catalog § Schema`, minus the `buckets`
//! table (one bucket in v0.1, recorded as plain text on each row).
//! Fields that aren't populated yet — `fingerprint`, `superseded_by`,
//! `deleted_at`, `postings_size_bytes`, `has_postings` — stay in the
//! schema as nullables so v0.2+ doesn't need a migration. Indices
//! match the architecture spec exactly.

use std::collections::HashSet;
use std::path::Path;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use futures::StreamExt;
use object_store::{path::Path as ObjPath, ObjectStore, ObjectStoreExt};
use rusqlite::{params, Connection, OptionalExtension};
use scry_block::BlockMeta;
use scry_storage_layout::is_reserved_control_key;
use uuid::Uuid;

pub mod snapshot;
pub use snapshot::{
    restore_snapshot, save_snapshot, RestoreOutcome, SaveReport, CATALOG_SCHEMA_VERSION,
    MAX_SNAPSHOT_BYTES, SNAPSHOT_KEY,
};

/// Live blocks and rows at one compaction level.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LevelStats {
    pub level: u32,
    pub blocks: u64,
    pub rows: u64,
    pub bytes: u64,
}

/// Per-signal totals (blocks, rows, bytes).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalStats {
    pub signal: String,
    pub blocks: u64,
    pub rows: u64,
    pub bytes: u64,
}

/// The result of [`Catalog::live_block_stats`]: totals plus the per-level
/// and per-signal splits, from one scan.
///
/// `by_level` is a `Vec` ordered by level rather than a map: levels are a
/// small dense range starting at 0, callers iterate it in order to render or
/// serialise, and nobody looks up a level by key.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LiveBlockStats {
    pub blocks: u64,
    pub rows: u64,
    pub bytes: u64,
    pub by_level: Vec<LevelStats>,
    pub by_signal: Vec<SignalStats>,
}

/// One row in the SQLite `dashboards` runtime-lookup index.
///
/// The authoritative dashboard JSON lives in object storage under
/// `_scry/dashboards/v1/<id>.json`. This table mirrors the lightweight
/// summary fields and object `etag` so listing and searching do not have to
/// GET every dashboard object on each request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DashboardIndexEntry {
    pub id: String,
    pub name: String,
    pub folder: String,
    pub description: String,
    pub panel_count: u32,
    pub updated_at_ms: u64,
    pub etag: String,
}

/// A catalog row, joining the block sidecar with the per-instance
/// bookkeeping fields (`bucket`, `date`, `level`). Returned by
/// [`Catalog::list_blocks`] and [`Catalog::get_block`].
#[derive(Debug, Clone)]
pub struct CatalogEntry {
    pub meta: BlockMeta,
    pub bucket: String,
    /// `yyyy-mm-dd` UTC of `meta.ts_min_unix_nano`. Stored explicitly
    /// so query planners can prune by date without recomputing.
    pub date: String,
    /// Compaction level. 0 for freshly-written blocks; bumps on merge.
    /// All v0.1 blocks are level 0.
    pub level: u32,
}

/// Report returned by [`Catalog::reconcile_from_bucket`].
///
/// A report only exists for a pass whose bucket listing completed: a listing
/// error fails the whole reconcile. Within a complete listing, a sidecar is
/// either applied, gone (deleted between LIST and GET — not counted), counted
/// in [`failed`](Self::failed) (it is permanently unreadable as a block), or
/// counted in [`unapplied`](Self::unapplied) (it exists but could not be
/// fetched or inserted this pass).
#[derive(Debug, Clone, Default)]
pub struct ReconcileReport {
    /// Total `*.meta.json` objects observed in the bucket.
    pub seen: usize,
    /// Catalog rows newly inserted (UUID was previously unknown).
    pub inserted: usize,
    /// Sidecars whose UUID was already in the catalog and were left
    /// alone. Blocks are immutable, so we never overwrite.
    pub already_present: usize,
    /// Sidecars that failed to parse — counted, logged, and skipped.
    /// A noisy bucket shouldn't fail reconcile, and an unparseable sidecar is
    /// invisible to every reader, so skipping it hides nothing they can see.
    pub failed: usize,
    /// Committed sidecars that were listed but could not be fetched (a
    /// non-404 GET error) or inserted into the catalog. The catalog may be
    /// missing these blocks — including a compaction output whose inputs
    /// would then look live — so see [`is_complete`](Self::is_complete).
    pub unapplied: usize,
}

impl ReconcileReport {
    /// Whether the catalog now holds every committed block the listing saw.
    ///
    /// Destructive follow-ups — staging reaps, compacting, applying retention
    /// — must not run after an incomplete reconcile: a missed compaction
    /// output leaves its inputs looking live, and merging them again creates
    /// a second live copy of the same rows.
    pub fn is_complete(&self) -> bool {
        self.unapplied == 0
    }

    /// `Err` unless [`is_complete`](Self::is_complete), naming `follow_up` as
    /// the work being refused.
    pub fn ensure_complete(&self, follow_up: &str) -> Result<()> {
        anyhow::ensure!(
            self.is_complete(),
            "bucket reconcile left {} committed block(s) unapplied (fetch or catalog insert \
             failed); refusing to {follow_up} against an incomplete catalog — retry once the \
             object store is healthy",
            self.unapplied
        );
        Ok(())
    }
}

/// One incremental-poll cursor: the high-water block UUID seen for a
/// `(signal, writer_id, date)` object prefix. See
/// [`Catalog::advance_cursor`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CursorHead {
    pub signal: String,
    pub writer_id: Uuid,
    /// `yyyy-mm-dd`.
    pub date: String,
    pub highest: Uuid,
}

/// Result of resolving a block UUID through durable compaction ancestry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TerminalResolution {
    /// The UUID itself, or exactly one known descendant, is currently live.
    Unique(Uuid),
    /// No live block currently claims to represent this UUID.
    None,
    /// Contradictory compactions produced incomparable live descendants.
    Fork(Vec<Uuid>),
}

/// A superseded input whose immutable objects still need physical deletion.
#[derive(Debug, Clone)]
pub struct PendingReap {
    pub entry: CatalogEntry,
    pub output_uuid: Uuid,
    pub eligible_at_unix_nano: u64,
}

/// One persisted label-cache row associated with its source block.
///
/// Returned by [`Catalog::load_block_label_pairs`] so queryd can bootstrap its
/// process-wide suggestion view without re-reading postings that this catalog
/// has already warmed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockLabelPair {
    pub block_uuid: Uuid,
    pub name: String,
    pub value: String,
}

pub struct Catalog {
    conn: Connection,
    bucket: String,
}

impl Catalog {
    /// Open (or create) the catalog at `path`. Schema is initialised
    /// idempotently on first open and on every subsequent open
    /// (`CREATE TABLE IF NOT EXISTS`). `bucket` is the logical bucket
    /// name recorded against every block this instance writes.
    pub fn open(path: &Path, bucket: impl Into<String>) -> Result<Self> {
        let conn = Connection::open(path)
            .with_context(|| format!("opening sqlite at {}", path.display()))?;
        // WAL mode keeps reads and the occasional write from blocking
        // each other. Synchronous=NORMAL is the standard pairing.
        conn.pragma_update(None, "busy_timeout", 5000i64)
            .context("set busy_timeout=5000")?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .context("set journal_mode=WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")
            .context("set synchronous=NORMAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")
            .context("set foreign_keys=ON")?;
        let cat = Self {
            conn,
            bucket: bucket.into(),
        };
        cat.init_schema()?;
        Ok(cat)
    }

    /// Open an existing catalog **read-only**, on this connection alone.
    ///
    /// For observers that want to aggregate over the catalog without joining
    /// the queue for the shared `Arc<Mutex<Catalog>>` that ingest writes and
    /// queries contend for. A full scan of a large `blocks` table takes long
    /// enough that doing it under that mutex would stall real work, and the
    /// scan is the *least* urgent thing in the process.
    ///
    /// Same connection flags [`save_snapshot`] already uses to `VACUUM INTO`
    /// a live catalog. Deliberately does not run `init_schema`: read-only means
    /// read-only, and a missing table should surface as an error from the
    /// caller's query rather than an attempted write on a read-only handle.
    ///
    /// The file must already exist — this cannot bootstrap one.
    pub fn open_read_only(path: &Path) -> Result<Self> {
        let conn = Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_URI,
        )
        .with_context(|| format!("opening sqlite read-only at {}", path.display()))?;
        conn.pragma_update(None, "busy_timeout", 5000i64)
            .context("set read-only busy_timeout=5000")?;
        Ok(Self {
            conn,
            // Only meaningful for inserts, which a read-only handle cannot do.
            bucket: String::new(),
        })
    }

    /// Bucket associated with this catalog instance. New inserts are
    /// recorded against this name; reconcile reads the same bucket via
    /// the [`ObjectStore`] passed in.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    fn init_schema(&self) -> Result<()> {
        // D-054 added per-block WAL watermark columns after catalogs already
        // existed in production. `CREATE TABLE IF NOT EXISTS` does not evolve an
        // existing `blocks` table, so migrate that v1 shape before any query or
        // insert can reference the new columns. D-061 adds pointer-independent
        // logical liveness and persistent pending-reap state. These additive
        // columns are safe on old local catalogs; the obsolete superseded_by FK
        // is removed by `migrate_blocks_v3` below.
        self.add_column_if_missing("blocks", "wal_seg_max", "INTEGER")?;
        self.add_column_if_missing("blocks", "wal_shard", "INTEGER")?;
        self.add_column_if_missing("blocks", "superseded", "INTEGER NOT NULL DEFAULT 0")?;
        self.add_column_if_missing("blocks", "reap_output_uuid", "TEXT")?;
        self.add_column_if_missing("blocks", "reap_eligible_at", "INTEGER")?;
        self.migrate_blocks_v3()?;
        // Durable retention grace: the instant a soft-deleted block's
        // objects may be removed. Previously the grace window was an
        // in-process sleep, so an interrupted pass stranded the row
        // (invisible to `list_blocks`, never re-planned) and leaked its
        // objects forever.
        //
        // Added *after* `migrate_blocks_v3`, which rebuilds `blocks` from a
        // fixed column list and would otherwise drop this column straight
        // back off a v1 catalog. The migration doesn't reference it, so
        // there's nothing to carry across.
        self.add_column_if_missing("blocks", "delete_eligible_at", "INTEGER")?;
        self.add_column_if_missing("blocks", "meta_json_size_bytes", "INTEGER")?;

        // The DDL matches ARCHITECTURE.md § The catalog § Schema with
        // the `buckets` table omitted (one bucket in v0.1) and the
        // `blocks.bucket REFERENCES buckets(name)` FK relaxed to plain
        // TEXT. Both come back when multi-bucket lands; nothing about
        // the v0.1 rows needs to change for that migration.
        self.conn
            .execute_batch(
                r#"
            CREATE TABLE IF NOT EXISTS blocks (
              uuid                TEXT PRIMARY KEY,
              bucket              TEXT NOT NULL,
              signal              TEXT NOT NULL,
              date                TEXT NOT NULL,
              writer_id           TEXT NOT NULL,
              level               INTEGER NOT NULL DEFAULT 0,
              ts_min              INTEGER NOT NULL,
              ts_max              INTEGER NOT NULL,
              row_count           INTEGER NOT NULL,
              byte_size           INTEGER NOT NULL,
              postings_size_bytes INTEGER,
              has_postings        INTEGER NOT NULL DEFAULT 0,
              body_bloom_size_bytes INTEGER,
              has_body_bloom      INTEGER NOT NULL DEFAULT 0,
              schema_version      INTEGER NOT NULL,
              fingerprint         BLOB,
              -- Legacy diagnostic pointer. Logical liveness is the independent
              -- `superseded` bit so deleting an intermediate output cannot trip
              -- a foreign key or resurrect its ancestors.
              superseded_by       TEXT,
              superseded          INTEGER NOT NULL DEFAULT 0,
              deleted_at          INTEGER,
              -- Retention's durable grace deadline, set with `deleted_at`.
              -- Pending deletion work survives a crash / restart / lost
              -- lease because it lives here rather than in a sleeping task.
              delete_eligible_at  INTEGER,
              reap_output_uuid    TEXT,
              reap_eligible_at    INTEGER,
              -- D-054 dedup watermark: highest WAL segment this block
              -- durably contains, and the ingest shard that wrote it. NULL
              -- for pre-D-054 / compacted blocks (round-trips the sidecar
              -- losslessly; the authoritative high-water lives in
              -- wal_watermarks below).
              wal_seg_max         INTEGER,
              wal_shard           INTEGER,
              meta_json_size_bytes INTEGER
            );

            CREATE INDEX IF NOT EXISTS idx_blocks_query
              ON blocks(signal, date, ts_min, ts_max)
              WHERE deleted_at IS NULL AND superseded = 0;

            -- Queryd's periodic label prewarmer walks recent postings-bearing
            -- blocks newest-first and anti-joins the warmed marker. Keep that
            -- discovery out of the full live-block scan.
            CREATE INDEX IF NOT EXISTS idx_blocks_label_prewarm
              ON blocks(signal, ts_max DESC, ts_min, uuid)
              WHERE deleted_at IS NULL AND superseded = 0 AND has_postings = 1;

            CREATE INDEX IF NOT EXISTS idx_blocks_compact
              ON blocks(bucket, signal, date, level)
              WHERE deleted_at IS NULL AND superseded = 0;

            CREATE INDEX IF NOT EXISTS idx_blocks_compact_candidates
              ON blocks(bucket, signal, date, level, schema_version, byte_size, ts_min, uuid)
              WHERE deleted_at IS NULL AND superseded = 0;

            -- Durable, order-independent compaction claims. No foreign keys:
            -- both ancestors and intermediate descendants are intentionally
            -- removable while the claim remains useful for stale-peer repair.
            CREATE TABLE IF NOT EXISTS block_lineage (
              ancestor_uuid   TEXT NOT NULL,
              descendant_uuid TEXT NOT NULL,
              signal          TEXT NOT NULL,
              date            TEXT NOT NULL,
              observed_at     INTEGER NOT NULL,
              PRIMARY KEY (ancestor_uuid, descendant_uuid)
            ) WITHOUT ROWID;

            CREATE INDEX IF NOT EXISTS idx_block_lineage_descendant
              ON block_lineage(descendant_uuid);

            CREATE INDEX IF NOT EXISTS idx_blocks_pending_reap
              ON blocks(reap_eligible_at)
              WHERE superseded = 1 AND reap_eligible_at IS NOT NULL;

            CREATE INDEX IF NOT EXISTS idx_blocks_pending_deletion
              ON blocks(delete_eligible_at)
              WHERE deleted_at IS NOT NULL AND delete_eligible_at IS NOT NULL;

            -- Per-(signal, writer, date) high-water mark for incremental
            -- ListObjects polling (ARCHITECTURE.md § Cursor-driven polling).
            -- `highest_uuid` is the lexically-greatest (== newest, since
            -- block UUIDs are v7 time-sortable) block UUID this instance has
            -- ingested for the partition; the next poll lists start-after it.
            CREATE TABLE IF NOT EXISTS poll_cursors (
              signal       TEXT NOT NULL,
              writer_id    TEXT NOT NULL,
              date         TEXT NOT NULL,
              highest_uuid TEXT NOT NULL,
              PRIMARY KEY (signal, writer_id, date)
            );

            -- Persistent, monotonic per-WAL-instance segment high-water
            -- (D-054). Keyed by the WAL instance `(writer_id, signal,
            -- shard)`; `seg_max` is the greatest WAL segment durably
            -- committed to a block for that instance. Advanced atomically
            -- with `insert_block` (and by convergence `apply_event` for
            -- peers' blocks), never decremented by supersede/delete, so it
            -- survives compaction (which drops per-block watermarks). The
            -- merged history+live query keeps a live record tagged
            -- `(writer, shard, seg)` iff `seg > seg_max` — the exact seam
            -- between "already in a block" and "still only in flight".
            CREATE TABLE IF NOT EXISTS wal_watermarks (
              writer_id TEXT NOT NULL,
              signal    TEXT NOT NULL,
              shard     INTEGER NOT NULL,
              seg_max   INTEGER NOT NULL,
              PRIMARY KEY (writer_id, signal, shard)
            );

            -- Label cache: a materialized view over the authoritative per-block
            -- postings sidecars, warmed lazily by the metadata handler (D-050).
            -- NOT a source of truth — every row is reconstructable by scanning
            -- the block's postings. Keyed by block_uuid so it expires with the
            -- block lifecycle (reaped in delete_blocks). `block_labels_warmed`
            -- records that a block has been scanned even when it carries zero
            -- labels, so a label-less block isn't rescanned on every request.
            CREATE TABLE IF NOT EXISTS block_labels (
              block_uuid  TEXT NOT NULL,
              label_name  TEXT NOT NULL,
              label_value TEXT NOT NULL,
              PRIMARY KEY (block_uuid, label_name, label_value)
            ) WITHOUT ROWID;

            CREATE INDEX IF NOT EXISTS idx_block_labels_name
              ON block_labels(label_name);

            CREATE TABLE IF NOT EXISTS block_labels_warmed (
              block_uuid TEXT PRIMARY KEY
            );

            -- Runtime lookup index for saved dashboards whose source of truth
            -- lives in object storage under `_scry/dashboards/v1/<id>.json`.
            CREATE TABLE IF NOT EXISTS dashboards (
              id            TEXT PRIMARY KEY,
              name          TEXT NOT NULL,
              folder        TEXT NOT NULL,
              description   TEXT NOT NULL,
              panel_count   INTEGER NOT NULL,
              updated_at_ms INTEGER NOT NULL,
              etag          TEXT NOT NULL
            ) WITHOUT ROWID;

            CREATE INDEX IF NOT EXISTS idx_dashboards_folder_name
              ON dashboards(folder, name, id);
            "#,
            )
            .context("initialising catalog schema")?;
        // Stamp the catalog schema version so a snapshot restored by a
        // different binary can be version-checked before use (D-055). Bump
        // `CATALOG_SCHEMA_VERSION` whenever the DDL above changes.
        self.conn
            .pragma_update(None, "user_version", snapshot::CATALOG_SCHEMA_VERSION)
            .context("stamping PRAGMA user_version")?;
        Ok(())
    }

    /// Add one column to an existing table when upgrading an older on-disk
    /// catalog. SQLite has no `ADD COLUMN IF NOT EXISTS`, so inspect
    /// `PRAGMA table_info` first; fresh catalogs skip both ALTERs because the
    /// complete table definition above already contains the columns.
    fn add_column_if_missing(&self, table: &str, column: &str, sql_type: &str) -> Result<()> {
        let mut stmt = self
            .conn
            .prepare(&format!("PRAGMA table_info({table})"))
            .with_context(|| format!("reading {table} columns"))?;
        let columns = stmt
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if !columns.iter().any(|name| name == column) && !columns.is_empty() {
            self.conn
                .execute_batch(&format!(
                    "ALTER TABLE {table} ADD COLUMN {column} {sql_type}"
                ))
                .with_context(|| format!("adding {table}.{column}"))?;
        }
        Ok(())
    }

    /// Rebuild pre-D-061 `blocks` tables to remove the self-referential
    /// `superseded_by` foreign key. An intermediate output is itself deleted by
    /// a later compaction while older peers may still retain rows pointing at
    /// it; liveness therefore cannot depend on that row's lifetime.
    fn migrate_blocks_v3(&self) -> Result<()> {
        let has_blocks: bool = self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='blocks')",
            [],
            |r| r.get(0),
        )?;
        if !has_blocks {
            return Ok(());
        }
        let user_version: u32 = self
            .conn
            .pragma_query_value(None, "user_version", |row| row.get(0))?;
        if user_version >= 3 {
            return Ok(());
        }

        self.conn.pragma_update(None, "foreign_keys", "OFF")?;
        let result = self.conn.execute_batch(
            r#"
            BEGIN IMMEDIATE;
            CREATE TABLE blocks_v3 (
              uuid TEXT PRIMARY KEY, bucket TEXT NOT NULL, signal TEXT NOT NULL,
              date TEXT NOT NULL, writer_id TEXT NOT NULL, level INTEGER NOT NULL DEFAULT 0,
              ts_min INTEGER NOT NULL, ts_max INTEGER NOT NULL, row_count INTEGER NOT NULL,
              byte_size INTEGER NOT NULL, postings_size_bytes INTEGER,
              has_postings INTEGER NOT NULL DEFAULT 0, body_bloom_size_bytes INTEGER,
              has_body_bloom INTEGER NOT NULL DEFAULT 0, schema_version INTEGER NOT NULL,
              fingerprint BLOB, superseded_by TEXT, superseded INTEGER NOT NULL DEFAULT 0,
              deleted_at INTEGER, reap_output_uuid TEXT, reap_eligible_at INTEGER,
              wal_seg_max INTEGER, wal_shard INTEGER
            );
            INSERT INTO blocks_v3 SELECT
              uuid, bucket, signal, date, writer_id, level, ts_min, ts_max,
              row_count, byte_size, postings_size_bytes, has_postings,
              body_bloom_size_bytes, has_body_bloom, schema_version, fingerprint,
              superseded_by, CASE WHEN superseded_by IS NULL THEN superseded ELSE 1 END,
              deleted_at,
              COALESCE(reap_output_uuid, superseded_by),
              CASE WHEN superseded_by IS NOT NULL AND deleted_at IS NULL
                   THEN COALESCE(reap_eligible_at, 0)
                   ELSE reap_eligible_at END,
              wal_seg_max, wal_shard
            FROM blocks;
            DROP TABLE blocks;
            ALTER TABLE blocks_v3 RENAME TO blocks;
            COMMIT;
            "#,
        );
        if result.is_err() {
            // `execute_batch` can stop after BEGIN. Roll back before restoring
            // FK enforcement so a failed startup never returns a connection in
            // a half-migrated transaction.
            let _ = self.conn.execute_batch("ROLLBACK");
        }
        self.conn.pragma_update(None, "foreign_keys", "ON")?;
        result.context("migrating blocks table to pointer-independent liveness")?;
        Ok(())
    }

    /// Insert a block sidecar into the catalog. Idempotent: if the
    /// UUID is already present (e.g. a writer's online insert raced
    /// with the reconcile loop), the existing row is preserved
    /// untouched.
    ///
    /// Returns `true` if the row was newly inserted, `false` if it
    /// was already present.
    pub fn insert_block(&self, meta: &BlockMeta) -> Result<bool> {
        let date = format_date(meta.ts_min_unix_nano);
        // Insert the block row and advance the WAL high-water in one
        // transaction (D-054): the block becoming queryable and the
        // watermark that dedups it against still-in-flight live records must
        // be atomic, or a crash between the two writes would leave a block
        // visible whose records the live path can't recognise as durable →
        // a double across the seam. `unchecked_transaction` gives us a tx
        // over the shared `&self` connection.
        let tx = self
            .conn
            .unchecked_transaction()
            .context("begin insert_block transaction")?;
        let rows = tx
            .execute(
                r#"
            INSERT OR IGNORE INTO blocks (
              uuid, bucket, signal, date, writer_id, level,
              ts_min, ts_max, row_count, byte_size,
              postings_size_bytes, has_postings,
              body_bloom_size_bytes, has_body_bloom,
              schema_version, fingerprint, superseded_by, superseded, deleted_at,
              reap_output_uuid, reap_eligible_at, wal_seg_max, wal_shard,
              meta_json_size_bytes
            ) VALUES (
              ?1, ?2, ?3, ?4, ?5, ?16,
              ?6, ?7, ?8, ?9,
              ?10, ?11,
              ?12, ?13,
              ?14, ?15,
              (
                SELECT l.descendant_uuid FROM block_lineage l
                JOIN blocks d ON d.uuid = l.descendant_uuid
                WHERE l.ancestor_uuid = ?1
                  AND d.deleted_at IS NULL AND d.superseded = 0
                ORDER BY l.descendant_uuid
                LIMIT 1
              ),
              CASE WHEN EXISTS (
                SELECT 1 FROM block_lineage l
                JOIN blocks d ON d.uuid = l.descendant_uuid
                WHERE l.ancestor_uuid = ?1
                  AND d.deleted_at IS NULL AND d.superseded = 0
              ) THEN 1 ELSE 0 END,
              NULL, NULL, NULL, ?17, ?18,
              ?19
            )
            "#,
                params![
                    meta.uuid.to_string(),
                    self.bucket,
                    meta.signal,
                    date,
                    meta.writer_id.to_string(),
                    // SQLite stores INTEGER as i64; ts is u64 nanos. The
                    // value fits comfortably into i64 until year 2262, so
                    // a direct cast is fine for the next ~236 years.
                    meta.ts_min_unix_nano as i64,
                    meta.ts_max_unix_nano as i64,
                    meta.row_count as i64,
                    meta.byte_size as i64,
                    meta.postings_size_bytes.map(|v| v as i64),
                    if meta.has_postings { 1i64 } else { 0i64 },
                    meta.body_bloom_size_bytes.map(|v| v as i64),
                    if meta.has_body_bloom { 1i64 } else { 0i64 },
                    meta.schema_version as i64,
                    meta.label_fingerprint_bloom.as_deref(),
                    meta.level as i64,
                    meta.wal_seg_max.map(|v| v as i64),
                    meta.wal_shard.map(|v| v as i64),
                    meta.meta_json_size_bytes.map(|v| v as i64),
                ],
            )
            .context("INSERT OR IGNORE block")?;
        // Advance the high-water unconditionally when the block carries a
        // watermark — even if the block row was already present (rows==0),
        // because the UPSERT is monotonic-max, so re-advancing is a no-op
        // that also self-heals a watermark table lagging behind blocks.
        if let (Some(seg), Some(shard)) = (meta.wal_seg_max, meta.wal_shard) {
            advance_watermark_in(&tx, &meta.writer_id.to_string(), &meta.signal, shard, seg)?;
        }
        apply_lineage_in(&tx, meta, &date)?;
        tx.commit().context("commit insert_block transaction")?;
        Ok(rows > 0)
    }

    /// Advance the durable WAL segment high-water for the instance
    /// `(writer_id, signal, shard)` to `seg_max`, but **only if greater**
    /// than the stored value — a monotonic high-water (mirrors
    /// [`advance_cursor`]). This is the value the merged history+live query
    /// dedups against (D-054): a live record tagged `(writer, shard, seg)`
    /// is kept iff `seg > seg_max`. Called from `insert_block` (local
    /// writes) and convergence `apply_event` (peers' blocks) so a
    /// query-only catalog carries every instance's high-water.
    pub fn advance_watermark(
        &self,
        writer_id: Uuid,
        signal: &str,
        shard: u32,
        seg_max: u64,
    ) -> Result<()> {
        advance_watermark_in(&self.conn, &writer_id.to_string(), signal, shard, seg_max)
    }

    /// Read the durable WAL segment high-water for `(writer_id, signal,
    /// shard)`. `None` when no block for that instance has been seen — the
    /// dedup treats it as `0` (covers nothing, so every live record is
    /// kept).
    pub fn list_watermarks(&self, signal: &str) -> Result<Vec<(Uuid, u32, u64)>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT writer_id, shard, seg_max FROM wal_watermarks WHERE signal = ?1",
        )?;
        let rows = stmt
            .query_map(params![signal], |row| {
                let writer: String = row.get(0)?;
                let writer = Uuid::parse_str(&writer).map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(
                        0,
                        rusqlite::types::Type::Text,
                        Box::new(error),
                    )
                })?;
                Ok((
                    writer,
                    row.get::<_, i64>(1)? as u32,
                    row.get::<_, i64>(2)? as u64,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
            .context("list WAL watermarks")?;
        Ok(rows)
    }

    pub fn get_watermark(&self, writer_id: Uuid, signal: &str, shard: u32) -> Result<Option<u64>> {
        let v: Option<i64> = self
            .conn
            .query_row(
                "SELECT seg_max FROM wal_watermarks \
                 WHERE writer_id = ?1 AND signal = ?2 AND shard = ?3",
                params![writer_id.to_string(), signal, shard as i64],
                |r| r.get(0),
            )
            .optional()
            .context("SELECT wal_watermark")?;
        Ok(v.map(|v| v as u64))
    }

    /// List every **live** block — not deleted and not superseded by a
    /// compaction merge — ordered by `(date, ts_min)`. This is the set
    /// queries read from: the moment the compactor sets `superseded_by`
    /// on an input (pointing at its merged replacement), that input
    /// drops out here, so a query never double-counts a merged block
    /// against its still-present-but-superseded inputs during the
    /// grace window before the input objects are deleted.
    pub fn list_blocks(&self) -> Result<Vec<CatalogEntry>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT uuid, bucket, signal, date, writer_id, level,
                   ts_min, ts_max, row_count, byte_size,
                   schema_version, fingerprint,
                   has_postings, postings_size_bytes,
                   has_body_bloom, body_bloom_size_bytes,
                   wal_seg_max, wal_shard, meta_json_size_bytes
            FROM blocks
            WHERE deleted_at IS NULL AND superseded = 0
            ORDER BY date, ts_min, uuid
            "#,
        )?;
        let rows = stmt.query_map([], row_to_entry)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    /// Select only the smallest compatible fanout from each eligible partition.
    /// SQLite scans the covering index once for group counts, then reads the
    /// first fanout rows by size per qualifying group.
    pub fn compaction_inputs(
        &self,
        fanout: usize,
        max_level: u32,
        signal: Option<&str>,
    ) -> Result<Vec<CatalogEntry>> {
        let fanout = i64::try_from(fanout).context("compaction fanout exceeds SQLite integer")?;
        let mut partitions = self.conn.prepare_cached(
            "SELECT signal, date, level, schema_version FROM blocks
             WHERE bucket = ?1 AND (?2 IS NULL OR signal = ?2) AND level < ?3
               AND deleted_at IS NULL AND superseded = 0
             GROUP BY signal, date, level, schema_version HAVING count(*) >= ?4",
        )?;
        let mut inputs = self.conn.prepare_cached(
            "SELECT uuid, bucket, signal, date, writer_id, level, ts_min, ts_max, row_count,
                    byte_size, schema_version, NULL, has_postings, postings_size_bytes,
                    has_body_bloom, body_bloom_size_bytes, wal_seg_max, wal_shard, meta_json_size_bytes
             FROM blocks
             WHERE bucket = ?1 AND signal = ?2 AND date = ?3 AND level = ?4 AND schema_version = ?5
               AND deleted_at IS NULL AND superseded = 0
             ORDER BY byte_size, ts_min, uuid LIMIT ?6",
        )?;
        let mut lineage = self
            .conn
            .prepare_cached("SELECT ancestor_uuid FROM block_lineage WHERE descendant_uuid = ?1")?;
        let mut groups = partitions.query(params![self.bucket, signal, max_level, fanout])?;
        let mut out = Vec::new();
        let mut uuid_buf = Uuid::encode_buffer();
        while let Some(row) = groups.next()? {
            let signal = row.get_ref(0)?.as_str()?;
            let date = row.get_ref(1)?.as_str()?;
            let level: i64 = row.get(2)?;
            let schema: i64 = row.get(3)?;
            let selected = inputs.query_map(
                params![self.bucket, signal, date, level, schema, fanout],
                row_to_entry,
            )?;
            for input in selected {
                let mut entry = input?;
                let descendant: &str = entry.meta.uuid.hyphenated().encode_lower(&mut uuid_buf);
                let ancestor_rows = lineage.query_map([descendant], |r| {
                    let s: String = r.get(0)?;
                    Uuid::parse_str(&s).map_err(|e| {
                        rusqlite::Error::FromSqlConversionFailure(
                            0,
                            rusqlite::types::Type::Text,
                            Box::new(e),
                        )
                    })
                })?;
                for ancestor in ancestor_rows {
                    entry.meta.compacted_from.push(ancestor?);
                }
                entry.meta.compacted_from.sort_unstable();
                entry.meta.compacted_from.dedup();
                out.push(entry);
            }
        }
        Ok(out)
    }

    /// Revalidate individual planned inputs after reconciling the partition.
    pub fn all_blocks_live(&self, uuids: impl IntoIterator<Item = Uuid>) -> Result<bool> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT 1 FROM blocks WHERE uuid = ?1 AND deleted_at IS NULL AND superseded = 0",
        )?;
        for uuid in uuids {
            let mut buf = Uuid::encode_buffer();
            let text: &str = uuid.hyphenated().encode_lower(&mut buf);
            if !stmt.exists([text])? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// List at most `limit` live blocks for a given signal and schema version,
    /// cursor-paginated and ordered by `(date, uuid)`.
    ///
    /// When `after_cursor` is `Some("date/uuid")`, only blocks whose
    /// `date || '/' || uuid` is strictly greater are returned. Pass `None`
    /// (or `""`) to start from the beginning.
    ///
    /// This is a bounded alternative to [`list_blocks`](Self::list_blocks) for
    /// callers that know their signal, schema version, and page size up front —
    /// avoiding the full-catalog materialisation that `list_blocks` performs.
    pub fn list_source_blocks(
        &self,
        signal: &str,
        schema_version: u32,
        after_cursor: Option<&str>,
        limit: usize,
    ) -> Result<Vec<CatalogEntry>> {
        let cursor = after_cursor.unwrap_or("");
        let mut stmt = self.conn.prepare(
            r#"
            SELECT uuid, bucket, signal, date, writer_id, level,
                   ts_min, ts_max, row_count, byte_size,
                   schema_version, fingerprint,
                   has_postings, postings_size_bytes,
                   has_body_bloom, body_bloom_size_bytes,
                   wal_seg_max, wal_shard, meta_json_size_bytes
            FROM blocks
            WHERE deleted_at IS NULL AND superseded = 0
              AND signal = ?1
              AND schema_version = ?2
              AND (date || '/' || uuid) > ?3
            ORDER BY date, uuid
            LIMIT ?4
            "#,
        )?;
        let rows = stmt.query_map(
            params![signal, schema_version as i64, cursor, limit as i64],
            row_to_entry,
        )?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    /// Look up a single block by UUID. Returns `None` if no such row.
    pub fn get_block(&self, uuid: Uuid) -> Result<Option<CatalogEntry>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT uuid, bucket, signal, date, writer_id, level,
                   ts_min, ts_max, row_count, byte_size,
                   schema_version, fingerprint,
                   has_postings, postings_size_bytes,
                   has_body_bloom, body_bloom_size_bytes,
                   wal_seg_max, wal_shard, meta_json_size_bytes
            FROM blocks
            WHERE uuid = ?1
            "#,
        )?;
        let res = stmt
            .query_row(params![uuid.to_string()], row_to_entry)
            .optional()?;
        Ok(res)
    }

    /// Every block UUID this catalog has a row for, **regardless of liveness**.
    ///
    /// The convergence walk uses this to decide which listed sidecars it can
    /// skip fetching: a block whose UUID is already here has nothing new to
    /// tell us, and its UUID is readable straight off the object key.
    ///
    /// Deliberately *not* filtered by `deleted_at IS NULL AND superseded = 0`
    /// the way [`list_blocks`](Self::list_blocks) is, and the difference
    /// matters in both directions. Filtering to live rows would make
    /// every superseded compaction input look unknown, so the walk would
    /// re-fetch all of them on every pass forever — and worse, re-`insert_block`
    /// soft-deleted rows, resurrecting blocks a peer has staged for deletion
    /// (D-063) as if they were new. "Known" here means "we have a row", not
    /// "we would serve it".
    pub fn known_block_uuids(&self) -> Result<HashSet<Uuid>> {
        let mut stmt = self.conn.prepare("SELECT uuid FROM blocks")?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        let mut out = HashSet::new();
        for r in rows {
            // A row whose uuid text is unparseable is not something we can
            // match a key against; treat it as unknown so the walk re-fetches
            // and repairs rather than silently skipping the block forever.
            if let Ok(uuid) = Uuid::parse_str(&r?) {
                out.insert(uuid);
            }
        }
        Ok(out)
    }

    /// UUIDs of every row whose `meta_json_size_bytes` is unknown.
    ///
    /// Rows inserted before v0.24 have no recorded sidecar size, and
    /// `insert_block` is `INSERT OR IGNORE`, so re-observing such a block never
    /// fills it in. Compaction admission then charges each of them a
    /// conservative fallback, which on a large catalog refused nearly every
    /// merge. The full walk uses this set to backfill sizes from its LIST
    /// response (see [`backfill_meta_json_sizes`](Self::backfill_meta_json_sizes)).
    /// Converged catalogs return an empty set.
    pub fn uuids_missing_meta_json_size(&self) -> Result<HashSet<Uuid>> {
        let mut stmt = self
            .conn
            .prepare("SELECT uuid FROM blocks WHERE meta_json_size_bytes IS NULL")?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        let mut out = HashSet::new();
        for r in rows {
            if let Ok(uuid) = Uuid::parse_str(&r?) {
                out.insert(uuid);
            }
        }
        Ok(out)
    }

    /// Record the `meta.json` sizes of known blocks whose size is still
    /// unknown, in one transaction. A row that already has a size is left
    /// alone: the value was measured from the exact bytes when the block was
    /// uploaded or fetched. Returns how many rows were filled in.
    pub fn backfill_meta_json_sizes(&self, sizes: &[(Uuid, u64)]) -> Result<usize> {
        let tx = self
            .conn
            .unchecked_transaction()
            .context("begin meta.json size backfill")?;
        let mut filled = 0usize;
        {
            let mut stmt = tx.prepare_cached(
                "UPDATE blocks SET meta_json_size_bytes = ?2 \
                 WHERE uuid = ?1 AND meta_json_size_bytes IS NULL",
            )?;
            let mut buf = Uuid::encode_buffer();
            for (uuid, size) in sizes {
                let text: &str = uuid.hyphenated().encode_lower(&mut buf);
                filled += stmt.execute(params![text, *size as i64])?;
            }
        }
        tx.commit().context("commit meta.json size backfill")?;
        Ok(filled)
    }

    /// Count of logical live blocks (queryable, neither retained nor superseded).
    pub fn block_count(&self) -> Result<usize> {
        let n: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM blocks WHERE deleted_at IS NULL AND superseded = 0",
            [],
            |r| r.get(0),
        )?;
        Ok(n as usize)
    }

    /// Total logical-live row count. Uses the same predicate as `list_blocks` so
    /// status reporting cannot double-count inputs pending physical reaping.
    pub fn live_row_count(&self) -> Result<u64> {
        let n: i64 = self.conn.query_row(
            "SELECT COALESCE(SUM(row_count), 0) FROM blocks \
             WHERE deleted_at IS NULL AND superseded = 0",
            [],
            |r| r.get(0),
        )?;
        Ok(n as u64)
    }

    /// Blocks and rows that are logically live, broken down by compaction
    /// level, in a **single** table scan.
    ///
    /// This exists because status reporting wanted three numbers that are all
    /// the same aggregation over the same rows, and was paying for two separate
    /// full scans ([`block_count`](Self::block_count) and
    /// [`live_row_count`](Self::live_row_count)) to get two of them.
    ///
    /// The per-level split is the part that carries diagnostic weight: a total
    /// block count that holds steady can hide L0 growing while compaction
    /// drains the upper levels, which is precisely the state in which ingest is
    /// outrunning merging. One number cannot show that; this one can.
    ///
    /// The predicate is `deleted_at IS NULL AND superseded = 0`, character for
    /// character what [`list_blocks`](Self::list_blocks) uses. That is a
    /// requirement, not a coincidence: if status counted a different set than
    /// queries read, the reported catalog size would not describe the catalog
    /// anyone is querying.
    pub fn live_block_stats(&self) -> Result<LiveBlockStats> {
        let mut stmt = self.conn.prepare(
            "SELECT level, COUNT(*), COALESCE(SUM(row_count), 0), \
                    COALESCE(SUM(byte_size), 0) \
             FROM blocks \
             WHERE deleted_at IS NULL AND superseded = 0 \
             GROUP BY level ORDER BY level",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
            ))
        })?;

        let mut stats = LiveBlockStats::default();
        for row in rows {
            let (level, blocks, block_rows, block_bytes) = row?;
            let blocks = blocks as u64;
            let block_rows = block_rows as u64;
            let block_bytes = block_bytes as u64;
            stats.blocks += blocks;
            stats.rows += block_rows;
            stats.bytes += block_bytes;
            stats.by_level.push(LevelStats {
                level: level.max(0) as u32,
                blocks,
                rows: block_rows,
                bytes: block_bytes,
            });
        }

        // Per-signal split (same predicate as above).
        let mut sig_stmt = self.conn.prepare(
            "SELECT signal, COUNT(*), COALESCE(SUM(row_count), 0), \
                    COALESCE(SUM(byte_size), 0) \
             FROM blocks \
             WHERE deleted_at IS NULL AND superseded = 0 \
             GROUP BY signal ORDER BY signal",
        )?;
        let sig_rows = sig_stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
            ))
        })?;
        for row in sig_rows {
            let (signal, blocks, rows, sig_bytes) = row?;
            stats.by_signal.push(SignalStats {
                signal,
                blocks: blocks as u64,
                rows: rows as u64,
                bytes: sig_bytes as u64,
            });
        }

        Ok(stats)
    }

    /// Number of durable ancestry claims retained in the rebuildable lineage
    /// index. Exposed for growth monitoring while pruning policy is staged.
    pub fn lineage_row_count(&self) -> Result<u64> {
        let n: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM block_lineage", [], |r| r.get(0))?;
        Ok(n as u64)
    }

    /// Prune rebuildable lineage claims for one authoritatively reconciled
    /// partition. A caller must only invoke this after a stable object-store
    /// listing: every UUID in `present_descendants` has a committed `meta.json`,
    /// and any omitted descendant is no longer durable bucket truth.
    ///
    /// Current compacted sidecars contain their full transitive closure, so an
    /// extant terminal directly claims every represented ancestor. Removing
    /// edges to absent intermediate outputs therefore cannot break resolution.
    pub fn prune_lineage_partition(
        &self,
        signal: &str,
        date: &str,
        present_descendants: &[Uuid],
    ) -> Result<usize> {
        let present: std::collections::HashSet<String> =
            present_descendants.iter().map(Uuid::to_string).collect();
        let tx = self.conn.unchecked_transaction()?;
        let stale = {
            let mut stmt = tx.prepare(
                "SELECT ancestor_uuid, descendant_uuid FROM block_lineage \
                 WHERE signal = ?1 AND date = ?2",
            )?;
            let rows = stmt.query_map(params![signal, date], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
                .into_iter()
                .filter(|(_, descendant)| !present.contains(descendant))
                .collect::<Vec<_>>()
        };
        let mut deleted = 0usize;
        {
            let mut stmt = tx.prepare_cached(
                "DELETE FROM block_lineage WHERE ancestor_uuid = ?1 AND descendant_uuid = ?2",
            )?;
            for (ancestor, descendant) in stale {
                deleted += stmt.execute(params![ancestor, descendant])?;
            }
        }
        tx.commit().context("commit partition lineage pruning")?;
        Ok(deleted)
    }

    /// Mark a set of input blocks as superseded by a freshly-written
    /// compaction output (`merged`). Sets `superseded_by = merged` on
    /// every input UUID. After this returns the inputs no longer appear
    /// in [`list_blocks`], so queries read the merged block instead.
    ///
    /// `merged` must already be inserted (the `superseded_by` foreign
    /// key references `blocks(uuid)`); the compactor inserts the merged
    /// block before calling this. Runs in a single transaction so the
    /// supersede flips atomically — a query either sees all inputs or
    /// none of them, never a half-merged partition.
    /// Atomically from a shared-catalog caller's point of view, publish a
    /// replacement and stage its direct inputs for physical cleanup. The method
    /// is invoked inside one `CatalogHandle::with` closure, so peers cannot list
    /// between output insertion and logical supersession.
    pub fn apply_compaction(
        &self,
        output: &BlockMeta,
        direct_inputs: &[Uuid],
        reap_eligible_at_unix_nano: u64,
    ) -> Result<bool> {
        let inserted = self.insert_block(output)?;
        self.stage_superseded(direct_inputs, output.uuid, reap_eligible_at_unix_nano)?;
        Ok(inserted)
    }

    pub fn mark_superseded(&self, inputs: &[Uuid], merged: Uuid) -> Result<()> {
        self.stage_superseded(inputs, merged, 0)
    }

    /// Mark inputs logically superseded and persist their physical-reap work.
    /// Pointer-independent `superseded` is authoritative; `superseded_by` is
    /// retained only for operator diagnostics and old catalog readers.
    pub fn stage_superseded(
        &self,
        inputs: &[Uuid],
        merged: Uuid,
        eligible_at_unix_nano: u64,
    ) -> Result<()> {
        let merged_str = merged.to_string();
        let tx = self.conn.unchecked_transaction()?;
        {
            let mut stmt = tx.prepare_cached(
                "UPDATE blocks SET superseded_by = ?1, superseded = 1, \
                 reap_output_uuid = ?1, reap_eligible_at = \
                   MAX(COALESCE(reap_eligible_at, ?2), ?2) \
                 WHERE uuid = ?3 AND uuid <> ?1",
            )?;
            for input in inputs {
                stmt.execute(params![
                    merged_str,
                    eligible_at_unix_nano.min(i64::MAX as u64) as i64,
                    input.to_string()
                ])
                .context("stage superseded input")?;
            }
        }
        tx.commit().context("commit stage_superseded")?;
        Ok(())
    }

    /// Superseded inputs whose deferred grace has elapsed. Their full catalog
    /// metadata remains available until object deletion has completed.
    /// Stage physical cleanup for lineage-superseded rows learned from bucket
    /// reconciliation rather than a Superseded event. Existing eligibility is
    /// preserved; only previously unstaged rows are filled.
    pub fn stage_unstaged_superseded(&self, eligible_at_unix_nano: u64) -> Result<usize> {
        let eligible = eligible_at_unix_nano.min(i64::MAX as u64) as i64;
        // Backfill `superseded_by` from durable lineage when an older ancestor
        // arrived after its live descendant (or was reconciled before this fix).
        self.conn
            .execute(
                "UPDATE blocks SET superseded_by = ( \
                   SELECT l.descendant_uuid FROM block_lineage l \
                   JOIN blocks d ON d.uuid = l.descendant_uuid \
                   WHERE l.ancestor_uuid = blocks.uuid \
                     AND d.deleted_at IS NULL AND d.superseded = 0 \
                   ORDER BY l.descendant_uuid \
                   LIMIT 1 \
                 ) \
                 WHERE superseded = 1 AND deleted_at IS NULL AND superseded_by IS NULL",
                [],
            )
            .context("backfill superseded_by from lineage")?;
        self.conn
            .execute(
                "UPDATE blocks SET \
                   reap_output_uuid = COALESCE(reap_output_uuid, superseded_by), \
                   reap_eligible_at = COALESCE(reap_eligible_at, ?1) \
                 WHERE superseded = 1 AND deleted_at IS NULL \
                   AND superseded_by IS NOT NULL AND reap_eligible_at IS NULL",
                params![eligible],
            )
            .context("stage reconciled superseded rows")
    }

    pub fn list_pending_reaps(&self, now_unix_nano: u64) -> Result<Vec<PendingReap>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT uuid, bucket, signal, date, writer_id, level,
                   ts_min, ts_max, row_count, byte_size,
                   schema_version, fingerprint,
                   has_postings, postings_size_bytes,
                   has_body_bloom, body_bloom_size_bytes,
                   wal_seg_max, wal_shard, meta_json_size_bytes,
                   reap_output_uuid, reap_eligible_at
            FROM blocks
            WHERE superseded = 1 AND reap_eligible_at IS NOT NULL
              AND reap_output_uuid IS NOT NULL AND reap_eligible_at <= ?1
            ORDER BY reap_eligible_at, date, uuid
            "#,
        )?;
        let rows = stmt.query_map(params![now_unix_nano.min(i64::MAX as u64) as i64], |row| {
            let entry = row_to_entry(row)?;
            let output: String = row.get(19)?;
            let eligible: i64 = row.get(20)?;
            let output_uuid = Uuid::parse_str(&output).map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(
                    18,
                    rusqlite::types::Type::Text,
                    Box::new(e),
                )
            })?;
            Ok(PendingReap {
                entry,
                output_uuid,
                eligible_at_unix_nano: eligible as u64,
            })
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .context("list pending reaps")
    }

    /// Resolve `uuid` to the unique maximal live descendant represented by the
    /// lineage graph. Multiple incomparable terminals are a corruption/fork and
    /// must never be guessed between.
    pub fn resolve_terminal(&self, uuid: Uuid) -> Result<TerminalResolution> {
        let mut stmt = self.conn.prepare(
            r#"
            WITH RECURSIVE descendants(uuid) AS (
              SELECT descendant_uuid FROM block_lineage WHERE ancestor_uuid = ?1
              UNION
              SELECT l.descendant_uuid FROM block_lineage l
              JOIN descendants d ON l.ancestor_uuid = d.uuid
            )
            SELECT DISTINCT b.uuid
            FROM descendants d JOIN blocks b ON b.uuid = d.uuid
            WHERE b.deleted_at IS NULL AND b.superseded = 0
            ORDER BY b.uuid
            "#,
        )?;
        let ids = stmt
            .query_map(params![uuid.to_string()], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?
            .into_iter()
            .map(|s| Uuid::parse_str(&s).context("parse resolved descendant UUID"))
            .collect::<Result<Vec<_>>>()?;
        match ids.as_slice() {
            [] => {
                let live: bool = self.conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM blocks WHERE uuid=?1 \
                     AND deleted_at IS NULL AND superseded=0)",
                    params![uuid.to_string()],
                    |r| r.get(0),
                )?;
                Ok(if live {
                    TerminalResolution::Unique(uuid)
                } else {
                    TerminalResolution::None
                })
            }
            [only] => Ok(TerminalResolution::Unique(*only)),
            _ => Ok(TerminalResolution::Fork(ids)),
        }
    }

    /// Drop a set of block rows from the catalog. Called by the
    /// compactor *after* the input objects have been deleted from the
    /// bucket (the catalog is derived state — the row only goes once
    /// the bucket truth is gone). Runs in one transaction.
    ///
    /// Safe to call on superseded inputs: nothing references an input's
    /// UUID (the `superseded_by` FK points *from* the input *to* the
    /// still-present merged block, not the other way round).
    pub fn delete_blocks(&self, uuids: &[Uuid]) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        {
            let mut stmt = tx.prepare_cached("DELETE FROM blocks WHERE uuid = ?1")?;
            // Reap the derived label cache alongside the block row so it stays
            // bounded to live blocks (the cache's expiry mechanism, D-050).
            let mut lbl = tx.prepare_cached("DELETE FROM block_labels WHERE block_uuid = ?1")?;
            let mut warm =
                tx.prepare_cached("DELETE FROM block_labels_warmed WHERE block_uuid = ?1")?;
            for uuid in uuids {
                let id = uuid.to_string();
                stmt.execute(params![id]).context("DELETE block row")?;
                lbl.execute(params![id]).context("DELETE block_labels")?;
                warm.execute(params![id])
                    .context("DELETE block_labels_warmed")?;
            }
        }
        tx.commit().context("commit delete_blocks")?;
        Ok(())
    }

    /// Record a block's distinct `(label_name, label_value)` pairs into the
    /// label cache and mark the block **warmed**. Idempotent (`INSERT OR
    /// IGNORE`); safe with an empty slice — the warmed marker is still written
    /// so a label-less block is not rescanned on every metadata request. One
    /// transaction. The cache is a materialized view over postings (D-050); the
    /// caller supplies pairs enumerated from the block's `PostingsIndex`.
    pub fn upsert_block_labels(&self, uuid: Uuid, pairs: &[(String, String)]) -> Result<()> {
        let id = uuid.to_string();
        let tx = self.conn.unchecked_transaction()?;
        {
            tx.prepare_cached("INSERT OR IGNORE INTO block_labels_warmed(block_uuid) VALUES (?1)")?
                .execute(params![id])
                .context("mark block warmed")?;
            let mut ins = tx.prepare_cached(
                "INSERT OR IGNORE INTO block_labels(block_uuid, label_name, label_value) \
                 VALUES (?1, ?2, ?3)",
            )?;
            for (name, value) in pairs {
                ins.execute(params![id, name, value])
                    .context("insert block label")?;
            }
        }
        tx.commit().context("commit upsert_block_labels")?;
        Ok(())
    }

    /// The subset of `candidates` whose labels are already cached (warmed), so
    /// the metadata handler only pays a postings scan for the cold remainder.
    pub fn warmed_blocks(&self, candidates: &[Uuid]) -> Result<HashSet<Uuid>> {
        let mut out = HashSet::new();
        let mut stmt = self
            .conn
            .prepare_cached("SELECT 1 FROM block_labels_warmed WHERE block_uuid = ?1")?;
        for uuid in candidates {
            if stmt.exists(params![uuid.to_string()])? {
                out.insert(*uuid);
            }
        }
        Ok(out)
    }

    /// Select live, postings-bearing blocks whose label cache is not yet warm.
    ///
    /// Blocks must overlap the optional inclusive time window: `ts_max >=
    /// ts_min` and `ts_min <= ts_max`. Results are newest-first and capped by
    /// `limit`, making this suitable for queryd's bounded startup and periodic
    /// label-prewarm passes. The partial `idx_blocks_label_prewarm` index keeps
    /// discovery proportional to eligible live postings blocks rather than the
    /// entire catalog.
    pub fn list_unwarmed_postings_blocks(
        &self,
        signal: &str,
        ts_min_unix_nano: Option<u64>,
        ts_max_unix_nano: Option<u64>,
        limit: usize,
    ) -> Result<Vec<CatalogEntry>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let lower = ts_min_unix_nano.map(|v| v.min(i64::MAX as u64) as i64);
        let upper = ts_max_unix_nano.map(|v| v.min(i64::MAX as u64) as i64);
        let mut stmt = self.conn.prepare_cached(
            r#"
            SELECT b.uuid, b.bucket, b.signal, b.date, b.writer_id, b.level,
                   b.ts_min, b.ts_max, b.row_count, b.byte_size,
                   b.schema_version, b.fingerprint,
                   b.has_postings, b.postings_size_bytes,
                   b.has_body_bloom, b.body_bloom_size_bytes,
                   b.wal_seg_max, b.wal_shard, b.meta_json_size_bytes
            FROM blocks b
            WHERE b.signal = ?1
              AND b.deleted_at IS NULL AND b.superseded = 0
              AND b.has_postings = 1
              AND (?2 IS NULL OR b.ts_max >= ?2)
              AND (?3 IS NULL OR b.ts_min <= ?3)
              AND NOT EXISTS (
                SELECT 1 FROM block_labels_warmed w WHERE w.block_uuid = b.uuid
              )
            ORDER BY b.ts_max DESC, b.ts_min DESC, b.uuid DESC
            LIMIT ?4
            "#,
        )?;
        let rows = stmt.query_map(
            params![signal, lower, upper, limit.min(i64::MAX as usize) as i64],
            row_to_entry,
        )?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .context("list_unwarmed_postings_blocks")
    }

    /// Load persisted `(name, value)` pairs for the specified live blocks of
    /// `signal`, associated with their source UUID.
    ///
    /// Unknown, deleted, superseded, wrong-signal, and not-yet-warmed blocks
    /// contribute no rows. Blocks are looked up one at a time through their
    /// primary keys, deliberately avoiding SQLite's bound-variable limit for a
    /// large but caller-bounded bootstrap batch. Output follows block input
    /// order, with each block's pairs sorted by `(name, value)`.
    pub fn load_block_label_pairs(
        &self,
        signal: &str,
        blocks: &[Uuid],
    ) -> Result<Vec<BlockLabelPair>> {
        let mut stmt = self.conn.prepare_cached(
            r#"
            SELECT l.label_name, l.label_value
            FROM blocks b
            JOIN block_labels_warmed w ON w.block_uuid = b.uuid
            JOIN block_labels l ON l.block_uuid = b.uuid
            WHERE b.uuid = ?1 AND b.signal = ?2
              AND b.deleted_at IS NULL AND b.superseded = 0
            ORDER BY l.label_name, l.label_value
            "#,
        )?;
        let mut out = Vec::new();
        for uuid in blocks {
            let rows = stmt.query_map(params![uuid.to_string(), signal], |row| {
                Ok(BlockLabelPair {
                    block_uuid: *uuid,
                    name: row.get(0)?,
                    value: row.get(1)?,
                })
            })?;
            out.extend(rows.collect::<rusqlite::Result<Vec<_>>>()?);
        }
        Ok(out)
    }

    /// Distinct label **names** across the given (warmed) blocks, sorted.
    /// Empty input → empty output.
    pub fn distinct_label_names(&self, blocks: &[Uuid]) -> Result<Vec<String>> {
        const CHUNK_SIZE: usize = 500;
        if blocks.is_empty() {
            return Ok(Vec::new());
        }
        let mut names = std::collections::BTreeSet::new();
        for chunk in blocks.chunks(CHUNK_SIZE) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let sql = format!(
                "SELECT DISTINCT label_name FROM block_labels \
                 WHERE block_uuid IN ({placeholders})"
            );
            let ids: Vec<String> = chunk.iter().map(Uuid::to_string).collect();
            let mut stmt = self.conn.prepare(&sql)?;
            let rows = stmt
                .query_map(rusqlite::params_from_iter(ids.iter()), |r| {
                    r.get::<_, String>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
                .context("distinct_label_names")?;
            names.extend(rows);
        }
        Ok(names.into_iter().collect())
    }

    /// Distinct **values** for `name` across the given (warmed) blocks, sorted.
    /// Empty input → empty output.
    pub fn distinct_label_values(&self, name: &str, blocks: &[Uuid]) -> Result<Vec<String>> {
        const CHUNK_SIZE: usize = 500;
        if blocks.is_empty() {
            return Ok(Vec::new());
        }
        let mut values = std::collections::BTreeSet::new();
        for chunk in blocks.chunks(CHUNK_SIZE) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let sql = format!(
                "SELECT DISTINCT label_value FROM block_labels \
                 WHERE label_name = ? AND block_uuid IN ({placeholders})"
            );
            let mut binds: Vec<String> = Vec::with_capacity(chunk.len() + 1);
            binds.push(name.to_string());
            binds.extend(chunk.iter().map(Uuid::to_string));
            let mut stmt = self.conn.prepare(&sql)?;
            let rows = stmt
                .query_map(rusqlite::params_from_iter(binds.iter()), |r| {
                    r.get::<_, String>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
                .context("distinct_label_values")?;
            values.extend(rows);
        }
        Ok(values.into_iter().collect())
    }

    /// Soft-delete a set of expired blocks and record **when their objects
    /// become removable**. Because [`list_blocks`](Self::list_blocks)
    /// filters `deleted_at IS NULL`, a marked block drops out of the live
    /// set immediately, so queries stop listing it while readers that
    /// already planned against it finish.
    ///
    /// Both columns are stamped in one transaction because the grace
    /// deadline is what makes the soft delete recoverable: a row with
    /// `deleted_at` but no `delete_eligible_at` is invisible to queries
    /// *and* to [`list_pending_deletions`](Self::list_pending_deletions),
    /// i.e. permanently stranded along with its objects. Retention used to
    /// hold that window in a `sleep`, so any interruption leaked the block;
    /// now the deadline is durable and the next pass picks the work up.
    /// This mirrors compaction's `reap_eligible_at` staging.
    pub fn mark_deleted(
        &self,
        uuids: &[Uuid],
        deleted_at_unix_nano: u64,
        delete_eligible_at_unix_nano: u64,
    ) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        {
            // Keep the later of any existing and the new deadline, so a
            // re-stage can extend a grace window but never shorten one a
            // reader is relying on (same `MAX(COALESCE(...))` idiom as
            // `stage_superseded`).
            let mut stmt = tx.prepare_cached(
                "UPDATE blocks SET deleted_at = COALESCE(deleted_at, ?1), \
                 delete_eligible_at = MAX(COALESCE(delete_eligible_at, ?2), ?2) \
                 WHERE uuid = ?3",
            )?;
            for uuid in uuids {
                stmt.execute(params![
                    deleted_at_unix_nano as i64,
                    delete_eligible_at_unix_nano.min(i64::MAX as u64) as i64,
                    uuid.to_string()
                ])
                .context("UPDATE deleted_at")?;
            }
        }
        tx.commit().context("commit mark_deleted")?;
        Ok(())
    }

    /// Adopt a *peer's* soft delete: hide these blocks with a locally-computed
    /// deadline, but only if they are not already hidden.
    ///
    /// Distinct from [`mark_deleted`](Self::mark_deleted) in the one way that
    /// matters for a repeating caller. `mark_deleted` takes the `MAX` of the
    /// old and new deadlines, which is right for the owner (a re-stage may
    /// legitimately extend a window a reader relies on) but wrong for the
    /// convergence path, which re-applies the same peer staging on every poll
    /// cycle with a *freshly computed* `now + remaining_grace`. Under `MAX`
    /// each pass would push the deadline further out and the block would never
    /// become reapable here. First application wins instead: the grace we
    /// grant is decided once, when we first hear about the block.
    ///
    /// `WHERE deleted_at IS NULL` also means this can never contradict a
    /// staging this instance performed itself.
    ///
    /// Returns the number of rows actually hidden (0 when everything in
    /// `uuids` is already hidden or absent — the steady state).
    pub fn adopt_peer_deletion(
        &self,
        uuids: &[Uuid],
        deleted_at_unix_nano: u64,
        delete_eligible_at_unix_nano: u64,
    ) -> Result<usize> {
        let tx = self.conn.unchecked_transaction()?;
        let mut changed = 0usize;
        {
            let mut stmt = tx.prepare_cached(
                "UPDATE blocks SET deleted_at = ?1, delete_eligible_at = ?2 \
                 WHERE uuid = ?3 AND deleted_at IS NULL",
            )?;
            for uuid in uuids {
                changed += stmt
                    .execute(params![
                        deleted_at_unix_nano as i64,
                        delete_eligible_at_unix_nano.min(i64::MAX as u64) as i64,
                        uuid.to_string()
                    ])
                    .context("UPDATE deleted_at (peer adoption)")?;
            }
        }
        tx.commit().context("commit adopt_peer_deletion")?;
        Ok(changed)
    }

    /// Soft-deleted blocks whose grace window has elapsed — the durable
    /// work list retention reaps from. Mirrors
    /// [`list_pending_reaps`](Self::list_pending_reaps), which does the
    /// same job for compaction inputs.
    ///
    /// This is what makes an interrupted grace recoverable: the rows stay
    /// here across a crash, a restart, or a lost lease until their objects
    /// and rows are actually gone.
    pub fn list_pending_deletions(&self, now_unix_nano: u64) -> Result<Vec<CatalogEntry>> {
        let mut stmt = self.conn.prepare(
            r#"
            SELECT uuid, bucket, signal, date, writer_id, level,
                   ts_min, ts_max, row_count, byte_size,
                   schema_version, fingerprint,
                   has_postings, postings_size_bytes,
                   has_body_bloom, body_bloom_size_bytes,
                   wal_seg_max, wal_shard, meta_json_size_bytes
            FROM blocks
            WHERE deleted_at IS NOT NULL AND delete_eligible_at IS NOT NULL
              AND delete_eligible_at <= ?1
            ORDER BY delete_eligible_at, date, uuid
            "#,
        )?;
        let rows = stmt.query_map(
            params![now_unix_nano.min(i64::MAX as u64) as i64],
            row_to_entry,
        )?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .context("list pending deletions")
    }

    /// Every block that is soft-deleted but whose objects have **not** been
    /// reaped yet — the outstanding deletion work, regardless of whether its
    /// grace window has elapsed.
    ///
    /// Distinct from
    /// [`list_pending_deletions`](Self::list_pending_deletions), which returns
    /// only the subset that is already *due*. This is the whole in-flight set,
    /// which is what a retention pass re-announces so peers (and the Valkey
    /// staged-deletions registry, whose entries would otherwise expire on a
    /// schedule that assumed the reap succeeded) keep hearing about work that
    /// is still outstanding.
    ///
    /// Returns `(uuid, signal, deleted_at, delete_eligible_at)`.
    pub fn list_staged_deletions(&self) -> Result<Vec<(Uuid, String, u64, u64)>> {
        let mut stmt = self.conn.prepare(
            "SELECT uuid, signal, deleted_at, delete_eligible_at FROM blocks \
             WHERE deleted_at IS NOT NULL AND delete_eligible_at IS NOT NULL \
             ORDER BY signal, delete_eligible_at",
        )?;
        let rows = stmt.query_map([], |r| {
            let uuid: String = r.get(0)?;
            let signal: String = r.get(1)?;
            let deleted_at: i64 = r.get(2)?;
            let eligible_at: i64 = r.get(3)?;
            Ok((uuid, signal, deleted_at as u64, eligible_at as u64))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (uuid, signal, deleted_at, eligible_at) = row.context("row")?;
            let Ok(uuid) = uuid.parse() else { continue };
            out.push((uuid, signal, deleted_at, eligible_at));
        }
        Ok(out)
    }

    /// The highest block UUID this instance has ingested for
    /// `(signal, writer_id, date)`, or `None` if the partition has never
    /// been polled. The incremental poller lists `start-after` this value
    /// (see [`advance_cursor`](Self::advance_cursor)).
    pub fn get_cursor(&self, signal: &str, writer_id: Uuid, date: &str) -> Result<Option<Uuid>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT highest_uuid FROM poll_cursors \
             WHERE signal = ?1 AND writer_id = ?2 AND date = ?3",
        )?;
        let res: Option<String> = stmt
            .query_row(params![signal, writer_id.to_string(), date], |r| r.get(0))
            .optional()?;
        match res {
            None => Ok(None),
            Some(s) => {
                let u = Uuid::parse_str(&s).with_context(|| format!("parsing cursor uuid {s}"))?;
                Ok(Some(u))
            }
        }
    }

    /// Advance the cursor for `(signal, writer_id, date)` to `uuid`, but
    /// **only if `uuid` is lexically greater** than the stored value — a
    /// monotonic high-water mark. UUID v7 strings sort by creation time, so
    /// "lexically greater" means "newer". This is what lets pub/sub and
    /// polling converge on the same state: whichever path observes a block
    /// first advances the cursor; the slower path's advance is a no-op.
    ///
    /// Implemented as an UPSERT whose `DO UPDATE` is gated on
    /// `excluded.highest_uuid > poll_cursors.highest_uuid`, so an
    /// out-of-order (older) observation can never roll the cursor backward.
    ///
    /// **Only UUIDv7 moves a cursor.** A WAL-recovery block's UUID is a
    /// content hash in v4 shape (retry-stable, not time-ordered), so it sorts
    /// at a random position: most of the time *after* every v7 UUID the
    /// writer will ever mint. Letting it set the high-water mark would park
    /// the cursor past all of that writer's later blocks for the rest of the
    /// day. Such a block is discovered by its `Created` event, by the poll's
    /// look-back listing when it happens to sort inside the window, and by
    /// the full walk. A stored non-v7 cursor (written before this rule) is
    /// replaced by the next v7 observation, whatever its lexical order.
    pub fn advance_cursor(
        &self,
        signal: &str,
        writer_id: Uuid,
        date: &str,
        uuid: Uuid,
    ) -> Result<()> {
        if uuid.get_version_num() != 7 {
            return Ok(());
        }
        // `substr(…, 15, 1)` is the version nibble of a hyphenated UUID.
        self.conn
            .execute(
                "INSERT INTO poll_cursors (signal, writer_id, date, highest_uuid) \
                 VALUES (?1, ?2, ?3, ?4) \
                 ON CONFLICT(signal, writer_id, date) DO UPDATE SET \
                   highest_uuid = excluded.highest_uuid \
                 WHERE excluded.highest_uuid > poll_cursors.highest_uuid \
                    OR substr(poll_cursors.highest_uuid, 15, 1) <> '7'",
                params![signal, writer_id.to_string(), date, uuid.to_string()],
            )
            .context("UPSERT poll_cursor")?;
        Ok(())
    }

    /// Every known cursor with its high-water UUID, in one query. The
    /// incremental poll reads this once per pass rather than a
    /// [`get_cursor`](Self::get_cursor) per prefix.
    pub fn list_cursor_heads(&self) -> Result<Vec<CursorHead>> {
        let mut stmt = self
            .conn
            .prepare("SELECT signal, writer_id, date, highest_uuid FROM poll_cursors")?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (signal, writer_id, date, highest) = row?;
            out.push(CursorHead {
                signal,
                writer_id: Uuid::parse_str(&writer_id)
                    .with_context(|| format!("parsing cursor writer_id {writer_id}"))?,
                date,
                highest: Uuid::parse_str(&highest)
                    .with_context(|| format!("parsing cursor uuid {highest}"))?,
            });
        }
        Ok(out)
    }

    /// Whether the catalog has a row for `uuid`, regardless of liveness —
    /// the per-block form of [`known_block_uuids`](Self::known_block_uuids),
    /// for callers that check a handful of listed keys and must not load a
    /// catalog-sized set to do it. An indexed primary-key probe with no
    /// allocation.
    pub fn has_block(&self, uuid: Uuid) -> Result<bool> {
        let mut buf = Uuid::encode_buffer();
        let text: &str = uuid.hyphenated().encode_lower(&mut buf);
        let mut stmt = self
            .conn
            .prepare_cached("SELECT 1 FROM blocks WHERE uuid = ?1")?;
        Ok(stmt.exists([text])?)
    }

    /// Every known cursor as `(signal, writer_id, date)`. Used by the
    /// reconnect full sweep to re-poll every partition's tail.
    pub fn list_cursors(&self) -> Result<Vec<(String, Uuid, String)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT signal, writer_id, date FROM poll_cursors")?;
        let rows = stmt.query_map([], |r| {
            let signal: String = r.get(0)?;
            let writer_id_str: String = r.get(1)?;
            let date: String = r.get(2)?;
            Ok((signal, writer_id_str, date))
        })?;
        let mut out = Vec::new();
        for r in rows {
            let (signal, writer_id_str, date) = r?;
            let writer_id = Uuid::parse_str(&writer_id_str)
                .with_context(|| format!("parsing cursor writer_id {writer_id_str}"))?;
            out.push((signal, writer_id, date));
        }
        Ok(out)
    }

    /// Walk the bucket, fetch every `*.meta.json`, parse it as a
    /// [`BlockMeta`], and `INSERT OR IGNORE` into the catalog. Used to
    /// bootstrap an empty catalog and to re-derive after corruption.
    ///
    /// A listing error fails the reconcile. A paginated listing stream ends
    /// after yielding its first error, so treating the error as skippable
    /// would silently report a truncated bucket as complete — and callers
    /// compact, stage reaps, or apply retention on the strength of it.
    ///
    /// Per-sidecar problems do not abort the pass: an unparseable sidecar is
    /// counted in [`ReconcileReport::failed`], a sidecar deleted between LIST
    /// and GET is skipped, and one that could not be fetched or inserted is
    /// counted in [`ReconcileReport::unapplied`]. Callers about to do
    /// destructive work must check [`ReconcileReport::is_complete`].
    pub async fn reconcile_from_bucket(&self, store: &dyn ObjectStore) -> Result<ReconcileReport> {
        let mut report = ReconcileReport::default();
        let mut stream = store.list(None);
        while let Some(item) = stream.next().await {
            let obj = item.context(
                "listing the bucket during reconcile failed; the listing is incomplete, \
                 so the reconcile is abandoned",
            )?;
            let path_str = obj.location.as_ref();
            // Control namespaces are never telemetry. Classify before checking
            // the suffix so a control-plane `*.meta.json` is not fetched or
            // parsed as a block sidecar.
            if is_reserved_control_key(path_str) {
                continue;
            }
            if !path_str.ends_with(".meta.json") {
                continue;
            }
            report.seen += 1;

            let fetched = match store.get(&obj.location).await {
                Ok(g) => g.bytes().await,
                Err(e) => Err(e),
            };
            let bytes = match fetched {
                Ok(b) => b,
                // Deleted between LIST and GET (a peer's reap): the block is
                // gone, which is not a gap in the catalog.
                Err(object_store::Error::NotFound { .. }) => continue,
                Err(e) => {
                    report.unapplied += 1;
                    if matches!(
                        e,
                        object_store::Error::PermissionDenied { .. }
                            | object_store::Error::Unauthenticated { .. }
                    ) {
                        tracing::error!(
                            path = %path_str,
                            error = %e,
                            "object store denied a sidecar GET the listing returned; \
                             the credentials need s3:GetObject on the bucket"
                        );
                    } else {
                        tracing::warn!(path = %path_str, error = %e, "sidecar get failed");
                    }
                    continue;
                }
            };
            let mut meta: BlockMeta = match serde_json::from_slice(&bytes) {
                Ok(m) => m,
                Err(e) => {
                    report.failed += 1;
                    tracing::warn!(path = %path_str, error = %e, "sidecar JSON parse failed");
                    continue;
                }
            };
            meta.meta_json_size_bytes = Some(bytes.len() as u64);
            match self.insert_block(&meta) {
                Ok(true) => report.inserted += 1,
                Ok(false) => report.already_present += 1,
                Err(e) => {
                    report.unapplied += 1;
                    tracing::warn!(path = %path_str, error = %e, "catalog insert failed");
                }
            }
        }
        tracing::info!(
            seen = report.seen,
            inserted = report.inserted,
            already_present = report.already_present,
            failed = report.failed,
            unapplied = report.unapplied,
            "reconcile complete"
        );
        Ok(report)
    }

    /// List all indexed dashboards ordered by `(folder, name, id)`.
    pub fn list_dashboards(&self) -> Result<Vec<DashboardIndexEntry>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT id, name, folder, description, panel_count, updated_at_ms, etag
             FROM dashboards
             ORDER BY folder ASC, name ASC, id ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            let panel_count: i64 = row.get(4)?;
            let updated_at_ms: i64 = row.get(5)?;
            Ok(DashboardIndexEntry {
                id: row.get(0)?,
                name: row.get(1)?,
                folder: row.get(2)?,
                description: row.get(3)?,
                panel_count: panel_count.max(0) as u32,
                updated_at_ms: updated_at_ms.max(0) as u64,
                etag: row.get(6)?,
            })
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .context("listing indexed dashboards")
    }

    /// Upsert one dashboard index row after reading or writing object storage.
    pub fn upsert_dashboard(&self, entry: &DashboardIndexEntry) -> Result<()> {
        let mut stmt = self.conn.prepare_cached(
            "INSERT INTO dashboards (id, name, folder, description, panel_count, updated_at_ms, etag)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(id) DO UPDATE SET
               name = excluded.name,
               folder = excluded.folder,
               description = excluded.description,
               panel_count = excluded.panel_count,
               updated_at_ms = excluded.updated_at_ms,
               etag = excluded.etag",
        )?;
        stmt.execute(params![
            entry.id,
            entry.name,
            entry.folder,
            entry.description,
            i64::from(entry.panel_count),
            entry.updated_at_ms.min(i64::MAX as u64) as i64,
            entry.etag,
        ])
        .context("upserting dashboard index row")?;
        Ok(())
    }

    /// Remove one dashboard index row. Returns true when a row was deleted.
    pub fn delete_dashboard(&self, id: &str) -> Result<bool> {
        let mut stmt = self
            .conn
            .prepare_cached("DELETE FROM dashboards WHERE id = ?1")?;
        let changed = stmt.execute([id]).context("deleting dashboard index row")?;
        Ok(changed > 0)
    }

    /// Apply an object-store dashboard reconciliation diff in one transaction:
    /// upserts every changed/new dashboard and removes any indexed row whose
    /// `id` is no longer present in `present_ids`.
    pub fn reconcile_dashboards(
        &self,
        upserts: &[DashboardIndexEntry],
        present_ids: &std::collections::HashSet<String>,
    ) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        {
            let mut upsert = tx.prepare_cached(
                "INSERT INTO dashboards (id, name, folder, description, panel_count, updated_at_ms, etag)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(id) DO UPDATE SET
                   name = excluded.name,
                   folder = excluded.folder,
                   description = excluded.description,
                   panel_count = excluded.panel_count,
                   updated_at_ms = excluded.updated_at_ms,
                   etag = excluded.etag",
            )?;
            for entry in upserts {
                upsert
                    .execute(params![
                        entry.id,
                        entry.name,
                        entry.folder,
                        entry.description,
                        i64::from(entry.panel_count),
                        entry.updated_at_ms.min(i64::MAX as u64) as i64,
                        entry.etag,
                    ])
                    .context("reconcile_dashboards upsert")?;
            }
        }
        let stale: Vec<String> = {
            let mut stmt = tx.prepare_cached("SELECT id FROM dashboards")?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
                .into_iter()
                .filter(|id| !present_ids.contains(id))
                .collect()
        };
        if !stale.is_empty() {
            let mut del = tx.prepare_cached("DELETE FROM dashboards WHERE id = ?1")?;
            for id in stale {
                del.execute([id]).context("reconcile_dashboards delete")?;
            }
        }
        tx.commit().context("committing dashboard reconciliation")?;
        Ok(())
    }
}

/// Short-lived, synchronous access to a [`Catalog`] for one operation.
///
/// The compaction/retention engines run a long lifecycle that interleaves
/// quick catalog mutations (`insert_block`, `mark_superseded`,
/// `delete_blocks`, …) with minutes-long async work (the DataFusion merge,
/// object-store DELETEs). In a multi-instance daemon the catalog is shared
/// behind a `Mutex` with the convergence consumer and the query path, so the
/// lock **must not** be held across an `.await`.
///
/// This trait expresses exactly that discipline: [`with`](CatalogHandle::with)
/// hands a `&Catalog` to a closure that does one synchronous call and returns
/// before any await. The single-instance path passes a `&Catalog` (the impl is
/// a no-op pass-through); the daemon passes a `&Mutex<Catalog>` (the impl locks
/// for the duration of the closure only). The engines are generic over the
/// handle, so one routine serves both without duplicating the lifecycle and
/// without ever leaking a lock across an await point.
pub trait CatalogHandle {
    /// Run `f` against the catalog and return its result. For a locked handle
    /// the lock is acquired before `f` and released as `f` returns — `f` is
    /// synchronous, so this can never straddle an `.await`.
    fn with<R>(&self, f: impl FnOnce(&Catalog) -> R) -> R;
}

impl CatalogHandle for Catalog {
    #[inline]
    fn with<R>(&self, f: impl FnOnce(&Catalog) -> R) -> R {
        f(self)
    }
}

impl CatalogHandle for std::sync::Mutex<Catalog> {
    #[inline]
    fn with<R>(&self, f: impl FnOnce(&Catalog) -> R) -> R {
        f(&self.lock().expect("catalog mutex poisoned"))
    }
}

impl CatalogHandle for std::sync::Arc<std::sync::Mutex<Catalog>> {
    #[inline]
    fn with<R>(&self, f: impl FnOnce(&Catalog) -> R) -> R {
        f(&self.lock().expect("catalog mutex poisoned"))
    }
}

/// The `yyyy-mm-dd` UTC partition date a block with this `ts_min_unix_nano`
/// belongs to — the `date` column value and the date component of both the
/// object-storage path and a poll cursor's key. Exposed so the cluster's
/// convergence/poll code can derive a block's cursor key from its meta
/// without re-deriving the calendar math.
pub fn date_dir(ts_unix_nano: u64) -> String {
    format_date(ts_unix_nano)
}

fn format_date(ts_unix_nano: u64) -> String {
    let secs = (ts_unix_nano / 1_000_000_000) as i64;
    DateTime::<Utc>::from_timestamp(secs, 0)
        .unwrap_or_else(Utc::now)
        .format("%Y-%m-%d")
        .to_string()
}

fn apply_lineage_in(conn: &Connection, meta: &BlockMeta, date: &str) -> Result<()> {
    if meta.compacted_from.is_empty() {
        return Ok(());
    }
    let descendant = meta.uuid.to_string();
    let observed_at = Utc::now().timestamp_nanos_opt().unwrap_or_default();
    for ancestor in &meta.compacted_from {
        let ancestor = ancestor.to_string();
        conn.execute(
            "INSERT OR IGNORE INTO block_lineage \
             (ancestor_uuid, descendant_uuid, signal, date, observed_at) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![ancestor, descendant, meta.signal, date, observed_at],
        )?;
        conn.execute(
            "UPDATE blocks SET superseded = 1, \
             superseded_by = COALESCE(superseded_by, ?2) \
             WHERE uuid = ?1 AND uuid <> ?2",
            params![ancestor, descendant],
        )?;
    }
    Ok(())
}

/// Monotonic-max UPSERT into `wal_watermarks`, shared by the `&self`
/// [`Catalog::advance_watermark`] and the transactional `insert_block`
/// path. Generic over anything that derefs to a `Connection` (a
/// `Connection` or a `Transaction`) so both callers reuse one statement.
/// The `DO UPDATE` is gated on `excluded.seg_max > wal_watermarks.seg_max`,
/// so an out-of-order (older) observation can never roll the high-water
/// backward — exactly the `advance_cursor` idiom.
fn advance_watermark_in(
    conn: &Connection,
    writer_id: &str,
    signal: &str,
    shard: u32,
    seg_max: u64,
) -> Result<()> {
    conn.execute(
        "INSERT INTO wal_watermarks (writer_id, signal, shard, seg_max) \
         VALUES (?1, ?2, ?3, ?4) \
         ON CONFLICT(writer_id, signal, shard) DO UPDATE SET \
           seg_max = excluded.seg_max \
         WHERE excluded.seg_max > wal_watermarks.seg_max",
        params![writer_id, signal, shard as i64, seg_max as i64],
    )
    .context("UPSERT wal_watermark")?;
    Ok(())
}

fn row_to_entry(row: &rusqlite::Row<'_>) -> rusqlite::Result<CatalogEntry> {
    let uuid_str: String = row.get(0)?;
    let bucket: String = row.get(1)?;
    let signal: String = row.get(2)?;
    let date: String = row.get(3)?;
    let writer_id_str: String = row.get(4)?;
    let level: i64 = row.get(5)?;
    let ts_min: i64 = row.get(6)?;
    let ts_max: i64 = row.get(7)?;
    let row_count: i64 = row.get(8)?;
    let byte_size: i64 = row.get(9)?;
    let schema_version: i64 = row.get(10)?;
    let fingerprint: Option<Vec<u8>> = row.get(11)?;
    let has_postings_raw: i64 = row.get(12)?;
    let postings_size_bytes: Option<i64> = row.get(13)?;
    let has_body_bloom_raw: i64 = row.get(14)?;
    let body_bloom_size_bytes: Option<i64> = row.get(15)?;
    let wal_seg_max: Option<i64> = row.get(16)?;
    let wal_shard: Option<i64> = row.get(17)?;
    let meta_json_size_bytes: Option<i64> = row.get(18)?;

    let uuid = Uuid::parse_str(&uuid_str).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
    })?;
    let writer_id = Uuid::parse_str(&writer_id_str).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
    })?;

    Ok(CatalogEntry {
        meta: BlockMeta {
            uuid,
            signal,
            writer_id,
            ts_min_unix_nano: ts_min as u64,
            ts_max_unix_nano: ts_max as u64,
            row_count: row_count as u64,
            byte_size: byte_size as u64,
            schema_version: schema_version as u32,
            level: level as u32,
            // The producer_version isn't worth round-tripping through
            // the catalog — sidecar JSON has it. Empty string here is
            // the conventional "unknown" sentinel.
            producer_version: String::new(),
            label_fingerprint_bloom: fingerprint,
            has_postings: has_postings_raw != 0,
            postings_size_bytes: postings_size_bytes.map(|v| v as u64),
            // series_types lives only in the sidecar JSON; not promoted
            // to a catalog column because the catalog query patterns
            // don't filter on it. Callers that want type metadata go
            // through `reconcile_from_bucket` / read the sidecar.
            series_types: None,
            // Likewise: the full fingerprint list lives only in the
            // sidecar. Callers that hit the empty-matcher fallback
            // read the sidecar (see `scry_query::postings`).
            all_fingerprints: None,
            has_body_bloom: has_body_bloom_raw != 0,
            body_bloom_size_bytes: body_bloom_size_bytes.map(|v| v as u64),
            meta_json_size_bytes: meta_json_size_bytes.map(|v| v as u64),
            wal_seg_max: wal_seg_max.map(|v| v as u64),
            wal_shard: wal_shard.map(|v| v as u32),
            compacted_from: Vec::new(),
        },
        bucket,
        date,
        level: level as u32,
    })
}

/// Build a canonical `Path` for a block sidecar. Convenience for the
/// reconciler when a caller wants to validate object existence.
pub fn sidecar_path_for(entry: &CatalogEntry) -> ObjPath {
    ObjPath::from(scry_block::block_path(
        &entry.meta.signal,
        entry.meta.ts_min_unix_nano,
        entry.meta.writer_id,
        entry.meta.uuid,
        "meta.json",
    ))
}

// Catalog wraps a !Sync rusqlite::Connection. Spell out the required
// trait bounds so misuse fails at compile time, not at runtime.
// rusqlite::Connection is Send (it pins the underlying SQLite handle
// to the thread that opened it via Mutex), so Catalog is Send too;
// we just don't claim Sync.
const _ASSERT_SEND: fn() = || {
    fn is_send<T: Send>() {}
    is_send::<Catalog>();
};
