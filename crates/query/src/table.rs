//! `MetricsTable`: a DataFusion `TableProvider` over metrics blocks.
//!
//! Logically, the "metrics" table is the row-wise union of every
//! metrics block currently in the catalog whose time range overlaps
//! the query window. Each block contributes its `<block>.parquet`.
//!
//! Where this differs from a plain `ListingTable` of parquet files
//! is the postings layer: each [`BlockEntry`] carries the
//! pre-resolved fingerprint set derived from *its own* postings
//! sidecar. As blocks are sorted by `(fp, ts)`, that set says which
//! row groups and pages of the block to read, and nearly all others
//! are skipped.
//!
//! The postings are resolved in `register_metrics_table` (see `lib.rs`)
//! before this struct is built. `scan()` then plans one scan *per block*,
//! which reads the footers it does not find in the
//! [`crate::FooterCache`]: see [`crate::scan`].
//!
//! Blocks whose postings resolved to the empty set are dropped
//! upstream: they never make it into `blocks`.

use std::any::Any;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::Result as DfResult;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::{col, Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::ExecutionPlan;
use scry_block::{BlockMeta, MetricsBlockBuilder};
use scry_catalog::CatalogEntry;

use crate::label_enrich::{
    expr_references_labels, join_labels, labels_field, scan_columns, FpLabels,
};
use crate::metrics_normalize::{physical_schema as metrics_physical_schema, MetricsNormalizeExec};
use crate::scan::{scan_blocks, time_filters, union, BlockScan};

/// The Arrow schema of a metrics block's main parquet, as written by
/// `crates/block/src/metrics.rs::MetricsBlockBuilder::main_schema`.
/// Kept private to this module — callers receive `SchemaRef` via the
/// `TableProvider::schema()` method.
fn metrics_schema() -> SchemaRef {
    MetricsBlockBuilder::main_schema()
}

/// Index of `series_fingerprint` in [`metrics_schema`].
const SERIES_FINGERPRINT: usize = 0;

/// The metrics *table* schema exposed to queries when the opt-in
/// fingerprint→label join is on: the physical [`metrics_schema`] columns
/// plus the synthesised `labels` column appended last (same shape the logs
/// table uses). The physical columns keep their indices; `labels` is at
/// index 3. When the join is off the table schema is just [`metrics_schema`].
fn metrics_table_schema() -> SchemaRef {
    let mut fields: Vec<Field> = metrics_schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    fields.push(labels_field());
    Arc::new(Schema::new(fields))
}

/// For a filter that only asks whether a row is a structured point, which of
/// the two it wants: `Some(true)` for `point IS NOT NULL`, `Some(false)` for
/// `point IS NULL`.
fn point_presence(filter: &Expr) -> Option<bool> {
    let (expr, present) = match filter {
        Expr::IsNotNull(expr) => (expr, true),
        Expr::IsNull(expr) => (expr, false),
        _ => return None,
    };
    matches!(expr.as_ref(), Expr::Column(column) if column.name == "point").then_some(present)
}

/// The filter that answers [`point_presence`] from the block's own columns, or
/// `None` when it holds for every row.
///
/// `point` is a struct of some 70 Parquet columns, and the Parquet reader
/// cannot filter on a struct: it would decode all of them just to see which
/// rows have one. Every structured point is written together with the ID of
/// its descriptor, and no other row has one, so that single column answers it.
/// Version 2 stored the point as one binary column, and version 1 had none; a
/// caller asking for points skips version 1 blocks altogether.
fn point_filter(present: bool, schema_version: u32) -> Option<Expr> {
    let column = match schema_version {
        1 => return None,
        2 => col("point"),
        _ => col("descriptor_id"),
    };
    Some(if present {
        column.is_not_null()
    } else {
        column.is_null()
    })
}

/// Whether a block stores `column` as the current schema does, so that a
/// filter written for the table can run on the block's file.
fn same_column(block: &Schema, current: &Schema, column: &str) -> bool {
    match (
        block.field_with_name(column),
        current.field_with_name(column),
    ) {
        (Ok(block), Ok(current)) => block.data_type() == current.data_type(),
        _ => false,
    }
}

/// Build the `s3://<bucket>` URL we register the object store under
/// in the SessionContext. The path part of each `PartitionedFile` is
/// then `block_path(...)` as written today — no scheme, no bucket.
pub(crate) fn object_store_url_for(bucket: &str) -> DfResult<ObjectStoreUrl> {
    // The catalog stores `bucket` as plain text and the v0.1 dev path
    // uses `scry-dev`. `s3://` is the right scheme for both Garage and
    // AWS S3; DataFusion routes by scheme + host, not by full URL.
    ObjectStoreUrl::parse(format!("s3://{bucket}"))
}

/// One catalog row plus its postings-resolved fingerprint set. The
/// builder in `lib.rs` produces one of these per surviving block;
/// `scan()` turns each into a scan of its own.
#[derive(Debug, Clone)]
pub struct BlockEntry {
    /// Catalog row for this block. `entry.meta` carries the path
    /// pieces (`signal`, `ts_min_unix_nano`, `writer_id`, `uuid`) and
    /// `entry.meta.byte_size` for bounded range requests.
    pub entry: CatalogEntry,
    /// Pre-resolved fingerprint set for *this block*, in ascending
    /// order, which the scan relies on. `None` means "no label matchers were
    /// given — scan every fingerprint in this block". `Some(empty)`
    /// is avoided upstream (the builder drops blocks whose postings
    /// intersect to nothing before they ever reach here).
    pub fp_set: Option<Arc<Vec<u64>>>,
}

/// `TableProvider` for the metrics signal. One instance per call to
/// `register_metrics_table` — it carries a snapshot of the catalog
/// rows plus their per-block resolved fingerprint sets.
pub struct MetricsTable {
    schema: SchemaRef,
    object_store_url: ObjectStoreUrl,
    /// Pre-narrowed by signal + time-overlap + postings (any block
    /// whose postings resolved to the empty set is already excluded
    /// here).
    blocks: Vec<BlockEntry>,
    ts_min: Option<u64>,
    ts_max: Option<u64>,
    /// `fingerprint → labels` for every series across the candidate blocks,
    /// inverted from their postings sidecars. `Some` iff the query opted into
    /// the label join (`Query::with_labels`); drives the synthesised `labels`
    /// column via [`crate::LabelEnrichExec`]. `None` = fingerprint-only results, the
    /// pre-existing byte-for-byte behaviour.
    fp_labels: Option<Arc<FpLabels>>,
}

impl std::fmt::Debug for MetricsTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetricsTable")
            .field("blocks", &self.blocks.len())
            .field(
                "fp_sets",
                &self
                    .blocks
                    .iter()
                    .map(|b| b.fp_set.as_ref().map(|s| s.len()))
                    .collect::<Vec<_>>(),
            )
            .field("ts_min", &self.ts_min)
            .field("ts_max", &self.ts_max)
            .finish()
    }
}

impl MetricsTable {
    /// Build a new table from a pre-narrowed list of `(CatalogEntry,
    /// per-block fingerprint set)` pairs. The caller (
    /// [`crate::build_metrics_table_from_candidates`]) is responsible
    /// for catalog listing, time-overlap pruning, and per-block
    /// postings resolution.
    pub fn new(
        bucket: &str,
        blocks: Vec<BlockEntry>,
        ts_min: Option<u64>,
        ts_max: Option<u64>,
        fp_labels: Option<Arc<FpLabels>>,
    ) -> DfResult<Self> {
        for block in &blocks {
            if !matches!(block.entry.meta.schema_version, 1..=3) {
                return Err(datafusion::common::DataFusionError::Plan(format!(
                    "unsupported metrics block schema version {} for block {}",
                    block.entry.meta.schema_version, block.entry.meta.uuid
                )));
            }
        }
        Ok(Self {
            // The *table* schema: physical columns, plus the synthesised
            // `labels` column when the label join is on. The parquet scans
            // below always read the physical schema only.
            schema: if fp_labels.is_some() {
                metrics_table_schema()
            } else {
                metrics_schema()
            },
            object_store_url: object_store_url_for(bucket)?,
            blocks,
            ts_min,
            ts_max,
            fp_labels,
        })
    }

    /// The `ObjectStoreUrl` this table will look up at scan time. The
    /// caller must `runtime_env().register_object_store(...)` with the
    /// matching URL before running any query against this table.
    pub fn object_store_url(&self) -> &ObjectStoreUrl {
        &self.object_store_url
    }

    /// Snapshot of the per-block entries this table will scan. Useful
    /// for per-block reporting (CLI trailer, tests). Each element
    /// carries its `entry: CatalogEntry` plus the per-block `fp_set`.
    pub fn blocks(&self) -> &[BlockEntry] {
        &self.blocks
    }
}

#[async_trait]
impl TableProvider for MetricsTable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        // Each block becomes one scan of its own, with its own fingerprints and
        // a filter written for the schema it was written with. The files carry
        // only the *physical* schema; `labels` (when requested) is synthesised
        // on top by `LabelEnrichExec`, while `projection` indexes into the
        // *table* schema, `labels` last.
        let physical_schema = metrics_schema();
        let table_schema = self.schema();
        let labels_idx = physical_schema.fields().len();

        // The physical columns to read: the requested ones, plus the
        // fingerprint when `labels` is requested (and available, i.e. the query
        // opted in). Without it no enrichment plan is added at all.
        let (phys_projection, labels_requested) =
            scan_columns(projection, labels_idx, SERIES_FINGERPRINT);
        let want_labels = labels_requested && self.fp_labels.is_some();

        let only_structured = filters.iter().any(|f| point_presence(f) == Some(true));
        let blocks: Vec<&BlockEntry> = self
            .blocks
            .iter()
            .filter(|block| !(only_structured && block.entry.meta.schema_version == 1))
            .collect();
        let mut scans = Vec::with_capacity(blocks.len());
        for block in &blocks {
            let meta = &block.entry.meta;
            let schema = metrics_physical_schema(meta.schema_version)?;
            // Scalar columns have stable names and types across versions, so
            // filters can be evaluated before historical normalization.
            let block_filters = filters
                .iter()
                .filter_map(|filter| match point_presence(filter) {
                    Some(present) => point_filter(present, meta.schema_version),
                    None => filter
                        .column_refs()
                        .iter()
                        .all(|column| same_column(&schema, &physical_schema, &column.name))
                        .then(|| filter.clone()),
                })
                .chain(time_filters("ts_unix_nano", self.ts_min, self.ts_max))
                .collect();
            scans.push(BlockScan {
                meta,
                fingerprints: block
                    .fp_set
                    .clone()
                    .map(|wanted| ("series_fingerprint", wanted)),
                filters: block_filters,
                // Version 3 blocks match the physical schema 1:1. The columns
                // of older ones are at other positions, so those are read whole
                // and projected after normalization.
                projection: (meta.schema_version == 3).then(|| phys_projection.clone()),
                schema,
            });
        }

        let mut branches = Vec::with_capacity(blocks.len());
        let scans = scan_blocks(state, &self.object_store_url, limit, scans).await?;
        for (block, scan) in blocks.iter().zip(scans) {
            let schema_version = block.entry.meta.schema_version;
            branches.push(match scan {
                None => continue,
                Some(scan) if schema_version == 3 => scan,
                Some(scan) => {
                    let normalized = Arc::new(MetricsNormalizeExec::new(scan, schema_version));
                    let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = phys_projection
                        .iter()
                        .map(|&i| {
                            let name = physical_schema.field(i).name();
                            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(name, i));
                            (column, name.clone())
                        })
                        .collect();
                    Arc::new(ProjectionExec::try_new(exprs, normalized)?)
                }
            });
        }
        let scan_plan = union(branches, &physical_schema, Some(&phys_projection))?;

        // ── Label-join tail (opt-in, mirrors `LogsTable::scan`) ───────────
        //
        // When labels aren't wanted the physical scan IS the answer — no
        // enrichment plan, zero added cost.
        match &self.fp_labels {
            Some(fp_labels) if want_labels => join_labels(
                scan_plan,
                &table_schema,
                projection,
                fp_labels.clone(),
                "series_fingerprint",
            ),
            _ => Ok(scan_plan),
        }
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        // A filter that references the synthesised `labels` column can't be
        // pushed into the parquet scan (there is no physical `labels` column)
        // — report it `Unsupported` so DataFusion keeps it at the `FilterExec`
        // layer above the enrich. Everything else is `Inexact`: the parquet
        // pruning we do (row-group stats + row filter) may produce false
        // positives at the row level, so DataFusion keeps those filters at the
        // `FilterExec` layer too as a safety net.
        //
        // `point IS [NOT] NULL` is `Exact`, because re-checking it above the
        // scan would mean reading the whole `point` struct: see
        // [`point_filter`].
        Ok(filters
            .iter()
            .map(|f| {
                if expr_references_labels(f) {
                    TableProviderFilterPushDown::Unsupported
                } else if point_presence(f).is_some() {
                    TableProviderFilterPushDown::Exact
                } else {
                    TableProviderFilterPushDown::Inexact
                }
            })
            .collect())
    }
}

/// Reusable helper for the `BlockMeta::ts_*` overlap check. Treats
/// `None` bounds as ±∞. Lives here (rather than the orchestrator)
/// because the postings step also wants the same predicate.
pub fn time_overlaps(meta: &BlockMeta, q_min: Option<u64>, q_max: Option<u64>) -> bool {
    if let Some(qmin) = q_min {
        if meta.ts_max_unix_nano < qmin {
            return false;
        }
    }
    if let Some(qmax) = q_max {
        if meta.ts_min_unix_nano > qmax {
            return false;
        }
    }
    true
}
