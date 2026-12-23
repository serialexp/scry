//! The merge engine: read K ordered input blocks and stream-merge them through
//! DataFusion, and write one merged block (main parquet + rebuilt
//! sidecars + meta) at the next level up.
//!
//! Per `ARCHITECTURE.md § Compaction § Per-merge sequence`, the merged
//! main parquet merges the K separately ordered input runs, using one
//! Parquet stream per immutable block. Sidecars are rebuilt:
//!
//! - **postings** (metrics/logs): the union of the inputs' postings,
//!   re-sorted/deduped — read back with `scry_block::postings`.
//! - **body bloom** (logs): re-accumulated from the merged body column
//!   during the same streaming pass, via [`BodyBloomBuilder`].
//! - **all_fingerprints** (metrics/logs): the distinct fingerprint
//!   column, accumulated during the streaming pass.
//! - **series_types** (metrics): unioned from the inputs' `meta.json`.
//!
//! Output is content-addressed under a compactor `writer_id`; uploads go
//! `main → [postings] → [bloom] → meta.json` so the meta sidecar (the
//! "block exists" signal for reconcile) lands last.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow::array::{Array, ListArray, StringArray, UInt64Array};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_expr::{expressions::Column, LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::{
    sorts::sort_preserving_merge::SortPreservingMergeExec,
    stream::RecordBatchStreamAdapter,
    streaming::{PartitionStream, StreamingTableExec},
    ExecutionPlan,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::buffered::BufWriter as ObjectStoreWriter;
use object_store::{path::Path as ObjPath, ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::async_reader::ParquetObjectReader;
use parquet::arrow::AsyncArrowWriter;
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::{
    ColumnChunkMetaData, FooterTail, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader,
};
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use scry_block::postings::{postings_record_batch, postings_schema, PostingsEntry};
use scry_block::{
    block_path, compacted_ancestor_closure, logs_physical_schema_v1, logs_physical_schema_v2,
    run_fenced, BlockBuilderConfig, BlockMeta, BodyBloomBuilder, Fence, FENCE_POLL_INTERVAL,
};
use scry_catalog::CatalogEntry;
use uuid::Uuid;

use crate::page_runs::{stream_runs, RunPlan};

const SCAN_BATCH_ROWS: usize = 256;
const MAX_FOOTER_BYTES: u64 = 2 * 1024 * 1024;
const MAX_PARTITION_BATCH_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Debug)]
struct ParquetPartition {
    store: Arc<dyn ObjectStore>,
    path: ObjPath,
    metadata: ArrowReaderMetadata,
    plan: RunPlan,
    batch_bytes: u64,
}

impl ParquetPartition {
    fn stream(
        &self,
        batch_rows: usize,
    ) -> BoxStream<'static, Result<RecordBatch, parquet::errors::ParquetError>> {
        stream_runs(
            self.store.clone(),
            self.path.clone(),
            self.metadata.clone(),
            &self.plan,
            batch_rows,
        )
        .boxed()
    }
}

impl PartitionStream for ParquetPartition {
    fn schema(&self) -> &SchemaRef {
        self.metadata.schema()
    }

    fn execute(
        &self,
        context: Arc<datafusion::execution::TaskContext>,
    ) -> SendableRecordBatchStream {
        use datafusion::error::DataFusionError;
        let batch_bytes = self.batch_bytes;
        let rows = context.session_config().batch_size();
        let stream = self.stream(rows).map(move |batch| {
            let batch = batch.map_err(DataFusionError::from)?;
            let actual = batch.get_array_memory_size() as u64;
            if actual > batch_bytes {
                return Err(DataFusionError::ResourcesExhausted(format!(
                    "compaction input batch used {actual} bytes, above its {batch_bytes}-byte allowance"
                )));
            }
            Ok(batch)
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema().clone(), stream))
    }
}

fn ordered_input_plan(
    schema: SchemaRef,
    partitions: Vec<Arc<dyn PartitionStream>>,
    sort_cols: &[&str],
) -> Result<SortPreservingMergeExec> {
    let ordering = LexOrdering::new(
        sort_cols
            .iter()
            .map(|column| {
                let index = schema.index_of(column)?;
                anyhow::ensure!(
                    !schema.field(index).is_nullable(),
                    "nullable compaction sort column {column}"
                );
                Ok(PhysicalSortExpr::new(
                    Arc::new(Column::new(column, index)),
                    arrow::compute::SortOptions::default(),
                ))
            })
            .collect::<Result<Vec<_>>>()?,
    )
    .context("missing compaction sort key")?;
    // The block builders sort logs by (stream fingerprint, timestamp),
    // metrics by (series fingerprint, timestamp), traces by (trace id, start),
    // and profiles by timestamp. Each partition is exactly one such block.
    // The same ordered merge writes higher-level blocks.
    let input =
        StreamingTableExec::try_new(schema, partitions, None, [ordering.clone()], false, None)?;
    Ok(SortPreservingMergeExec::new(ordering, Arc::new(input)))
}

/// Per-signal knobs the merge needs: the sort key (so the merged block
/// keeps the same intra-block ordering its readers prune on), and which
/// sidecars to rebuild.
struct OutputCleanupGuard {
    store: Arc<dyn ObjectStore>,
    paths: Vec<ObjPath>,
    armed: Arc<AtomicBool>,
}

impl OutputCleanupGuard {
    fn new(store: Arc<dyn ObjectStore>, paths: Vec<ObjPath>) -> Self {
        Self {
            store,
            paths,
            armed: Arc::new(AtomicBool::new(true)),
        }
    }

    fn disarm(&self) {
        self.armed.store(false, Ordering::Release);
    }

    fn is_armed(&self) -> bool {
        self.armed.load(Ordering::Acquire)
    }
}

impl Drop for OutputCleanupGuard {
    fn drop(&mut self) {
        if !self.armed.swap(false, Ordering::AcqRel) {
            return;
        }
        let store = self.store.clone();
        let paths = self.paths.clone();
        // Async cleanup cannot run directly in Drop. Spawn it on the merge's
        // Tokio runtime so cancellation still removes completed pre-commit
        // objects; crash cleanup remains the object-store lifecycle's job.
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                cleanup_paths(&store, &paths).await;
            });
        }
    }
}

#[derive(Clone, Copy)]
struct SidecarBudgets {
    input_meta: u64,
    fingerprints: u64,
    bloom: u64,
    series_types: u64,
    output_meta: u64,
}

impl SidecarBudgets {
    fn new(
        sidecars: super::engine::InputSidecarBytes,
        meta_estimate: u64,
        spec: &SignalSpec,
        block_cfg: &BlockBuilderConfig,
    ) -> Self {
        // Fingerprint and series type accounting scale with the series count.
        // The input metas list every fingerprint; the postings size stands in
        // for metas that lack the list.
        let scan_unit = sidecars.postings.saturating_mul(3) / 4;
        Self {
            input_meta: meta_estimate,
            fingerprints: if spec.fp_col.is_some() {
                scan_unit.max(meta_estimate.saturating_mul(2))
            } else {
                0
            },
            bloom: if spec.body_col.is_some() {
                BodyBloomBuilder::working_set_bound(
                    block_cfg.bloom_ngram,
                    block_cfg.bloom_target_fpr,
                    sidecars.body_blooms,
                )
            } else {
                0
            },
            series_types: if spec.has_series_types {
                scan_unit.max(meta_estimate)
            } else {
                0
            },
            output_meta: meta_estimate.max(scan_unit),
        }
    }
}

fn sidecar_limit(component: &'static str, budget_bytes: u64) -> anyhow::Error {
    crate::resource::ResourceError::SidecarLimit {
        component,
        budget_bytes,
    }
    .into()
}

struct SignalSpec {
    /// Columns the merged main parquet is ordered by, ascending — must
    /// match the block builder's sort for this signal.
    sort_cols: &'static [&'static str],
    /// Column carrying the per-row fingerprint (metrics/logs). Drives
    /// both `all_fingerprints` and (presence of) the postings rebuild.
    fp_col: Option<&'static str>,
    /// Body column for the full-text bloom (logs only).
    body_col: Option<&'static str>,
    /// Whether this signal carries a `series_types` map (metrics only).
    has_series_types: bool,
}

struct PostingsCursor {
    stream: BoxStream<'static, Result<RecordBatch, parquet::errors::ParquetError>>,
    row_budget: u64,
}

impl PostingsCursor {
    async fn next_row(&mut self) -> Result<Option<PostingsEntry>> {
        while let Some(batch) = self
            .stream
            .try_next()
            .await
            .context("read postings batch")?
        {
            if batch.num_rows() == 0 {
                continue;
            }
            anyhow::ensure!(batch.num_rows() == 1, "expected a single postings row");
            if batch.get_array_memory_size() as u64 > self.row_budget {
                return Err(sidecar_limit("decoded postings batch", self.row_budget));
            }
            let names = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .context("postings col 0 not Utf8")?;
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .context("postings col 1 not Utf8")?;
            let lists = batch
                .column(2)
                .as_any()
                .downcast_ref::<ListArray>()
                .context("postings col 2 not List")?;
            let fps = lists.value(0);
            let fps = fps
                .as_any()
                .downcast_ref::<UInt64Array>()
                .context("postings fingerprint list not UInt64")?;
            return Ok(Some((
                (names.value(0).to_owned(), values.value(0).to_owned()),
                fps.values().to_vec(),
            )));
        }
        Ok(None)
    }
}

fn expected_logs_schema(version: u32) -> Result<SchemaRef> {
    match version {
        1 => Ok(logs_physical_schema_v1()),
        2 => Ok(logs_physical_schema_v2()),
        3 => Ok(scry_block::logs_physical_schema_v3()),
        _ => anyhow::bail!("unsupported logs block schema version {version}"),
    }
}

fn expected_main_schema(signal: &str, version: u32) -> Result<Option<SchemaRef>> {
    match signal {
        "logs" => expected_logs_schema(version).map(Some),
        // Schema hardening for the other signals belongs with their respective
        // version adapters. Preserve their existing identical-input check here.
        _ => Ok(None),
    }
}

fn spec_for(signal: &str) -> Result<SignalSpec> {
    Ok(match signal {
        "logs" => SignalSpec {
            sort_cols: &["stream_fingerprint", "ts_unix_nano"],
            fp_col: Some("stream_fingerprint"),
            body_col: Some("body"),
            has_series_types: false,
        },
        "metrics" => SignalSpec {
            sort_cols: &["series_fingerprint", "ts_unix_nano"],
            fp_col: Some("series_fingerprint"),
            body_col: None,
            has_series_types: true,
        },
        "traces" => SignalSpec {
            sort_cols: &["trace_id", "start_unix_nano"],
            fp_col: None,
            body_col: None,
            has_series_types: false,
        },
        "profiles" => SignalSpec {
            sort_cols: &["ts_unix_nano"],
            fp_col: None,
            body_col: None,
            has_series_types: false,
        },
        other => anyhow::bail!("compaction not supported for signal {other:?}"),
    })
}

/// Merge `inputs` (all same signal + level) into one block at
/// `out_level`, written under `writer_id`. Returns the merged
/// [`BlockMeta`] (already uploaded, meta sidecar last) on success, or
/// `Ok(None)` if the `fence` reported the lease lost during the merge —
/// see the commit-point fence below. Does **not** touch the catalog — the
/// engine does that.
///
/// ## Commit-point fence
///
/// A merge can run for minutes while streaming the input blocks. In a
/// multi-instance deployment the lease guarding this partition can be lost
/// mid-merge (a renewal failed; a peer took over). Blocks are addressed by
/// random UUID, **not** content hash, so two instances merging the same
/// partition produce two *distinct* blocks with identical rows — a
/// double-count a later merge would union, not dedupe. The fence makes a
/// double-merge benign: `reconcile_from_bucket` keys on `meta.json`, so a
/// block with no `meta.json` is invisible. We therefore upload the data
/// objects (`main → [postings] → [bloom]`) first, then **check the fence
/// immediately before the `meta.json` PUT**. If the lease was lost we skip
/// `meta.json` and return `Ok(None)`: the uploaded data objects are harmless
/// leaked bytes (reclaimable by a future orphan-GC / full walk), there is no
/// catalog row, no events, and the inputs are untouched for the rightful
/// lease holder to re-merge.
///
/// The `meta.json` PUT itself also runs under the fence
/// ([`scry_block::run_fenced`]), so a lease lost while it is in flight —
/// including while the object-store client is retrying it — cancels the
/// request instead of letting it land minutes later. That outcome is
/// ambiguous (bytes already sent may still be applied), so it returns `Err`
/// and keeps the staged data objects, exactly like a failed commit PUT. The
/// residual window is a request the server applies after the fence tripped;
/// the fence reports loss a third of a TTL before the lease can expire, so a
/// peer can only race it when the server holds a fully sent PUT that long.
#[allow(clippy::too_many_arguments)]
pub async fn merge_blocks(
    store: Arc<dyn ObjectStore>,
    _bucket: &str,
    signal: &str,
    inputs: &[CatalogEntry],
    out_level: u32,
    writer_id: Uuid,
    block_cfg: &BlockBuilderConfig,
    fence: &dyn Fence,
    resources: &Arc<crate::resource::CompactResources>,
) -> Result<Option<BlockMeta>> {
    anyhow::ensure!(!inputs.is_empty(), "merge_blocks called with no inputs");
    let schema_version = inputs[0].meta.schema_version;
    for entry in inputs {
        anyhow::ensure!(
            entry.meta.signal == signal,
            "merge input {} has signal {:?}, expected {signal:?}",
            entry.meta.uuid,
            entry.meta.signal
        );
        anyhow::ensure!(
            entry.meta.schema_version == schema_version,
            "merge input {} has schema version {}, expected {}",
            entry.meta.uuid,
            entry.meta.schema_version,
            schema_version
        );
    }
    // Reject unsupported versions before allocating an output identity or
    // touching object storage. The inner check reuses this dispatch to compare
    // each parquet footer against the metadata claim.
    expected_main_schema(signal, schema_version)?;
    let block_uuid = Uuid::now_v7();
    let ts_min = inputs
        .iter()
        .map(|entry| entry.meta.ts_min_unix_nano)
        .min()
        .expect("non-empty");
    let staged_paths = ["body.bloom", "postings.parquet", "parquet"]
        .into_iter()
        .map(|suffix| ObjPath::from(block_path(signal, ts_min, writer_id, block_uuid, suffix)))
        .collect();
    let cleanup = OutputCleanupGuard::new(store.clone(), staged_paths);
    let result = merge_blocks_inner(
        store.clone(),
        signal,
        inputs,
        out_level,
        writer_id,
        block_uuid,
        block_cfg,
        fence,
        resources,
        &cleanup,
    )
    .await;

    match &result {
        Ok(Some(_)) => cleanup.disarm(),
        Ok(None) => {
            cleanup_paths(&store, &cleanup.paths).await;
            cleanup.disarm();
        }
        Err(_) if cleanup.is_armed() => {
            cleanup_paths(&store, &cleanup.paths).await;
            cleanup.disarm();
        }
        Err(_) => {}
    }
    result
}

/// Itemised non-DataFusion memory estimate for one merge, as charged against
/// the weighted admission budget. The main stream and the postings union run
/// one after the other, so only the larger of the two is charged.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MergeEstimate {
    /// Output multipart buffer, parquet writer target and one streamed batch.
    pub fixed: u64,
    /// Parquet footers read for every input main and postings file.
    pub footers: u64,
    /// Input `meta.json` fetches, charged twice (bytes plus parsed form).
    pub input_metas: u64,
    /// Distinct-fingerprint accumulator.
    pub fingerprints: u64,
    /// Body bloom builder and the finished filter (logs only).
    pub bloom: u64,
    /// Unioned `series_types` map.
    pub series_types: u64,
    /// Compressed page runs held by the main parquet readers.
    pub main_runs: u64,
    /// Decompressed pages held by the main parquet readers.
    pub main_pages: u64,
    /// Decoded batches waiting for the ordered merge.
    pub main_batches: u64,
    /// Per-input postings cursors during the postings union.
    pub postings_merge: u64,
}

impl MergeEstimate {
    /// Every input's main parquet reader during the ordered merge.
    pub fn main_read(&self) -> u64 {
        self.main_runs
            .saturating_add(self.main_pages)
            .saturating_add(self.main_batches)
    }

    /// Bytes requested from admission.
    pub fn total(&self) -> u64 {
        self.fixed
            .saturating_add(self.footers)
            .saturating_add(self.input_metas)
            .saturating_add(self.fingerprints)
            .saturating_add(self.bloom)
            .saturating_add(self.series_types)
            .saturating_add(self.main_read().max(self.postings_merge))
    }
}

impl std::fmt::Display for MergeEstimate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        const MIB: f64 = 1024.0 * 1024.0;
        let mib = |bytes: u64| bytes as f64 / MIB;
        write!(
            f,
            "estimate {:.1} MiB = fixed {:.1} + footers {:.1} + input metas {:.1} + \
             fingerprints {:.1} + bloom {:.1} + series types {:.1} + \
             max(main read {:.1} [runs {:.1} + pages {:.1} + batches {:.1}], \
             postings merge {:.1})",
            mib(self.total()),
            mib(self.fixed),
            mib(self.footers),
            mib(self.input_metas),
            mib(self.fingerprints),
            mib(self.bloom),
            mib(self.series_types),
            mib(self.main_read()),
            mib(self.main_runs),
            mib(self.main_pages),
            mib(self.main_batches),
            mib(self.postings_merge),
        )
    }
}

/// Estimate a merge's non-DataFusion memory without running it: opens the
/// same input footers the merge would and returns the itemised estimate that
/// admission would charge. For diagnostics and measurement harnesses.
pub async fn estimate_merge(
    store: &Arc<dyn ObjectStore>,
    signal: &str,
    inputs: &[CatalogEntry],
    block_cfg: &BlockBuilderConfig,
    resources: &Arc<crate::resource::CompactResources>,
) -> Result<MergeEstimate> {
    anyhow::ensure!(!inputs.is_empty(), "estimate_merge called with no inputs");
    let spec = spec_for(signal)?;
    Ok(
        prepare_inputs(store, signal, &spec, inputs, block_cfg, resources)
            .await?
            .estimate,
    )
}

/// Opened inputs and the budgets derived from them, ready to merge.
struct PreparedInputs {
    partitions: Vec<Arc<dyn PartitionStream>>,
    postings: Vec<(ParquetPartition, u64)>,
    postings_row_bytes: u64,
    budgets: SidecarBudgets,
    estimate: MergeEstimate,
}

/// Open every input's main (and postings) parquet footer, validate schemas,
/// size each reader's batch allowance, and itemise the admission estimate.
async fn prepare_inputs(
    store: &Arc<dyn ObjectStore>,
    signal: &str,
    spec: &SignalSpec,
    inputs: &[CatalogEntry],
    block_cfg: &BlockBuilderConfig,
    resources: &Arc<crate::resource::CompactResources>,
) -> Result<PreparedInputs> {
    let meta_estimate = super::engine::meta_json_estimate(inputs);
    let budgets = SidecarBudgets::new(
        super::engine::InputSidecarBytes::sum(inputs),
        meta_estimate,
        spec,
        block_cfg,
    );
    let expected_schema = expected_main_schema(signal, inputs[0].meta.schema_version)?;
    let mut partitions: Vec<Arc<dyn PartitionStream>> = Vec::with_capacity(inputs.len());
    let mut main_runs = 0u64;
    let mut main_pages = 0u64;
    let mut main_batches = 0u64;
    let mut metadata_bytes = 0u64;
    let mut postings = Vec::new();
    let mut postings_cursor_bytes = 0u64;
    let mut postings_row_bytes = 0u64;
    for input in inputs {
        let mut main = open_parquet(store, input, "parquet", &mut metadata_bytes).await?;
        if let Some(expected) = &expected_schema {
            anyhow::ensure!(
                main.schema() == expected,
                "merge input {} parquet schema does not match {signal} schema version {}",
                input.meta.uuid,
                input.meta.schema_version
            );
        }
        let (decoded_pages, largest_decoded) = row_group_sizes(&main.metadata);
        // Every scanner holds one run of compressed pages, one decoded page
        // per column, and two decoded batches waiting for the merge.
        main.batch_bytes = largest_decoded
            .saturating_mul(2)
            .clamp(256 * 1024, MAX_PARTITION_BATCH_BYTES);
        main_runs = main_runs.saturating_add(main.plan.resident);
        main_pages = main_pages.saturating_add(decoded_pages);
        main_batches = main_batches.saturating_add(main.batch_bytes * 2);
        partitions.push(Arc::new(main) as Arc<dyn PartitionStream>);

        if spec.fp_col.is_some() && input.meta.has_postings {
            let sidecar =
                open_parquet(store, input, "postings.parquet", &mut metadata_bytes).await?;
            anyhow::ensure!(
                sidecar.schema() == &postings_schema(),
                "invalid postings schema for {}",
                input.meta.uuid
            );
            let (decoded_pages, _) = row_group_sizes(&sidecar.metadata);
            let (strings, list) =
                largest_postings_row(&sidecar.metadata, input.meta.meta_json_size_bytes);
            // Arrow grows the decoded list by doubling.
            let row_bytes = strings
                .saturating_add(list.saturating_mul(2))
                .saturating_add(4096);
            postings_row_bytes = postings_row_bytes
                .saturating_add(strings)
                .saturating_add(list)
                .saturating_add(4096);
            // Each cursor holds a run of compressed pages, its decoder state,
            // the decoded row, and the owned copy waiting in the heap.
            postings_cursor_bytes = postings_cursor_bytes
                .saturating_add(sidecar.plan.resident)
                .saturating_add(decoded_pages)
                .saturating_add(row_bytes)
                .saturating_add(strings)
                .saturating_add(list);
            postings.push((sidecar, row_bytes));
        }
    }
    let estimate = MergeEstimate {
        fixed: resources.config().merge_fixed_bytes(),
        footers: metadata_bytes,
        input_metas: meta_estimate.saturating_mul(2),
        fingerprints: budgets.fingerprints,
        bloom: budgets.bloom,
        series_types: budgets.series_types,
        main_runs,
        main_pages,
        main_batches,
        postings_merge: postings_cursor_bytes.saturating_add(postings_row_bytes.saturating_mul(3)),
    };
    Ok(PreparedInputs {
        partitions,
        postings,
        postings_row_bytes,
        budgets,
        estimate,
    })
}

#[allow(clippy::too_many_arguments)]
async fn merge_blocks_inner(
    store: Arc<dyn ObjectStore>,
    signal: &str,
    inputs: &[CatalogEntry],
    out_level: u32,
    writer_id: Uuid,
    block_uuid: Uuid,
    block_cfg: &BlockBuilderConfig,
    fence: &dyn Fence,
    resources: &Arc<crate::resource::CompactResources>,
    cleanup: &OutputCleanupGuard,
) -> Result<Option<BlockMeta>> {
    let spec = spec_for(signal)?;
    let PreparedInputs {
        partitions,
        postings,
        postings_row_bytes,
        budgets,
        estimate,
    } = prepare_inputs(&store, signal, &spec, inputs, block_cfg, resources).await?;
    let _permit = resources
        .admit(estimate.total())
        .await
        .with_context(|| format!("compaction resource admission ({estimate})"))?;

    // Catalog entries intentionally omit sidecar-only fields. Fetch every
    // durable input meta exactly once for all signals, validate that it is the
    // sidecar requested by the catalog entry, and reuse it for every metadata
    // concern below (series types and ancestry).
    //
    // Input metas are budgeted: the admission estimate includes per-input
    // `meta_json_size_bytes` from the catalog (with a conservative fallback for
    // pre-upgrade blocks that lack the field). The budget enforced here should
    // therefore always fit unless a sidecar was rewritten larger between catalog
    // read and fetch.
    let meta_budget = budgets.input_meta;
    let mut meta_cumulative = 0u64;
    let mut input_metas = Vec::with_capacity(inputs.len());
    for entry in inputs {
        let fetched = fetch_meta(&store, &entry.meta, &mut meta_cumulative, meta_budget).await?;
        anyhow::ensure!(
            fetched.uuid == entry.meta.uuid,
            "input meta UUID mismatch: requested {}, fetched {}",
            entry.meta.uuid,
            fetched.uuid
        );
        anyhow::ensure!(
            fetched.signal == signal,
            "input {} has signal {:?}, expected {signal:?}",
            fetched.uuid,
            fetched.signal
        );
        anyhow::ensure!(
            fetched.schema_version == entry.meta.schema_version,
            "input {} metadata schema version mismatch: catalog has {}, sidecar has {}",
            fetched.uuid,
            entry.meta.schema_version,
            fetched.schema_version
        );
        input_metas.push(fetched);
    }
    anyhow::ensure!(
        input_metas.len() == inputs.len(),
        "not all input metadata sidecars were loaded"
    );
    let compacted_from = compacted_ancestor_closure(block_uuid, &input_metas)
        .context("validate compacted ancestry")?;

    // Time bounds and schema version come straight from the inputs — the
    // merge is lossless, so min/max ts and the schema version are exact.
    let ts_min = inputs
        .iter()
        .map(|e| e.meta.ts_min_unix_nano)
        .min()
        .expect("non-empty");
    let ts_max = inputs
        .iter()
        .map(|e| e.meta.ts_max_unix_nano)
        .max()
        .expect("non-empty");
    let schema_version = inputs[0].meta.schema_version;

    let session_cfg = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(SCAN_BATCH_ROWS);
    let ctx = SessionContext::new_with_config_rt(session_cfg, resources.runtime_env());
    let merge = ordered_input_plan(partitions[0].schema().clone(), partitions, spec.sort_cols)?;
    let mut stream = merge
        .execute(0, ctx.task_ctx())
        .map_err(crate::resource::CompactResources::classify_datafusion)
        .context("execute merge stream")?;
    let out_schema = stream.schema();

    // ── Streaming pass: write main parquet, accumulate sidecar state. ─
    let fp_idx = match spec.fp_col {
        Some(name) => Some(out_schema.index_of(name).context("fp column missing")?),
        None => None,
    };
    let body_idx = match spec.body_col {
        Some(name) => Some(out_schema.index_of(name).context("body column missing")?),
        None => None,
    };
    let mut fp_set: Option<HashSet<u64>> = fp_idx.map(|_| HashSet::new());
    let mut bloom_builder = body_idx.map(|_| BodyBloomBuilder::new(block_cfg.bloom_ngram));

    let main_props = block_cfg.main_writer_props()?;
    let main_path = ObjPath::from(block_path(signal, ts_min, writer_id, block_uuid, "parquet"));
    let output_buffer = resources.config().output_buffer_bytes;
    let main_sink =
        ObjectStoreWriter::with_capacity(store.clone(), main_path.clone(), output_buffer)
            .with_max_concurrency(1);
    let mut writer = AsyncArrowWriter::try_new(main_sink, out_schema.clone(), Some(main_props))
        .context("AsyncArrowWriter::try_new (merged main)")?;
    let mut row_count: u64 = 0;

    let write_result: Result<()> = async {
        while let Some(batch) = stream.next().await {
            let batch = batch
                .map_err(crate::resource::CompactResources::classify_datafusion)
                .context("reading merged batch")?;
            row_count += batch.num_rows() as u64;

            if let (Some(set), Some(idx)) = (fp_set.as_mut(), fp_idx) {
                let arr = batch
                    .column(idx)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .context("fingerprint column is not UInt64")?;
                let fingerprint_budget = budgets.fingerprints;
                for v in arr.iter().flatten() {
                    if !set.contains(&v)
                        && (set.len() as u64).saturating_add(1).saturating_mul(32)
                            > fingerprint_budget
                    {
                        return Err(crate::resource::ResourceError::SidecarLimit {
                            component: "all fingerprints",
                            budget_bytes: fingerprint_budget,
                        }
                        .into());
                    }
                    set.insert(v);
                }
            }
            if let (Some(bb), Some(idx)) = (bloom_builder.as_mut(), body_idx) {
                let arr = batch
                    .column(idx)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .context("body column is not Utf8")?;
                // Leave room in the admitted non-DF allocation for the parquet
                // writer, upload chunk, fingerprints, and final bloom bitset.
                let bloom_budget = budgets.bloom;
                for i in 0..arr.len() {
                    if arr.is_valid(i) && !bb.add_body_bounded(arr.value(i), bloom_budget as usize)
                    {
                        return Err(crate::resource::ResourceError::SidecarLimit {
                            component: "body bloom n-grams",
                            budget_bytes: bloom_budget,
                        }
                        .into());
                    }
                }
            }
            writer.write(&batch).await.context("write merged batch")?;
            if writer.memory_size() >= resources.config().parquet_writer_memory_bytes {
                writer
                    .flush()
                    .await
                    .context("flush merged parquet row group")?;
            }
        }
        writer.finish().await.context("close merged main parquet")?;
        Ok(())
    }
    .await;
    if let Err(error) = write_result {
        let mut sink = writer.into_inner();
        if let Err(abort_error) = sink.abort().await {
            tracing::warn!(%abort_error, "failed to abort merged parquet multipart upload");
        }
        return Err(error);
    }
    let byte_size = store
        .head(&main_path)
        .await
        .context("head merged main parquet")?
        .size;
    drop(stream);
    drop(merge);

    // ── Postings (metrics/logs): bounded k-way union of sorted inputs. ─
    let (has_postings, postings_size_bytes) = if spec.fp_col.is_some() {
        let path = ObjPath::from(block_path(
            signal,
            ts_min,
            writer_id,
            block_uuid,
            "postings.parquet",
        ));
        let size = merge_postings_streaming(
            store.clone(),
            postings,
            path,
            block_cfg,
            resources,
            postings_row_bytes,
        )
        .await?;
        (true, Some(size))
    } else {
        (false, None)
    };

    // ── Body bloom (logs): finalise the streamed accumulator. ────────
    let (has_body_bloom, body_bloom_size_bytes) = if let Some(bb) = bloom_builder {
        let bloom = bb
            .finish_bounded(block_cfg.bloom_target_fpr, budgets.bloom as usize)
            .ok_or_else(|| sidecar_limit("body bloom finalization", budgets.bloom))?;
        let serialization_budget = (budgets.bloom as usize).saturating_sub(bloom.byte_len());
        let bytes = Bytes::from(
            bloom
                .to_bytes_bounded(serialization_budget)
                .ok_or_else(|| sidecar_limit("body bloom serialization", budgets.bloom))?,
        );
        let size = bytes.len() as u64;
        let path = ObjPath::from(block_path(
            signal,
            ts_min,
            writer_id,
            block_uuid,
            "body.bloom",
        ));
        store
            .put(&path, bytes.into())
            .await
            .with_context(|| format!("upload merged object {path}"))?;
        (true, Some(size))
    } else {
        (false, None)
    };

    // ── series_types (metrics): union from input sidecars. ───────────
    let series_types = if spec.has_series_types {
        let mut map: HashMap<u64, u8> = HashMap::new();
        let series_types_budget = budgets.series_types;
        for meta in &input_metas {
            if let Some(types) = &meta.series_types {
                for &(fp, t) in types {
                    if !map.contains_key(&fp)
                        && (map.len() as u64).saturating_add(1).saturating_mul(32)
                            > series_types_budget
                    {
                        return Err(crate::resource::ResourceError::SidecarLimit {
                            component: "series types",
                            budget_bytes: series_types_budget,
                        }
                        .into());
                    }
                    map.entry(fp).or_insert(t);
                }
            }
        }
        let mut v: Vec<(u64, u8)> = map.into_iter().collect();
        v.sort_by_key(|(fp, _)| *fp);
        Some(v)
    } else {
        None
    };

    let all_fingerprints = fp_set.map(|set| {
        let mut v: Vec<u64> = set.into_iter().collect();
        v.sort_unstable();
        v
    });

    let mut meta = BlockMeta {
        uuid: block_uuid,
        signal: signal.to_string(),
        writer_id,
        ts_min_unix_nano: ts_min,
        ts_max_unix_nano: ts_max,
        row_count,
        byte_size,
        schema_version,
        level: out_level,
        compacted_from,
        producer_version: env!("CARGO_PKG_VERSION").to_string(),
        label_fingerprint_bloom: None,
        has_postings,
        postings_size_bytes,
        series_types,
        all_fingerprints,
        has_body_bloom,
        body_bloom_size_bytes,
        // A compacted block merges inputs spanning many WAL segments (and
        // potentially many writers/shards) and is never the live seam (its
        // records are long durable), so it carries no per-writer watermark.
        // The persistent `wal_watermarks` high-water already advanced when
        // the L0 inputs were first inserted; a merged `None` never
        // regresses it. Same for the shard discriminator.
        wal_seg_max: None,
        wal_shard: None,
        meta_json_size_bytes: None,
    };
    let meta_bytes = Bytes::from(serde_json::to_vec(&meta).context("serialise merged meta")?);
    meta.meta_json_size_bytes = Some(meta_bytes.len() as u64);
    let meta_budget = budgets.output_meta;
    if meta_bytes.len() as u64 > meta_budget {
        return Err(crate::resource::ResourceError::SidecarLimit {
            component: "meta.json",
            budget_bytes: meta_budget,
        }
        .into());
    }

    // Main and sidecars have now been uploaded in durability order. None carry
    // the "block exists" signal on their own — reconcile keys on meta.json — so
    // they are safe to write before the commit point.

    // Commit-point fence: the merge may have taken minutes. If the lease was
    // lost in the meantime, abort *before* writing meta.json. Without the
    // meta sidecar the block is invisible to reconcile, the inputs stay
    // intact, and the only residue is the leaked data objects above.
    if let Err(e) = fence.check() {
        tracing::warn!(
            block_uuid = %block_uuid,
            signal,
            out_level,
            error = %e,
            "lease lost during merge; skipping meta.json commit (block aborted)"
        );
        return Ok(None);
    }

    // Commit: meta.json last (durability invariant — the "block exists" signal).
    // From the first attempt onward the result can be ambiguous: a store may
    // persist the object and lose the response. Never roll back data objects
    // after this point; reconciliation provides idempotent completion.
    cleanup.disarm();
    let meta_path = ObjPath::from(block_path(
        signal,
        ts_min,
        writer_id,
        block_uuid,
        "meta.json",
    ));
    // The PUT itself stays under the fence. The client retries a failing
    // request for minutes; unfenced, a commit begun under the lease could land
    // long after a peer took the partition over and reconciled it, and the
    // peer would then merge the same inputs again. Losing the lease drops the
    // request and its retries. What was already sent may still be applied, so
    // that outcome is ambiguous exactly like a failed PUT: the staged data
    // objects stay (cleanup is disarmed) so a landed commit is complete, and
    // the next holder's partition reconcile adopts it before planning.
    match run_fenced(
        fence,
        FENCE_POLL_INTERVAL,
        store.put(&meta_path, meta_bytes.into()),
    )
    .await
    {
        Ok(put) => {
            put.with_context(|| format!("upload merged meta {meta_path}"))?;
        }
        Err(lost) => {
            tracing::warn!(
                block_uuid = %block_uuid,
                signal,
                out_level,
                error = %lost,
                "lease lost while the merged meta.json PUT was in flight; abandoned the \
                 commit, keeping its staged objects in case it landed"
            );
            return Err(anyhow::Error::new(lost).context(format!(
                "merged meta {meta_path} commit is ambiguous: the lease was lost mid-PUT"
            )));
        }
    }

    tracing::info!(
        block_uuid = %meta.uuid,
        signal,
        out_level,
        inputs = inputs.len(),
        row_count = meta.row_count,
        byte_size = meta.byte_size,
        "merged block uploaded"
    );
    Ok(Some(meta))
}

/// K-way merge the already-sorted input postings streams into bounded output
/// batches. Only one input record batch, one current row per input, and one
/// output batch are retained at a time.
async fn merge_postings_streaming(
    store: Arc<dyn ObjectStore>,
    inputs: Vec<(ParquetPartition, u64)>,
    output_path: ObjPath,
    block_cfg: &BlockBuilderConfig,
    resources: &Arc<crate::resource::CompactResources>,
    working_budget: u64,
) -> Result<u64> {
    let mut cursors = Vec::with_capacity(inputs.len());
    for (input, row_budget) in inputs {
        cursors.push(PostingsCursor {
            stream: input.stream(1),
            row_budget,
        });
    }

    let props = block_cfg.postings_writer_props()?;
    let sink = ObjectStoreWriter::with_capacity(
        store.clone(),
        output_path.clone(),
        resources.config().output_buffer_bytes,
    )
    .with_max_concurrency(1);
    let mut writer = AsyncArrowWriter::try_new(sink, postings_schema(), Some(props))
        .context("create merged postings writer")?;
    let limit = working_budget;
    let batch_limit = resources
        .config()
        .parquet_writer_memory_bytes
        .min(working_budget as usize)
        .max(1);
    let result: Result<()> = async {
        let mut heap = BinaryHeap::new();
        for (index, cursor) in cursors.iter_mut().enumerate() {
            if let Some((key, values)) = cursor.next_row().await? {
                heap.push(Reverse((key, index, values)));
            }
        }
        let mut output = Vec::<PostingsEntry>::new();
        let mut output_bytes = 0usize;
        let mut matching = Vec::with_capacity(cursors.len());
        while let Some(Reverse((key, index, mut fps))) = heap.pop() {
            let mut fp_count = fps.len();
            matching.push((index, Vec::new()));
            while let Some(Reverse((next, _, _))) = heap.peek() {
                if next != &key {
                    break;
                }
                let Reverse((_, i, values)) = heap.pop().expect("peeked heap entry");
                fp_count = fp_count.saturating_add(values.len());
                matching.push((i, values));
            }
            let requested = fp_count.saturating_mul(8) as u64;
            if requested > limit {
                return Err(sidecar_limit("merged postings list", limit));
            }
            fps.reserve_exact(fp_count - fps.len());
            for (i, values) in matching.drain(..) {
                fps.extend(values);
                if let Some((next, values)) = cursors[i].next_row().await? {
                    heap.push(Reverse((next, i, values)));
                }
            }
            fps.sort_unstable();
            fps.dedup();
            let row_bytes = key.0.capacity() + key.1.capacity() + fps.capacity() * 8 + 64;
            if !output.is_empty() && output_bytes.saturating_add(row_bytes) > batch_limit {
                writer.write(&postings_record_batch(&output)?).await?;
                output.clear();
                output_bytes = 0;
                if writer.memory_size() >= batch_limit {
                    writer.flush().await?;
                }
            }
            output_bytes = output_bytes.saturating_add(row_bytes);
            output.push((key, fps));
            if output_bytes >= batch_limit {
                writer.write(&postings_record_batch(&output)?).await?;
                output.clear();
                output_bytes = 0;
                if writer.memory_size() >= batch_limit {
                    writer.flush().await?;
                }
            }
        }
        if !output.is_empty() || cursors.is_empty() {
            writer.write(&postings_record_batch(&output)?).await?;
        }
        writer.finish().await?;
        Ok(())
    }
    .await;
    if let Err(error) = result {
        let mut sink = writer.into_inner();
        if let Err(abort_error) = sink.abort().await {
            tracing::warn!(%abort_error, "failed to abort postings multipart upload");
        }
        return Err(error);
    }
    Ok(store.head(&output_path).await?.size)
}

async fn open_parquet(
    store: &Arc<dyn ObjectStore>,
    entry: &CatalogEntry,
    suffix: &str,
    metadata_bytes: &mut u64,
) -> Result<ParquetPartition> {
    let path = ObjPath::from(block_path(
        &entry.meta.signal,
        entry.meta.ts_min_unix_nano,
        entry.meta.writer_id,
        entry.meta.uuid,
        suffix,
    ));
    let object = store
        .head(&path)
        .await
        .with_context(|| format!("HEAD input parquet {path}"))?;
    if suffix == "postings.parquet" {
        if let Some(expected) = entry.meta.postings_size_bytes {
            if object.size > expected {
                return Err(sidecar_limit(
                    "postings file grew after cataloging",
                    expected,
                ));
            }
        }
    }
    // Read a small suffix first so corrupt footers cannot request a giant
    // range. In the common case this also fetches all footer metadata.
    let start = object.size.saturating_sub(64 * 1024);
    let tail = store.get_range(&path, start..object.size).await?;
    let footer_at = tail
        .len()
        .checked_sub(8)
        .context("truncated parquet footer")?;
    let footer = FooterTail::try_from(&tail[footer_at..])?;
    let length = footer.metadata_length() as u64;
    if length > MAX_FOOTER_BYTES {
        return Err(sidecar_limit("parquet footer", MAX_FOOTER_BYTES));
    }
    let end = object.size - 8;
    let offset = end
        .checked_sub(length)
        .context("parquet footer extends outside object")?;
    let bytes = if offset >= start {
        tail.slice((offset - start) as usize..footer_at)
    } else {
        store.get_range(&path, offset..end).await?
    };
    let metadata = ParquetMetaDataReader::decode_metadata(&bytes)?;
    let metadata = load_offset_index(store, &path, object.size, metadata).await?;
    *metadata_bytes = metadata_bytes.saturating_add(metadata.memory_size() as u64);
    use crate::resource::MAX_MERGE_METADATA_BYTES;
    if *metadata_bytes > MAX_MERGE_METADATA_BYTES {
        return Err(sidecar_limit("parquet metadata", MAX_MERGE_METADATA_BYTES));
    }
    let metadata = ArrowReaderMetadata::try_new(Arc::new(metadata), ArrowReaderOptions::new())?;
    let plan = RunPlan::new(metadata.metadata());
    Ok(ParquetPartition {
        store: store.clone(),
        path,
        metadata,
        plan,
        batch_bytes: 0,
    })
}

/// Add the offset index, which locates every page, to a decoded footer. A file
/// without one, or with an implausibly large one, is returned as it was and is
/// then read by whole row groups.
async fn load_offset_index(
    store: &Arc<dyn ObjectStore>,
    path: &ObjPath,
    file_size: u64,
    metadata: ParquetMetaData,
) -> Result<ParquetMetaData> {
    let mut index_bytes = 0u64;
    for column in metadata
        .row_groups()
        .iter()
        .flat_map(|group| group.columns())
    {
        let (Some(offset), Some(length)) =
            (column.offset_index_offset(), column.offset_index_length())
        else {
            return Ok(metadata);
        };
        let (Ok(offset), Ok(length)) = (u64::try_from(offset), u64::try_from(length)) else {
            return Ok(metadata);
        };
        if offset.saturating_add(length) > file_size {
            return Ok(metadata);
        }
        index_bytes = index_bytes.saturating_add(length);
    }
    if index_bytes > MAX_FOOTER_BYTES {
        return Ok(metadata);
    }
    let mut reader =
        ParquetObjectReader::new(store.clone(), path.clone()).with_file_size(file_size);
    let mut loader = ParquetMetaDataReader::new_with_metadata(metadata)
        .with_column_index_policy(PageIndexPolicy::Skip)
        .with_offset_index_policy(PageIndexPolicy::Optional);
    loader
        .load_page_index(&mut reader)
        .await
        .with_context(|| format!("read offset index of {path}"))?;
    Ok(loader.finish()?)
}

/// Fewest JSON bytes one fingerprint takes in `meta.json`. A uniform u64 has
/// 19 or 20 digits plus a comma; the margin covers rare shorter ones.
const META_JSON_BYTES_PER_FINGERPRINT: u64 = 16;

/// `(strings, list)` bytes of the largest possible row of a postings file: its
/// label name and value, and its fingerprints as `u64`s.
///
/// The footer only gives each row group's row and fingerprint counts, which on
/// their own allow one row to hold nearly all of them. A row lists each of the
/// block's series at most once though, and the block's `meta.json` lists them
/// all, so its size caps the row further. The cap never goes below the average
/// row, so a footer that contradicts it still counts.
fn largest_postings_row(
    metadata: &ArrowReaderMetadata,
    meta_json_bytes: Option<u64>,
) -> (u64, u64) {
    let series = meta_json_bytes.map_or(u64::MAX, |bytes| bytes / META_JSON_BYTES_PER_FINGERPRINT);
    let mut strings = 0;
    let mut list = 0;
    for group in metadata.metadata().row_groups() {
        let rows = group.num_rows().max(1) as u64;
        let values = group.column(2).num_values().max(0) as u64;
        let largest = values
            .saturating_sub(rows - 1)
            .min(series.max(values.div_ceil(rows)));
        list = list.max(largest.saturating_mul(8));
        // Neither string can exceed its largest page.
        strings = strings.max(
            decoded_page_bound(group.column(0)).saturating_add(decoded_page_bound(group.column(1))),
        );
    }
    (strings, list)
}

/// Multiplier on a column chunk's mean encoded value size when bounding how
/// far one writer mini-batch can push a page past its byte limit. The mean
/// understates a mini-batch of unusually long values; this covers skew.
const PAGE_OVERSHOOT_SKEW: u64 = 8;

/// Upper bound on one decoded page of `column`, plus its decoded dictionary
/// page when it has one.
///
/// A streaming parquet reader decompresses one page per column at a time,
/// so this, not the column chunk, is what decoding keeps resident. The
/// writer (see [`scry_block::PARQUET_DATA_PAGE_BYTES`]) closes a page once
/// it reaches the byte limit, checked after each mini-batch of
/// [`scry_block::PARQUET_WRITE_BATCH_VALUES`] values, so a page is at most
/// the limit plus one mini-batch. A page can never exceed its whole chunk.
fn decoded_page_bound(column: &ColumnChunkMetaData) -> u64 {
    let uncompressed = column.uncompressed_size().max(0) as u64;
    let values = (column.num_values().max(1)) as u64;
    let mean_value = uncompressed.div_ceil(values);
    let page = (scry_block::PARQUET_DATA_PAGE_BYTES as u64).saturating_add(
        mean_value
            .saturating_mul(scry_block::PARQUET_WRITE_BATCH_VALUES as u64)
            .saturating_mul(PAGE_OVERSHOOT_SKEW),
    );
    let pages = if column.dictionary_page_offset().is_some() {
        2
    } else {
        1
    };
    uncompressed.min(page.saturating_mul(pages))
}

/// [`decoded_page_bound`] from the offset index, which gives each page's row
/// count and string bytes. The writer also closes a page at a row limit, so
/// pages of narrow columns stay far below the byte limit.
///
/// `None` if that does not determine the size: a repeated column (rows are not
/// values), a dictionary column, or an index that contradicts the footer.
fn indexed_page_bound(
    column: &ColumnChunkMetaData,
    index: &OffsetIndexMetaData,
    group_rows: u64,
) -> Option<u64> {
    let descriptor = column.column_descr();
    if descriptor.max_rep_level() > 0 || column.dictionary_page_offset().is_some() {
        return None;
    }
    let (value_bytes, strings) = match column.column_type() {
        PhysicalType::BOOLEAN => (1, None),
        PhysicalType::INT32 | PhysicalType::FLOAT => (4, None),
        PhysicalType::INT64 | PhysicalType::DOUBLE => (8, None),
        PhysicalType::INT96 => (12, None),
        PhysicalType::FIXED_LEN_BYTE_ARRAY => (u64::try_from(descriptor.type_length()).ok()?, None),
        // A length prefix per value, then its bytes.
        PhysicalType::BYTE_ARRAY => (4, Some(index.unencoded_byte_array_data_bytes()?)),
    };
    let locations = index.page_locations();
    if locations.first()?.first_row_index != 0
        || strings.is_some_and(|strings| strings.len() != locations.len())
    {
        return None;
    }
    // Definition levels are run-length encoded, whose worst case is one header
    // byte per eight levels.
    let level_bits = u64::from(i16::BITS - descriptor.max_def_level().leading_zeros());
    let mut largest = 0;
    for (page, location) in locations.iter().enumerate() {
        let end = match locations.get(page + 1) {
            Some(next) => u64::try_from(next.first_row_index).ok()?,
            None => group_rows,
        };
        let rows = end
            .checked_sub(u64::try_from(location.first_row_index).ok()?)
            .filter(|rows| *rows > 0)?;
        let mut bytes = rows.saturating_mul(value_bytes);
        if let Some(strings) = strings {
            bytes = bytes.saturating_add(u64::try_from(strings[page]).ok()?);
        }
        if level_bits > 0 {
            bytes = bytes.saturating_add(4 + rows.div_ceil(8).saturating_mul(level_bits + 1));
        }
        largest = largest.max(bytes);
    }
    Some(largest.min(column.uncompressed_size().max(0) as u64))
}

/// Sum over one row group's columns of one decoded page each.
fn group_page_bound(metadata: &ParquetMetaData, row_group: usize) -> u64 {
    let group = metadata.row_group(row_group);
    let indexes = metadata
        .offset_index()
        .and_then(|index| index.get(row_group));
    group
        .columns()
        .iter()
        .enumerate()
        .map(|(column, chunk)| {
            indexes
                .and_then(|indexes| indexes.get(column))
                .and_then(|index| indexed_page_bound(chunk, index, group.num_rows().max(0) as u64))
                .unwrap_or_else(|| decoded_page_bound(chunk))
        })
        .fold(0u64, u64::saturating_add)
}

/// `(pages, decoded)` for the input file's largest row group: `pages` is one
/// decoded page per column, which is all a streaming reader keeps
/// decompressed, and `decoded` is the group's full uncompressed size, which
/// sizes batch allowances.
fn row_group_sizes(metadata: &ArrowReaderMetadata) -> (u64, u64) {
    let mut largest_pages = 0;
    let mut decoded = 0;
    let metadata = metadata.metadata();
    for (index, group) in metadata.row_groups().iter().enumerate() {
        largest_pages = largest_pages.max(group_page_bound(metadata, index));
        decoded = decoded.max(group.total_byte_size().max(0) as u64);
    }
    (largest_pages, decoded)
}

async fn cleanup_paths(store: &Arc<dyn ObjectStore>, paths: &[ObjPath]) {
    for path in paths {
        if let Err(error) = store.delete(path).await {
            // A missing object is the common case when failure happened before
            // that stage. ObjectStore has no portable not-found predicate, so
            // retain this as debug-only diagnostics rather than masking failure.
            tracing::debug!(%path, %error, "failed to clean uncommitted compaction object");
        }
    }
}

/// Fetch, parse, and budget-check a block's `meta.json` sidecar.
///
/// The admission estimate now includes per-input `meta_json_size_bytes` from
/// the catalog, so the permit is sized to cover realistic meta.json files.
/// This function enforces the budget that `SidecarBudgets::for_permit`
/// computed, aborting the merge cleanly if an input is unexpectedly larger
/// than what the catalog reported (e.g. a sidecar was rewritten between
/// catalog read and fetch).
async fn fetch_meta(
    store: &Arc<dyn ObjectStore>,
    meta: &BlockMeta,
    cumulative: &mut u64,
    budget: u64,
) -> Result<BlockMeta> {
    let p = block_path(
        &meta.signal,
        meta.ts_min_unix_nano,
        meta.writer_id,
        meta.uuid,
        "meta.json",
    );
    let result = store
        .get(&ObjPath::from(p))
        .await
        .context("get input meta.json")?;
    *cumulative = cumulative.saturating_add(result.meta.size);
    if *cumulative > budget {
        return Err(sidecar_limit("input meta.json", budget));
    }
    let bytes = result.bytes().await.context("read input meta.json body")?;
    let mut fetched: BlockMeta = serde_json::from_slice(&bytes).context("parse input meta.json")?;
    fetched.meta_json_size_bytes = Some(bytes.len() as u64);
    Ok(fetched)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, StringArray, UInt32Array, UInt64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::column::page::Page;
    use parquet::file::properties::WriterProperties;
    use parquet::file::reader::{FileReader, SerializedFileReader};

    const ROWS: usize = 600_000;

    /// One large row group: sequential `u64`s and strings of pseudo-random
    /// length (1..=200 bytes), so pages close on bytes, not row counts.
    fn encode(props: WriterProperties) -> bytes::Bytes {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut text = String::new();
        let strings: Vec<String> = (0..ROWS)
            .map(|row| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                let len = 1 + (state >> 33) as usize % 200;
                text.clear();
                // A few hundred distinct values keeps the dictionary useful.
                for _ in 0..len {
                    text.push(char::from(b'a' + (row % 26) as u8));
                }
                text.clone()
            })
            .collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("n", DataType::UInt64, false),
            Field::new("s", DataType::Utf8, false),
            Field::new("optional", DataType::UInt32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from_iter_values(0..ROWS as u64)) as ArrayRef,
                Arc::new(StringArray::from(strings)) as ArrayRef,
                // Runs of eight are the worst case for the null levels.
                Arc::new(UInt32Array::from_iter(
                    (0..ROWS as u32).map(|row| (row / 8 % 2 == 0).then_some(row)),
                )),
            ],
        )
        .unwrap();
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        bytes::Bytes::from(out)
    }

    /// Decoded bytes of the largest data page, plus the dictionary page, of
    /// each column in the first row group, read from the actual page headers.
    fn decoded_page_peaks(file: &bytes::Bytes) -> Vec<u64> {
        let reader = SerializedFileReader::new(file.clone()).unwrap();
        let group = reader.get_row_group(0).unwrap();
        (0..group.num_columns())
            .map(|column| {
                let mut dictionary = 0u64;
                let mut largest = 0u64;
                for page in group.get_column_page_reader(column).unwrap() {
                    let page = page.unwrap();
                    let len = page.buffer().len() as u64;
                    match page {
                        Page::DictionaryPage { .. } => dictionary = len,
                        _ => largest = largest.max(len),
                    }
                }
                dictionary + largest
            })
            .collect()
    }

    /// Every column's bound must cover its real decoded page peak. With
    /// `shrinks`, the bound must also stay far below the uncompressed data,
    /// which holds whenever chunks are much larger than a page.
    fn assert_bound_covers_pages(props: WriterProperties, shrinks: bool) {
        let file = encode(props);
        let metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new()).unwrap();
        let group = &metadata.metadata().row_groups()[0];
        assert_eq!(group.num_rows(), ROWS as i64, "expected one row group");
        let peaks = decoded_page_peaks(&file);
        for (column, peak) in group.columns().iter().zip(peaks) {
            let bound = decoded_page_bound(column);
            assert!(
                bound >= peak,
                "{}: bound {bound} below decoded page peak {peak}",
                column.column_path()
            );
            let pages = column.uncompressed_size() / scry_block::PARQUET_DATA_PAGE_BYTES as i64;
            assert!(
                !shrinks || pages < 4 || bound < column.uncompressed_size() as u64 / 2,
                "{}: bound {bound} should stay far below the chunk's {} uncompressed bytes",
                column.column_path(),
                column.uncompressed_size()
            );
        }
        let (pages, decoded) = row_group_sizes(&metadata);
        assert_eq!(decoded, group.total_byte_size() as u64);
        assert!(
            !shrinks || pages < decoded / 4,
            "decoded pages {pages} must not scale with the {decoded}-byte uncompressed group"
        );
    }

    /// The offset index must bound every page the block writer emits, and
    /// closely: a metrics block has about twenty narrow columns, and charging
    /// each the 1 MiB page limit refused every L1 merge on gothab.
    #[test]
    fn indexed_bound_covers_pages_closely() {
        let file = encode(BlockBuilderConfig::default().main_writer_props().unwrap());
        let metadata = ArrowReaderMetadata::load(
            &file,
            ArrowReaderOptions::new().with_offset_index_policy(PageIndexPolicy::Required),
        )
        .unwrap();
        let metadata = metadata.metadata();
        let group = metadata.row_group(0);
        let indexes = &metadata.offset_index().unwrap()[0];
        let mut total = 0;
        for ((column, index), peak) in group
            .columns()
            .iter()
            .zip(indexes)
            .zip(decoded_page_peaks(&file))
        {
            let bound = indexed_page_bound(column, index, ROWS as u64).unwrap();
            assert!(
                bound >= peak && bound < peak * 2,
                "{}: bound {bound} against decoded page peak {peak}",
                column.column_path()
            );
            // An index that does not match the footer is not trusted.
            assert_eq!(indexed_page_bound(column, index, 1), None);
            total += bound;
        }
        assert_eq!(group_page_bound(metadata, 0), total);
    }

    /// The reader estimate covers every decoded page the block writer emits
    /// yet stays far below the uncompressed row group, which the merge never
    /// materialises (charging it refused every metrics merge on gothab).
    #[test]
    fn main_reader_bound_covers_pages_without_charging_the_row_group() {
        assert_bound_covers_pages(
            BlockBuilderConfig::default().main_writer_props().unwrap(),
            true,
        );
    }

    /// The bound also covers dictionary pages and dictionary fallback, as
    /// written by the postings writer. Dictionary-encoded chunks are small
    /// here, so the bound may rightly be the whole chunk.
    #[test]
    fn dictionary_reader_bound_covers_pages() {
        assert_bound_covers_pages(
            BlockBuilderConfig::default()
                .postings_writer_props()
                .unwrap(),
            false,
        );
    }
}
