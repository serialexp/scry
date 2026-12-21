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
use futures::{StreamExt, TryStreamExt};
use object_store::buffered::BufWriter as ObjectStoreWriter;
use object_store::{path::Path as ObjPath, ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::async_reader::{
    ParquetObjectReader, ParquetRecordBatchStream, ParquetRecordBatchStreamBuilder,
};
use parquet::arrow::AsyncArrowWriter;
use parquet::file::metadata::{FooterTail, ParquetMetaDataReader};
use scry_block::postings::{postings_record_batch, postings_schema, PostingsEntry};
use scry_block::{
    block_path, compacted_ancestor_closure, logs_physical_schema_v1, logs_physical_schema_v2,
    run_fenced, BlockBuilderConfig, BlockMeta, BodyBloomBuilder, Fence, FENCE_POLL_INTERVAL,
};
use scry_catalog::CatalogEntry;
use uuid::Uuid;

const SCAN_BATCH_ROWS: usize = 256;
const MAX_FOOTER_BYTES: u64 = 2 * 1024 * 1024;
const MAX_PARTITION_BATCH_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Debug)]
struct ParquetPartition {
    reader: ParquetObjectReader,
    metadata: ArrowReaderMetadata,
    batch_bytes: u64,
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
        let reader = self.reader.clone();
        let metadata = self.metadata.clone();
        let batch_bytes = self.batch_bytes;
        let rows = context.session_config().batch_size();
        let stream = futures::stream::once(async move {
            let batches = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, metadata)
                .with_batch_size(rows)
                .build()
                .map_err(DataFusionError::from)?;
            Ok::<_, DataFusionError>(batches.map(move |batch| {
                let batch = batch.map_err(DataFusionError::from)?;
                let actual = batch.get_array_memory_size() as u64;
                if actual > batch_bytes {
                    return Err(DataFusionError::ResourcesExhausted(format!(
                        "compaction input batch used {actual} bytes, above its {batch_bytes}-byte allowance"
                    )));
                }
                Ok(batch)
            }))
        })
        .try_flatten();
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
    fn new(sidecar_bytes: u64, meta_estimate: u64, spec: &SignalSpec) -> Self {
        // Postings cursor and writer admission is independent of the compressed
        // file size. Divide the remaining sidecar estimate among fingerprints,
        // the body bloom, and series type accounting.
        let scan_unit = sidecar_bytes / 4;
        Self {
            input_meta: meta_estimate,
            fingerprints: if spec.fp_col.is_some() {
                scan_unit.max(meta_estimate.saturating_mul(2))
            } else {
                0
            },
            bloom: scan_unit.saturating_mul(2),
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
    stream: ParquetRecordBatchStream<ParquetObjectReader>,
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

/// A committed merge: the output block and how many inputs it consumed.
#[derive(Debug, Clone)]
pub struct MergedBlock {
    /// The merged block's metadata (already uploaded, meta sidecar last).
    pub meta: BlockMeta,
    /// The inputs merged: always a prefix `inputs[..inputs_merged]` of those
    /// passed to [`merge_blocks`]. The rest were left out to fit the memory
    /// envelope and stay live.
    pub inputs_merged: usize,
}

/// Merge `inputs` (all same signal + level, smallest first) into one block
/// at `out_level`, written under `writer_id`. Returns the [`MergedBlock`] on
/// success, or `Ok(None)` if the `fence` reported the lease lost during the
/// merge — see the commit-point fence below. Does **not** touch the
/// catalog — the engine does that.
///
/// ## Fitting the memory envelope
///
/// When merging every input would exceed the compaction envelope's
/// non-DataFusion budget, the largest inputs are left out until the rest fit,
/// but never fewer than `min_inputs` (pass `inputs.len()` for all-or-nothing).
/// A planned partition therefore still makes progress under a small envelope
/// rather than being refused on every pass. If even `min_inputs` cannot fit,
/// admission refuses the merge with the permanent
/// [`ResourceError::RequestTooLarge`](crate::resource::ResourceError).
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
    min_inputs: usize,
    resources: &Arc<crate::resource::CompactResources>,
) -> Result<Option<MergedBlock>> {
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
    // touching object storage. The footer checks reuse this dispatch to
    // compare each parquet footer against the metadata claim.
    expected_main_schema(signal, schema_version)?;
    let spec = spec_for(signal)?;
    // Choose the inputs before deriving the output path from their time range.
    // Opening footers only reads, so nothing needs cleanup yet.
    let prepared = prepare_inputs(&store, signal, &spec, inputs, min_inputs, resources).await?;
    let inputs = &inputs[..prepared.estimate.inputs];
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
        &spec,
        prepared,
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
    Ok(result?.map(|meta| MergedBlock {
        meta,
        inputs_merged: inputs.len(),
    }))
}

/// Itemised non-DataFusion memory estimate for one merge, as charged against
/// the weighted admission budget. The main stream and the postings union run
/// one after the other, so only the larger of the two is charged.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MergeEstimate {
    /// Inputs the estimate covers: the longest admissible prefix of those
    /// offered (see [`merge_blocks`]'s `min_inputs`).
    pub inputs: usize,
    /// Output multipart buffer, parquet writer target and one streamed batch.
    pub fixed: u64,
    /// Parquet footers read for every input main and postings file.
    pub footers: u64,
    /// Input `meta.json` fetches, charged twice (bytes plus parsed form).
    pub input_metas: u64,
    /// Distinct-fingerprint accumulator.
    pub fingerprints: u64,
    /// Body bloom builder.
    pub bloom: u64,
    /// Unioned `series_types` map.
    pub series_types: u64,
    /// Per-input main parquet readers during the ordered merge.
    pub main_read: u64,
    /// Per-input postings cursors during the postings union.
    pub postings_merge: u64,
}

impl MergeEstimate {
    /// Bytes requested from admission.
    pub fn total(&self) -> u64 {
        self.fixed
            .saturating_add(self.footers)
            .saturating_add(self.input_metas)
            .saturating_add(self.fingerprints)
            .saturating_add(self.bloom)
            .saturating_add(self.series_types)
            .saturating_add(self.main_read.max(self.postings_merge))
    }
}

impl std::fmt::Display for MergeEstimate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        const MIB: f64 = 1024.0 * 1024.0;
        let mib = |bytes: u64| bytes as f64 / MIB;
        write!(
            f,
            "estimate {:.1} MiB for {} inputs = fixed {:.1} + footers {:.1} + \
             input metas {:.1} + fingerprints {:.1} + bloom {:.1} + series types {:.1} + \
             max(main read {:.1}, postings merge {:.1})",
            mib(self.total()),
            self.inputs,
            mib(self.fixed),
            mib(self.footers),
            mib(self.input_metas),
            mib(self.fingerprints),
            mib(self.bloom),
            mib(self.series_types),
            mib(self.main_read),
            mib(self.postings_merge),
        )
    }
}

/// Estimate a merge's non-DataFusion memory without running it: opens the
/// same input footers the merge would and returns the itemised estimate that
/// admission would charge, for the longest prefix of `inputs` (at least
/// `min_inputs`) that fits the envelope. For diagnostics and harnesses.
pub async fn estimate_merge(
    store: &Arc<dyn ObjectStore>,
    signal: &str,
    inputs: &[CatalogEntry],
    min_inputs: usize,
    resources: &Arc<crate::resource::CompactResources>,
) -> Result<MergeEstimate> {
    anyhow::ensure!(!inputs.is_empty(), "estimate_merge called with no inputs");
    let spec = spec_for(signal)?;
    Ok(
        prepare_inputs(store, signal, &spec, inputs, min_inputs, resources)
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

/// One input's opened readers and the memory they add to a merge.
struct OpenedInput {
    main: ParquetPartition,
    postings: Option<(ParquetPartition, u64)>,
    /// Decoded footers of this input's parquet files.
    footers: u64,
    /// Main reader residency plus its two in-flight batches.
    main_read: u64,
    /// Postings reader residency plus its owned rows.
    postings_cursor: u64,
    /// Largest decoded postings row; the union holds three per cursor.
    postings_row: u64,
}

/// Itemise the admission estimate and sidecar budgets for merging exactly
/// `inputs`, whose footers are `opened`.
fn estimate_for(
    inputs: &[CatalogEntry],
    opened: &[OpenedInput],
    spec: &SignalSpec,
    resources: &crate::resource::CompactResources,
) -> Result<(MergeEstimate, SidecarBudgets)> {
    let meta_estimate = super::engine::meta_json_estimate(inputs);
    let sidecar_bytes = super::engine::estimate_sidecar_bytes(inputs, resources)?;
    let budgets = SidecarBudgets::new(sidecar_bytes, meta_estimate, spec);
    let sum = |term: fn(&OpenedInput) -> u64| {
        opened
            .iter()
            .map(term)
            .fold(0u64, |total, bytes| total.saturating_add(bytes))
    };
    let estimate = MergeEstimate {
        inputs: inputs.len(),
        fixed: resources.config().merge_fixed_bytes(),
        footers: sum(|input| input.footers),
        input_metas: meta_estimate.saturating_mul(2),
        fingerprints: budgets.fingerprints,
        bloom: budgets.bloom,
        series_types: budgets.series_types,
        main_read: sum(|input| input.main_read),
        postings_merge: sum(|input| input.postings_cursor)
            .saturating_add(sum(|input| input.postings_row).saturating_mul(3)),
    };
    Ok((estimate, budgets))
}

/// Open every input's main (and postings) parquet footer, validate schemas,
/// size each reader's batch allowance, and choose how many inputs to merge.
///
/// Inputs arrive smallest first (the planner's order). When merging all of
/// them would never fit the envelope, the largest are left out, down to
/// `min_inputs`: a partition then still makes progress instead of being
/// refused on every pass. The estimate covers only the inputs kept; if even
/// `min_inputs` do not fit, it is returned anyway and admission refuses it.
async fn prepare_inputs(
    store: &Arc<dyn ObjectStore>,
    signal: &str,
    spec: &SignalSpec,
    inputs: &[CatalogEntry],
    min_inputs: usize,
    resources: &Arc<crate::resource::CompactResources>,
) -> Result<PreparedInputs> {
    let expected_schema = expected_main_schema(signal, inputs[0].meta.schema_version)?;
    let mut opened = Vec::with_capacity(inputs.len());
    let mut metadata_bytes = 0u64;
    for input in inputs {
        let before = metadata_bytes;
        let mut main = open_parquet(store, input, "parquet", &mut metadata_bytes).await?;
        if let Some(expected) = &expected_schema {
            anyhow::ensure!(
                main.schema() == expected,
                "merge input {} parquet schema does not match {signal} schema version {}",
                input.meta.uuid,
                input.meta.schema_version
            );
        }
        let (row_groups, largest_decoded) = row_group_sizes(&main.metadata);
        // Every scanner holds one group's compressed column chunks, one
        // decoded page per column, and two decoded batches waiting for the
        // merge.
        main.batch_bytes = largest_decoded
            .saturating_mul(2)
            .clamp(256 * 1024, MAX_PARTITION_BATCH_BYTES);
        let main_read = row_groups.saturating_add(main.batch_bytes * 2);

        let mut postings = None;
        let mut postings_cursor = 0u64;
        let mut postings_row = 0u64;
        if spec.fp_col.is_some() && input.meta.has_postings {
            let sidecar =
                open_parquet(store, input, "postings.parquet", &mut metadata_bytes).await?;
            anyhow::ensure!(
                sidecar.schema() == &postings_schema(),
                "invalid postings schema for {}",
                input.meta.uuid
            );
            let (row_groups, largest_decoded) = row_group_sizes(&sidecar.metadata);
            // The physical uncompressed size does not include expanded
            // dictionary values or decoded LIST offsets and UInt64 buffers.
            // One row can reference at most two dictionary strings and every
            // level entry in the fingerprint column.
            let largest_list = sidecar
                .metadata
                .metadata()
                .row_groups()
                .iter()
                .map(|rg| (rg.column(2).num_values().max(0) as u64).saturating_mul(8))
                .max()
                .unwrap_or(0);
            postings_row = largest_decoded
                .saturating_add(largest_list)
                .saturating_add(4096);
            // Parquet retains the fetched chunks and decoder state while Arrow
            // and the owned current row are both live for this cursor.
            postings_cursor = row_groups.saturating_add(postings_row.saturating_mul(2));
            postings = Some((sidecar, postings_row));
        }
        opened.push(OpenedInput {
            main,
            postings,
            footers: metadata_bytes - before,
            main_read,
            postings_cursor,
            postings_row,
        });
    }

    // Longest admissible prefix. At most `fanout` candidates, each costed
    // from footers already in memory, so trying them in turn is cheap.
    let floor = min_inputs.clamp(1, inputs.len());
    let mut keep = inputs.len();
    let (estimate, budgets) = loop {
        let costed = estimate_for(&inputs[..keep], &opened[..keep], spec, resources);
        match costed {
            Ok((estimate, budgets)) if keep == floor || resources.fits(estimate.total()) => {
                break (estimate, budgets);
            }
            Err(error) if keep == floor => return Err(error),
            _ => keep -= 1,
        }
    };
    opened.truncate(keep);
    let postings_row_bytes = opened
        .iter()
        .map(|input| input.postings_row)
        .fold(0u64, u64::saturating_add);

    let mut partitions: Vec<Arc<dyn PartitionStream>> = Vec::with_capacity(keep);
    let mut postings = Vec::new();
    for input in opened {
        partitions.push(Arc::new(input.main) as Arc<dyn PartitionStream>);
        postings.extend(input.postings);
    }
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
    spec: &SignalSpec,
    prepared: PreparedInputs,
    inputs: &[CatalogEntry],
    out_level: u32,
    writer_id: Uuid,
    block_uuid: Uuid,
    block_cfg: &BlockBuilderConfig,
    fence: &dyn Fence,
    resources: &Arc<crate::resource::CompactResources>,
    cleanup: &OutputCleanupGuard,
) -> Result<Option<BlockMeta>> {
    let PreparedInputs {
        partitions,
        postings,
        postings_row_bytes,
        budgets,
        estimate,
    } = prepared;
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
        let stream =
            ParquetRecordBatchStreamBuilder::new_with_metadata(input.reader, input.metadata)
                .with_batch_size(1)
                .build()
                .context("build input postings stream")?;
        cursors.push(PostingsCursor { stream, row_budget });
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
    *metadata_bytes = metadata_bytes.saturating_add(metadata.memory_size() as u64);
    use crate::resource::MAX_MERGE_METADATA_BYTES;
    if *metadata_bytes > MAX_MERGE_METADATA_BYTES {
        return Err(sidecar_limit("parquet metadata", MAX_MERGE_METADATA_BYTES));
    }
    let metadata = ArrowReaderMetadata::try_new(Arc::new(metadata), ArrowReaderOptions::new())?;
    let reader = ParquetObjectReader::new(store.clone(), path).with_file_size(object.size);
    Ok(ParquetPartition {
        reader,
        metadata,
        batch_bytes: 0,
    })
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
fn decoded_page_bound(column: &parquet::file::metadata::ColumnChunkMetaData) -> u64 {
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

/// `(resident, decoded)` for the input file's largest row group: `resident`
/// is the reader's peak while streaming one group (its fetched compressed
/// column chunks plus one decoded page per column), and `decoded` is the
/// group's full uncompressed size, which sizes batch allowances.
fn row_group_sizes(metadata: &ArrowReaderMetadata) -> (u64, u64) {
    let mut resident = 0;
    let mut decoded = 0;
    for group in metadata.metadata().row_groups() {
        let uncompressed = group.total_byte_size().max(0) as u64;
        let compressed = group.compressed_size().max(0) as u64;
        let pages = group
            .columns()
            .iter()
            .map(decoded_page_bound)
            .fold(0u64, u64::saturating_add);
        // Object-store range coalescing can retain gaps between column chunks.
        let start = group
            .columns()
            .iter()
            .map(|c| c.byte_range().0)
            .min()
            .unwrap_or(0);
        let end = group
            .columns()
            .iter()
            .map(|c| {
                let (offset, length) = c.byte_range();
                offset.saturating_add(length)
            })
            .max()
            .unwrap_or(0);
        resident = resident.max(pages.saturating_add(compressed.max(end.saturating_sub(start))));
        decoded = decoded.max(uncompressed);
    }
    (resident, decoded)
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
    use arrow::array::{ArrayRef, StringArray, UInt64Array};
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
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from_iter_values(0..ROWS as u64)) as ArrayRef,
                Arc::new(StringArray::from(strings)) as ArrayRef,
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
            assert!(
                !shrinks || bound < column.uncompressed_size() as u64 / 2,
                "{}: bound {bound} should stay far below the chunk's {} uncompressed bytes",
                column.column_path(),
                column.uncompressed_size()
            );
        }
        let (resident, decoded) = row_group_sizes(&metadata);
        assert_eq!(decoded, group.total_byte_size() as u64);
        assert!(
            !shrinks || resident < decoded / 4,
            "reader residency {resident} must not scale with the {decoded}-byte uncompressed group"
        );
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
