//! Compaction pass driver: plan → merge → supersede → (grace) → delete.
//!
//! [`compact_once`] runs a single pass over the catalog's live blocks,
//! delegating each planned merge to [`compact_partition`], which executes the
//! full `ARCHITECTURE.md § Compaction § Per-merge sequence` lifecycle:
//!
//! 1. Merge the inputs into one block at the next level (uploaded, meta
//!    last — and the meta PUT is the **commit-point fence**, see
//!    [`merge_blocks`]).
//! 2. Insert the merged block into the catalog; emit `Created`.
//! 3. Mark the inputs `superseded_by = merged` — **at this point queries
//!    read the merged block, not the inputs** (the query path filters
//!    `superseded_by IS NULL`); emit `Superseded`.
//! 4. Wait the configured grace period (default 0 single-instance).
//! 5. Delete the input objects from the bucket.
//! 6. Drop the input catalog rows; emit `Deleted`.
//!
//! The catalog is derived state, so the bucket truth (step 5) is removed
//! before the catalog rows (step 6). If a merge fails partway, the
//! immutable + content-addressed design means the worst case is an
//! orphaned merged block that the next pass treats as just another input
//! at its level — correctness is never at risk.
//!
//! ## Fencing (multi-instance)
//!
//! [`compact_partition`] takes a [`Fence`] (the "do I still hold the lease?"
//! re-check) and consults it before every irreversible step: inside the merge
//! right before the `meta.json` commit, before `mark_superseded`, and again
//! after the grace window before the deletes. A lost lease aborts the
//! partition cleanly — inputs survive, the rightful holder re-merges. The
//! single-instance path ([`compact_once`]) passes [`AlwaysValid`] + a
//! [`NoopSink`], so its behaviour is byte-for-byte what it was before v0.9.

use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::error::DataFusionError;
use futures::StreamExt;
use object_store::ObjectStore;
use scry_block::{
    delete_block_objects, AlwaysValid, BlockBuilderConfig, BlockEvent, BlockEventSink, Fence,
    NoopSink,
};
use scry_catalog::{Catalog, CatalogHandle, PendingReap};
use uuid::Uuid;

use crate::merge::merge_blocks;
use crate::policy::{plan_catalog, CompactConfig, OversizedPartition, PlannedMerge};
use crate::resource::CompactResources;

// A body bloom stores roughly 1.2 bytes per distinct gram at the default 1%
// false-positive rate, while the streaming builder retains a conservatively
// accounted 40 bytes per gram. The merge gives that builder one quarter of the
// variable permit (two of eight sidecar shares), hence ~4 × 40 / 1.2 = 134.
// Round up for headers, allocator slack, and MiB-granularity admission.
const BODY_BLOOM_WORKING_SET_MULTIPLIER: u64 = 160;
const SIDECAR_DECODE_MULTIPLIER: u64 = 3;

/// Fewest inputs a planned merge may shrink to when the whole plan does not
/// fit the memory envelope. Merging two blocks still reduces the block
/// count; merging one would only rewrite it.
pub const MIN_MERGE_INPUTS: usize = 2;

/// Conservative fallback per-input estimate for meta.json fetch + parse memory,
/// used for pre-v0.24 catalog entries that don't yet have `meta_json_size_bytes`
/// recorded. The cluster full walk backfills those sizes from its LIST
/// response, so this only applies until a catalog's first walk completes. Production metrics blocks carry `all_fingerprints` and `series_types`
/// arrays that make them 295 KiB to 2.9 MiB (measured Sep 2026). 4 MiB per input
/// leaves headroom for growth until the catalog is reconciled and real sizes are
/// available.
pub(crate) const META_JSON_FALLBACK_PER_INPUT: u64 = 4 * 1024 * 1024;

/// Sum the expected meta.json sizes for a set of compaction inputs.
///
/// Uses the catalog-tracked `meta_json_size_bytes` when available; falls back to
/// [`META_JSON_FALLBACK_PER_INPUT`] for pre-upgrade entries that no full walk
/// has backfilled yet.
pub(crate) fn meta_json_estimate(inputs: &[scry_catalog::CatalogEntry]) -> u64 {
    inputs.iter().fold(0u64, |acc, entry| {
        acc.saturating_add(
            entry
                .meta
                .meta_json_size_bytes
                .unwrap_or(META_JSON_FALLBACK_PER_INPUT),
        )
    })
}

pub(crate) fn estimate_sidecar_bytes(
    inputs: &[scry_catalog::CatalogEntry],
    resources: &CompactResources,
) -> Result<u64> {
    let (postings, body_blooms) = inputs
        .iter()
        .try_fold((0u64, 0u64), |(postings, body_blooms), entry| {
            // Older sidecars may advertise an index without recording its size.
            // Falling back to main-parquet bytes is intentionally conservative:
            // it either reserves bounded headroom or rejects the merge before
            // allocating, rather than treating an unknown working set as zero.
            let postings_size = entry
                .meta
                .postings_size_bytes
                .or(entry.meta.has_postings.then_some(entry.meta.byte_size))
                .unwrap_or(0);
            let bloom_size = entry
                .meta
                .body_bloom_size_bytes
                .or(entry.meta.has_body_bloom.then_some(entry.meta.byte_size))
                .unwrap_or(0);
            Some((
                postings.checked_add(postings_size)?,
                body_blooms.checked_add(bloom_size)?,
            ))
        })
        .ok_or_else(|| crate::resource::ResourceError::RequestTooLarge {
            requested_bytes: u64::MAX,
            budget_bytes: resources.config().non_datafusion_memory_bytes,
        })?;
    postings
        .checked_mul(SIDECAR_DECODE_MULTIPLIER)
        .and_then(|bytes| {
            body_blooms
                .checked_mul(BODY_BLOOM_WORKING_SET_MULTIPLIER)
                .and_then(|bloom| bytes.checked_add(bloom))
        })
        .ok_or_else(|| {
            crate::resource::ResourceError::RequestTooLarge {
                requested_bytes: u64::MAX,
                budget_bytes: resources.config().non_datafusion_memory_bytes,
            }
            .into()
        })
}

/// Drop plans whose exact input set was refused as too large for this
/// envelope within [`crate::resource::REFUSED_PLAN_RETRY`], returning how
/// many were dropped. Such a plan would be refused again, so skipping it up
/// front saves its footer reads and, in the multi-instance pass, its lease
/// and partition reconcile. The caller counts them as resource failures.
pub fn skip_recently_refused(plans: &mut Vec<PlannedMerge>, resources: &CompactResources) -> usize {
    let before = plans.len();
    plans.retain(|plan| !resources.plan_recently_refused(&plan_input_uuids(plan)));
    let skipped = before - plans.len();
    if skipped > 0 {
        tracing::debug!(
            skipped,
            "skipping compaction plans recently refused as too large for the memory envelope"
        );
    }
    skipped
}

fn plan_input_uuids(plan: &PlannedMerge) -> Vec<Uuid> {
    plan.inputs.iter().map(|input| input.meta.uuid).collect()
}

/// Surface partitions the planner declined. These are operator-actionable
/// (raise `--compact-max-level`, restore the previous `--compact-fanout`, or
/// accept the partition as terminal), and silently never compacting would be
/// worse than a line per pass.
pub fn warn_oversized(oversized: &[OversizedPartition]) {
    for p in oversized {
        tracing::warn!(
            signal = %p.signal,
            date = %p.date,
            input_level = p.input_level,
            projected_ancestors = p.projected_ancestors,
            limit = scry_block::MAX_COMPACTED_ANCESTORS,
            "partition cannot compact: merged block's ancestry would exceed the sidecar limit \
             (blocks were likely built with a smaller --compact-fanout); skipping it"
        );
    }
}

/// Outcome of one [`compact_once`] pass.
#[derive(Debug, Clone, Default)]
pub struct CompactReport {
    /// Number of merges executed (committed; fence-aborted merges don't count).
    pub merges: usize,
    /// Total input blocks consumed across all merges.
    pub blocks_in: usize,
    /// Merged blocks produced (one per merge).
    pub blocks_out: usize,
    /// On-disk bytes of the merged main parquets produced.
    pub bytes_out: u64,
    /// Partitions abandoned because the lease was lost before commit.
    pub aborted: usize,
    /// Previously-superseded input blocks physically reaped this pass.
    pub reaped: usize,
    /// Pending inputs whose object deletion failed and will be retried.
    pub reap_failed: usize,
    /// Partitions whose merge/reconciliation failed while the pass continued.
    pub partition_failed: usize,
    /// Partitions deferred because the bounded memory/spill envelope could not
    /// admit or execute them. Inputs remain live and later passes retry.
    pub resource_failed: usize,
    /// Eligible partitions currently leased by another maintenance instance.
    pub lease_held: usize,
    /// Eligible partitions skipped because the lease backend was unavailable.
    pub lease_unavailable: usize,
    /// Eligible partitions declined because the merged output's ancestor
    /// closure would exceed the sidecar cap (usually a `--compact-fanout`
    /// changed between runs). These never make progress until the operator
    /// intervenes, so the pass reports them rather than failing.
    pub oversized: usize,
}

/// Run a single compaction pass over a privately-owned catalog. Returns a
/// report; an empty report (`merges == 0`) means no partition had enough
/// blocks to compact.
///
/// This is the **single-instance** entry point: it plans every eligible
/// partition and runs each through [`compact_partition`] with an
/// [`AlwaysValid`] fence (there is no lease to lose with one actor) and a
/// [`NoopSink`] (no peers to notify).
///
/// Takes `Arc<Mutex<Catalog>>` rather than `&Catalog` so that when
/// `parallelism > 1` the merge I/O for multiple partitions can overlap while
/// the catalog ops (milliseconds) are serialized. The caller wraps its catalog
/// once and passes it in.
pub async fn compact_once(
    store: Arc<dyn ObjectStore>,
    catalog: &Arc<std::sync::Mutex<Catalog>>,
    bucket: &str,
    cfg: &CompactConfig,
    block_cfg: &BlockBuilderConfig,
    resources: Arc<CompactResources>,
) -> Result<CompactReport> {
    cfg.validate().context("invalid compaction policy")?;
    let plan = catalog
        .with(|c| plan_catalog(c, cfg))
        .context("plan catalog compaction")?;
    let mut plans = plan.merges;
    let mut report = CompactReport {
        oversized: plan.oversized.len(),
        resource_failed: skip_recently_refused(&mut plans, &resources),
        ..Default::default()
    };
    warn_oversized(&plan.oversized);
    let now = now_unix_nano();
    let pending = catalog
        .with(|c| c.list_pending_reaps(now))
        .context("list pending compaction reaps")?;
    reap_pending(store.clone(), catalog, &pending, &NoopSink, &mut report).await;

    // One compactor identity for this pass. The caller-owned resource envelope
    // is process-wide and survives across passes.
    let writer_id = Uuid::now_v7();

    let parallelism = resources.merge_parallelism(cfg.parallelism);
    let results: Vec<_> = futures::stream::iter(plans.into_iter().map(|plan| {
        let store = store.clone();
        let catalog = catalog.clone();
        let bucket = bucket.to_string();
        let cfg = cfg.clone();
        let block_cfg = *block_cfg;
        let resources = resources.clone();
        async move {
            let label = format!("{} {}", plan.signal, plan.date);
            let outcome = compact_partition(
                &plan,
                store,
                &catalog,
                &bucket,
                writer_id,
                &cfg,
                &block_cfg,
                &AlwaysValid,
                &NoopSink,
                &resources,
            )
            .await
            .with_context(|| format!("compacting {label} partition"))?;
            Ok::<_, anyhow::Error>(outcome)
        }
    }))
    .buffer_unordered(parallelism)
    .collect()
    .await;

    for result in results {
        match result {
            Ok(outcome) => report.absorb(&outcome),
            Err(error) if is_resource_failure(&error) => {
                report.resource_failed += 1;
                tracing::warn!(
                    error = %format!("{error:#}"),
                    "compaction partition exhausted resources; continuing pass"
                );
            }
            Err(error) => {
                report.partition_failed += 1;
                tracing::warn!(
                    error = %format!("{error:#}"),
                    "compaction partition failed; continuing pass"
                );
            }
        }
    }

    Ok(report)
}

/// Whether a partition error is an ordinary, retryable resource failure.
///
/// Admission failures are represented by [`crate::resource::ResourceError`].
/// Execution-time memory and spill exhaustion can instead arrive as a
/// context-wrapped DataFusion error, so inspect both error families throughout
/// the anyhow chain.
pub fn is_resource_failure(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<crate::resource::ResourceError>()
            .is_some()
            || cause
                .downcast_ref::<DataFusionError>()
                .is_some_and(|error| {
                    matches!(error.find_root(), DataFusionError::ResourcesExhausted(_))
                })
    })
}

/// Outcome of compacting one partition. The merged-block bytes/inputs count
/// is folded into the pass-level [`CompactReport`] by [`CompactReport::absorb`].
#[derive(Debug, Clone)]
pub enum PartitionOutcome {
    /// The merge committed. `inputs` is how many planned inputs it consumed
    /// (fewer than planned when the largest were left out to fit the memory
    /// envelope); `bytes_out` is the merged block's `byte_size`; `reaped` /
    /// `reap_failed` count the immediate zero-grace cleanup of pending inputs
    /// that ran after the commit (both zero with a grace).
    Merged {
        inputs: usize,
        bytes_out: u64,
        reaped: usize,
        reap_failed: usize,
    },
    /// The lease was lost before the merge committed (or before a destructive
    /// step). Inputs are intact; nothing was superseded or deleted.
    Aborted,
}

impl CompactReport {
    pub fn absorb(&mut self, outcome: &PartitionOutcome) {
        match outcome {
            PartitionOutcome::Merged {
                inputs,
                bytes_out,
                reaped,
                reap_failed,
            } => {
                self.merges += 1;
                self.blocks_in += inputs;
                self.blocks_out += 1;
                self.bytes_out += bytes_out;
                self.reaped += reaped;
                self.reap_failed += reap_failed;
            }
            PartitionOutcome::Aborted => {
                self.aborted += 1;
            }
        }
    }
}

/// Execute the full per-merge lifecycle for one planned partition.
///
/// Generic over [`CatalogHandle`] so the same routine serves the
/// single-instance path (`&Catalog`) and the multi-instance daemon
/// (`&Mutex<Catalog>` shared with the convergence consumer). The catalog lock
/// is acquired only for the individual synchronous SQLite calls (`with(...)`),
/// **never** across the merge or the object DELETEs.
///
/// `fence` is consulted before each irreversible step (and inside the merge,
/// before the `meta.json` commit); a lost lease returns
/// [`PartitionOutcome::Aborted`] with inputs intact. `sink` receives a
/// `Created` / `Superseded` / `Deleted` event at each lifecycle point so peers
/// converge promptly (a [`NoopSink`] for single-instance).
#[allow(clippy::too_many_arguments)]
pub async fn compact_partition<C: CatalogHandle>(
    plan: &PlannedMerge,
    store: Arc<dyn ObjectStore>,
    catalog: &C,
    bucket: &str,
    writer_id: Uuid,
    cfg: &CompactConfig,
    block_cfg: &BlockBuilderConfig,
    fence: &dyn Fence,
    sink: &dyn BlockEventSink,
    resources: &Arc<CompactResources>,
) -> Result<PartitionOutcome> {
    tracing::info!(
        signal = %plan.signal,
        date = %plan.date,
        input_level = plan.input_level,
        output_level = plan.output_level(),
        inputs = plan.inputs.len(),
        "compacting partition"
    );

    // Cheap early bail: if we already don't hold the lease, don't even start
    // the (expensive) merge.
    if fence.check().is_err() {
        tracing::warn!(signal = %plan.signal, date = %plan.date, "lease lost before merge; skipping partition");
        return Ok(PartitionOutcome::Aborted);
    }

    // 1. Merge → upload data objects → fenced meta.json commit. `None` means
    //    the fence tripped before the commit; the inputs are untouched.
    let merged = match merge_blocks(
        store.clone(),
        bucket,
        &plan.signal,
        &plan.inputs,
        plan.output_level(),
        writer_id,
        block_cfg,
        fence,
        MIN_MERGE_INPUTS,
        resources,
    )
    .await
    .inspect_err(|error| {
        let too_large = error.chain().any(|cause| {
            matches!(
                cause.downcast_ref::<crate::resource::ResourceError>(),
                Some(crate::resource::ResourceError::RequestTooLarge { .. })
            )
        });
        if too_large {
            resources.record_refused_plan(&plan_input_uuids(plan));
        }
    })
    .with_context(|| format!("merging {} {} blocks", plan.inputs.len(), plan.signal))?
    {
        Some(m) => m,
        None => return Ok(PartitionOutcome::Aborted),
    };
    let consumed = &plan.inputs[..merged.inputs_merged];
    if consumed.len() < plan.inputs.len() {
        tracing::info!(
            signal = %plan.signal,
            date = %plan.date,
            input_level = plan.input_level,
            planned = plan.inputs.len(),
            merged = consumed.len(),
            "merged the smallest inputs that fit the compaction memory envelope"
        );
    }
    let input_uuids: Vec<Uuid> = consumed.iter().map(|e| e.meta.uuid).collect();
    let merged = merged.meta;

    // meta.json is the logical commit point. Once it exists, catalog
    // publication is mandatory idempotent completion work even if lease renewal
    // failed immediately afterwards; a later holder will reconcile the same
    // committed output before planning.
    let eligible_at = now_unix_nano().saturating_add(cfg.grace.as_nanos() as u64);
    catalog
        .with(|c| c.apply_compaction(&merged, &input_uuids, eligible_at))
        .context("atomically apply committed compaction")?;
    sink.emit(BlockEvent::Created {
        meta: merged.clone(),
    });
    sink.emit(BlockEvent::Superseded {
        inputs: input_uuids,
        by: merged.uuid,
        by_meta: merged.clone(),
        reap_eligible_at_unix_nano: eligible_at,
    });

    // Grace is an eligibility timestamp, never an inline sleep. If immediate
    // cleanup is allowed and the fence remains valid, try it now; otherwise the
    // durable pending rows are retried by a later maintenance pass.
    let mut reap_report = CompactReport::default();
    if cfg.grace.is_zero() && fence.check().is_ok() {
        let pending = catalog
            .with(|c| c.list_pending_reaps(now_unix_nano()))
            .context("list newly pending compaction reaps")?;
        reap_pending(store, catalog, &pending, sink, &mut reap_report).await;
    }

    Ok(PartitionOutcome::Merged {
        inputs: consumed.len(),
        bytes_out: merged.byte_size,
        reaped: reap_report.reaped,
        reap_failed: reap_report.reap_failed,
    })
}

/// Retry physically deleting superseded inputs whose eligibility deadline has
/// passed. Each input is independent; failures remain durable pending work and
/// do not prevent other inputs from progressing.
pub async fn reap_pending<C: CatalogHandle>(
    store: Arc<dyn ObjectStore>,
    catalog: &C,
    pending: &[PendingReap],
    sink: &dyn BlockEventSink,
    report: &mut CompactReport,
) {
    for reap in pending {
        match delete_block_objects(store.as_ref(), &reap.entry.meta).await {
            Ok(()) => {
                let uuid = reap.entry.meta.uuid;
                match catalog.with(|c| c.delete_blocks(&[uuid])) {
                    Ok(()) => {
                        report.reaped += 1;
                        sink.emit(BlockEvent::Deleted {
                            signal: reap.entry.meta.signal.clone(),
                            uuids: vec![uuid],
                        });
                    }
                    Err(e) => {
                        report.reap_failed += 1;
                        tracing::warn!(%uuid, error = %e, "deleted compacted objects but catalog cleanup failed; retrying later");
                    }
                }
            }
            Err(e) => {
                report.reap_failed += 1;
                tracing::warn!(
                    uuid = %reap.entry.meta.uuid,
                    error = %e,
                    "compaction input reap failed; durable pending row will retry"
                );
            }
        }
    }
}

fn now_unix_nano() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

#[cfg(test)]
mod tests {
    use super::{estimate_sidecar_bytes, is_resource_failure};
    use crate::{CompactResources, ResourceConfig};
    use datafusion::error::DataFusionError;
    use scry_block::BlockMeta;
    use scry_catalog::CatalogEntry;
    use uuid::Uuid;

    #[test]
    fn unknown_present_sidecar_sizes_receive_conservative_admission() {
        let meta = BlockMeta {
            uuid: Uuid::now_v7(),
            signal: "logs".into(),
            writer_id: Uuid::now_v7(),
            ts_min_unix_nano: 1,
            ts_max_unix_nano: 2,
            row_count: 10,
            byte_size: 2 * 1024 * 1024,
            schema_version: 1,
            level: 0,
            compacted_from: vec![],
            producer_version: "test".into(),
            label_fingerprint_bloom: None,
            has_postings: true,
            postings_size_bytes: None,
            series_types: None,
            all_fingerprints: Some(vec![1]),
            has_body_bloom: true,
            body_bloom_size_bytes: None,
            meta_json_size_bytes: None,
            wal_seg_max: None,
            wal_shard: None,
        };
        let entry = CatalogEntry {
            meta,
            date: "1970-01-01".into(),
            bucket: "test".into(),
            level: 0,
        };
        let resources =
            CompactResources::new(ResourceConfig::from_envelope(512 * 1024 * 1024)).unwrap();

        let estimated = estimate_sidecar_bytes(&[entry], &resources).unwrap();
        assert!(
            estimated >= 2 * 1024 * 1024 * 160,
            "unknown bloom size must not be charged as zero"
        );
    }

    #[test]
    fn recognizes_context_wrapped_datafusion_resource_exhaustion() {
        let error = anyhow::Error::new(DataFusionError::Context(
            "sorting compacted rows".into(),
            Box::new(DataFusionError::ResourcesExhausted(
                "memory pool exhausted".into(),
            )),
        ))
        .context("merging partition");

        assert!(is_resource_failure(&error));
    }

    #[test]
    fn does_not_classify_other_datafusion_failures_as_resource_failures() {
        let error = anyhow::Error::new(DataFusionError::Execution("bad parquet".into()))
            .context("merging partition");

        assert!(!is_resource_failure(&error));
    }
}
