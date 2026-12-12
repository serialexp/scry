//! Block sidecar metadata.
//!
//! Serialised as `<block_uuid>.meta.json` next to the parquet. The
//! catalog reads these on bucket reconciliation and never has to open
//! the parquet itself to know what's inside. Fields the v0.1 dummy
//! record doesn't populate (label fingerprint bloom, per-column
//! min/max) stay in the schema as `Option` so we don't migrate the
//! sidecar format when real signals land.

use std::collections::HashSet;

use anyhow::{bail, ensure, Result};
use serde::{Deserialize, Deserializer, Serialize};
use uuid::Uuid;

/// Maximum number of UUIDs retained in a compacted block's full ancestor
/// closure. Fanout 8 through L3 requires 8 + 64 + 512 = 584 entries.
pub const MAX_COMPACTED_ANCESTORS: usize = 584;
/// Maximum JSON-encoded size of `compacted_from` (584 UUID strings need
/// 22,777 bytes, including brackets and separators).
pub const MAX_COMPACTED_ANCESTRY_BYTES: usize = 24 * 1024;

/// Build and validate an output block's complete transitive ancestor closure.
///
/// Every direct input is included along with every UUID in that input's
/// already-durable closure. Input closures must be canonical (strictly sorted
/// and deduplicated), and malformed/self-referential lineage is rejected
/// rather than truncated.
fn deserialize_compacted_from<'de, D>(deserializer: D) -> std::result::Result<Vec<Uuid>, D::Error>
where
    D: Deserializer<'de>,
{
    let ancestors = Vec::<Uuid>::deserialize(deserializer)?;
    if ancestors.len() > MAX_COMPACTED_ANCESTORS {
        return Err(serde::de::Error::custom(format!(
            "compacted_from exceeds {MAX_COMPACTED_ANCESTORS} UUIDs"
        )));
    }
    if ancestors.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(serde::de::Error::custom(
            "compacted_from must be strictly sorted and deduplicated",
        ));
    }
    let encoded_len = serde_json::to_vec(&ancestors)
        .map_err(serde::de::Error::custom)?
        .len();
    if encoded_len > MAX_COMPACTED_ANCESTRY_BYTES {
        return Err(serde::de::Error::custom(format!(
            "compacted_from exceeds {MAX_COMPACTED_ANCESTRY_BYTES} encoded bytes"
        )));
    }
    Ok(ancestors)
}

pub fn compacted_ancestor_closure(output_uuid: Uuid, inputs: &[BlockMeta]) -> Result<Vec<Uuid>> {
    ensure!(
        !inputs.is_empty(),
        "cannot build ancestry without direct inputs"
    );

    let mut direct = HashSet::with_capacity(inputs.len());
    let mut closure = HashSet::new();
    for input in inputs {
        ensure!(
            input.uuid != output_uuid,
            "output block {output_uuid} cannot compact itself"
        );
        ensure!(
            direct.insert(input.uuid),
            "duplicate direct compaction input {}",
            input.uuid
        );
        ensure!(
            !input.compacted_from.contains(&input.uuid),
            "input block {} contains itself in its ancestry",
            input.uuid
        );
        ensure!(
            !input.compacted_from.contains(&output_uuid),
            "input block {} contains output {output_uuid} in its ancestry",
            input.uuid
        );
        if input
            .compacted_from
            .windows(2)
            .any(|pair| pair[0] >= pair[1])
        {
            bail!(
                "input block {} has unsorted or duplicate ancestry",
                input.uuid
            );
        }

        closure.insert(input.uuid);
        closure.extend(input.compacted_from.iter().copied());
        ensure!(
            closure.len() <= MAX_COMPACTED_ANCESTORS,
            "compaction ancestry exceeds {} UUIDs",
            MAX_COMPACTED_ANCESTORS
        );
    }

    let mut ancestors: Vec<_> = closure.into_iter().collect();
    ancestors.sort_unstable();
    let encoded_len = serde_json::to_vec(&ancestors)?.len();
    ensure!(
        encoded_len <= MAX_COMPACTED_ANCESTRY_BYTES,
        "serialized compaction ancestry exceeds {} bytes",
        MAX_COMPACTED_ANCESTRY_BYTES
    );
    Ok(ancestors)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BlockMeta {
    pub uuid: Uuid,
    pub signal: String,
    pub writer_id: Uuid,
    pub ts_min_unix_nano: u64,
    pub ts_max_unix_nano: u64,
    pub row_count: u64,
    /// On-disk size of the parquet payload after compression.
    pub byte_size: u64,
    pub schema_version: u32,

    /// Compaction tier. `0` for freshly-written blocks from the block
    /// builder; bumped by the compactor when it merges `K` blocks at
    /// level `L` into one at level `L+1` (`ARCHITECTURE.md §
    /// Compaction § Tiered levels`). Promoted into the sidecar — not
    /// just the catalog — so a bucket reconcile recovers the level
    /// instead of resetting every compacted block back to `0`.
    /// `#[serde(default)]` keeps pre-v0.8 sidecars (which lack the
    /// field) deserialising to level 0.
    #[serde(default)]
    pub level: u32,

    /// Sorted, deduplicated full transitive closure of blocks replaced by this
    /// block. This includes every direct compaction input and all of their
    /// ancestors. Fresh L0 blocks and legacy sidecars have an empty closure.
    #[serde(default, deserialize_with = "deserialize_compacted_from")]
    pub compacted_from: Vec<Uuid>,

    /// Producer software version string (cargo pkg version of the
    /// writer crate). Lets operators correlate a block to a release.
    pub producer_version: String,

    /// Coarse-prune bloom over the labels present in the block.
    /// `None` in v0.1 — the dummy record has no labels. Populated by
    /// real signals starting in v0.2.
    pub label_fingerprint_bloom: Option<Vec<u8>>,

    /// Whether this block has a sibling `.postings.parquet` file.
    /// True for metrics blocks (the inverted index that drives
    /// cardinality-aware query pruning per ARCHITECTURE.md § Metrics
    /// § Per-block postings index), false for every other signal.
    #[serde(default)]
    pub has_postings: bool,

    /// On-disk size of the postings sidecar parquet, if present.
    /// `None` when `has_postings` is false. Carried in the sidecar so
    /// the catalog can surface "how much postings overhead does this
    /// block carry" without opening the parquet itself.
    #[serde(default)]
    pub postings_size_bytes: Option<u64>,

    /// Per-series metric type (counter / gauge / …), keyed by
    /// fingerprint. The wire's `SeriesDictEntry.metric_type` has
    /// nowhere to land in the canonical postings schema (which is
    /// purely label → fingerprints), so we keep it here in the
    /// sidecar JSON. Cheap (~9 bytes × N_series) and avoids
    /// committing to a parquet schema we'd regret. `None` for
    /// non-metrics signals.
    #[serde(default)]
    pub series_types: Option<Vec<(u64, u8)>>,

    /// Every unique series/stream fingerprint that appears in this
    /// block, in insertion order. Signal-agnostic: metrics blocks
    /// fill it from the series dictionary, logs blocks from the
    /// stream dictionary. Used by the query layer's empty-matcher
    /// fallback path in `scry_query::postings::resolve_fingerprints`
    /// — the postings sidecar has no natural "all fingerprints" row
    /// (it's keyed by `(label_name, label_value)`), so empty-matcher
    /// queries materialise the full fingerprint set from this field
    /// without scanning the postings file.
    ///
    /// `series_types` is retained for metrics in addition to this
    /// (it carries the per-fingerprint type byte for type-aware
    /// queries that don't exist yet); logs only populate
    /// `all_fingerprints`.
    #[serde(default)]
    pub all_fingerprints: Option<Vec<u64>>,

    /// Whether this block has a sibling `.body.bloom` sidecar — the v0.7
    /// full-text skip index over log bodies (byte-trigram bloom). True for
    /// logs blocks, false for every other signal (only logs carry a body
    /// column). Mirrors `has_postings`: the query layer checks this before
    /// fetching the sidecar, so blocks without one fall straight through to
    /// the scan path.
    #[serde(default)]
    pub has_body_bloom: bool,

    /// On-disk size of the body bloom sidecar, if present. `None` when
    /// `has_body_bloom` is false. Carried here so the catalog can surface
    /// the full-text index overhead without opening the sidecar.
    #[serde(default)]
    pub body_bloom_size_bytes: Option<u64>,

    /// On-disk size of the `meta.json` sidecar object itself. Recorded by the
    /// catalog after serialization (block upload) or GET (bucket reconciliation)
    /// so the compaction admission estimate can account for the cost of fetching
    /// all input metas during a merge. `None` for pre-v0.24 rows until the
    /// cluster full walk backfills them from its LIST response; the compactor
    /// uses a conservative fallback meanwhile. Not serialized into the sidecar JSON — the sidecar
    /// can't know its own size — so it's always `None` when deserialized from
    /// disk; the catalog column is the authoritative source.
    #[serde(default)]
    pub meta_json_size_bytes: Option<u64>,

    /// Highest WAL segment sequence number this block durably contains,
    /// for the WAL instance `(writer_id, signal, wal_shard)`. Set at
    /// upload time from the `SegmentId` the pipeline just sealed (the
    /// block covers *all* records in that instance's segments
    /// `<= wal_seg_max`). Together with `wal_shard` this feeds the catalog
    /// `wal_watermarks` high-water table that the merged history+live query
    /// uses to deduplicate across the block-commit seam (D-054): on
    /// `insert_block`/reconcile the catalog advances
    /// `H(writer, signal, shard) = max(H, wal_seg_max)` monotonically, and
    /// a live in-flight record tagged `(writer, shard, seg)` is kept iff
    /// `seg > H`. `None` for pre-D-054 sidecars **and** for compacted
    /// blocks — a merged block groups inputs across `(signal, date, level)`
    /// spanning multiple writers/shards, so it can't carry a single
    /// instance's scalar watermark; its L0 inputs already advanced `H` when
    /// first inserted, so `None` is harmless. `#[serde(default)]` keeps old
    /// sidecars deserialising. Treated as "advances nothing" when absent.
    #[serde(default)]
    pub wal_seg_max: Option<u64>,

    /// The ingest shard index (`0..INGEST_SHARDS`) whose WAL wrote this
    /// block. With `writer_id` + `signal` this identifies the WAL instance
    /// that `wal_seg_max` counts segments within — segment numbers are only
    /// comparable *inside* one `(writer, signal, shard)` because every
    /// signal runs `INGEST_SHARDS` independent WAL sequences per instance,
    /// all sharing one `writer_id`. `None` for pre-D-054 sidecars and for
    /// compacted blocks (see `wal_seg_max`); `#[serde(default)]` keeps old
    /// sidecars deserialising.
    #[serde(default)]
    pub wal_shard: Option<u32>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(uuid: Uuid, compacted_from: Vec<Uuid>) -> BlockMeta {
        BlockMeta {
            uuid,
            signal: "logs".into(),
            writer_id: Uuid::nil(),
            ts_min_unix_nano: 1,
            ts_max_unix_nano: 2,
            row_count: 1,
            byte_size: 1,
            schema_version: 1,
            level: 0,
            compacted_from,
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
        }
    }

    #[test]
    fn closure_contains_intermediates_and_is_canonical() {
        let leaf_a = Uuid::from_u128(1);
        let leaf_b = Uuid::from_u128(2);
        let middle = Uuid::from_u128(3);
        let output = Uuid::from_u128(4);
        let ancestors =
            compacted_ancestor_closure(output, &[meta(middle, vec![leaf_a, leaf_b])]).unwrap();
        assert_eq!(ancestors, vec![leaf_a, leaf_b, middle]);
    }

    #[test]
    fn decode_rejects_noncanonical_and_oversized_ancestry() {
        let block = meta(Uuid::from_u128(10), Vec::new());
        let mut value = serde_json::to_value(&block).unwrap();
        value["compacted_from"] = serde_json::json!([Uuid::from_u128(2), Uuid::from_u128(1)]);
        assert!(serde_json::from_value::<BlockMeta>(value).is_err());

        let mut value = serde_json::to_value(&block).unwrap();
        value["compacted_from"] = serde_json::Value::Array(
            (0..=MAX_COMPACTED_ANCESTORS)
                .map(|n| serde_json::json!(Uuid::from_u128(n as u128 + 1)))
                .collect(),
        );
        assert!(serde_json::from_value::<BlockMeta>(value).is_err());
    }

    #[test]
    fn legacy_sidecar_without_ancestry_decodes_empty() {
        let block = meta(Uuid::from_u128(10), Vec::new());
        let mut value = serde_json::to_value(&block).unwrap();
        value.as_object_mut().unwrap().remove("compacted_from");
        assert!(serde_json::from_value::<BlockMeta>(value)
            .unwrap()
            .compacted_from
            .is_empty());
    }
}
