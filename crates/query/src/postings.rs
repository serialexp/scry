//! Reading a block's postings sidecar, and matching against it.
//!
//! `<block>.postings.parquet` maps every `(label_name, label_value)` to the
//! fingerprints carrying it. The whole sidecar (at most a few MB) is decoded
//! into a [`PostingsIndex`], which answers any matcher and is what the cache
//! keeps.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow::array::{Array, ListArray, StringArray, UInt64Array};
use bytes::Bytes;
use object_store::{path::Path as ObjPath, ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use scry_block::{block_path, BlockMeta};

use crate::postings_cache::PostingsIndex;

/// Fetch and decode a block's postings sidecar.
///
/// One GET for the complete object: every column of every row group is needed,
/// so reading it as a parquet file (HEAD, footer length, footer, columns)
/// would only add round trips, and those are most of what a cold query waits
/// for. Decoding runs on the blocking pool, so concurrent fetches also decode
/// in parallel.
pub async fn fetch_and_parse_postings(
    store: Arc<dyn ObjectStore>,
    meta: &BlockMeta,
) -> Result<PostingsIndex> {
    let path = ObjPath::from(block_path(
        &meta.signal,
        meta.ts_min_unix_nano,
        meta.writer_id,
        meta.uuid,
        "postings.parquet",
    ));
    let bytes = store
        .get(&path)
        .await
        .with_context(|| format!("GET postings parquet {path}"))?
        .bytes()
        .await
        .with_context(|| format!("reading postings parquet {path}"))?;
    tokio::task::spawn_blocking(move || decode_index(bytes))
        .await
        .context("postings decode task")?
        .with_context(|| format!("decoding postings parquet {path}"))
}

fn decode_index(bytes: Bytes) -> Result<PostingsIndex> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?.build()?;
    let mut entries: HashMap<String, HashMap<String, Arc<Vec<u64>>>> = HashMap::new();
    for batch in reader {
        let batch = batch?;
        let names = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .context("postings col 0 not StringArray")?;
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .context("postings col 1 not StringArray")?;
        let lists = batch
            .column(2)
            .as_any()
            .downcast_ref::<ListArray>()
            .context("postings col 2 not ListArray")?;
        let fps = lists
            .values()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .context("postings list inner not UInt64Array")?
            .values();
        let offsets = lists.value_offsets();

        for row in 0..batch.num_rows() {
            let name = names.value(row);
            let list = fps[offsets[row] as usize..offsets[row + 1] as usize].to_vec();
            // Rows are sorted by name, so all but the first row of a name find
            // it present and need no owned key.
            let by_value = match entries.get_mut(name) {
                Some(by_value) => by_value,
                None => entries.entry(name.to_string()).or_default(),
            };
            by_value.insert(values.value(row).to_string(), Arc::new(list));
        }
    }
    Ok(PostingsIndex::new(entries))
}

/// Intersect AND'd matchers against an already-loaded
/// [`PostingsIndex`]. Returns `None` if any matcher's posting list is
/// missing or empty — that's the "block fully pruned" signal.
///
/// Same algorithm as the original inline loop: seed with the
/// smallest list, retain in-place against each other matcher's set,
/// short-circuit on an empty accumulator.
pub fn intersect_matchers(
    index: &PostingsIndex,
    matchers: &[(String, String)],
) -> Option<HashSet<u64>> {
    let mut per_matcher: Vec<&Arc<Vec<u64>>> = Vec::with_capacity(matchers.len());
    for (name, value) in matchers {
        match index.lookup(name, value) {
            Some(fps) if !fps.is_empty() => per_matcher.push(fps),
            _ => return None,
        }
    }
    if per_matcher.is_empty() {
        // Caller passes non-empty matchers; reaching here means every
        // matcher matched but contributed an empty Vec — equivalent
        // to "no candidate fingerprints".
        return None;
    }

    let smallest_idx = per_matcher
        .iter()
        .enumerate()
        .min_by_key(|(_, v)| v.len())
        .map(|(i, _)| i)
        .expect("non-empty");
    let mut acc: HashSet<u64> = per_matcher[smallest_idx].iter().copied().collect();
    for (i, fps) in per_matcher.iter().enumerate() {
        if i == smallest_idx {
            continue;
        }
        let other: HashSet<u64> = fps.iter().copied().collect();
        acc.retain(|fp| other.contains(fp));
        if acc.is_empty() {
            return None;
        }
    }
    Some(acc)
}
