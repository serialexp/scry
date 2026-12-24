//! Narrow a query's candidate blocks using their sidecars.
//!
//! Metrics and logs both need the same answer per candidate block before
//! DataFusion plans anything: does the block hold a matching series/stream,
//! which fingerprints are they, and (when labels are wanted) what are their
//! labels. All of it comes from small immutable sidecars in object storage, so
//! the cost of this step is round trips, not CPU: blocks are resolved
//! concurrently, and a query without matchers or labels reads no sidecar.

use std::sync::Arc;

use anyhow::Result;
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStore;
use scry_block::BlockMeta;
use scry_catalog::CatalogEntry;
use tracing::warn;

use crate::bloom_cache::BloomCache;
use crate::label_enrich::LabelCollector;
use crate::postings::{fetch_and_parse_postings, intersect_matchers};
use crate::postings_cache::{PostingsCache, PostingsIndex};

/// Candidate blocks one query resolves at a time. At most this many decoded
/// indexes are held here; the caches bound the object-store reads of all
/// queries together.
const RESOLVE_CONCURRENCY: usize = 16;

/// A candidate block that survived sidecar pruning.
pub(crate) struct ResolvedBlock {
    pub entry: CatalogEntry,
    /// Sorted fingerprints matching every matcher. `None` when the query has
    /// no matchers, meaning every row of the block qualifies.
    pub fp_set: Option<Arc<Vec<u64>>>,
}

/// Substring search plus the optional cache of the bloom sidecars that can
/// rule a block out.
pub(crate) struct BodyFilter<'a> {
    pub pattern: &'a str,
    pub cache: Option<&'a BloomCache>,
}

pub(crate) struct Resolver<'a> {
    pub store: Arc<dyn ObjectStore>,
    pub cache: Option<&'a PostingsCache>,
    pub matchers: &'a [(String, String)],
    pub body: Option<BodyFilter<'a>>,
}

impl Resolver<'_> {
    /// Resolve `candidates`, keeping their order and dropping the blocks that
    /// cannot match. With `labels`, the labels of every matching fingerprint
    /// are added to it.
    ///
    /// Failing to read an index that is needed for matching fails the query.
    /// When it is only needed for labels, that block's rows go without them.
    pub async fn resolve(
        &self,
        candidates: Vec<CatalogEntry>,
        mut labels: Option<&mut LabelCollector>,
    ) -> Result<Vec<ResolvedBlock>> {
        let want_labels = labels.is_some();
        let mut blocks = Vec::with_capacity(candidates.len());
        let mut resolved = futures::stream::iter(candidates)
            .map(|entry| self.resolve_one(entry, want_labels))
            .buffered(RESOLVE_CONCURRENCY);
        while let Some(result) = resolved.try_next().await? {
            let Some((block, index)) = result else {
                continue;
            };
            if let (Some(labels), Some(index)) = (labels.as_deref_mut(), index) {
                labels.add_block(&index, block.fp_set.as_ref().map(|fps| fps.as_slice()));
            }
            blocks.push(block);
        }
        Ok(blocks)
    }

    async fn resolve_one(
        &self,
        entry: CatalogEntry,
        want_labels: bool,
    ) -> Result<Option<(ResolvedBlock, Option<Arc<PostingsIndex>>)>> {
        // The exact `contains(body, pattern)` predicate still runs on the
        // survivors, so a bloom false positive only costs a scan and a missing
        // bloom means "don't skip".
        if let Some(body) = &self.body {
            let store = self.store.clone();
            let excluded = match body.cache {
                Some(cache) => cache.block_excluded(store, &entry.meta, body.pattern).await,
                None => {
                    crate::body_bloom::block_excluded_by_bloom(store, &entry.meta, body.pattern)
                        .await
                }
            };
            if excluded {
                return Ok(None);
            }
        }

        if self.matchers.is_empty() {
            let index = if want_labels {
                match self.index(&entry.meta).await {
                    Ok(index) => Some(index),
                    Err(error) => {
                        warn!(
                            block = %entry.meta.uuid,
                            signal = %entry.meta.signal,
                            error = %format!("{error:#}"),
                            "label join: postings fetch failed; labels omitted for this block"
                        );
                        None
                    }
                }
            } else {
                None
            };
            let block = ResolvedBlock {
                entry,
                fp_set: None,
            };
            return Ok(Some((block, index)));
        }

        let index = self.index(&entry.meta).await?;
        let Some(fps) = intersect_matchers(&index, self.matchers) else {
            return Ok(None);
        };
        // Sorted for stable plans and tighter row-group min/max pruning.
        let mut fps: Vec<u64> = fps.into_iter().collect();
        fps.sort_unstable();
        let block = ResolvedBlock {
            entry,
            fp_set: Some(Arc::new(fps)),
        };
        Ok(Some((block, want_labels.then_some(index))))
    }

    async fn index(&self, meta: &BlockMeta) -> Result<Arc<PostingsIndex>> {
        match self.cache {
            Some(cache) => cache.get_or_fetch(self.store.clone(), meta).await,
            None => fetch_and_parse_postings(self.store.clone(), meta)
                .await
                .map(Arc::new),
        }
    }
}
