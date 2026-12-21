//! In-memory cache for parsed per-block body blooms (the v0.7 full-text
//! skip index).
//!
//! Structurally a sibling of [`crate::postings_cache`]: a byte-budgeted,
//! LRU-evicted, single-flight cache keyed by block UUID. The motivation is
//! the same — blocks are immutable, so once a query has fetched and parsed a
//! block's `body.bloom` sidecar there is no reason to ever fetch it again.
//! The daemon, which serves many queries against a warm block set, is the
//! prime beneficiary; the one-shot CLI passes `None` and takes the direct
//! fetch path in [`crate::body_bloom`].
//!
//! ## Why a separate cache from postings?
//!
//! The two sidecars are unrelated objects with different value types
//! ([`PostingsIndex`](crate::postings_cache::PostingsIndex) vs.
//! [`BodyBloom`]), different access patterns (postings resolve to a
//! fingerprint set; the bloom resolves to a single skip decision), and
//! wildly different sizes (blooms are ~2% of body size — tens to hundreds of
//! KB, vs. postings' "few MB"). Sharing one LRU would let large postings
//! evict cheap blooms and muddy the byte accounting. They get independent
//! budgets instead. The locking / single-flight / eviction machinery is
//! deliberately a near-verbatim copy of `postings_cache` so the two stay
//! easy to read side by side.
//!
//! ## Correctness
//!
//! The cache only ever *accelerates* the body-bloom skip; it never changes
//! its result. A fetch failure, an unparseable sidecar, or a missing bloom
//! all resolve to "keep the block" (scan it) exactly as the direct path
//! does — the bloom's one-sided error means a wrong "keep" only costs a
//! wasted scan, never a lost match.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use hashlink::LinkedHashMap;
use object_store::ObjectStore;
use scry_block::{BlockMeta, BodyBloom};
use tokio::sync::{OnceCell, Semaphore};
use tracing::{debug, warn};
use uuid::Uuid;

use crate::body_bloom::fetch_body_bloom;
use crate::result_cache::ReleaseReport;

/// Default byte budget for the bloom cache: 64 MiB. Blooms run ~2% of body
/// size (tens to hundreds of KB per block at the default 1% FPR), so this
/// holds hundreds of blocks comfortably — far more than postings' 256 MiB
/// needs to for its larger sidecars.
pub const DEFAULT_BUDGET_BYTES: usize = 64 * 1024 * 1024;
/// Maximum distinct bloom sidecars fetched/decoded concurrently.
pub const DEFAULT_MAX_CONCURRENT_FILLS: usize = 8;

/// Bloom cache configuration. Read from env via
/// [`BloomCacheConfig::from_env`] or built directly.
#[derive(Debug, Clone, Copy)]
pub struct BloomCacheConfig {
    /// Byte budget; entries beyond this evict LRU-first. Entries larger
    /// than the entire budget are returned to the caller but not retained.
    pub budget_bytes: usize,
    /// Maximum distinct cold fills executing concurrently.
    pub max_concurrent_fills: usize,
}

impl Default for BloomCacheConfig {
    fn default() -> Self {
        Self {
            budget_bytes: DEFAULT_BUDGET_BYTES,
            max_concurrent_fills: DEFAULT_MAX_CONCURRENT_FILLS,
        }
    }
}

impl BloomCacheConfig {
    /// Build from `SCRY_BLOOM_CACHE_BYTES`. Missing/empty = default.
    pub fn from_env() -> Result<Self> {
        let mut cfg = Self::default();
        if let Ok(v) = std::env::var("SCRY_BLOOM_CACHE_BYTES") {
            let v = v.trim();
            if !v.is_empty() {
                cfg.budget_bytes = v
                    .parse()
                    .with_context(|| format!("SCRY_BLOOM_CACHE_BYTES={v}"))?;
            }
        }
        if let Ok(v) = std::env::var("SCRY_BLOOM_CACHE_MAX_FILLS") {
            let v = v.trim();
            if !v.is_empty() {
                cfg.max_concurrent_fills = v
                    .parse::<usize>()
                    .with_context(|| format!("SCRY_BLOOM_CACHE_MAX_FILLS={v}"))?
                    .max(1);
            }
        }
        Ok(cfg)
    }
}

/// Point-in-time snapshot of cache counters. `delta` is per-query
/// reporting; the gauges (`bytes_in`, `entries`, `budget_bytes`) carry
/// through unchanged.
#[derive(Debug, Clone, Copy, Default)]
pub struct BloomCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    /// Fetches that failed and left the slot empty for a future retry.
    pub fetch_errors: u64,
    /// Total nanoseconds callers spent blocked on bloom resolution: the
    /// object-store fetch + parse for whoever wins the single-flight, and the
    /// wait for everyone who joins it. A cache hit contributes ~0.
    ///
    /// **A sum across concurrent callers, not a wall-clock duration** — blooms
    /// for a candidate set resolve concurrently, so a per-query delta can
    /// exceed the phase containing it. Same caveat as the other deltas here.
    pub fetch_nanos: u64,
    pub bytes_in: usize,
    pub entries: usize,
    pub budget_bytes: usize,
}

impl BloomCacheStats {
    pub fn delta(self, prior: Self) -> Self {
        Self {
            hits: self.hits.saturating_sub(prior.hits),
            misses: self.misses.saturating_sub(prior.misses),
            evictions: self.evictions.saturating_sub(prior.evictions),
            fetch_errors: self.fetch_errors.saturating_sub(prior.fetch_errors),
            fetch_nanos: self.fetch_nanos.saturating_sub(prior.fetch_nanos),
            bytes_in: self.bytes_in,
            entries: self.entries,
            budget_bytes: self.budget_bytes,
        }
    }
}

/// The exact state of a block in the bloom cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BloomCacheResidency {
    /// A slot exists and its single-flight fill has not completed.
    Loading,
    /// A parsed bloom is retained and can provide locality.
    Usable,
    /// A completed slot is retained, but it contains no usable bloom.
    /// This is a cached absence, not usable bloom locality.
    Absent,
    /// No slot is currently retained for this UUID.
    Cold,
}

/// A cached bloom slot. `None` inside the resolved cell means "the block
/// has no usable bloom" (no sidecar, or it failed to parse) — a valid,
/// cacheable answer that means "never skip this block". `Some(bloom)` is a
/// parsed filter. Weighted by the bloom's byte length (a `None` answer is
/// near-free but still occupies a slot).
type SlotValue = Arc<Option<BodyBloom>>;

/// One slot in the LRU. The `cell` is shared with all concurrent resolvers
/// waiting on the same block; `weight` is set once the fetch completes
/// (0 = still loading, eviction-immune).
struct CacheSlot {
    cell: Arc<OnceCell<SlotValue>>,
    weight: Arc<std::sync::atomic::AtomicUsize>,
}

impl CacheSlot {
    fn new_loading() -> Self {
        Self {
            cell: Arc::new(OnceCell::new()),
            weight: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }
}

struct LruState {
    map: LinkedHashMap<Uuid, CacheSlot>,
    bytes_in: usize,
}

/// Body-bloom cache: per-block, byte-budgeted, LRU-evicted, single-flight.
pub struct BloomCache {
    state: Mutex<LruState>,
    budget_bytes: usize,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    fetch_errors: AtomicU64,
    fetch_nanos: AtomicU64,
    fill_permits: Arc<Semaphore>,
}

/// Per-slot weight estimate. A loaded bloom weighs its byte length plus a
/// small fixed overhead for the slot/Arc bookkeeping; an absent bloom
/// (`None`) still costs the overhead so the budget can't be defeated by a
/// flood of blooms-less blocks.
const SLOT_OVERHEAD_BYTES: usize = 64;

fn slot_weight(v: &SlotValue) -> usize {
    SLOT_OVERHEAD_BYTES + v.as_ref().as_ref().map(|b| b.byte_len()).unwrap_or(0)
}

impl BloomCache {
    pub fn new(cfg: BloomCacheConfig) -> Self {
        Self {
            state: Mutex::new(LruState {
                map: LinkedHashMap::new(),
                bytes_in: 0,
            }),
            budget_bytes: cfg.budget_bytes,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            fetch_errors: AtomicU64::new(0),
            fetch_nanos: AtomicU64::new(0),
            fill_permits: Arc::new(Semaphore::new(cfg.max_concurrent_fills.max(1))),
        }
    }

    /// Convenience for the common shape.
    pub fn with_budget_bytes(budget_bytes: usize) -> Self {
        Self::new(BloomCacheConfig {
            budget_bytes,
            ..Default::default()
        })
    }

    /// Inspect a UUID without fetching, awaiting, or refreshing its LRU
    /// position. The mutex is held only for this map lookup.
    pub fn residency(&self, uuid: Uuid) -> BloomCacheResidency {
        let state = self.state.lock().expect("bloom cache mutex poisoned");
        let Some(slot) = state.map.get(&uuid) else {
            return BloomCacheResidency::Cold;
        };
        // Weight zero is the authoritative loading marker. Check it first so
        // the brief interval between cell initialization and accounting is not
        // reported as retained.
        if slot.weight.load(Ordering::Acquire) == 0 {
            return BloomCacheResidency::Loading;
        }
        match slot.cell.get().and_then(|value| value.as_ref().as_ref()) {
            Some(_) => BloomCacheResidency::Usable,
            None => BloomCacheResidency::Absent,
        }
    }

    /// Take a snapshot for telemetry.
    pub fn stats(&self) -> BloomCacheStats {
        let state = self.state.lock().expect("bloom cache mutex poisoned");
        BloomCacheStats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            fetch_errors: self.fetch_errors.load(Ordering::Relaxed),
            fetch_nanos: self.fetch_nanos.load(Ordering::Relaxed),
            bytes_in: state.bytes_in,
            entries: state.map.len(),
            budget_bytes: self.budget_bytes,
        }
    }

    /// Remove every completed slot while preserving zero-weight single-flight
    /// loading slots. Existing `Arc` readers retain their values safely.
    pub fn clear_loaded(&self) -> ReleaseReport {
        self.try_clear_loaded().expect("bloom cache mutex poisoned")
    }

    /// Fallible pressure-path variant which reports a poisoned owner lock rather
    /// than panicking during process-wide reclamation.
    pub fn try_clear_loaded(&self) -> Result<ReleaseReport, &'static str> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "bloom cache mutex poisoned")?;
        let mut report = ReleaseReport::default();
        state.map.retain(|_, slot| {
            let accounted_weight = slot.weight.load(Ordering::Acquire);
            let completed_weight = slot.cell.get().map(slot_weight);
            let Some(weight) = (accounted_weight != 0)
                .then_some(accounted_weight)
                .or(completed_weight)
            else {
                return true;
            };
            report.entries += 1;
            report.bytes = report.bytes.saturating_add(weight);
            false
        });
        state.bytes_in = state.bytes_in.saturating_sub(report.bytes);
        Ok(report)
    }

    /// Decide whether a candidate block can be skipped for a
    /// `body_contains` query, using the cache. Same contract as
    /// [`crate::body_bloom::block_excluded_by_bloom`]: `true` means the
    /// block's bloom authoritatively rules the pattern out (skip it); any
    /// failure to obtain a usable bloom returns `false` (keep + scan).
    ///
    /// Blocks whose `meta.has_body_bloom` is false short-circuit to `false`
    /// without touching the cache — there is nothing to fetch.
    pub async fn block_excluded(
        &self,
        store: Arc<dyn ObjectStore>,
        meta: &BlockMeta,
        pattern: &str,
    ) -> bool {
        if !meta.has_body_bloom {
            return false;
        }
        match self.get_or_fetch(store, meta).await {
            Ok(slot) => match slot.as_ref() {
                Some(bloom) => !bloom.contains_pattern(pattern),
                None => {
                    // Cached "no usable bloom" answer — keep + scan.
                    false
                }
            },
            Err(e) => {
                warn!(block = %meta.uuid, error = %e, "body bloom fetch failed; scanning block");
                false
            }
        }
    }

    /// Core single-flight + LRU logic. Returns the cached slot value:
    /// `Some(bloom)` if the sidecar parsed, `None` if it was missing /
    /// unparseable (cached so we don't re-fetch a known-bad block).
    /// Only transport errors propagate as `Err`.
    pub async fn get_or_fetch(
        &self,
        store: Arc<dyn ObjectStore>,
        meta: &BlockMeta,
    ) -> Result<SlotValue> {
        let uuid = meta.uuid;

        // ── Phase 1: look up or insert the slot under the mutex ─────
        let (cell, weight, was_present) = {
            let mut state = self.state.lock().expect("bloom cache mutex poisoned");
            if state.map.contains_key(&uuid) {
                state.map.to_back(&uuid);
                let slot = state.map.get(&uuid).unwrap();
                (slot.cell.clone(), slot.weight.clone(), true)
            } else {
                let slot = CacheSlot::new_loading();
                let cell = slot.cell.clone();
                let weight = slot.weight.clone();
                state.map.insert(uuid, slot);
                (cell, weight, false)
            }
        };

        if was_present {
            self.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
        }

        // ── Phase 2: initialize (or await existing initialization) ──
        let store_for_fetch = store.clone();
        let meta_for_fetch = meta.clone();
        let permits = self.fill_permits.clone();
        // Timed around `get_or_try_init`, not the fetch: this measures what the
        // caller waited for (own fill, joined fill, or permit wait). A resolved
        // cell returns immediately and contributes ~0. Recorded on both arms —
        // a failed fetch still burned wall time.
        struct LoadingSlotGuard<'a> {
            state: &'a Mutex<LruState>,
            uuid: Uuid,
            cell: &'a Arc<OnceCell<SlotValue>>,
            weight: &'a Arc<AtomicUsize>,
            armed: bool,
        }
        impl Drop for LoadingSlotGuard<'_> {
            fn drop(&mut self) {
                if !self.armed || self.cell.initialized() {
                    return;
                }
                if let Ok(mut state) = self.state.lock() {
                    let is_same_loading = state.map.get(&self.uuid).is_some_and(|slot| {
                        Arc::ptr_eq(&slot.weight, self.weight)
                            && slot.weight.load(Ordering::Relaxed) == 0
                            && Arc::strong_count(self.cell) <= 2
                    });
                    if is_same_loading {
                        state.map.remove(&self.uuid);
                    }
                }
            }
        }

        let mut cancel_guard = LoadingSlotGuard {
            state: &self.state,
            uuid,
            cell: &cell,
            weight: &weight,
            armed: true,
        };
        let fetch_start = std::time::Instant::now();
        let init_result = cell
            .get_or_try_init(|| async move {
                let _permit = permits
                    .acquire_owned()
                    .await
                    .expect("bloom fill semaphore is never closed");
                fetch_body_bloom(store_for_fetch, &meta_for_fetch)
                    .await
                    .map(Arc::new)
            })
            .await;
        cancel_guard.armed = false;
        self.fetch_nanos
            .fetch_add(fetch_start.elapsed().as_nanos() as u64, Ordering::Relaxed);

        let value = match init_result {
            Ok(v) => v.clone(),
            Err(e) => {
                self.fetch_errors.fetch_add(1, Ordering::Relaxed);
                let mut state = self.state.lock().expect("bloom cache mutex poisoned");
                let is_same_loading = state.map.get(&uuid).is_some_and(|slot| {
                    Arc::ptr_eq(&slot.weight, &weight) && slot.weight.load(Ordering::Relaxed) == 0
                });
                if is_same_loading {
                    state.map.remove(&uuid);
                }
                return Err(e);
            }
        };

        // ── Phase 3: account for the load + run eviction ────────────
        if weight.load(Ordering::Acquire) == 0 {
            let new_weight = slot_weight(&value);
            let mut state = self.state.lock().expect("bloom cache mutex poisoned");
            // A pressure clear may have removed this slot after initialization
            // completed but before accounting acquired the mutex.
            let still_retained = state
                .map
                .get(&uuid)
                .is_some_and(|slot| Arc::ptr_eq(&slot.weight, &weight));
            if !still_retained {
                return Ok(value);
            }
            // Swap weight under the cache mutex so a concurrent eviction cannot
            // observe the non-zero weight and subtract it before we add it.
            if weight.swap(new_weight, Ordering::AcqRel) == 0 {
                if new_weight > self.budget_bytes {
                    state.map.remove(&uuid);
                    debug!(
                        block_uuid = %uuid,
                        weight_bytes = new_weight,
                        budget_bytes = self.budget_bytes,
                        "bloom entry exceeds cache budget; returning without caching"
                    );
                } else {
                    state.bytes_in = state.bytes_in.saturating_add(new_weight);
                    self.evict_to_budget(&mut state, /* protect_uuid */ uuid);
                }
            }
        }
        Ok(value)
    }

    /// Pop LRU entries from the head until `bytes_in <= budget_bytes` or we
    /// run out of evictable entries. Loading slots (weight==0) and the
    /// just-inserted entry (`protect_uuid`) are skipped.
    fn evict_to_budget(&self, state: &mut LruState, protect_uuid: Uuid) {
        while state.bytes_in > self.budget_bytes && state.map.len() > 1 {
            let victim_uuid: Option<Uuid> = state.map.iter().find_map(|(uuid, slot)| {
                if *uuid == protect_uuid {
                    return None;
                }
                let w = slot.weight.load(Ordering::Relaxed);
                if w == 0 {
                    return None; // still loading; skip
                }
                Some(*uuid)
            });
            let Some(uuid) = victim_uuid else {
                break;
            };
            if let Some(slot) = state.map.remove(&uuid) {
                let w = slot.weight.load(Ordering::Relaxed);
                state.bytes_in = state.bytes_in.saturating_sub(w);
                self.evictions.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl std::fmt::Debug for BloomCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = self.stats();
        f.debug_struct("BloomCache")
            .field("entries", &s.entries)
            .field("bytes_in", &s.bytes_in)
            .field("budget_bytes", &s.budget_bytes)
            .field("hits", &s.hits)
            .field("misses", &s.misses)
            .field("evictions", &s.evictions)
            .field("fetch_errors", &s.fetch_errors)
            .finish()
    }
}

// ─── Tests ──────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;

    fn bloom_for(bodies: &[&str]) -> SlotValue {
        Arc::new(Some(BodyBloom::build_from_bodies(
            bodies.iter().copied(),
            3,
            0.01,
        )))
    }

    /// Force a slot to a pre-built value via the same phases a real
    /// `get_or_fetch` would, but synchronously and without I/O.
    async fn install(cache: &BloomCache, uuid: Uuid, value: SlotValue) {
        let (cell, weight, was_present) = {
            let mut state = cache.state.lock().unwrap();
            if state.map.contains_key(&uuid) {
                state.map.to_back(&uuid);
                let slot = state.map.get(&uuid).unwrap();
                (slot.cell.clone(), slot.weight.clone(), true)
            } else {
                let slot = CacheSlot::new_loading();
                let cell = slot.cell.clone();
                let weight = slot.weight.clone();
                state.map.insert(uuid, slot);
                (cell, weight, false)
            }
        };
        if was_present {
            cache.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            cache.misses.fetch_add(1, Ordering::Relaxed);
        }
        let _ = cell
            .get_or_try_init(|| async { Ok::<_, anyhow::Error>(value.clone()) })
            .await
            .unwrap();
        let new_weight = slot_weight(&value);
        let prev = weight.swap(new_weight, Ordering::AcqRel);
        if prev == 0 {
            let mut state = cache.state.lock().unwrap();
            if new_weight > cache.budget_bytes {
                state.map.remove(&uuid);
            } else {
                state.bytes_in += new_weight;
                cache.evict_to_budget(&mut state, uuid);
            }
        }
    }

    #[tokio::test]
    async fn cold_then_warm() {
        let cache = BloomCache::with_budget_bytes(64 * 1024 * 1024);
        let uuid = Uuid::new_v4();
        assert_eq!(cache.residency(uuid), BloomCacheResidency::Cold);
        let v = bloom_for(&["connection refused", "timeout waiting"]);
        install(&cache, uuid, v.clone()).await;
        assert_eq!(cache.residency(uuid), BloomCacheResidency::Usable);
        install(&cache, uuid, v.clone()).await;
        install(&cache, uuid, v).await;
        let s = cache.stats();
        assert_eq!(s.misses, 1);
        assert_eq!(s.hits, 2);
        assert_eq!(s.entries, 1);
    }

    #[tokio::test]
    async fn lru_evicts_oldest() {
        let a_val = bloom_for(&["alpha bravo charlie"]);
        let one = slot_weight(&a_val);
        let cache = BloomCache::with_budget_bytes(one + one / 2);
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let c = Uuid::new_v4();
        install(&cache, a, a_val).await;
        install(&cache, b, bloom_for(&["delta echo foxtrot"])).await;
        assert_eq!(cache.stats().entries, 1);
        assert_eq!(cache.stats().evictions, 1);
        install(&cache, c, bloom_for(&["golf hotel india"])).await;
        assert_eq!(cache.stats().entries, 1);
        assert_eq!(cache.stats().evictions, 2);
        let state = cache.state.lock().unwrap();
        assert!(state.map.contains_key(&c));
        assert!(!state.map.contains_key(&a));
        assert!(!state.map.contains_key(&b));
    }

    #[tokio::test]
    async fn oversized_single_entry_is_not_retained() {
        let cache = BloomCache::with_budget_bytes(1);
        install(
            &cache,
            Uuid::new_v4(),
            bloom_for(&["a body long enough to bloom"]),
        )
        .await;
        let state = cache.state.lock().unwrap();
        assert!(state.map.is_empty());
        assert_eq!(state.bytes_in, 0);
    }

    #[tokio::test]
    async fn clear_loaded_preserves_loading_slots_and_active_readers() {
        let cache = BloomCache::with_budget_bytes(1 << 20);
        let loaded_uuid = Uuid::new_v4();
        let loading_uuid = Uuid::new_v4();
        let reader = bloom_for(&["connection refused"]);
        let weight = slot_weight(&reader);
        install(&cache, loaded_uuid, reader.clone()).await;
        cache
            .state
            .lock()
            .unwrap()
            .map
            .insert(loading_uuid, CacheSlot::new_loading());

        assert_eq!(
            cache.clear_loaded(),
            ReleaseReport {
                entries: 1,
                bytes: weight,
            }
        );
        assert!(reader.as_ref().is_some());
        let state = cache.state.lock().unwrap();
        assert!(!state.map.contains_key(&loaded_uuid));
        assert!(state.map.contains_key(&loading_uuid));
        assert_eq!(state.bytes_in, 0);
    }

    #[tokio::test]
    async fn clear_loaded_removes_completed_slot_before_accounting() {
        let cache = BloomCache::with_budget_bytes(1 << 20);
        let uuid = Uuid::new_v4();
        let value = bloom_for(&["completed"]);
        let slot = CacheSlot::new_loading();
        let cell = slot.cell.clone();
        let weight = slot.weight.clone();
        cache.state.lock().unwrap().map.insert(uuid, slot);
        assert!(cell.set(value.clone()).is_ok());

        assert_eq!(
            cache.clear_loaded(),
            ReleaseReport {
                entries: 1,
                bytes: slot_weight(&value),
            }
        );
        assert_eq!(weight.load(Ordering::Relaxed), 0);
        assert!(cache.state.lock().unwrap().map.is_empty());
        assert_eq!(cache.stats().bytes_in, 0);
    }

    #[test]
    fn fill_concurrency_is_configurable_and_never_zero() {
        let one = BloomCache::new(BloomCacheConfig {
            budget_bytes: 1024,
            max_concurrent_fills: 0,
        });
        assert_eq!(one.fill_permits.available_permits(), 1);
        let many = BloomCache::new(BloomCacheConfig {
            budget_bytes: 1024,
            max_concurrent_fills: 3,
        });
        assert_eq!(many.fill_permits.available_permits(), 3);
    }

    #[tokio::test]
    async fn none_value_is_cached_and_weighted() {
        // A block with no usable bloom caches a `None` answer; it still
        // occupies a slot (overhead-weighted) so repeated queries don't
        // re-fetch a known-bad block.
        let cache = BloomCache::with_budget_bytes(64 * 1024);
        let uuid = Uuid::new_v4();
        install(&cache, uuid, Arc::new(None)).await;
        assert_eq!(cache.residency(uuid), BloomCacheResidency::Absent);
        install(&cache, uuid, Arc::new(None)).await;
        let s = cache.stats();
        assert_eq!(s.entries, 1);
        assert_eq!(s.misses, 1);
        assert_eq!(s.hits, 1);
        assert!(s.bytes_in >= SLOT_OVERHEAD_BYTES);
    }

    #[test]
    fn config_from_env() {
        std::env::remove_var("SCRY_BLOOM_CACHE_BYTES");
        let cfg = BloomCacheConfig::from_env().unwrap();
        assert_eq!(cfg.budget_bytes, DEFAULT_BUDGET_BYTES);

        std::env::set_var("SCRY_BLOOM_CACHE_BYTES", "1048576");
        let cfg = BloomCacheConfig::from_env().unwrap();
        assert_eq!(cfg.budget_bytes, 1_048_576);

        std::env::set_var("SCRY_BLOOM_CACHE_BYTES", "not a number");
        assert!(BloomCacheConfig::from_env().is_err());
        std::env::remove_var("SCRY_BLOOM_CACHE_BYTES");
    }
}
