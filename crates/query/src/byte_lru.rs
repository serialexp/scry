//! A least-recently-used cache bounded by the size of its values, where
//! concurrent requests for a missing value share one load.

use std::future::Future;
use std::hash::Hash;
use std::sync::{Arc, Mutex, MutexGuard};

use hashlink::LinkedHashMap;
use tokio::sync::OnceCell;

type Cell<V> = Arc<OnceCell<Loaded<V>>>;

struct Loaded<V> {
    value: Arc<V>,
    bytes: usize,
}

struct Slot<V> {
    cell: Cell<V>,
    /// Whether the value's size is part of [`State::bytes`]. A slot that is
    /// still loading is not, and is never evicted.
    counted: bool,
}

struct State<K, V> {
    /// Least recently used first.
    slots: LinkedHashMap<K, Slot<V>>,
    bytes: usize,
}

pub(crate) struct ByteLru<K, V> {
    state: Mutex<State<K, V>>,
    budget: usize,
}

impl<K: Hash + Eq + Clone, V> ByteLru<K, V> {
    pub fn new(budget: usize) -> Self {
        Self {
            state: Mutex::new(State {
                slots: LinkedHashMap::new(),
                bytes: 0,
            }),
            budget,
        }
    }

    fn state(&self) -> MutexGuard<'_, State<K, V>> {
        // Every critical section leaves the state consistent, so a panic
        // elsewhere in one of them does not make it unusable.
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The value, if it has been loaded.
    pub fn get(&self, key: &K) -> Option<Arc<V>> {
        let mut state = self.state();
        let slot = state.slots.to_back(key)?;
        Some(slot.cell.get()?.value.clone())
    }

    /// The value, from `load` if no other caller has loaded it or is loading
    /// it. `load` returns the value and its size. A failure is not kept.
    pub async fn get_or_load<E>(
        &self,
        key: K,
        load: impl Future<Output = Result<(V, usize), E>>,
    ) -> Result<Arc<V>, E> {
        let cell = {
            let mut state = self.state();
            match state.slots.to_back(&key) {
                Some(slot) => slot.cell.clone(),
                None => {
                    let cell = Cell::default();
                    let slot = Slot {
                        cell: cell.clone(),
                        counted: false,
                    };
                    state.slots.insert(key.clone(), slot);
                    cell
                }
            }
        };
        // Also covers this future being dropped while it waits.
        let _forget = ForgetUnloaded {
            cache: self,
            key: &key,
            cell: &cell,
        };
        let value = cell
            .get_or_try_init(|| async {
                let (value, bytes) = load.await?;
                Ok(Loaded {
                    value: Arc::new(value),
                    bytes,
                })
            })
            .await?
            .value
            .clone();
        self.count(&key, &cell);
        Ok(value)
    }

    /// Store a value that was loaded some other way.
    pub fn insert(&self, key: K, value: Arc<V>, bytes: usize) {
        let cell = Arc::new(OnceCell::new_with(Some(Loaded { value, bytes })));
        {
            let mut state = self.state();
            let slot = Slot {
                cell: cell.clone(),
                counted: false,
            };
            if let Some(old) = state.slots.insert(key.clone(), slot) {
                state.bytes -= old.counted_bytes();
            }
        }
        self.count(&key, &cell);
    }

    /// Add a loaded slot to the total, once, and evict down to the budget.
    fn count(&self, key: &K, cell: &Cell<V>) {
        let mut state = self.state();
        let Some(slot) = state.slots.get_mut(key) else {
            return;
        };
        if slot.counted || !Arc::ptr_eq(&slot.cell, cell) {
            return;
        }
        slot.counted = true;
        state.bytes += slot.counted_bytes();
        while state.bytes > self.budget {
            let oldest = state
                .slots
                .iter()
                .find(|(_, slot)| slot.counted)
                .map(|(key, _)| key.clone());
            let Some(evicted) = oldest.and_then(|key| state.slots.remove(&key)) else {
                break;
            };
            state.bytes -= evicted.counted_bytes();
        }
    }

    /// Drop every loaded value, returning how many there were and their size.
    pub fn clear(&self) -> (usize, usize) {
        let mut state = self.state();
        let before = state.slots.len();
        state.slots.retain(|_, slot| !slot.counted);
        let entries = before - state.slots.len();
        (entries, std::mem::take(&mut state.bytes))
    }

    /// The number of values held or being loaded, and the size of those held.
    pub fn usage(&self) -> (usize, usize) {
        let state = self.state();
        (state.slots.len(), state.bytes)
    }
}

impl<V> Slot<V> {
    fn counted_bytes(&self) -> usize {
        match self.cell.get() {
            Some(loaded) if self.counted => loaded.bytes,
            _ => 0,
        }
    }
}

/// Removes a slot whose load failed or was abandoned, unless another caller
/// is still waiting on it and may load it yet.
struct ForgetUnloaded<'a, K: Hash + Eq + Clone, V> {
    cache: &'a ByteLru<K, V>,
    key: &'a K,
    cell: &'a Cell<V>,
}

impl<K: Hash + Eq + Clone, V> Drop for ForgetUnloaded<'_, K, V> {
    fn drop(&mut self) {
        if self.cell.initialized() {
            return;
        }
        let mut state = self.cache.state();
        // One reference is the slot's and one is this caller's.
        let abandoned = state
            .slots
            .get(self.key)
            .is_some_and(|slot| Arc::ptr_eq(&slot.cell, self.cell))
            && Arc::strong_count(self.cell) == 2;
        if abandoned {
            state.slots.remove(self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn load(cache: &ByteLru<u32, u32>, key: u32, bytes: usize) -> Arc<u32> {
        cache
            .get_or_load(key, async { Ok::<_, ()>((key * 10, bytes)) })
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn evicts_the_least_recently_used_down_to_its_budget() {
        let cache = ByteLru::new(100);
        load(&cache, 1, 40).await;
        load(&cache, 2, 40).await;
        assert_eq!(cache.get(&1).as_deref(), Some(&10));
        load(&cache, 3, 40).await;
        assert_eq!(cache.get(&2), None);
        assert!(cache.get(&1).is_some() && cache.get(&3).is_some());
        assert_eq!(cache.usage(), (2, 80));

        // Larger than the whole budget: returned, not kept.
        assert_eq!(*load(&cache, 4, 101).await, 40);
        assert_eq!(cache.usage(), (0, 0));
    }

    #[tokio::test]
    async fn replacing_and_clearing_keep_the_total_right() {
        let cache = ByteLru::new(100);
        cache.insert(1, Arc::new(1), 30);
        cache.insert(1, Arc::new(2), 50);
        assert_eq!(cache.usage(), (1, 50));
        assert_eq!(cache.get(&1).as_deref(), Some(&2));
        assert_eq!(cache.clear(), (1, 50));
        assert_eq!(cache.usage(), (0, 0));
    }

    #[tokio::test]
    async fn concurrent_callers_share_one_load_and_a_failure_is_not_kept() {
        let cache = ByteLru::<u32, u32>::new(100);
        let loads = AtomicUsize::new(0);
        let attempt = |result: Result<(u32, usize), ()>| {
            let loads = &loads;
            cache.get_or_load(1, async move {
                loads.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
                result
            })
        };
        assert!(attempt(Err(())).await.is_err());
        assert_eq!(cache.usage(), (0, 0));

        let (a, b) = tokio::join!(attempt(Ok((7, 10))), attempt(Ok((8, 10))));
        assert_eq!((*a.unwrap(), *b.unwrap()), (7, 7));
        assert_eq!(loads.load(Ordering::Relaxed), 2);
        assert_eq!(cache.usage(), (1, 10));
    }

    #[tokio::test]
    async fn an_abandoned_load_leaves_nothing_behind() {
        let cache = ByteLru::<u32, u32>::new(100);
        {
            let mut waiting =
                Box::pin(cache.get_or_load(1, std::future::pending::<Result<(u32, usize), ()>>()));
            assert!(futures::poll!(&mut waiting).is_pending());
            assert_eq!(cache.usage(), (1, 0));
        }
        assert_eq!(cache.usage(), (0, 0));
    }
}
