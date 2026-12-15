//! A size-bounded least-recently-used cache whose loads are shared: concurrent gets of a
//! missing key wait on one load.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};

use serde::Serialize;
use tokio::sync::OnceCell;

use crate::errors::Result;

struct CacheEntry<V> {
   value: V,
   size: u64,
   last_used: u64,
}

struct State<V> {
   entries: HashMap<String, CacheEntry<V>>,
   pending: HashMap<String, Arc<OnceCell<V>>>,
   size: u64,
   hits: u64,
   misses: u64,
   tick: u64,
}

/// What a cache holds and how often it answered, since it was made.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CacheStats {
   pub bytes: u64,
   pub hits: u64,
   pub misses: u64,
}

/// Decides whether a newly loaded key is kept.
pub type Admit = Box<dyn Fn(&str) -> bool + Send + Sync>;

/// A least-recently-used cache bounded by total size, used for raw blocks and parsed
/// objects. Values are immutable (they come from immutable objects), so a cached value is
/// valid for as long as it stays cached. A hit only stamps the entry with a counter;
/// eviction, which is rare, sorts by those stamps and drops the oldest in one batch.
///
/// Values are cloned out on every hit, so `V` should be cheap to clone (an `Arc` or
/// `Bytes`).
pub struct LruCache<V> {
   capacity: u64,
   admit: Option<Admit>,
   state: Mutex<State<V>>,
}

/// Ends a load's entry in `pending` when a caller of it is done, also when its future is
/// dropped before that, such as at a deadline. Callers that still wait keep the cell.
struct Pending<'a, V> {
   cache: &'a LruCache<V>,
   key: &'a str,
   cell: &'a Arc<OnceCell<V>>,
}

impl<V> Drop for Pending<'_, V> {
   fn drop(&mut self) {
      let mut state = self.cache.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      let is_ours = state.pending.get(self.key).is_some_and(|pending| Arc::ptr_eq(pending, self.cell));

      // One count is the map's and one is this caller's; more are callers that still wait.
      if is_ours && (self.cell.initialized() || Arc::strong_count(self.cell) <= 2) {
         state.pending.remove(self.key);
      }
   }
}

impl<V: Clone> LruCache<V> {
   /// `capacity` is the most total size to hold, in the same unit as entry sizes.
   pub fn new(capacity: u64) -> LruCache<V> {
      LruCache::with_admit(capacity, None)
   }

   pub fn with_admit(capacity: u64, admit: Option<Admit>) -> LruCache<V> {
      let state = State { entries: HashMap::new(), pending: HashMap::new(), size: 0, hits: 0, misses: 0, tick: 0 };

      LruCache { capacity, admit, state: Mutex::new(state) }
   }

   pub fn size(&self) -> u64 {
      self.lock().size
   }

   pub fn hits(&self) -> u64 {
      self.lock().hits
   }

   pub fn get_stats(&self) -> CacheStats {
      let state = self.lock();

      CacheStats { bytes: state.size, hits: state.hits, misses: state.misses }
   }

   pub fn get(&self, key: &str) -> Option<V> {
      let mut state = self.lock();
      let state = &mut *state;
      let entry = state.entries.get_mut(key)?;

      state.tick += 1;
      entry.last_used = state.tick;
      state.hits += 1;

      Some(entry.value.clone())
   }

   pub fn set(&self, key: &str, value: V, size: u64) {
      let is_admitted = self.admit.as_ref().is_none_or(|admit| admit(key));
      let mut state = self.lock();

      if let Some(existing) = state.entries.remove(key) {
         state.size -= existing.size;
      }

      if size > self.capacity || !is_admitted {
         return;
      }

      state.tick += 1;
      let last_used = state.tick;

      state.entries.insert(key.to_string(), CacheEntry { value, size, last_used });
      state.size += size;

      if state.size > self.capacity {
         self.evict(&mut state);
      }
   }

   /// Get a cached value, or load it once even when many callers ask concurrently. A
   /// caller that finds a load in flight waits for it; if that load fails, a waiter runs
   /// its own `load` rather than sharing the error.
   pub async fn get_or_load<F, Fut>(&self, key: &str, load: F) -> Result<V>
   where
      F: FnOnce() -> Fut,
      Fut: Future<Output = Result<(V, u64)>>,
   {
      if let Some(cached) = self.get(key) {
         return Ok(cached);
      }

      let cell = {
         let mut state = self.lock();

         match state.pending.get(key) {
            Some(cell) => {
               let cell = cell.clone();

               state.hits += 1;
               cell
            }
            None => {
               let cell = Arc::new(OnceCell::new());

               state.misses += 1;
               state.pending.insert(key.to_string(), cell.clone());
               cell
            }
         }
      };

      let _pending = Pending { cache: self, key, cell: &cell };

      cell
         .get_or_try_init(|| async {
            let (value, size) = load().await?;

            self.set(key, value.clone(), size);
            Ok(value)
         })
         .await
         .cloned()
   }

   /// Drop the least recently used entries until the cache is at most 90% full, so
   /// eviction runs rarely rather than on every insert.
   fn evict(&self, state: &mut State<V>) {
      let target = self.capacity as f64 * 0.9;
      let mut oldest_first: Vec<(u64, String)> = state.entries.iter().map(|(key, entry)| (entry.last_used, key.clone())).collect();

      oldest_first.sort_unstable();

      for (_, key) in oldest_first {
         if state.size as f64 <= target {
            return;
         }

         if let Some(entry) = state.entries.remove(&key) {
            state.size -= entry.size;
         }
      }
   }

   fn lock(&self) -> std::sync::MutexGuard<'_, State<V>> {
      self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
   }
}

#[cfg(test)]
mod tests {
   use super::*;
   use std::sync::atomic::{AtomicUsize, Ordering};

   #[test]
   fn evicts_least_recently_used_to_ninety_percent() {
      let cache: LruCache<u32> = LruCache::new(10);

      cache.set("a", 1, 4);
      cache.set("b", 2, 4);
      assert_eq!(cache.get("a"), Some(1));
      cache.set("c", 3, 4);

      assert_eq!(cache.get("b"), None);
      assert_eq!(cache.get("a"), Some(1));
      assert_eq!(cache.get("c"), Some(3));
      assert_eq!(cache.size(), 8);

      cache.set("huge", 4, 11);
      assert_eq!(cache.get("huge"), None);
   }

   #[test]
   fn honors_admission() {
      let cache: LruCache<u32> = LruCache::with_admit(10, Some(Box::new(|key: &str| key != "no")));

      cache.set("no", 1, 1);
      cache.set("yes", 2, 1);
      assert_eq!(cache.get("no"), None);
      assert_eq!(cache.get("yes"), Some(2));
   }

   #[tokio::test]
   async fn a_dropped_load_leaves_nothing_and_a_waiting_caller_loads() {
      let cache: LruCache<u32> = LruCache::new(100);
      let never = || std::future::pending::<Result<(u32, u64)>>();

      assert!(tokio::time::timeout(std::time::Duration::from_millis(1), cache.get_or_load("k", never)).await.is_err());
      assert!(cache.lock().pending.is_empty());

      let first = tokio::time::timeout(std::time::Duration::from_millis(5), cache.get_or_load("k", never));
      let (first, second) = tokio::join!(first, cache.get_or_load("k", || async { Ok((7, 1)) }));

      assert!(first.is_err());
      assert_eq!(second.unwrap(), 7);
      assert!(cache.lock().pending.is_empty());
   }

   #[tokio::test]
   async fn loads_once_for_concurrent_callers() {
      let cache: LruCache<u32> = LruCache::new(100);
      let loads = AtomicUsize::new(0);

      let load = || async {
         loads.fetch_add(1, Ordering::SeqCst);
         tokio::task::yield_now().await;
         Ok((7, 1))
      };

      let results = futures::future::join_all((0..4).map(|_| cache.get_or_load("k", load))).await;

      assert!(results.iter().all(|result| matches!(result, Ok(7))));
      assert_eq!(loads.load(Ordering::SeqCst), 1);
      assert_eq!(cache.get_stats(), CacheStats { bytes: 1, hits: 3, misses: 1 });
   }
}
