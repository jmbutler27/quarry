//! How much each index is being queried, for the caches one worker shares across many
//! indexes (docs/query.md#sharing-one-worker-across-many-indexes). Each index keeps a
//! count of queries whose weight halves every half-life, so it follows recent traffic:
//! the in-process cache and the local replica ask it which indexes deserve room.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::build::log::get_key_index;
use crate::clock::{Clock, SystemClock};

/// Ten minutes, long enough to ride out a lull, short enough to follow a shift.
pub const DEFAULT_HALF_LIFE_MILLIS: f64 = 10.0 * 60.0 * 1000.0;

#[derive(Clone, Copy)]
struct Count {
   weight: f64,
   at: i64,
}

#[derive(Default)]
struct State {
   counts: HashMap<String, Count>,
   /// The `hot_count` heaviest indexes as of the last query, kept so a check is a lookup.
   hot: HashSet<String>,
}

pub struct IndexHeat {
   clock: Arc<dyn Clock>,
   half_life_millis: f64,
   hot_count: usize,
   state: Mutex<State>,
}

impl IndexHeat {
   /// `hot_count` is how many of the most queried indexes count as hot.
   pub fn new(hot_count: usize) -> IndexHeat {
      IndexHeat::with_clock(hot_count, DEFAULT_HALF_LIFE_MILLIS, Arc::new(SystemClock))
   }

   pub fn with_clock(hot_count: usize, half_life_millis: f64, clock: Arc<dyn Clock>) -> IndexHeat {
      IndexHeat { clock, half_life_millis, hot_count, state: Mutex::new(State::default()) }
   }

   fn lock(&self) -> MutexGuard<'_, State> {
      self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
   }

   fn decay(&self, count: Count, now: i64) -> f64 {
      count.weight * 0.5f64.powf((now - count.at).max(0) as f64 / self.half_life_millis)
   }

   /// Count one query of an index.
   pub fn record(&self, index: &str) {
      let now = self.clock.now();
      let mut state = self.lock();
      let weight = match state.counts.get_mut(index) {
         Some(count) => {
            *count = Count { weight: self.decay(*count, now) + 1.0, at: now };
            count.weight
         }
         None => {
            state.counts.insert(index.to_string(), Count { weight: 1.0, at: now });
            1.0
         }
      };

      if state.hot.contains(index) {
         return;
      }
      if state.hot.len() < self.hot_count {
         state.hot.insert(index.to_string());
         return;
      }

      // Decay is the same for every index, so the ranking changes only when this index
      // passes the lightest hot one.
      let lightest =
         state.hot.iter().filter_map(|name| state.counts.get(name)).map(|count| self.decay(*count, now)).fold(f64::INFINITY, f64::min);

      if weight <= lightest {
         return;
      }

      let mut ranked: Vec<(f64, &String)> = state.counts.iter().map(|(name, count)| (self.decay(*count, now), name)).collect();

      ranked.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(b.1)));

      let hot = ranked.into_iter().take(self.hot_count).map(|(_, name)| name.clone()).collect();

      state.hot = hot;
   }

   /// Start an index's count again from zero.
   pub fn forget(&self, index: &str) {
      let mut state = self.lock();

      state.counts.remove(index);
      state.hot.remove(index);
   }

   /// The index's decayed query count now.
   pub fn get_weight(&self, index: &str) -> f64 {
      let now = self.clock.now();

      self.lock().counts.get(index).map_or(0.0, |count| self.decay(*count, now))
   }

   /// When the index was last queried, in milliseconds since the Unix epoch, or `None` when
   /// it never was.
   pub fn get_last_query(&self, index: &str) -> Option<i64> {
      self.lock().counts.get(index).map(|count| count.at)
   }

   pub fn is_hot(&self, index: &str) -> bool {
      self.lock().hot.contains(index)
   }

   /// The query count of a key's index; keys outside any index weigh the most, since every
   /// query needs them.
   pub fn get_key_weight(&self, key: &str) -> f64 {
      get_key_index(key).map_or(f64::INFINITY, |index| self.get_weight(index))
   }

   /// Whether a key is worth keeping in a shared cache: keys outside any index always are,
   /// and an index's keys are while the index is hot.
   pub fn is_key_hot(&self, key: &str) -> bool {
      get_key_index(key).is_none_or(|index| self.is_hot(index))
   }
}

#[cfg(test)]
mod tests {
   use super::*;
   use crate::testing::fixed_clock::FixedClock;

   #[test]
   fn finds_the_index_of_a_key() {
      assert_eq!(get_key_index("indexes/e/segments/s1/meta.bin"), Some("e"));
      assert_eq!(get_key_index("indexes/e"), None);
      assert_eq!(get_key_index("changes/e/commits/x.json"), None);
   }

   #[test]
   fn keeps_the_most_queried_indexes_hot_as_traffic_shifts() {
      let clock = Arc::new(FixedClock::new(0));
      let heat = IndexHeat::with_clock(2, 1000.0, clock.clone());

      for index in ["a", "a", "a", "b", "b", "c"] {
         heat.record(index);
      }
      assert!(heat.is_hot("a") && heat.is_hot("b") && !heat.is_hot("c"));
      assert!(heat.is_key_hot("indexes/a/x") && !heat.is_key_hot("indexes/c/x") && heat.is_key_hot("shared/x"));

      // Two half-lives later, a's three queries weigh 0.75; c's two new ones beat it.
      clock.set(2000);
      heat.record("c");
      heat.record("c");
      assert!((heat.get_weight("a") - 0.75).abs() < 1e-9);
      assert!(heat.is_hot("c") && heat.is_hot("a") && !heat.is_hot("b"));

      assert_eq!((heat.get_last_query("c"), heat.get_last_query("d")), (Some(2000), None));
      heat.forget("c");
      assert_eq!((heat.get_weight("c"), heat.get_last_query("c"), heat.is_hot("c")), (0.0, None, false));
   }
}
