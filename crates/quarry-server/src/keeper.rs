//! Decides which indexes the server keeps whole on local disk, copies their new epochs, and
//! tells the engine when an epoch is local (docs/server.md#indexes-on-local-disk).
//!
//! An index is kept because the host chose it, or because enough recent searches used it.
//! The replica removes the copies of the index searched longest ago when it needs room, and
//! that index must then earn its copies again, from zero: with more busy indexes than disk,
//! its old count would copy it back at once, and the server would do nothing but copy.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use futures::stream::{self, StreamExt};
use quarry::cache::index_heat::IndexHeat;
use quarry::cache::warm_objects::WarmObjects;
use quarry::engine::Engine;
use quarry::errors::{QuarryError, Result};
use quarry::servers::status::HeldIndex;
use quarry::storage::replica_store::{CopyReason, ReplicaStore};
use serde::Serialize;
use tokio::sync::Notify;
use tokio::time::Instant;

/// How often the keeper looks at its copies, and the least time between two refreshes of an
/// index. The engine lists a log at most once per refresh interval of its index.
const STEP: Duration = Duration::from_secs(1);
const MIN_REFRESH: Duration = Duration::from_secs(5);

/// An index that nobody searches is refreshed less and less often, up to this, because each
/// refresh of each kept index is a storage request. Its next search refreshes it too.
const MAX_REFRESH: Duration = Duration::from_secs(600);
const IDLE_SHARE: u32 = 10;

/// How long a copy waits before its missing objects are asked for again.
const ASK_AGAIN: Duration = Duration::from_secs(30);

/// How long an index that its searches chose can stay without a search before its copy is
/// given up, when the copy never became whole.
const GIVE_UP: Duration = Duration::from_secs(600);

const REFRESHES_IN_FLIGHT: usize = 16;

/// How often the keeper looks whether it is told what to start with.
const START_POLL: Duration = Duration::from_millis(100);

/// How long the copies of the start list wait for the objects of one of its indexes.
const MAX_START_WAIT: Duration = Duration::from_secs(30);

type Objects = Vec<(String, Option<u64>)>;

/// Which of an index's objects the server keeps, and whether they are pinned.
#[derive(Clone, Copy)]
struct Choice {
   objects: WarmObjects,
   is_pinned: bool,
}

/// An epoch whose objects are being copied.
struct Target {
   epoch: u64,
   objects: Objects,
   asked_at: Instant,
}

impl Target {
   fn count_bytes(&self) -> u64 {
      self.objects.iter().filter_map(|(_, bytes)| *bytes).sum()
   }
}

struct Kept {
   /// The order in which indexes were chosen, which is the order in which their new epochs
   /// are looked for.
   rank: u64,
   objects: WarmObjects,
   is_pinned: bool,
   local: Option<u64>,
   target: Option<Target>,
   refresh_at: Instant,
   last_search: Instant,
   error: Option<RefreshError>,

   /// Whether the newest epoch is larger than the disk that the index could have. Then it is
   /// not copied at all: it would displace every other index, and never be whole.
   is_too_large: bool,
}

/// What a refresh of an index came to.
enum Refreshed {
   Nothing,

   /// The epoch has this many objects, and the missing ones are asked for.
   Asked(usize),
   TooLarge {
      needed: u64,
      room: u64,
   },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RefreshError {
   NotFound,

   /// The index cannot be read, and to try again changes nothing.
   Unusable,
   Other,
}

impl From<&QuarryError> for RefreshError {
   fn from(err: &QuarryError) -> RefreshError {
      match err {
         QuarryError::NotFound(_) => RefreshError::NotFound,
         QuarryError::CorruptData(_) | QuarryError::InvalidRequest(_) => RefreshError::Unusable,
         _ => RefreshError::Other,
      }
   }
}

#[derive(Default)]
struct State {
   kept: HashMap<String, Kept>,
   chosen: u64,

   /// The indexes of the warm list that the server could not hold, and why.
   refused: HashMap<String, Refusal>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refusal {
   Missing,
   TooLarge,
   Other,
}

impl State {
   fn choose(&mut self, index: &str, objects: WarmObjects, is_pinned: bool) -> Option<Choice> {
      let now = Instant::now();

      self.chosen += 1;

      let rank = self.chosen;
      let previous = self.kept.get(index).map(|kept| Choice { objects: kept.objects, is_pinned: kept.is_pinned });
      let kept = self.kept.entry(index.to_string()).or_insert_with(|| Kept {
         rank,
         objects,
         is_pinned,
         local: None,
         target: None,
         refresh_at: now,
         last_search: now,
         error: None,
         is_too_large: false,
      });

      kept.objects = objects;
      kept.is_pinned = is_pinned;
      kept.refresh_at = now;
      previous
   }
}

/// What the server reports of one kept index.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IndexStats {
   pub index: String,
   pub is_pinned: bool,

   /// The epoch that is whole on local disk, and the one being copied.
   pub local_epoch: Option<u64>,
   pub copying_epoch: Option<u64>,

   /// The epoch that searches read last, and the newest known.
   pub served_epoch: Option<u64>,
   pub newest_epoch: Option<u64>,
   pub has_error: bool,
   pub is_too_large: bool,
}

/// An index that could not be warmed, and why.
#[derive(Debug)]
pub struct WarmFailure {
   pub index: String,
   pub error: QuarryError,
}

/// An index that the host wants held, with which of its objects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Wanted {
   pub index: String,
   pub objects: WarmObjects,
}

pub struct Keeper {
   engine: Arc<Engine>,
   replica: Arc<ReplicaStore>,
   objects: WarmObjects,
   min_queries: f64,

   /// Searches of each index that is not kept, since it was last kept.
   searches: IndexHeat,

   /// The indexes to hold from the start, or `None` until they are known.
   start_list: Mutex<Option<Vec<Wanted>>>,
   state: Mutex<State>,
   wake: Notify,
}

impl Keeper {
   /// The keeper copies nothing until it is told what to start with.
   pub fn new(engine: Arc<Engine>, replica: Arc<ReplicaStore>, objects: WarmObjects, min_queries: f64) -> Keeper {
      Keeper {
         engine,
         replica,
         objects,
         min_queries,
         searches: IndexHeat::new(0),
         start_list: Mutex::new(None),
         state: Mutex::new(State::default()),
         wake: Notify::new(),
      }
   }

   /// Hold these indexes from the start, most wanted first. They are pinned.
   pub fn start_with(&self, wanted: Vec<Wanted>) {
      for Wanted { index, objects } in &wanted {
         self.choose(index, *objects, true);
      }

      *self.start_list.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(wanted);
   }

   /// The names of the indexes to hold from the start, or `None` until they are known.
   pub fn get_start_list(&self) -> Option<Vec<String>> {
      let start_list = self.start_list.lock().unwrap_or_else(|poisoned| poisoned.into_inner());

      start_list.as_ref().map(|wanted| wanted.iter().map(|wanted| wanted.index.clone()).collect())
   }

   /// Hold these indexes in place of `previous`, most wanted first. What is wanted no more
   /// keeps its copies until another index needs the room.
   pub async fn follow(&self, wanted: &[Wanted], previous: &[Wanted]) {
      for Wanted { index, .. } in previous.iter().filter(|before| !wanted.iter().any(|now| now.index == before.index)) {
         self.unpin(index);
      }

      // Also those that could not be held before, such as one that did not exist yet.
      let is_kept =
         |wanted: &Wanted| self.lock().kept.get(&wanted.index).is_some_and(|kept| kept.is_pinned && kept.objects == wanted.objects);
      let missing: Vec<&Wanted> = wanted.iter().filter(|wanted| !is_kept(wanted)).collect();

      for objects in [WarmObjects::All, WarmObjects::Vectors] {
         let indexes: Vec<String> = missing.iter().filter(|wanted| wanted.objects == objects).map(|wanted| wanted.index.clone()).collect();

         let failures = self.warm(&indexes, Some(objects), true).await.1;
         let mut state = self.lock();

         for index in &indexes {
            state.refused.remove(index);
         }

         for failure in failures {
            let refusal = match failure.error {
               QuarryError::NotFound(_) => Refusal::Missing,
               QuarryError::InvalidRequest(_) => Refusal::TooLarge,
               _ => Refusal::Other,
            };

            eprintln!("cannot hold {} of the warm list: {}", failure.index, failure.error);
            state.refused.insert(failure.index, refusal);
         }
      }
   }

   fn lock(&self) -> MutexGuard<'_, State> {
      self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
   }

   /// Keep an index. Returns what it was kept with before, when it was.
   fn choose(&self, index: &str, objects: WarmObjects, is_pinned: bool) -> Option<Choice> {
      self.lock().choose(index, objects, is_pinned)
   }

   /// Count a search of an index. Enough recent ones make the server keep it.
   pub fn record_search(&self, index: &str) {
      let now = Instant::now();

      {
         let mut state = self.lock();

         if let Some(kept) = state.kept.get_mut(index) {
            let newest = self.engine.get_served_epoch(index).map(|epochs| epochs.newest);

            kept.last_search = now;

            let asked = kept.local.max(kept.target.as_ref().map(|target| target.epoch));

            if asked.is_some() && newest > asked && kept.refresh_at > now {
               kept.refresh_at = now;
               self.wake.notify_one();
            }
            return;
         }
      }

      self.searches.record(index);

      if self.searches.get_weight(index) < self.min_queries {
         return;
      }

      let mut state = self.lock();

      // A request to warm the index can have come meanwhile, and its choice stands.
      if !state.kept.contains_key(index) {
         state.choose(index, self.objects, false);
         self.wake.notify_one();
      }
   }

   /// Keep these indexes, most wanted first. Returns how many objects the copies hold, and
   /// the indexes that could not be read, which are not kept.
   pub async fn warm(&self, indexes: &[String], objects: Option<WarmObjects>, is_pinned: bool) -> (usize, Vec<WarmFailure>) {
      let objects = objects.unwrap_or(self.objects);
      let mut named = HashSet::new();
      let indexes: Vec<&String> = indexes.iter().filter(|index| named.insert(index.as_str())).collect();

      if objects == WarmObjects::None {
         indexes.iter().for_each(|index| self.release(index));
         return (0, Vec::new());
      }

      let chosen: Vec<(String, Option<Choice>)> =
         indexes.iter().map(|index| (index.to_string(), self.choose(index, objects, is_pinned))).collect();
      let refreshes: Vec<(String, Option<Choice>, Result<Refreshed>)> = stream::iter(chosen)
         .map(|(index, previous)| async move {
            let refreshed = self.refresh(&index, true).await;

            (index, previous, refreshed)
         })
         .buffered(REFRESHES_IN_FLIGHT)
         .collect()
         .await;
      let mut queued = 0;
      let mut failures = Vec::new();

      for (index, previous, refreshed) in refreshes {
         let error = match refreshed {
            Ok(Refreshed::Asked(count)) => {
               queued += count;
               continue;
            }
            Ok(Refreshed::Nothing) => continue,
            Ok(Refreshed::TooLarge { needed, room }) => {
               QuarryError::InvalidRequest(format!("the index needs {needed} bytes of disk, and can have {room}"))
            }
            Err(error) => error,
         };

         // A fault of storage must not cost an index the good copies that it had before.
         match previous.filter(|_| !matches!(error, QuarryError::NotFound(_))) {
            Some(Choice { objects, is_pinned }) => {
               self.choose(&index, objects, is_pinned);
            }
            None => self.release(&index),
         }
         failures.push(WarmFailure { index, error });
      }

      (queued, failures)
   }

   /// Let other indexes take the room of one. It reads no storage, so a fault there leaves no
   /// pin behind.
   fn unpin(&self, index: &str) {
      let mut state = self.lock();
      let is_local = state.kept.get(index).is_some_and(|kept| kept.local.is_some());

      if !is_local {
         drop(state);
         self.release(index);
         return;
      }

      if let Some(kept) = state.kept.get_mut(index) {
         kept.is_pinned = false;
         self.replica.unpin_index(index);
      }
   }

   /// Keep an index no more, and remove its copies.
   fn release(&self, index: &str) {
      let mut state = self.lock();

      state.kept.remove(index);
      self.engine.set_local_epoch(index, None);
      self.replica.retain_index(index, &HashSet::new());
      self.searches.forget(index);
   }

   /// Find an index's newest epoch, and start to copy it when it is not local and no copy of
   /// it runs. With `is_forced`, also then, for a change of the objects to keep or of the pin.
   /// A newer epoch takes the place of one whose copy is not done: the copies that both have
   /// stay, and garbage collection can have deleted the rest.
   async fn refresh(&self, index: &str, is_forced: bool) -> Result<Refreshed> {
      self.apply(index, self.find_target(index, is_forced).await, is_forced)
   }

   /// Start the copies that a look for a newer epoch found to be needed. When `is_forced`
   /// asks for more than fits, the copies that the index has stay for now. They go at the next
   /// regular look when its newest epoch is what does not fit.
   fn apply(&self, index: &str, found: Result<Option<Target>>, is_forced: bool) -> Result<Refreshed> {
      let now = Instant::now();
      let mut state = self.lock();
      let Some(kept) = state.kept.get_mut(index) else {
         return found.map(|_| Refreshed::Nothing);
      };
      let idle = now.duration_since(kept.last_search);

      kept.refresh_at = now + (idle / IDLE_SHARE).clamp(MIN_REFRESH, MAX_REFRESH);
      kept.error = found.as_ref().err().map(RefreshError::from);

      if self.engine.is_deleted(index) {
         self.drop_copies(index, kept);
      }

      let Some(target) = found? else {
         return Ok(Refreshed::Nothing);
      };
      let count = target.objects.len();

      if let Some((needed, room)) = self.find_excess(index, &target) {
         if !is_forced || (kept.local.is_none() && kept.target.is_none()) {
            self.give_up_copies(index, kept);
         }
         return Ok(Refreshed::TooLarge { needed, room });
      }

      // With no local epoch, nothing else needs what only the last target named.
      if kept.target.is_some() && kept.local.is_none() {
         self.retain(index, &target);
      }

      self.ask(kept, &target.objects);
      kept.is_too_large = false;
      kept.target = Some(target);
      Ok(Refreshed::Asked(count))
   }

   /// The bytes that an epoch needs and those that its index could have, when it needs more.
   fn find_excess(&self, index: &str, target: &Target) -> Option<(u64, u64)> {
      let needed = target.count_bytes();
      let room = self.replica.get_room(index);

      (needed > room).then_some((needed, room))
   }

   /// Serve an index that is too large from storage, and leave its disk to others. It stays
   /// kept, so that a smaller epoch is found.
   fn give_up_copies(&self, index: &str, kept: &mut Kept) {
      if !kept.is_too_large {
         eprintln!("{index} is larger than the disk that it can have; its searches read storage");
      }

      self.drop_copies(index, kept);
      kept.is_too_large = true;
   }

   fn drop_copies(&self, index: &str, kept: &mut Kept) {
      self.engine.set_local_epoch(index, None);
      self.replica.retain_index(index, &HashSet::new());
      kept.local = None;
      kept.target = None;
   }

   /// The newest epoch of an index and the objects of it to keep, or `None` when nothing
   /// needs a copy.
   async fn find_target(&self, index: &str, is_forced: bool) -> Result<Option<Target>> {
      let newest = self.engine.find_newest_epoch(index).await?;
      let is_asked = self
         .lock()
         .kept
         .get(index)
         .is_some_and(|kept| kept.local == Some(newest) || kept.target.as_ref().is_some_and(|target| target.epoch == newest));

      if is_asked && !is_forced {
         return Ok(None);
      }

      let mut objects = self.engine.list_epoch_objects(index, newest).await?;
      let roles = self.lock().kept.get(index).and_then(|kept| kept.objects.list_roles());

      // Small objects first, since every search reads them, and then by how often searches
      // read the rest.
      objects.retain(|object| roles.is_none_or(|roles| roles.contains(&object.role)));
      objects.sort_by_key(|object| object.role);

      let objects = objects.into_iter().map(|object| (object.key, object.bytes)).collect();

      Ok(Some(Target { epoch: newest, objects, asked_at: Instant::now() }))
   }

   /// Copy the indexes of the start list, the most wanted last: the files written last are
   /// those that the page cache still holds when the server becomes ready. When not all of
   /// them fit on the disk, the most wanted have the room.
   async fn copy_start_list(&self) {
      let found: Vec<(String, Result<Option<Target>>)> = stream::iter(self.get_start_list().unwrap_or_default())
         .map(|index| async move {
            let found = tokio::time::timeout(MAX_START_WAIT, self.find_target(&index, false)).await;

            (index, found.unwrap_or_else(|_| Err(QuarryError::Other("storage did not answer in time".to_string()))))
         })
         .buffered(REFRESHES_IN_FLIGHT)
         .collect()
         .await;
      let mut taken = 0;
      let (fitting, rest): (Vec<_>, Vec<_>) = found.into_iter().partition(|(index, found)| {
         let needed = found.as_ref().ok().and_then(Option::as_ref).map_or(0, Target::count_bytes);
         let is_fitting = taken + needed <= self.replica.get_room(index);

         taken += if is_fitting { needed } else { 0 };
         is_fitting
      });

      // The rest come after the others have their room, and so are found to be too large.
      for (index, found) in fitting.into_iter().rev().chain(rest) {
         if let Err(err) = self.apply(&index, found, false) {
            eprintln!("cannot copy {index}: {err}");
         }
      }
   }

   fn ask(&self, kept: &Kept, objects: &[(String, Option<u64>)]) {
      let reason = match (kept.local, kept.is_pinned) {
         (Some(_), _) => CopyReason::NewEpoch,
         (None, true) => CopyReason::Chosen,
         (None, false) => CopyReason::Queried,
      };

      self.replica.copy_index(objects, reason, kept.is_pinned);
   }

   /// Do what is due once.
   pub async fn step(&self) {
      self.forget_evicted();
      self.refresh_due().await;
      self.finish_copies();
   }

   /// Forget the indexes that lost their copies to make room.
   fn forget_evicted(&self) {
      for index in self.replica.take_evicted() {
         let is_unpinned = self.lock().kept.get(&index).is_none_or(|kept| !kept.is_pinned);

         if is_unpinned {
            self.release(&index);
         }
      }
   }

   /// Look for new epochs of the indexes that are due.
   async fn refresh_due(&self) {
      stream::iter(self.list_due())
         .map(|index| async move {
            if let Err(err) = self.refresh(&index, false).await {
               eprintln!("cannot refresh {index}: {err}");
            }
         })
         .buffered(REFRESHES_IN_FLIGHT)
         .collect::<Vec<()>>()
         .await;
   }

   /// The kept indexes to refresh now, in the order that they were chosen.
   fn list_due(&self) -> Vec<String> {
      let now = Instant::now();
      let state = self.lock();
      let mut due: Vec<(u64, &String)> =
         state.kept.iter().filter(|(_, kept)| kept.refresh_at <= now).map(|(index, kept)| (kept.rank, index)).collect();

      due.sort_unstable();
      due.into_iter().map(|(_, index)| index.clone()).collect()
   }

   /// Move searches to the epochs that became local, and ask again for copies that failed.
   fn finish_copies(&self) {
      let now = Instant::now();
      let mut given_up = Vec::new();
      let mut state = self.lock();

      for (index, kept) in state.kept.iter_mut() {
         let is_idle = !kept.is_pinned && now.duration_since(kept.last_search) >= GIVE_UP;
         let Some(target) = kept.target.take() else {
            // Such as one that was deleted, or is too large.
            if is_idle && kept.local.is_none() {
               given_up.push(index.clone());
            }
            continue;
         };

         // The last object asked for is the last one copied.
         if self.replica.has_all(target.objects.iter().rev().map(|(key, _)| key.as_str())) {
            self.engine.set_local_epoch(index, Some(target.epoch));
            self.retain(index, &target);
            kept.local = Some(target.epoch);
            kept.refresh_at = now;
            continue;
         }

         // Searches left the local epoch at the limit, so its copies only take room that the
         // newer epoch can need.
         let served = self.engine.get_served_epoch(index).map(|epochs| epochs.served);

         if kept.local.is_some() && served > kept.local {
            self.engine.set_local_epoch(index, None);
            self.retain(index, &target);
            kept.local = None;
         }

         if is_idle && kept.local.is_none() {
            given_up.push(index.clone());
            continue;
         }

         let is_due = now.duration_since(target.asked_at) >= ASK_AGAIN;

         if is_due && self.replica.needs_copies(target.objects.iter().map(|(key, _)| key.as_str())) {
            // Other indexes can have been pinned since the first time.
            if self.find_excess(index, &target).is_some() {
               self.give_up_copies(index, kept);
               continue;
            }

            self.ask(kept, &target.objects);
         }

         let asked_at = if is_due { now } else { target.asked_at };

         kept.target = Some(Target { asked_at, ..target });
      }
      drop(state);

      given_up.iter().for_each(|index| self.release(index));
   }

   fn retain(&self, index: &str, target: &Target) {
      self.replica.retain_index(index, &target.objects.iter().map(|(key, _)| key.as_str()).collect());
   }

   /// Work until the process ends. Storage that is slow or does not answer holds up the
   /// refreshes, and not the copies that are done.
   pub async fn run(self: Arc<Self>) {
      let refreshes = async {
         while self.get_start_list().is_none() {
            tokio::time::sleep(START_POLL).await;
         }
         self.copy_start_list().await;

         loop {
            self.refresh_due().await;

            let _ = tokio::time::timeout(STEP, self.wake.notified()).await;
         }
      };
      let copies = async {
         loop {
            self.forget_evicted();
            self.finish_copies();
            tokio::time::sleep(STEP).await;
         }
      };

      futures::future::join::<_, _>(refreshes, copies).await;
   }

   /// Whether each index of the start list is local, or cannot be: it does not exist, cannot be
   /// read, or is too large.
   pub fn is_start_list_done(&self) -> bool {
      let Some(start_list) = self.get_start_list() else {
         return false;
      };
      let state = self.lock();

      start_list.iter().all(|index| {
         let is_hopeless = |kept: &Kept| matches!(kept.error, Some(RefreshError::NotFound | RefreshError::Unusable));

         state.kept.get(index).is_none_or(|kept| kept.local.is_some() || kept.is_too_large || is_hopeless(kept))
      })
   }

   /// What the server has of each index that it keeps, and of each wanted one that it does not.
   /// Also whether it holds every wanted one, but for those that it cannot hold.
   pub fn get_held(&self, wanted: &[Wanted]) -> (BTreeMap<String, HeldIndex>, bool) {
      let state = self.lock();
      let mut held: BTreeMap<String, HeldIndex> = BTreeMap::new();

      for (index, kept) in &state.kept {
         let epochs = self.engine.get_served_epoch(index);

         held.insert(
            index.clone(),
            HeldIndex {
               local: kept.local,
               served: epochs.map(|epochs| epochs.served),
               newest: epochs.map(|epochs| epochs.newest).or(kept.local),
               copying: kept.target.as_ref().map(|target| target.epoch),
               is_too_large: kept.is_too_large,
               is_missing: kept.error == Some(RefreshError::NotFound),
            },
         );
      }

      let mut is_whole = true;

      for Wanted { index, objects } in wanted {
         let failure = state.refused.get(index);
         let one = held.entry(index.clone()).or_insert_with(|| HeldIndex {
            is_missing: failure == Some(&Refusal::Missing),
            is_too_large: failure == Some(&Refusal::TooLarge),
            ..HeldIndex::default()
         });
         let has_objects = state.kept.get(index).is_some_and(|kept| kept.objects == *objects);

         // An epoch that is local and still copied has new objects to come.
         let is_held = has_objects && one.local.is_some() && one.copying != one.local;

         is_whole &= is_held || one.is_missing || one.is_too_large;
      }

      (held, is_whole)
   }

   /// Each kept index, in name order.
   pub fn get_stats(&self) -> Vec<IndexStats> {
      let mut stats: Vec<IndexStats> = self
         .lock()
         .kept
         .iter()
         .map(|(index, kept)| {
            let epochs = self.engine.get_served_epoch(index);

            IndexStats {
               index: index.clone(),
               is_pinned: kept.is_pinned,
               local_epoch: kept.local,
               copying_epoch: kept.target.as_ref().map(|target| target.epoch),
               served_epoch: epochs.map(|epochs| epochs.served),
               newest_epoch: epochs.map(|epochs| epochs.newest),
               has_error: kept.error.is_some(),
               is_too_large: kept.is_too_large,
            }
         })
         .collect();

      stats.sort_by(|a, b| a.index.cmp(&b.index));
      stats
   }
}
