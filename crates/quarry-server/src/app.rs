//! What one server process holds, and the work it does in the background.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use quarry::clock::{Clock, SystemClock};
use quarry::engine::{Engine, EngineOptions};
use quarry::errors::QuarryError;
use quarry::ids::ksuid::{generate_ksuid, SystemRandom};
use quarry::servers::status::{remove_dead_servers, DiskUse, ServerStatus, StatusWriter, STATUS_FORMAT};
use quarry::servers::warm_list::{find_newest_version, get_warm_list, WarmList};
use quarry::storage::blob_store::{BlobStore, ListOptions};
use quarry::storage::disk_cache::DiskCache;
use quarry::storage::replica_store::ReplicaStore;
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::admission::Admission;
use crate::config::Config;
use crate::keeper::{Keeper, Wanted};
use crate::process::{find_page_cache_room, read_process_stats};
use crate::records::{Gauge, Metrics};
use crate::stores::Stores;

/// How often the server tries to read the store until it succeeds once.
const STORE_RETRY: std::time::Duration = std::time::Duration::from_secs(2);

/// How often the server looks whether the copies of the start list are done.
const START_POLL: std::time::Duration = std::time::Duration::from_millis(100);

/// A status that changed is written after this part of the interval.
const STATUS_CHANGES: u32 = 6;
const MAX_STATUS_POLL: std::time::Duration = std::time::Duration::from_secs(2);

/// Run work in the background, and start it again if it panics: without the keeper, the
/// server would answer from ever older epochs and look healthy.
fn keep_running<F>(name: &'static str, start: impl Fn() -> F + Send + 'static)
where
   F: std::future::Future<Output = ()> + Send + 'static,
{
   tokio::spawn(async move {
      while let Err(err) = tokio::spawn(start()).await {
         eprintln!("{name} stopped, and starts again: {err}");
         tokio::time::sleep(STORE_RETRY).await;
      }
   });
}

/// The version of the warm list that the server follows.
#[derive(Debug, Clone, Default)]
struct FollowedList {
   /// `None` while the server holds `WARM_INDEXES` in place of a list.
   version: Option<String>,
   wanted: Vec<Wanted>,

   /// Why the newest version could not be read.
   error: Option<String>,
}

fn list_warm_indexes(config: &Config) -> Vec<Wanted> {
   config.warm_indexes.iter().map(|index| Wanted { index: index.clone(), objects: config.warm_objects }).collect()
}

fn list_wanted(list: &WarmList, config: &Config) -> Vec<Wanted> {
   let indexes = list.indexes.iter();

   indexes.map(|one| Wanted { index: one.index.clone(), objects: one.objects.unwrap_or(config.warm_objects) }).collect()
}

pub struct App {
   pub config: Config,
   pub engine: Arc<Engine>,
   pub keeper: Arc<Keeper>,
   pub admission: Admission,
   pub metrics: Metrics,
   durable: Arc<dyn BlobStore>,
   warm_list: Mutex<FollowedList>,
   updating_list: tokio::sync::Mutex<()>,

   /// A name that no other process has.
   server: String,
   status_writer: tokio::sync::Mutex<StatusWriter>,
   started_at_millis: i64,
   replica: Arc<ReplicaStore>,
   disk_cache: Arc<DiskCache>,
   started_at: Instant,
   has_read_store: AtomicBool,
   has_preloaded: AtomicBool,
   was_ready: AtomicBool,
   is_stopping: AtomicBool,
   is_closed: AtomicBool,
}

impl App {
   pub fn new(config: Config, stores: Stores) -> Arc<App> {
      let engine = Arc::new(Engine::new(EngineOptions {
         cache_bytes: Some(config.cache_bytes),
         manifest_cache_bytes: Some(config.manifest_cache_bytes),
         index_heat: Some(stores.heat),
         has_one_tier: true,
         max_switch_delay_millis: config.max_switch_delay.as_millis() as i64,
         ..EngineOptions::new(stores.durable.clone(), stores.replica.clone())
      }));
      let keeper = Arc::new(Keeper::new(engine.clone(), stores.replica.clone(), config.warm_objects, config.replica_min_queries));

      let server = generate_ksuid(&SystemClock, &SystemRandom).map(|id| id.to_string()).unwrap_or_default();

      let status_writer = StatusWriter::new(config.warm_list.as_deref().unwrap_or_default(), &server);

      // With a warm list, the server must read that first.
      if config.warm_list.is_none() {
         keeper.start_with(list_warm_indexes(&config));
      }

      Arc::new(App {
         admission: Admission::new(config.max_in_flight, config.max_queued, config.max_queue),
         config,
         engine,
         keeper,
         metrics: Metrics::default(),
         durable: stores.durable,
         warm_list: Mutex::default(),
         updating_list: tokio::sync::Mutex::default(),
         status_writer: tokio::sync::Mutex::new(status_writer),
         server,
         started_at_millis: SystemClock.now(),
         replica: stores.replica,
         disk_cache: stores.disk_cache,
         started_at: Instant::now(),
         has_read_store: AtomicBool::new(false),
         has_preloaded: AtomicBool::new(false),
         was_ready: AtomicBool::new(false),
         is_stopping: AtomicBool::new(false),
         is_closed: AtomicBool::new(false),
      })
   }

   /// Start the work that goes on beside the requests.
   pub fn start(self: &Arc<Self>) {
      let (keeper, store, copies, metrics) = (self.keeper.clone(), self.clone(), self.clone(), self.clone());

      keep_running("the keeper", move || keeper.clone().run());
      keep_running("the first read of the store", move || store.clone().read_store_once());
      keep_running("the first read of the copies", move || copies.clone().preload_start_list());
      if self.config.warm_list.is_some() {
         let list = self.clone();

         keep_running("the warm list", move || list.clone().follow_warm_list());
      }
      if let Some(interval) = self.config.status_interval {
         let status = self.clone();

         keep_running("the server status", move || status.clone().write_status(interval));
      }
      keep_running("the metrics", move || metrics.clone().write_metrics());
   }

   async fn read_store_once(self: Arc<Self>) {
      loop {
         let options = ListOptions { delimiter: Some("/".to_string()), limit: Some(1), ..ListOptions::default() };

         match self.durable.list("indexes/", options).await {
            Ok(_) => {
               self.has_read_store.store(true, Ordering::SeqCst);
               return;
            }
            Err(err) => eprintln!("cannot read the store: {err}"),
         }

         tokio::time::sleep(STORE_RETRY).await;
      }
   }

   /// Read the copies of the start list once when they are done, as far as they fit in memory,
   /// so that the first searches do not wait for the disk.
   async fn preload_start_list(self: Arc<Self>) {
      while !self.keeper.is_start_list_done() {
         tokio::time::sleep(START_POLL).await;
      }

      if let Some(room) = find_page_cache_room() {
         // The memory cache is still empty. Full, it holds about 1.35 bytes for each of its
         // own, and the last tenth is for what nothing else here counts.
         let room = room.saturating_sub(self.config.cache_bytes * 135 / 100) * 9 / 10;
         let started = Instant::now();
         let bytes = self.replica.preload(&self.keeper.get_start_list().unwrap_or_default(), room).await;

         eprintln!("read {} MB of local copies into memory in {:.1} s", bytes / 1_000_000, started.elapsed().as_secs_f64());
      }

      self.has_preloaded.store(true, Ordering::SeqCst);
   }

   fn lock_warm_list(&self) -> MutexGuard<'_, FollowedList> {
      self.warm_list.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
   }

   /// Hold what the warm list names, and look for a new version from time to time. With no
   /// list, or one that is not valid, the server starts with `WARM_INDEXES`. Later, it keeps
   /// what it holds when it cannot read the list.
   async fn follow_warm_list(self: Arc<Self>) {
      let list = self.config.warm_list.as_deref().unwrap_or_default();

      while self.keeper.get_start_list().is_none() {
         let found = get_warm_list(self.durable.as_ref(), list).await;
         let (version, wanted) = match &found {
            Ok(Some(found)) => (Some(found.version.clone()), list_wanted(found, &self.config)),
            Ok(None) | Err(QuarryError::CorruptData(_)) => (None, list_warm_indexes(&self.config)),
            Err(err) => {
               eprintln!("cannot read the warm list: {err}");
               tokio::time::sleep(STORE_RETRY).await;
               continue;
            }
         };

         self.note_warm_list(version, &wanted, found.err());
         self.keeper.start_with(wanted);
      }

      loop {
         tokio::time::sleep(self.config.warm_list_interval).await;
         self.update_warm_list().await;
      }
   }

   fn note_warm_list(&self, version: Option<String>, wanted: &[Wanted], error: Option<QuarryError>) {
      if let Some(error) = &error {
         eprintln!("cannot read the warm list: {error}");
      }

      *self.lock_warm_list() = FollowedList { version, wanted: wanted.to_vec(), error: error.map(|error| error.to_string()) };
   }

   /// Take a new version of the warm list, when there is one that can be read. A fault here
   /// never makes the server less ready: a load balancer would take every server out of
   /// service for one bad list.
   pub async fn update_warm_list(&self) {
      // One at a time: two that overlap would each see an index leave the list that the other
      // holds for it.
      let _updating = self.updating_list.lock().await;
      let list = self.config.warm_list.as_deref().unwrap_or_default();
      let before = self.lock_warm_list().clone();
      let found = match find_newest_version(self.durable.as_ref(), list).await {
         Ok(newest) if newest.is_none() || newest == before.version => Ok(None),
         Ok(_) => get_warm_list(self.durable.as_ref(), list).await,
         Err(err) => Err(err),
      };

      match found {
         Ok(Some(found)) => {
            let wanted = list_wanted(&found, &self.config);

            self.note_warm_list(Some(found.version), &wanted, None);
            self.keeper.follow(&wanted, &before.wanted).await;
         }
         Ok(None) => {
            self.lock_warm_list().error = None;
            self.keeper.follow(&before.wanted, &before.wanted).await;
         }
         Err(err) => self.note_warm_list(before.version, &before.wanted, Some(err)),
      }
   }

   fn make_status(&self) -> ServerStatus {
      let followed = self.lock_warm_list().clone();
      let replica = self.replica.get_stats();
      let (indexes, is_whole) = self.keeper.get_held(&followed.wanted);

      ServerStatus {
         format: STATUS_FORMAT,
         server: self.server.clone(),
         version: env!("CARGO_PKG_VERSION").to_string(),
         list: self.config.warm_list.clone().unwrap_or_default(),
         has_warm_list: is_whole && followed.version.is_some() && followed.error.is_none(),
         warm_list: followed.version,
         warm_list_error: followed.error,
         started_at: self.started_at_millis,
         disk: DiskUse { bytes: replica.ready_bytes, max_bytes: self.config.replica_bytes },
         indexes,
      }
   }

   /// Write the server's status when it changes, and at least every `interval`.
   ///
   /// A producer writes a warm list, and then counts the servers that have it. So that no
   /// server slips past the count with the list before, a server first writes a status that
   /// says that it does not have the list, and looks for a newer list after that and before
   /// it says that it has it. Then either the producer finds the server, or the server finds
   /// the new list.
   async fn write_status(self: Arc<Self>, interval: Duration) {
      let mut last: Option<(ServerStatus, Instant)> = None;

      if let Err(err) = remove_dead_servers(self.durable.as_ref(), &SystemClock, &self.make_status().list).await {
         eprintln!("cannot remove the status of old servers: {err}");
      }

      loop {
         let mut status = self.make_status();
         let had_warm_list = last.as_ref().map(|(last, _)| last.has_warm_list);

         if status.has_warm_list && had_warm_list != Some(true) {
            status.has_warm_list = match had_warm_list {
               Some(_) => {
                  self.update_warm_list().await;
                  status = self.make_status();
                  status.has_warm_list
               }
               None => false,
            };
         }

         let age = last.as_ref().map(|(_, at)| at.elapsed());
         let is_changed = last.as_ref().is_none_or(|(last, _)| *last != status);
         let is_due = age.is_none_or(|age| age >= interval || (is_changed && age >= interval / STATUS_CHANGES));

         if is_due {
            let mut writer = self.status_writer.lock().await;

            // Looked at under the lock, so that no write follows the removal at the end.
            if self.is_closed() {
               return;
            }

            match writer.write(self.durable.as_ref(), &status).await {
               Ok(()) => last = Some((status, Instant::now())),
               Err(err) => eprintln!("cannot write the server status: {err}"),
            }
         }

         tokio::time::sleep((interval / STATUS_CHANGES).min(MAX_STATUS_POLL)).await;
      }
   }

   /// Remove the server's status, when it stops.
   pub async fn remove_status(&self) {
      if self.config.status_interval.is_none() {
         return;
      }

      if let Err(err) = self.status_writer.lock().await.remove(self.durable.as_ref()).await {
         eprintln!("cannot remove the server status: {err}");
      }
   }

   async fn write_metrics(self: Arc<Self>) {
      loop {
         tokio::time::sleep(self.config.metrics_interval).await;
         self.print_metrics();
      }
   }

   pub fn print_metrics(&self) {
      for record in self.metrics.take_records(&self.config.metrics_namespace, SystemClock.now(), &self.list_gauges()) {
         println!("{record}");
      }
   }

   /// Whether a load balancer should send requests here. Once ready, the server stays ready
   /// until it stops: an index that is copied again later is served meanwhile.
   pub fn is_ready(&self) -> bool {
      if self.is_stopping.load(Ordering::SeqCst) {
         return false;
      }

      if self.was_ready.load(Ordering::SeqCst) {
         return true;
      }

      let has_waited = self.started_at.elapsed() >= self.config.ready_warm_timeout;
      let is_ready = self.has_read_store.load(Ordering::SeqCst) && (has_waited || self.has_preloaded.load(Ordering::SeqCst));

      self.was_ready.store(is_ready, Ordering::SeqCst);
      is_ready
   }

   /// Tell the load balancer to send no more requests. Requests are still answered.
   pub fn stop(&self) {
      self.is_stopping.store(true, Ordering::SeqCst);
   }

   /// Refuse requests that arrive from now on, on connections that are still open.
   pub fn close(&self) {
      self.is_closed.store(true, Ordering::SeqCst);
   }

   pub fn is_closed(&self) -> bool {
      self.is_closed.load(Ordering::SeqCst)
   }

   fn list_gauges(&self) -> Vec<Gauge> {
      let (replica, disk_cache, cache) = (self.replica.get_stats(), self.disk_cache.get_stats(), self.engine.get_cache_stats());
      let process = read_process_stats();
      let indexes = self.keeper.get_stats();
      let behind = indexes.iter().filter(|index| index.served_epoch < index.newest_epoch).count();
      let local = indexes.iter().filter(|index| index.local_epoch.is_some()).count();
      let mut gauges = Vec::new();
      let mut add = |name, unit, value: Option<f64>| gauges.extend(value.map(|value| Gauge { name, unit, value }));

      for (name, value) in [
         ("inFlight", self.admission.count_in_flight() as f64),
         ("queued", self.admission.count_waiting() as f64),
         ("localIndexes", local as f64),
         ("indexesBehind", behind as f64),
         ("replicaObjects", replica.ready_objects as f64),
         ("replicaPendingObjects", replica.pending_objects as f64),
         ("replicaFailedCopiesTotal", replica.failed_copies as f64),
         ("diskCacheObjects", disk_cache.objects as f64),
         ("memoryCacheHitsTotal", cache.hits as f64),
         ("memoryCacheMissesTotal", cache.misses as f64),
         ("majorFaultsTotal", process.major_faults as f64),
      ] {
         add(name, "Count", Some(value));
      }

      for (name, value) in [
         ("replicaBytes", Some(replica.ready_bytes)),
         ("replicaCopiedBytesTotal", Some(replica.copied_bytes)),
         ("diskCacheBytes", Some(disk_cache.bytes)),
         ("memoryCacheBytes", Some(cache.bytes)),
         ("residentBytes", process.resident_bytes),
         ("anonymousBytes", process.anonymous_bytes),
         ("pageCacheBytes", process.page_cache_bytes),
         ("diskReadBytesTotal", process.disk_read_bytes),
      ] {
         add(name, "Bytes", value.map(|value| value as f64));
      }

      add("openFiles", "Count", process.open_files.map(|files| files as f64));
      gauges
   }

   pub fn get_stats(&self) -> Value {
      json!({
         "isReady": self.is_ready(),
         "inFlight": self.admission.count_in_flight(),
         "queued": self.admission.count_waiting(),
         "replica": self.replica.get_stats(),
         "diskCache": self.disk_cache.get_stats(),
         "memoryCache": self.engine.get_cache_stats(),
         "process": read_process_stats(),
         "indexes": self.keeper.get_stats(),
      })
   }
}
