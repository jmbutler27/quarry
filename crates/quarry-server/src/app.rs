//! What one server process holds, and the work it does in the background.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use quarry::clock::{Clock, SystemClock};
use quarry::engine::{Engine, EngineOptions};
use quarry::storage::blob_store::{BlobStore, ListOptions};
use quarry::storage::disk_cache::DiskCache;
use quarry::storage::replica_store::ReplicaStore;
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::admission::Admission;
use crate::config::Config;
use crate::keeper::Keeper;
use crate::process::{find_page_cache_room, read_process_stats};
use crate::records::{Gauge, Metrics};
use crate::stores::Stores;

/// How often the server tries to read the store until it succeeds once.
const STORE_RETRY: std::time::Duration = std::time::Duration::from_secs(2);

/// How often the server looks whether the copies of the start list are done.
const START_POLL: std::time::Duration = std::time::Duration::from_millis(100);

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

pub struct App {
   pub config: Config,
   pub engine: Arc<Engine>,
   pub keeper: Arc<Keeper>,
   pub admission: Admission,
   pub metrics: Metrics,
   durable: Arc<dyn BlobStore>,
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
      let keeper = Arc::new(Keeper::new(
         engine.clone(),
         stores.replica.clone(),
         config.warm_objects,
         config.replica_min_queries,
         config.warm_indexes.clone(),
      ));

      Arc::new(App {
         admission: Admission::new(config.max_in_flight, config.max_queued, config.max_queue),
         config,
         engine,
         keeper,
         metrics: Metrics::default(),
         durable: stores.durable,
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
         let bytes = self.replica.preload(&self.config.warm_indexes, room).await;

         eprintln!("read {} MB of local copies into memory in {:.1} s", bytes / 1_000_000, started.elapsed().as_secs_f64());
      }

      self.has_preloaded.store(true, Ordering::SeqCst);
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
