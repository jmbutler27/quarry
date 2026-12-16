//! The engine: one entry point for every operation a host runs (docs/run-modes.md).
//! Searches and gets read through a memory cache that every index shares; builds,
//! rebuild tasks, rollbacks, and garbage collection delegate to the builder and the
//! collector with the host's options.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::join_all;
use indexmap::IndexMap;

use crate::build::builder::{BuildRecord, Builder, BuilderHost, BuilderOptions};
use crate::build::log::{get_index_prefix, get_log_prefix, get_segment_prefix, list_all};
use crate::build::rebuild_job::{RebuildMode, RebuildTask};
use crate::build::settings::{get_effective_settings, DEFAULT_SETTINGS};
use crate::cache::index_heat::IndexHeat;
use crate::cache::lru_cache::{Admit, CacheStats, LruCache};
use crate::clock::{Clock, SystemClock};
use crate::errors::{QuarryError, Result};
use crate::gc::collect::{collect, CollectOptions, CollectionRecord};
use crate::ids::ksuid::{generate_ksuid, RandomSource, SystemRandom};
use crate::manifest::manifest::{get_epoch_from_log_key, get_log_key, parse_created_at_millis, parse_manifest};
use crate::manifest::segment_entry::ObjectRole;
use crate::query::get::{get_epoch, GetResponse};
use crate::query::request::{normalize_request, Claim, NormalizedRequest, SearchRequest};
use crate::query::rewrite::{suggest_epoch, SuggestResponse};
use crate::query::search::{search_epoch, EpochView, SearchContext, SearchResponse};
use crate::query::segment_reader::{CachedObject, TieredStore};
use crate::storage::blob_store::{BlobStore, ListOptions};
use crate::storage::keys::assert_valid_index_id;

const DEFAULT_CACHE_BYTES: u64 = 512 * 1024 * 1024;
const DEFAULT_MANIFEST_CACHE_BYTES: u64 = 64 * 1024 * 1024;
const DEFAULT_MAX_SWITCH_DELAY_MILLIS: i64 = 300_000;

/// How long after a listing of a log starts another search uses the epoch that is known, when
/// that listing has not succeeded. Without it, each search of an index waits for the timeout
/// of its own listing when storage does not answer.
const LIST_PAUSE_MILLIS: i64 = 10_000;
const LIST_TIMEOUT: Duration = Duration::from_millis(2000);
const STALE_LIMIT_MILLIS: f64 = 15.0 * 60.0 * 1000.0;

/// One object a query may read, from `Engine::list_query_objects`.
#[derive(Debug, Clone)]
pub struct QueryObject {
   pub key: String,
   pub bytes: Option<u64>,
   pub role: ObjectRole,
}

/// What a host gives the engine. Build with `..EngineOptions::new(durable, serving)` and
/// set only what differs from the defaults.
pub struct EngineOptions {
   pub durable: Arc<dyn BlobStore>,
   pub serving: Arc<dyn BlobStore>,

   /// The memory cache's bound, shared by every index; 512 MiB when omitted.
   pub cache_bytes: Option<u64>,

   /// The bound of the manifests kept in memory, in bytes of their stored form; 64 MiB when
   /// omitted. A large index's manifest is a few hundred kilobytes, and each new epoch has
   /// one.
   pub manifest_cache_bytes: Option<u64>,

   /// The system clock when omitted.
   pub clock: Option<Arc<dyn Clock>>,

   /// The system random source when omitted; it names everything the engine writes.
   pub random: Option<Arc<dyn RandomSource>>,

   /// What the host running a build can do (docs/builder.md#the-builder-loop).
   pub host: Option<Arc<dyn BuilderHost>>,

   /// The most units (documents plus children) one segment a build writes holds, which
   /// bounds the builder's memory.
   pub max_segment_units: Option<u64>,

   /// The most memory that the documents of one such segment take, by estimate.
   pub max_segment_bytes: Option<u64>,

   /// How a rebuild runs (docs/builder.md#rebuild-modes).
   pub rebuild_mode: Option<RebuildMode>,

   /// In `serial` mode, how long one invocation keeps starting rebuild tasks.
   pub rebuild_budget_millis: Option<u64>,

   /// When one worker serves many indexes: the queries counted per index, which the memory
   /// cache consults to keep only hot indexes' objects
   /// (docs/query.md#sharing-one-worker-across-many-indexes). The host may share it with
   /// its local replica.
   pub index_heat: Option<Arc<IndexHeat>>,

   /// Whether `durable` and `serving` are one store (docs/run-modes.md#one-tier). Builds then
   /// copy no object to the serving tier, and garbage collection deletes each object once.
   pub has_one_tier: bool,

   /// How long searches stay on an index's local epoch after a newer one is found
   /// ([`Engine::set_local_epoch`]); 300 seconds by default.
   pub max_switch_delay_millis: i64,
}

/// The epoch that an index's searches read, and the newest one known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServedEpoch {
   pub served: u64,
   pub newest: u64,
}

impl EngineOptions {
   /// Options with every default.
   pub fn new(durable: Arc<dyn BlobStore>, serving: Arc<dyn BlobStore>) -> EngineOptions {
      EngineOptions {
         durable,
         serving,
         cache_bytes: None,
         manifest_cache_bytes: None,
         clock: None,
         random: None,
         host: None,
         max_segment_units: None,
         max_segment_bytes: None,
         rebuild_mode: None,
         rebuild_budget_millis: None,
         index_heat: None,
         has_one_tier: false,
         max_switch_delay_millis: DEFAULT_MAX_SWITCH_DELAY_MILLIS,
      }
   }

   /// Options with every default, over one store that is both tiers.
   pub fn with_one_tier(store: Arc<dyn BlobStore>) -> EngineOptions {
      EngineOptions { has_one_tier: true, ..EngineOptions::new(store.clone(), store) }
   }
}

/// What one garbage-collection run does beyond the defaults (docs/garbage-collection.md).
#[derive(Debug, Clone)]
pub struct GcOptions {
   /// Also sweep the serving tier for unreferenced copies; once a day is enough.
   pub sweep_serving: bool,

   /// Roots of file-system tiers whose stale temporary files and orphan sidecars the run
   /// deletes; empty for object stores.
   pub local_roots: Vec<PathBuf>,

   /// The trace ID the collection record carries; a fresh KSUID when omitted.
   pub trace_id: Option<String>,

   /// The run mode the collection record names (docs/run-modes.md).
   pub mode: String,
}

impl Default for GcOptions {
   fn default() -> GcOptions {
      GcOptions { sweep_serving: true, local_roots: Vec::new(), trace_id: None, mode: "local".to_string() }
   }
}

/// An epoch that a listing found, and when the listing was due, which is the latest that a
/// worker that refreshes on time would have found it. A host can list the log of an index
/// that nobody searches less often, and that must not add to the limit.
#[derive(Debug, Clone, Copy)]
struct FoundEpoch {
   epoch: u64,
   due_at: i64,
}

#[derive(Debug, Clone)]
struct CachedEpoch {
   epoch: u64,
   confirmed_at: i64,

   /// The index's `refreshSeconds`, in milliseconds, from the newest manifest read. It is
   /// here because the manifest cache can drop the manifest before the next refresh.
   refresh_millis: f64,

   /// Whether the newest epoch, once its manifest is read, deletes the index.
   is_deleted: bool,

   /// When a listing that has not succeeded started.
   listing_at: Option<i64>,

   /// The newest epoch that a search that names no epoch has read, or 0.
   served: u64,

   /// The epoch whose objects the host has on local disk.
   local: Option<u64>,

   /// The epochs newer than the served and local ones, oldest first.
   waiting: Vec<FoundEpoch>,
}

impl CachedEpoch {
   fn new(epoch: u64) -> CachedEpoch {
      CachedEpoch {
         epoch,
         confirmed_at: 0,
         refresh_millis: DEFAULT_SETTINGS.refresh_seconds * 1000.0,
         is_deleted: false,
         listing_at: None,
         served: 0,
         local: None,
         waiting: Vec::new(),
      }
   }

   fn confirm(&mut self, newest: u64, now: i64) {
      if newest > self.epoch {
         let due_at = self.confirmed_at.saturating_add(self.refresh_millis as i64).min(now);

         self.waiting.push(FoundEpoch { epoch: newest, due_at });
         self.epoch = newest;
         self.is_deleted = false;
      }
      self.confirmed_at = now;
      self.listing_at = None;
   }

   /// Note that a listing starts, or return the known epoch to use in its place: while
   /// another listing runs or has just failed, and the known epoch is not too old to use.
   fn start_listing(&mut self, now: i64) -> Option<u64> {
      let is_paused = self.listing_at.is_some_and(|at| (0..LIST_PAUSE_MILLIS).contains(&(now - at)));
      let is_usable = ((now - self.confirmed_at) as f64) < self.refresh_millis + STALE_LIMIT_MILLIS;

      if is_paused && is_usable {
         return Some(self.epoch);
      }

      self.listing_at = Some(now);
      None
   }

   /// The epoch for a search that names none: the local one while a newer one has waited
   /// less than the limit, and otherwise the newest. Searches never go back to an epoch
   /// older than one they have read.
   fn choose(&mut self, now: i64, max_delay_millis: i64) -> u64 {
      let is_waiting = self.waiting.first().is_some_and(|first| now - first.due_at < max_delay_millis);
      let local = self.local.filter(|local| is_waiting && *local >= self.served);

      if local.is_none() {
         self.waiting.clear();
      }

      self.served = local.unwrap_or(self.epoch);
      self.served
   }
}

/// What a worker keeps of one epoch's manifest: its settings, for the refresh interval,
/// and the view queries read, built once rather than per query.
struct CachedManifest {
   /// The sizes of the epoch's objects outside its segments, by their paths.
   object_bytes: HashMap<String, u64>,
   settings: Option<IndexMap<String, f64>>,
   is_deleted: bool,
   view: Arc<EpochView>,
}

impl CachedManifest {
   /// The manifest, unless its epoch deletes the index.
   fn check_live(self: Arc<Self>) -> Result<Arc<CachedManifest>> {
      match self.is_deleted {
         true => Err(make_deleted_error(&self.view.index)),
         false => Ok(self),
      }
   }
}

fn make_deleted_error(index_id: &str) -> QuarryError {
   QuarryError::NotFound(format!("index {index_id} is deleted"))
}

/// The engine's entry points (docs/run-modes.md). Query workers keep each index's newest
/// epoch and its manifests in memory, re-listing the commit log at most once per refresh
/// interval (docs/query.md#reader-protocol).
pub struct Engine {
   durable: Arc<dyn BlobStore>,
   serving: Arc<dyn BlobStore>,
   clock: Arc<dyn Clock>,
   random: Arc<dyn RandomSource>,
   host: Option<Arc<dyn BuilderHost>>,
   max_segment_units: Option<u64>,
   max_segment_bytes: Option<u64>,
   rebuild_mode: Option<RebuildMode>,
   rebuild_budget_millis: Option<u64>,
   index_heat: Option<Arc<IndexHeat>>,
   context: SearchContext,
   has_one_tier: bool,
   max_switch_delay_millis: i64,
   epochs: Mutex<HashMap<String, CachedEpoch>>,
   manifests: LruCache<Arc<CachedManifest>>,
}

impl Engine {
   pub fn new(options: EngineOptions) -> Engine {
      let store = match options.has_one_tier {
         true => TieredStore::with_one_tier(options.serving.clone()),
         false => TieredStore::new(options.serving.clone(), options.durable.clone()),
      };
      let admit = options.index_heat.clone().map(|heat| -> Admit { Box::new(move |key: &str| heat.is_key_hot(key)) });
      let cache: LruCache<CachedObject> = LruCache::with_admit(options.cache_bytes.unwrap_or(DEFAULT_CACHE_BYTES), admit);

      Engine {
         durable: options.durable,
         serving: options.serving,
         clock: options.clock.unwrap_or_else(|| Arc::new(SystemClock)),
         random: options.random.unwrap_or_else(|| Arc::new(SystemRandom)),
         host: options.host,
         max_segment_units: options.max_segment_units,
         max_segment_bytes: options.max_segment_bytes,
         rebuild_mode: options.rebuild_mode,
         rebuild_budget_millis: options.rebuild_budget_millis,
         index_heat: options.index_heat,
         context: SearchContext { store: Arc::new(store), cache: Arc::new(cache) },
         has_one_tier: options.has_one_tier,
         max_switch_delay_millis: options.max_switch_delay_millis,
         epochs: Mutex::new(HashMap::new()),
         manifests: LruCache::new(options.manifest_cache_bytes.unwrap_or(DEFAULT_MANIFEST_CACHE_BYTES)),
      }
   }

   /// What the memory cache holds, and how often it answered.
   pub fn get_cache_stats(&self) -> CacheStats {
      self.context.cache.get_stats()
   }

   /// Count a query of an index that exists: a caller can name any number that do not.
   fn record_query(&self, index: &str) {
      if let Some(heat) = &self.index_heat {
         heat.record(index);
      }
   }

   /// Run one query (docs/query.md#request).
   pub async fn search(&self, request: SearchRequest) -> Result<SearchResponse> {
      let (manifest, normalized) = self.resolve_request(&request).await?;

      search_epoch(&self.context, &manifest.view, normalized).await
   }

   /// Record a request and resolve its epoch, the newest when it names none, and its defaults.
   async fn resolve_request(&self, request: &SearchRequest) -> Result<(Arc<CachedManifest>, NormalizedRequest)> {
      let epoch = self.resolve_epoch(&request.index, request.epoch.map(|epoch| epoch as u64)).await?;

      self.record_query(&request.index);

      let manifest = self.get_manifest(&request.index, epoch).await?.check_live()?;
      let normalized = normalize_request(request, &manifest.view.schema)?;

      Ok((manifest, normalized))
   }

   /// List the words a request's wildcards and repair would change, without searching
   /// (docs/query.md#suggestions-without-a-search).
   pub async fn suggest(&self, request: SearchRequest) -> Result<SuggestResponse> {
      let (manifest, normalized) = self.resolve_request(&request).await?;

      suggest_epoch(&self.context, &manifest.view, normalized).await
   }

   /// The serving-tier objects a query of an index's newest epoch may read, with their sizes
   /// when the manifest records them and their roles, for a host that copies an index to
   /// local disk before its queries arrive (docs/query.md#warming-a-new-worker).
   pub async fn list_query_objects(&self, index_id: &str) -> Result<Vec<QueryObject>> {
      let epoch = self.find_newest_epoch(index_id).await?;

      self.list_epoch_objects(index_id, epoch).await
   }

   /// [`list_query_objects`](Self::list_query_objects) for one epoch, the newest or not.
   pub async fn list_epoch_objects(&self, index_id: &str, epoch: u64) -> Result<Vec<QueryObject>> {
      let manifest = self.get_manifest(index_id, epoch).await?.check_live()?;
      let view = &manifest.view;
      let prefix = get_index_prefix(index_id);
      let shared = view.shared_dictionary.iter().flat_map(|shared| {
         [(&shared.index, ObjectRole::Small), (&shared.blocks, ObjectRole::Dictionary)].map(|(path, role)| QueryObject {
            key: format!("{prefix}{path}"),
            bytes: manifest.object_bytes.get(path).copied(),
            role,
         })
      });
      // Queries look terms up in the shared dictionary for the segments it covers, so
      // those segments' own dictionaries are never read.
      let covered: Vec<&String> = view.shared_dictionary.iter().flat_map(|shared| &shared.segments).collect();
      let segments = view.segments.iter().flat_map(|segment| {
         let folder = get_segment_prefix(index_id, &segment.id);
         let is_covered = covered.contains(&&segment.id);
         let is_read = move |path: &String| !is_covered || (*path != segment.dict.blocks && *path != segment.dict.index);

         segment.list_query_objects().into_iter().filter(move |(path, _, _)| is_read(path)).map(move |(path, bytes, role)| QueryObject {
            key: format!("{folder}{path}"),
            bytes: Some(bytes),
            role,
         })
      });

      Ok(shared.chain(segments).collect())
   }

   /// The objects to copy to a local replica for the indexes a host expects to be busy,
   /// most wanted index first, in the order to copy them
   /// (docs/query.md#warming-a-new-worker): every index's small objects first, since every
   /// query reads them; then whole indexes, so the copies that run out of room are the
   /// least wanted index's. `roles` limits the copies to objects of those roles; every
   /// role when `None`. An index that cannot be listed is left out and reported.
   pub async fn list_warm_objects(&self, indexes: &[String], roles: Option<&[ObjectRole]>) -> (Vec<(String, Option<u64>)>, Vec<String>) {
      let listings = join_all(indexes.iter().map(|index| self.list_query_objects(index))).await;
      let mut objects = Vec::new();
      let mut failures = Vec::new();

      for (rank, (index, listing)) in indexes.iter().zip(listings).enumerate() {
         match listing {
            Ok(listed) => objects.extend(listed.into_iter().map(|object| (rank, object))),
            Err(err) => failures.push(format!("cannot warm {index}: {err}")),
         }
      }

      objects.retain(|(_, object)| roles.is_none_or(|roles| roles.contains(&object.role)));
      objects.sort_by_key(|(rank, object)| (object.role != ObjectRole::Small, *rank, object.role));

      (objects.into_iter().map(|(_, object)| (object.key, object.bytes)).collect(), failures)
   }

   /// Fetch documents by ID (docs/query.md#get-by-id): the stored fields and version of
   /// each ID eligible in the epoch, the newest when `epoch` is `None`, for `claims`.
   pub async fn get(&self, index_id: &str, ids: &[String], epoch: Option<u64>, claims: Option<Vec<Claim>>) -> Result<GetResponse> {
      let epoch = self.resolve_epoch(index_id, epoch).await?;

      self.record_query(index_id);

      let manifest = self.get_manifest(index_id, epoch).await?.check_live()?;

      get_epoch(&self.context, &manifest.view, ids, claims.as_deref().unwrap_or(&[])).await
   }

   /// Run the builder loop for one index until nothing is due.
   pub async fn build(&self, index_id: &str) -> Result<Vec<BuildRecord>> {
      self.make_builder().build(index_id).await
   }

   /// As [`Engine::build`], but a build that stops with an error leaves the records of the
   /// epochs that it committed before.
   pub async fn build_into(&self, index_id: &str, records: &mut Vec<BuildRecord>) -> Result<()> {
      self.make_builder().build_into(index_id, records).await
   }

   /// Run one stored rebuild task, for a host that fans a `parallel` rebuild's tasks out
   /// to workers (docs/builder.md#rebuild-modes).
   pub async fn run_rebuild_task(&self, task: RebuildTask) -> Result<()> {
      self.make_builder().run_rebuild_task(task).await
   }

   /// Restore an earlier epoch as a new one (docs/builder.md#rollback).
   pub async fn rollback(&self, index_id: &str, epoch: u64) -> Result<BuildRecord> {
      self.make_builder().rollback(index_id, epoch).await
   }

   /// Run garbage collection over one index with the default options: a full run,
   /// serving-tier sweep included.
   pub async fn gc(&self, index_id: &str) -> Result<CollectionRecord> {
      self.gc_with(index_id, GcOptions::default()).await
   }

   /// Run garbage collection over one index (docs/garbage-collection.md).
   pub async fn gc_with(&self, index_id: &str, options: GcOptions) -> Result<CollectionRecord> {
      let trace_id = match options.trace_id {
         Some(trace_id) => trace_id,
         None => generate_ksuid(&*self.clock, &*self.random)?.to_string(),
      };
      let collect_options = CollectOptions {
         durable: &*self.durable,
         serving: &*self.serving,
         has_one_tier: self.has_one_tier,
         clock: &*self.clock,
         random: &*self.random,
         sweep_serving: options.sweep_serving,
         local_roots: options.local_roots,
         trace_id,
         mode: options.mode,
      };

      collect(index_id, &collect_options).await
   }

   /// Whether a build of the index would find work now.
   pub async fn has_build_work(&self, index_id: &str) -> Result<bool> {
      self.make_builder().has_work(index_id).await
   }

   fn make_builder(&self) -> Builder {
      Builder::new(BuilderOptions {
         clock: Some(self.clock.clone()),
         random: Some(self.random.clone()),
         host: self.host.clone(),
         has_one_tier: self.has_one_tier,
         max_segment_units: self.max_segment_units.map(|units| units as usize),
         max_segment_bytes: self.max_segment_bytes.map(|bytes| bytes as usize),
         rebuild_mode: self.rebuild_mode,
         rebuild_budget_millis: self.rebuild_budget_millis.map(|millis| millis as i64),
         ..BuilderOptions::new(self.durable.clone(), self.serving.clone())
      })
   }

   /// The epoch a request reads: the newest, or the epoch it pins. A pin is honored while
   /// the epoch is the newest, or was replaced no more than `rollbackSeconds` ago, which
   /// is how long garbage collection keeps it (docs/query.md#pinned-epochs). An older pin
   /// is refused as a missing epoch is, so a caller cannot read old content, or content
   /// with old audiences, for longer than that.
   async fn resolve_epoch(&self, index_id: &str, pinned: Option<u64>) -> Result<u64> {
      let newest = self.find_newest_epoch(index_id).await?;

      // Also while searches would stay on the local epoch: a deleted index must not go on.
      if self.is_deleted(index_id) {
         return Err(make_deleted_error(index_id));
      }

      let Some(pinned) = pinned else {
         let now = self.clock.now();

         return Ok(lock(&self.epochs).get_mut(index_id).map_or(newest, |cached| cached.choose(now, self.max_switch_delay_millis)));
      };

      if pinned >= newest {
         return Ok(pinned);
      }

      let gone = || QuarryError::NotFound(format!("epoch {pinned} of {index_id} is too old to pin"));
      let replacement = match self.get_replacement(index_id, pinned).await {
         Ok(manifest) => manifest,
         Err(QuarryError::NotFound(_)) => return Err(gone()),
         Err(err) => return Err(err),
      };
      let settings = get_effective_settings(self.get_manifest(index_id, newest).await?.check_live()?.settings.as_ref());
      let replaced_for = (self.clock.now() - replacement.view.created_at_millis) as f64;

      match replaced_for > settings.rollback_seconds * 1000.0 {
         true => Err(gone()),
         false => Ok(pinned),
      }
   }

   /// The manifest of the epoch that replaced another: the next one in the log, which is
   /// not always the next number, because a mirrored log can leave out epochs.
   async fn get_replacement(&self, index_id: &str, epoch: u64) -> Result<Arc<CachedManifest>> {
      match self.get_manifest(index_id, epoch + 1).await {
         Err(QuarryError::NotFound(_)) => {}
         found => return found,
      }

      let options = ListOptions {
         start_after: Some(format!("{}{}", get_index_prefix(index_id), get_log_key(epoch))),
         delimiter: None,
         limit: Some(1),
      };
      let listing = self.durable.list(&get_log_prefix(index_id), options).await?;

      match listing.entries.first().and_then(|entry| get_epoch_from_log_key(&entry.key)) {
         Some(next) => self.get_manifest(index_id, next).await,
         None => Err(QuarryError::NotFound(format!("an epoch after {epoch} of {index_id}"))),
      }
   }

   /// Tell the engine which epoch of an index has all its objects on local disk, or `None`
   /// when none has. While the engine knows a newer epoch, searches that name no epoch stay
   /// on the local one, until the host has copied the newer one and calls this again, or for
   /// `max_switch_delay_millis` (docs/query.md#copy-then-switch). Does nothing for an index
   /// whose log was never listed.
   pub fn set_local_epoch(&self, index_id: &str, epoch: Option<u64>) {
      if let Some(cached) = lock(&self.epochs).get_mut(index_id) {
         cached.local = epoch;
         cached.waiting.retain(|waiting| epoch.is_none_or(|epoch| waiting.epoch > epoch));
      }
   }

   /// Whether the newest epoch of an index is known to delete it.
   pub fn is_deleted(&self, index_id: &str) -> bool {
      lock(&self.epochs).get(index_id).is_some_and(|cached| cached.is_deleted)
   }

   /// The epoch that an index's searches read last, and the newest known, when a search has
   /// read one.
   pub fn get_served_epoch(&self, index_id: &str) -> Option<ServedEpoch> {
      let epochs = lock(&self.epochs);
      let cached = epochs.get(index_id).filter(|cached| cached.served > 0)?;

      Some(ServedEpoch { served: cached.served, newest: cached.epoch })
   }

   /// The newest epoch of an index, from its log when the refresh interval has passed, and
   /// otherwise as last seen. Searches can still be on the local epoch.
   pub async fn find_newest_epoch(&self, index_id: &str) -> Result<u64> {
      assert_valid_index_id(index_id)?;

      let cached = lock(&self.epochs).get(index_id).map(|cached| (cached.epoch, cached.confirmed_at, cached.refresh_millis));
      let now = self.clock.now();

      if let Some((epoch, ..)) = cached.filter(|(_, confirmed_at, refresh_millis)| ((now - confirmed_at) as f64) < *refresh_millis) {
         return Ok(epoch);
      }

      if let Some(epoch) = lock(&self.epochs).get_mut(index_id).and_then(|cached| cached.start_listing(now)) {
         return Ok(epoch);
      }

      match self.list_newest_epoch(index_id, cached.map(|(epoch, ..)| epoch)).await {
         Ok(newest) => {
            let mut epochs = lock(&self.epochs);
            let cached = epochs.entry(index_id.to_string()).or_insert_with(|| CachedEpoch::new(newest));

            cached.confirm(newest, now);
            Ok(cached.epoch)
         }
         Err(err) => {
            let is_listing_failure = !matches!(err, QuarryError::NotFound(_));
            let usable = cached.filter(|(_, confirmed_at, refresh_millis)| {
               is_listing_failure && ((now - confirmed_at) as f64) < refresh_millis + STALE_LIMIT_MILLIS
            });

            usable.map(|(epoch, ..)| epoch).ok_or(err)
         }
      }
   }

   async fn list_newest_epoch(&self, index_id: &str, known: Option<u64>) -> Result<u64> {
      let prefix = get_index_prefix(index_id);
      let log_prefix = format!("{prefix}log/");
      let start_after = known.map(|epoch| format!("{prefix}{}", get_log_key(epoch)));
      let listing = tokio::time::timeout(LIST_TIMEOUT * 2, list_all(&*self.durable, &log_prefix, start_after.as_deref(), None))
         .await
         .map_err(|_| QuarryError::Other("timed out".to_string()))??;

      let listed = listing.entries.iter().map(|entry| get_epoch_from_log_key(&entry.key).unwrap_or(0));
      let newest = listed.fold(known.unwrap_or(0), u64::max);

      if newest == 0 {
         return Err(QuarryError::NotFound(log_prefix));
      }

      Ok(newest)
   }

   async fn get_manifest(&self, index_id: &str, epoch: u64) -> Result<Arc<CachedManifest>> {
      assert_valid_index_id(index_id)?;

      let manifest = self.manifests.get_or_load(&get_manifest_key(index_id, epoch), || self.read_manifest(index_id, epoch)).await?;

      // Here and not where it is read, because a pin can read it before the log shows it.
      if manifest.is_deleted {
         if let Some(cached) = lock(&self.epochs).get_mut(index_id).filter(|cached| cached.epoch == epoch) {
            cached.is_deleted = true;
         }
      }

      Ok(manifest)
   }

   /// Read and parse a manifest, with its stored size.
   async fn read_manifest(&self, index_id: &str, epoch: u64) -> Result<(Arc<CachedManifest>, u64)> {
      let bytes = self.durable.get(&format!("{}{}", get_index_prefix(index_id), get_log_key(epoch)), None).await?;
      let manifest = parse_manifest(&bytes)?;

      let view = EpochView {
         created_at_millis: parse_created_at_millis(&manifest.created_at)?,
         index: manifest.index,
         epoch: manifest.epoch,
         schema: Arc::new(manifest.schema),
         segments: manifest.segments.into_iter().map(Arc::new).collect(),
         tombstones: manifest.tombstones.unwrap_or_default(),
         synonyms: manifest.synonyms,
         shared_dictionary: manifest.shared_dictionary,
      };

      if let Some(cached) = lock(&self.epochs).get_mut(index_id).filter(|cached| cached.epoch == epoch) {
         cached.refresh_millis = get_effective_settings(manifest.settings.as_ref()).refresh_seconds * 1000.0;
      }

      let object_bytes = manifest.objects.iter().map(|(path, object)| (path.clone(), object.bytes)).collect();

      Ok((
         Arc::new(CachedManifest {
            object_bytes,
            settings: manifest.settings,
            is_deleted: manifest.deleted_at.is_some(),
            view: Arc::new(view),
         }),
         bytes.len() as u64,
      ))
   }
}

fn get_manifest_key(index_id: &str, epoch: u64) -> String {
   format!("{index_id}:{epoch}")
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
   mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
   use super::*;
   use crate::query::request::{Filter, NormalizedRequest};
   use crate::schema::index_schema::{list_exact_variants, list_text_field_variants};
   use crate::storage::blob_store::ByteRange;
   use crate::storage::fs_blob_store::FsBlobStore;
   use crate::synonyms::expand::SynonymIndex;
   use crate::synonyms::synonym_set::parse_synonym_set;
   use serde_json::{json, Value};
   use sha2::{Digest, Sha256};

   fn error_kind(err: &QuarryError) -> &'static str {
      match err {
         QuarryError::NotFound(_) => "NotFoundError",
         QuarryError::CorruptData(_) => "CorruptDataError",
         QuarryError::InvalidRequest(_) | QuarryError::TermKeyCollision(_) => "ValidationError",
         QuarryError::Other(_) => "Error",
      }
   }

   fn add_bounds(value: &mut Value, bounds: &crate::query::request::Bounds) {
      for (name, bound) in [("gt", bounds.gt), ("gte", bounds.gte), ("lt", bounds.lt), ("lte", bounds.lte)] {
         if let Some(bound) = bound {
            value[name] = json!(bound);
         }
      }
   }

   fn to_json(request: &NormalizedRequest) -> Value {
      let filters: Vec<Value> = request
         .filters
         .iter()
         .map(|filter| match filter {
            Filter::AnyOf { field, values, .. } => {
               json!({ "kind": "anyOf", "field": field, "values": values })
            }
            Filter::NoneOf { field, values } => {
               json!({ "kind": "noneOf", "field": field, "values": values })
            }
            Filter::StartsWith { field, prefixes, .. } => {
               json!({ "kind": "startsWith", "field": field, "prefixes": prefixes })
            }
            Filter::Range { field, bounds, .. } => {
               let mut value = json!({ "kind": "range", "field": field });

               add_bounds(&mut value, bounds);
               value
            }
            Filter::NoneInRanges { field, ranges } => {
               let ranges: Vec<Value> = ranges
                  .iter()
                  .map(|bounds| {
                     let mut range = json!({});

                     add_bounds(&mut range, bounds);
                     range
                  })
                  .collect();

               json!({ "kind": "noneInRanges", "field": field, "ranges": ranges })
            }
         })
         .collect();
      let phrase_mode = match request.phrase.mode {
         crate::schema::index_schema::PhraseMode::Adjacent => "adjacent",
         crate::schema::index_schema::PhraseMode::Proximity => "proximity",
      };
      let common_words = match request.common_words {
         crate::schema::index_schema::CommonWords::Score => "score",
         crate::schema::index_schema::CommonWords::Pairs => "pairs",
      };

      json!({
          "index": request.index,
          "epoch": request.epoch,
          "tokens": request.tokens,
          "exactTokens": request.exact_tokens,
          "fields": request.fields,
          "boosts": request.boosts,
          "vector": request.vector.as_ref().map(|vector| json!({ "field": vector.field, "values": vector.values.iter().map(|value| *value as f64).collect::<Vec<f64>>() })),
          "filters": filters,
          "claims": request.claims,
          "phrase": { "enabled": request.phrase.enabled, "window": request.phrase.window, "weight": request.phrase.weight, "mode": phrase_mode },
          "match": request.match_mode.as_str(),
          "commonWords": common_words,
          "commonWordsShare": request.common_words_share,
          "synonyms": { "enabled": request.synonyms.enabled, "weight": request.synonyms.weight, "maxExpansions": request.synonyms.max_expansions },
          "fusion": { "rrfK": request.fusion.rrf_k, "lexicalWeight": request.fusion.lexical_weight, "vectorWeight": request.fusion.vector_weight },
          "vectorScanTarget": request.vector_scan_target,
          "pins": request.pins.iter().map(|pin| json!({ "id": pin.id, "rank": pin.rank })).collect::<Vec<_>>(),
          "k": request.k,
          "from": request.from,
          "depth": request.depth,
      })
   }

   /// Dumps what the read side sees of a local index, for comparison with a golden dump
   /// of the same cases. Set QUARRY_GOLDEN_DATA (the folder with
   /// `durable` and `serving`), QUARRY_GOLDEN_CASES, and QUARRY_GOLDEN_OUT.
   #[tokio::test]
   #[ignore]
   async fn dumps_golden_view() {
      let data = std::env::var("QUARRY_GOLDEN_DATA").unwrap();
      let cases: Value = serde_json::from_slice(&std::fs::read(std::env::var("QUARRY_GOLDEN_CASES").unwrap()).unwrap()).unwrap();
      let durable: Arc<dyn BlobStore> = Arc::new(FsBlobStore::new(format!("{data}/durable")));
      let serving: Arc<dyn BlobStore> = Arc::new(FsBlobStore::new(format!("{data}/serving")));
      let store_for = |name: &Value| {
         if name == "durable" {
            durable.clone()
         } else {
            serving.clone()
         }
      };
      let mut out = json!({ "lists": [], "gets": [], "heads": [], "requests": [], "synonyms": [] });

      for case in cases["lists"].as_array().unwrap() {
         let store = store_for(&case["store"]);
         let mut pages = Vec::new();
         let mut start_after = case["startAfter"].as_str().map(str::to_string);

         loop {
            let options = ListOptions {
               start_after: start_after.clone(),
               delimiter: case["delimiter"].as_str().map(str::to_string),
               limit: case["limit"].as_u64().map(|limit| limit as usize),
            };
            let page = store.list(case["prefix"].as_str().unwrap(), options).await.unwrap();

            pages.push(json!({
                "entries": page.entries.iter().map(|entry| json!([entry.key, entry.last_modified])).collect::<Vec<_>>(),
                "prefixes": page.prefixes,
                "truncated": page.truncated,
                "nextStartAfter": page.next_start_after,
            }));

            if !page.truncated {
               break;
            }
            start_after = page.next_start_after;
         }

         out["lists"].as_array_mut().unwrap().push(json!(pages));
      }

      for case in cases["gets"].as_array().unwrap() {
         let range = case
            .get("range")
            .map(|range| ByteRange { offset: range["offset"].as_u64().unwrap(), length: range["length"].as_u64().unwrap() });
         let result = match store_for(&case["store"]).get(case["key"].as_str().unwrap(), range).await {
            Ok(bytes) => {
               json!({ "length": bytes.len(), "sha256": hex::encode(Sha256::digest(&bytes)) })
            }
            Err(err) => json!({ "error": error_kind(&err) }),
         };

         out["gets"].as_array_mut().unwrap().push(result);
      }

      for case in cases["heads"].as_array().unwrap() {
         let head = store_for(&case["store"]).head(case["key"].as_str().unwrap()).await.unwrap();
         let result =
            head.map_or(Value::Null, |head| json!({ "size": head.size, "crc64nvme": head.crc64nvme, "lastModified": head.last_modified }));

         out["heads"].as_array_mut().unwrap().push(result);
      }

      let engine = Engine::new(EngineOptions::new(durable.clone(), serving.clone()));
      let epoch = engine.find_newest_epoch("sample").await.unwrap();
      let cached = engine.get_manifest("sample", epoch).await.unwrap();
      let bytes = durable.get("indexes/sample/log/000000000001.json", None).await.unwrap();
      let manifest = parse_manifest(&bytes).unwrap();
      let view = &cached.view;

      let mut exact_variants: Vec<&String> = list_exact_variants(&view.schema).iter().collect();

      exact_variants.sort();
      out["newestEpoch"] = json!(epoch);
      out["missingEpoch"] = json!(engine.find_newest_epoch("nope").await.err().map_or("ok", |err| error_kind(&err)));
      out["manifest"] = json!({
          "index": view.index,
          "epoch": view.epoch,
          "createdAtMillis": view.created_at_millis,
          "segments": view.segments.iter().map(|segment| json!({
              "id": segment.id,
              "kind": if segment.kind == crate::manifest::segment_entry::SegmentKind::Base { "base" } else { "delta" },
              "ordBase": segment.ord_base,
              "docCount": segment.doc_count,
              "childCount": segment.child_count,
              "impactScale": segment.impact_scale,
              "objects": segment.objects.len(),
              "postings": segment.postings.len(),
              "vectors": segment.vectors.keys().collect::<Vec<_>>(),
              "pairWords": segment.pair_words.as_ref().map(|words| words.keys().collect::<Vec<_>>()).unwrap_or_default(),
              "meta": segment.meta,
          })).collect::<Vec<_>>(),
          "textVariants": list_text_field_variants(&view.schema),
          "exactVariants": exact_variants,
          "fields": view.schema.fields.keys().collect::<Vec<_>>(),
          "refreshSeconds": get_effective_settings(cached.settings.as_ref()).refresh_seconds,
          "docCount": manifest.stats.doc_count,
          "fieldAvgLen": manifest.stats.field_avg_len,
          "tombstones": view.tombstones.len(),
          "sharedDictionary": view.shared_dictionary.as_ref().map(|shared| shared.segments.len()),
          "objects": manifest.objects.len(),
      });

      for case in cases["requests"].as_array().unwrap() {
         let parsed: std::result::Result<SearchRequest, _> = serde_json::from_value(case.clone());
         let result = match parsed {
            Ok(request) => match normalize_request(&request, &view.schema) {
               Ok(normalized) => to_json(&normalized),
               Err(err) => json!({ "error": error_kind(&err) }),
            },
            Err(_) => json!({ "error": "ValidationError" }),
         };

         out["requests"].as_array_mut().unwrap().push(result);
      }

      let set = parse_synonym_set(&serde_json::to_vec(&cases["synonyms"]["set"]).unwrap()).unwrap();
      let index = SynonymIndex::new(&set);

      for query in cases["synonyms"]["queries"].as_array().unwrap() {
         let tokens: crate::formats::token_position::TokenList = serde_json::from_value(query["tokens"].clone()).unwrap();
         let terms = index.expand(query["variant"].as_str().unwrap(), &tokens, query["max"].as_u64().unwrap() as usize);
         let terms: Vec<Value> =
            terms.iter().map(|term| json!({ "token": term.token, "sequence": term.sequence, "origin": term.origin })).collect();

         out["synonyms"].as_array_mut().unwrap().push(json!(terms));
      }

      std::fs::write(std::env::var("QUARRY_GOLDEN_OUT").unwrap(), serde_json::to_vec_pretty(&out).unwrap()).unwrap();
   }
}
