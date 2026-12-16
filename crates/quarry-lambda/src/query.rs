//! The query host: answers one search (`{request, mode}`) or one get by ID
//! (`{get: {index, ids, epoch, claims}, mode}`) per invocation, and reports the wall and
//! processor time it took inside the function. `mode` picks what the call reuses:
//!
//! * `cold` uses a new engine, new S3 clients, and a new serving store, so nothing is
//!   cached and no connection is open;
//! * `coldcache` uses a new engine over this environment's S3 client and serving store,
//!   so nothing is cached but connections (and the serving tier's S3 Express session)
//!   are open;
//! * `warm` reuses this environment's engine.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use lambda_runtime::Diagnostic;
use quarry::cache::index_heat::IndexHeat;
use quarry::engine::{Engine, EngineOptions};
use quarry::errors::QuarryError;
use quarry::query::request::{Claim, SearchRequest};
use quarry::storage::blob_store::BlobStore;
use quarry::storage::disk_cache::{DiskCache, DiskCacheOptions};
use quarry::storage::express_store::ExpressStore;
use quarry::storage::replica_store::{ReplicaOptions, ReplicaStore};
use quarry::storage::s3_blob_store::S3BlobStore;
use quarry::storage::s3_client::make_s3_client;
use serde::Deserialize;
use serde_json::{json, Map, Value};

use crate::{cpu_millis, failure, loaded_at, millis_since, Settings};

static INVOCATIONS: AtomicUsize = AtomicUsize::new(0);

static ENVIRONMENT: OnceLock<String> = OnceLock::new();

/// A name for this execution environment, so a caller can tell environments apart.
fn get_environment() -> &'static str {
   ENVIRONMENT.get_or_init(|| format!("{:x}", SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_nanos())))
}

#[derive(Deserialize)]
struct QueryEvent {
   request: Option<Value>,
   get: Option<GetEvent>,

   /// A search request whose rewrites to list, with no search.
   suggest: Option<Value>,
   mode: Option<String>,
}

#[derive(Deserialize)]
struct GetEvent {
   index: String,
   ids: Vec<String>,
   epoch: Option<u64>,
   claims: Option<Vec<Claim>>,
}

/// An S3 client and the serving store over it, which a long-lived host keeps across
/// engines.
#[derive(Clone)]
struct Tiers {
   client: aws_sdk_s3::Client,
   serving: Arc<dyn BlobStore>,
   replica: Option<Arc<ReplicaStore>>,
   disk_cache: Option<Arc<DiskCache>>,
}

/// Where the query host keeps whole copies of vector matrices and small reads, each in a
/// subfolder of its own: ephemeral storage, which lasts as long as the execution
/// environment.
const LOCAL_DIRECTORY: &str = "/tmp";

pub struct QueryHost {
   settings: Settings,
   heat: Option<Arc<IndexHeat>>,
   seeding: Arc<AtomicBool>,
   shared: Mutex<Option<Tiers>>,
   warm: Mutex<Option<Arc<Engine>>>,
}

/// A local store that could be made, or none, saying why, since a host without one still
/// answers every query.
fn keep_or_log<S>(made: quarry::errors::Result<S>, name: &str) -> Option<Arc<S>> {
   made.map(Arc::new).inspect_err(|err| eprintln!("no {name}: {err}")).ok()
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
   mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl QueryHost {
   pub fn new(settings: Settings) -> QueryHost {
      let heat = settings.hot_indexes.map(|count| Arc::new(IndexHeat::new(count)));

      QueryHost { settings, heat, seeding: Arc::new(AtomicBool::new(false)), shared: Mutex::new(None), warm: Mutex::new(None) }
   }

   async fn make_tiers(&self) -> Tiers {
      let client = make_s3_client(None).await;
      let region = client.config().region().map(|region| region.to_string()).unwrap_or_else(|| "us-east-1".to_string());
      let bucket = self.settings.serving_bucket.clone();
      let serving: Arc<dyn BlobStore> = match self.settings.has_one_bucket {
         true => Arc::new(S3BlobStore::new(client.clone(), bucket)),
         false => {
            let store = ExpressStore::new(client.clone(), bucket, region, self.settings.max_sockets);

            Arc::new(store.with_read_only_sessions(self.settings.read_only_serving))
         }
      };

      Tiers { client, serving, replica: None, disk_cache: None }
   }

   /// The tiers a long-lived environment keeps, whose serving tier keeps small reads and
   /// whole vector matrices on local disk when those are configured.
   async fn make_shared_tiers(&self) -> Tiers {
      let tiers = self.make_tiers().await;
      let disk_cache = self.settings.disk_cache_bytes.and_then(|max_bytes| {
         keep_or_log(DiskCache::new(tiers.serving.clone(), DiskCacheOptions::new(LOCAL_DIRECTORY.into(), max_bytes)), "disk cache")
      });
      let serving = disk_cache.clone().map_or(tiers.serving.clone(), |cache| cache as Arc<dyn BlobStore>);
      let replica = self.settings.replica_bytes.and_then(|max_bytes| {
         let options = ReplicaOptions {
            streams: self.settings.replica_streams,
            heat: self.heat.clone(),
            min_queries: self.settings.replica_min_queries,
            ..ReplicaOptions::new(LOCAL_DIRECTORY.into(), max_bytes)
         };

         keep_or_log(ReplicaStore::new(serving.clone(), options), "local replica")
      });
      let serving = replica.clone().map_or(serving, |replica| replica as Arc<dyn BlobStore>);

      Tiers { serving, replica, disk_cache, ..tiers }
   }

   async fn get_shared(&self) -> Tiers {
      if let Some(tiers) = lock(&self.shared).clone() {
         return tiers;
      }

      let tiers = self.make_shared_tiers().await;

      *lock(&self.shared) = Some(tiers.clone());
      tiers
   }

   /// Queues copies of the warm indexes' objects, so the environment's first responses and
   /// the time after them fill its disk before their queries arrive. The listing goes
   /// through the warm engine, so its queries find the manifests already loaded.
   fn seed_warm_indexes(&self, engine: Arc<Engine>, tiers: &Tiers) {
      if self.settings.warm_indexes.is_empty() {
         return;
      }

      let Some(replica) = tiers.replica.clone() else {
         return;
      };
      let indexes = self.settings.warm_indexes.clone();
      let seeding = self.seeding.clone();

      seeding.store(true, Ordering::SeqCst);
      tokio::spawn(async move {
         let (objects, failures) = engine.list_warm_objects(&indexes, None).await;

         for failure in failures {
            eprintln!("{failure}");
         }

         replica.seed(objects);
         seeding.store(false, Ordering::SeqCst);
      });
   }

   /// Whether background copies remain, for the time after a response.
   pub fn is_busy(&self) -> bool {
      self.seeding.load(Ordering::SeqCst)
         || lock(&self.shared).as_ref().and_then(|tiers| tiers.replica.as_ref()).is_some_and(|replica| replica.is_copying())
   }

   fn make_engine(&self, tiers: &Tiers) -> Engine {
      let durable: Arc<dyn BlobStore> = Arc::new(S3BlobStore::new(tiers.client.clone(), self.settings.durable_bucket.clone()));

      // A cold query lists the commit log on the durable tier before it touches the
      // serving tier, so open the serving tier's connection and S3 Express session
      // meanwhile.
      if self.settings.warm_serving {
         let serving = tiers.serving.clone();

         tokio::spawn(async move {
            let _ = serving.head("warm").await;
         });
      }

      Engine::new(self.get_engine_options(durable, tiers.serving.clone()))
   }

   fn get_engine_options(&self, durable: Arc<dyn BlobStore>, serving: Arc<dyn BlobStore>) -> EngineOptions {
      EngineOptions {
         cache_bytes: self.settings.cache_bytes,
         index_heat: self.heat.clone(),
         has_one_tier: self.settings.has_one_bucket,
         ..EngineOptions::new(durable, serving)
      }
   }

   async fn get_engine(&self, mode: &str) -> Arc<Engine> {
      if mode == "warm" {
         if let Some(engine) = lock(&self.warm).clone() {
            return engine;
         }

         let tiers = self.get_shared().await;
         let engine = Arc::new(self.make_engine(&tiers));

         *lock(&self.warm) = Some(engine.clone());
         self.seed_warm_indexes(engine.clone(), &tiers);
         return engine;
      }

      let tiers = if mode == "coldcache" { self.get_shared().await } else { self.make_tiers().await };

      Arc::new(self.make_engine(&tiers))
   }

   pub async fn handle(&self, payload: Value) -> Result<Value, Diagnostic> {
      let is_new_environment = INVOCATIONS.fetch_add(1, Ordering::SeqCst) == 0;
      let started = Instant::now();
      let cpu_started = cpu_millis();
      let since_load_ms = started.duration_since(loaded_at()).as_secs_f64() * 1000.0;
      let event: QueryEvent = serde_json::from_value(payload).map_err(|err| failure(format!("not a query event: {err}")))?;
      let mode = event.mode.unwrap_or_else(|| "cold".to_string());
      let engine = self.get_engine(&mode).await;
      let mut out = match (event.request, event.get, event.suggest) {
         (_, Some(get), _) => run_get(&engine, get).await?,
         (_, None, Some(request)) => run_suggest(&engine, request).await?,
         (Some(request), None, None) => run_search(&engine, request).await?,
         (None, None, None) => return Err(failure("a query event needs a request, a get, or a suggest")),
      };

      // A cold engine's connections close as it and its stores drop here.
      drop(engine);

      let timing = [
         ("ms", json!(millis_since(started))),
         ("cpuMs", json!(cpu_millis() - cpu_started)),
         ("isNewEnvironment", json!(is_new_environment)),
         ("environment", json!(get_environment())),
         ("sinceLoadMs", json!(since_load_ms)),
      ];
      let mut answer: Map<String, Value> = timing.into_iter().map(|(key, value)| (key.to_string(), value)).collect();
      let (replica, disk_cache) = lock(&self.shared)
         .as_ref()
         .map(|tiers| (tiers.replica.as_ref().map(|replica| replica.get_stats()), tiers.disk_cache.as_ref().map(|cache| cache.get_stats())))
         .unwrap_or_default();

      if let Some(stats) = replica {
         answer.insert(
            "replica".to_string(),
            json!({ "readyObjects": stats.ready_objects, "readyBytes": stats.ready_bytes, "pendingObjects": stats.pending_objects }),
         );
      }
      if let Some(stats) = disk_cache {
         answer.insert("diskCache".to_string(), json!({ "objects": stats.objects, "bytes": stats.bytes }));
      }
      answer.append(&mut out);
      Ok(Value::Object(answer))
   }
}

async fn run_search(engine: &Engine, request: Value) -> Result<Map<String, Value>, Diagnostic> {
   let request: SearchRequest = serde_json::from_value(request).map_err(|err| failure(format!("not a search request: {err}")))?;
   let response = engine.search(request).await.map_err(to_failure)?;
   let Value::Object(mut full) = serde_json::to_value(response).map_err(failure)? else {
      return Err(failure("a search response is not an object"));
   };
   let mut out = Map::new();

   for key in ["epoch", "reads", "candidates", "hits"] {
      out.insert(key.to_string(), full.remove(key).unwrap_or(Value::Null));
   }

   for key in ["belowFloor", "facets", "rewrites"] {
      if let Some(value) = full.remove(key) {
         out.insert(key.to_string(), value);
      }
   }
   Ok(out)
}

/// What a query's caller learns of an engine error. A storage or network error can name
/// buckets, keys, and request IDs, so its text goes to the log and the caller gets a
/// fixed text. The other kinds describe the request or the index, and go back as they
/// are.
fn to_failure(err: QuarryError) -> Diagnostic {
   match err {
      QuarryError::Other(detail) => {
         eprintln!("query failed: {detail}");
         failure("the query could not be completed; the log of the function has the cause")
      }
      described => failure(described),
   }
}

/// A response's fields, or the response under `result` when it is not an object.
fn to_fields<T: serde::Serialize>(response: &T) -> Result<Map<String, Value>, Diagnostic> {
   match serde_json::to_value(response).map_err(failure)? {
      Value::Object(fields) => Ok(fields),
      other => Ok(Map::from_iter([("result".to_string(), other)])),
   }
}

async fn run_suggest(engine: &Engine, request: Value) -> Result<Map<String, Value>, Diagnostic> {
   let request: SearchRequest = serde_json::from_value(request).map_err(|err| failure(format!("not a search request: {err}")))?;

   to_fields(&engine.suggest(request).await.map_err(to_failure)?)
}

async fn run_get(engine: &Engine, get: GetEvent) -> Result<Map<String, Value>, Diagnostic> {
   to_fields(&engine.get(&get.index, &get.ids, get.epoch, get.claims).await.map_err(to_failure)?)
}

#[cfg(test)]
mod tests {
   use quarry::testing::memory_blob_store::MemoryBlobStore;

   use super::*;

   #[test]
   fn the_engine_knows_that_one_bucket_is_both_tiers() {
      for has_one_bucket in [false, true] {
         let host = QueryHost::new(Settings { has_one_bucket, ..Settings::default() });
         let store = Arc::new(MemoryBlobStore::new());

         assert_eq!(host.get_engine_options(store.clone(), store).has_one_tier, has_one_bucket);
      }
   }
}
