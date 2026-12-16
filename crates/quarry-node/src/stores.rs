//! Opens what one `Quarry` shares for its lifetime: the two storage tiers, as the other
//! hosts open them (docs/run-modes.md), and the engine and producer over them.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use quarry::build::log::get_index_prefix;
use quarry::cache::index_heat::IndexHeat;
use quarry::cache::warm_objects::WarmObjects;
use quarry::engine::{Engine, EngineOptions, GcOptions};
use quarry::producer::producer::Producer;
use quarry::storage::blob_store::BlobStore;
use quarry::storage::disk_cache::{DiskCache, DiskCacheOptions};
use quarry::storage::express_store::ExpressStore;
use quarry::storage::fs_blob_store::FsBlobStore;
use quarry::storage::replica_store::{ReplicaOptions, ReplicaStore, DEFAULT_MIN_QUERIES, DEFAULT_STREAMS};
use quarry::storage::s3_blob_store::S3BlobStore;
use quarry::storage::s3_client::make_s3_client;
use serde::Deserialize;

use crate::outcome::{invalid_arg, Failure};

const MIB: u64 = 1024 * 1024;
const DEFAULT_MAX_SOCKETS: usize = 64;
/// `QuarryOptions` in `index.d.ts`.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Options {
   durable_bucket: Option<String>,
   serving_bucket: Option<String>,
   data_directory: Option<PathBuf>,
   cache_mb: Option<u64>,
   disk_cache_directory: Option<PathBuf>,
   disk_cache_mb: Option<u64>,
   replica_directory: Option<PathBuf>,
   replica_mb: Option<u64>,
   replica_streams: Option<usize>,
   replica_min_queries: Option<f64>,
   hot_indexes: Option<usize>,
   warm_indexes: Option<Vec<String>>,
   warm_objects: Option<WarmObjects>,
   max_sockets: Option<usize>,
   read_only_serving: Option<bool>,
   compress_parts: Option<bool>,
}

struct Tiers {
   durable: Arc<dyn BlobStore>,
   serving: Arc<dyn BlobStore>,
   has_one_tier: bool,

   /// What a collection run cleans up and names itself: `GcOptions`' `local_roots` and `mode`.
   local_roots: Vec<PathBuf>,
   mode: &'static str,
}

pub struct Opened {
   pub engine: Engine,
   pub producer: Producer,

   /// The local replica of the serving tier's vector objects, when the options give one.
   pub replica: Option<Arc<ReplicaStore>>,

   /// The indexes to copy to the replica as the process starts, and which of their objects.
   pub warm_indexes: Vec<String>,
   pub warm_objects: WarmObjects,

   /// Each warm index, with the objects that `warm` copied of it and the epoch that a
   /// search last read of it since, to tell when a new epoch has objects to copy.
   warmed: Mutex<HashMap<String, (WarmObjects, Option<u64>)>>,
   local_roots: Vec<PathBuf>,
   mode: &'static str,
}

impl Opened {
   /// Queues copies of the objects of these indexes to the local replica, and pins them
   /// (docs/query.md#warming-a-new-worker). The copies of objects that an earlier call
   /// pinned for one of these indexes, and that its newest epoch no longer has, are
   /// removed. Returns the count of objects; 0 without a replica.
   pub async fn warm(&self, indexes: &[String], objects: WarmObjects) -> usize {
      let Some(replica) = self.replica.clone() else {
         return 0;
      };

      // An index that is warm no more may be gone, so it is not listed.
      if objects == WarmObjects::None {
         let mut warmed = self.lock_warmed();

         // All copies, because one that was made while a call changed what to keep has no pin.
         for index in indexes {
            warmed.remove(index);
            replica.retain_index(index, &HashSet::new());
         }
         return 0;
      }

      {
         let mut warmed = self.lock_warmed();

         for index in indexes {
            let epoch = warmed.get(index).and_then(|(_, epoch)| *epoch);

            warmed.insert(index.clone(), (objects, epoch));
         }
      }

      self.copy_warm(&replica, indexes, objects).await
   }

   /// Copy the objects of a warm index again, for a new epoch. Does nothing when the index was
   /// released in the meantime.
   pub async fn warm_again(&self, index: &str, objects: WarmObjects) {
      if let Some(replica) = self.replica.clone().filter(|_| self.is_warm(index)) {
         self.copy_warm(&replica, &[index.to_string()], objects).await;
      }
   }

   fn is_warm(&self, index: &str) -> bool {
      self.lock_warmed().contains_key(index)
   }

   async fn copy_warm(&self, replica: &ReplicaStore, indexes: &[String], objects: WarmObjects) -> usize {
      let _seeding = crate::after::Seeding::begin();
      let (listed, failures) = self.engine.list_warm_objects(indexes, objects.list_roles()).await;

      for failure in failures {
         eprintln!("{failure}");
      }

      let count = listed.len();

      // An index can be released while its objects are listed, and must then stay so. The lock
      // lasts until the copies are asked for, or a release could come between.
      let warmed = self.lock_warmed();
      let released: Vec<String> =
         indexes.iter().filter(|index| !warmed.contains_key(*index)).map(|index| get_index_prefix(index)).collect();
      let kept = listed.into_iter().filter(|(key, _)| !released.iter().any(|prefix| key.starts_with(prefix)));

      replica.reseed(indexes, kept);
      count
   }

   fn lock_warmed(&self) -> std::sync::MutexGuard<'_, HashMap<String, (WarmObjects, Option<u64>)>> {
      self.warmed.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
   }

   /// Records the newest epoch that a search read of an index. Returns the objects to
   /// warm again when the index is warm and the epoch is newer than each one that a
   /// search read before: a new epoch has new objects, and a merge leaves the old ones
   /// unused. The first search after `warm` also warms again, because a build can publish
   /// an epoch between the two. A search of an older epoch, which a request can pin,
   /// changes nothing.
   pub fn take_new_epoch(&self, index: &str, epoch: u64) -> Option<WarmObjects> {
      let mut warmed = self.lock_warmed();
      let (objects, newest) = warmed.get_mut(index)?;

      if newest.is_some_and(|newest| epoch <= newest) {
         return None;
      }

      *newest = Some(epoch);
      Some(*objects)
   }

   /// A full collection run's options, serving-tier sweep included.
   pub fn gc_options(&self) -> GcOptions {
      GcOptions { local_roots: self.local_roots.clone(), mode: self.mode.to_string(), ..GcOptions::default() }
   }
}

fn open_local(data: &Path) -> Tiers {
   let root = std::path::absolute(data).unwrap_or_else(|_| data.to_path_buf());
   let durable_root = root.join("durable");
   let serving_root = root.join("serving");

   Tiers {
      durable: Arc::new(FsBlobStore::new(&durable_root)),
      serving: Arc::new(FsBlobStore::new(&serving_root)),
      has_one_tier: false,
      local_roots: vec![durable_root, serving_root],
      mode: "local",
   }
}

async fn open_remote(durable_bucket: &str, serving_bucket: Option<&str>, max_sockets: usize, is_read_only: bool) -> Tiers {
   // The serving tier's adapter needs a TLS provider; one the process already installed
   // serves as well.
   let _ = rustls::crypto::ring::default_provider().install_default();

   let client = make_s3_client(None).await;
   let region = client.config().region().map(|region| region.to_string()).unwrap_or_else(|| "us-east-1".to_string());
   let durable: Arc<dyn BlobStore> = Arc::new(S3BlobStore::new(client.clone(), durable_bucket.to_string()));
   let serving: Arc<dyn BlobStore> = match serving_bucket {
      Some(bucket) => Arc::new(ExpressStore::new(client, bucket.to_string(), region, max_sockets).with_read_only_sessions(is_read_only)),
      None => durable.clone(),
   };

   Tiers { durable, serving, has_one_tier: serving_bucket.is_none(), local_roots: Vec::new(), mode: "remote" }
}

async fn open_tiers(options: &Options) -> Result<Tiers, Failure> {
   let max_sockets = options.max_sockets.unwrap_or(DEFAULT_MAX_SOCKETS);
   let is_read_only = options.read_only_serving.unwrap_or(false);

   if is_read_only && options.serving_bucket.is_none() {
      return Err(invalid_arg("readOnlyServing needs a servingBucket"));
   }

   match (&options.data_directory, &options.durable_bucket, &options.serving_bucket) {
      (Some(data), None, None) => Ok(open_local(data)),
      (None, Some(durable), serving) => Ok(open_remote(durable, serving.as_deref(), max_sockets, is_read_only).await),
      (None, None, _) => Err(invalid_arg("open needs a durableBucket or a dataDirectory")),
      (Some(_), _, _) => Err(invalid_arg("open takes a dataDirectory or buckets, not both")),
   }
}

/// The serving tier behind a disk cache, when the options give one a folder and a size.
fn with_disk_cache(serving: Arc<dyn BlobStore>, options: &Options) -> Result<Arc<dyn BlobStore>, Failure> {
   match (&options.disk_cache_directory, options.disk_cache_mb) {
      (None, None) => Ok(serving),
      (Some(directory), Some(mb)) => {
         let cache_options = DiskCacheOptions::new(directory.clone(), mb.saturating_mul(MIB));

         Ok(Arc::new(DiskCache::new(serving, cache_options)?))
      }
      _ => Err(invalid_arg("diskCacheDirectory and diskCacheMb must be given together")),
   }
}

/// A local replica over the serving tier, when the options give one a folder and a size.
/// Vector reads are never cached in memory, so without it every vector query reads its
/// matrices from storage (docs/query.md#the-local-replica).
fn make_replica(
   serving: Arc<dyn BlobStore>,
   options: &Options,
   heat: Option<Arc<IndexHeat>>,
) -> Result<Option<Arc<ReplicaStore>>, Failure> {
   match (&options.replica_directory, options.replica_mb) {
      (None, None) => Ok(None),
      (Some(directory), Some(mb)) => {
         let replica_options = ReplicaOptions {
            streams: options.replica_streams.unwrap_or(DEFAULT_STREAMS).max(1),
            heat,
            min_queries: options.replica_min_queries.unwrap_or(DEFAULT_MIN_QUERIES),
            ..ReplicaOptions::new(directory.clone(), mb.saturating_mul(MIB))
         };

         let replica = Arc::new(ReplicaStore::new(serving, replica_options)?);

         crate::after::watch(&replica);
         Ok(Some(replica))
      }
      _ => Err(invalid_arg("replicaDirectory and replicaMb must be given together")),
   }
}

pub async fn open(options: Options) -> Result<Opened, Failure> {
   let tiers = open_tiers(&options).await?;
   let serving = with_disk_cache(tiers.serving, &options)?;
   let heat = options.hot_indexes.map(|count| Arc::new(IndexHeat::new(count)));
   let replica = make_replica(serving.clone(), &options, heat.clone())?;
   let serving = replica.clone().map_or(serving, |replica| replica as Arc<dyn BlobStore>);
   let producer = Producer::new(tiers.durable.clone()).with_compressed_parts(options.compress_parts.unwrap_or(false));
   let engine = Engine::new(EngineOptions {
      cache_bytes: options.cache_mb.map(|mb| mb.saturating_mul(MIB)),
      index_heat: heat,
      has_one_tier: tiers.has_one_tier,
      ..EngineOptions::new(tiers.durable, serving)
   });

   Ok(Opened {
      engine,
      producer,
      replica,
      warm_indexes: options.warm_indexes.unwrap_or_default(),
      warm_objects: options.warm_objects.unwrap_or_default(),
      warmed: Mutex::new(HashMap::new()),
      local_roots: tiers.local_roots,
      mode: tiers.mode,
   })
}
