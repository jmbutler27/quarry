//! Opens the store that holds the indexes, and the local stores in front of it.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use quarry::cache::index_heat::IndexHeat;
use quarry::errors::{QuarryError, Result};
use quarry::storage::blob_store::{BlobMetadata, BlobStore, ByteRange, ListOptions, ListResult, PutResult};
use quarry::storage::disk_cache::{DiskCache, DiskCacheOptions};
use quarry::storage::fs_blob_store::FsBlobStore;
use quarry::storage::replica_store::{Eviction, ReplicaOptions, ReplicaStore};
use quarry::storage::s3_blob_store::S3BlobStore;
use quarry::storage::s3_client::make_s3_client;
use tokio::sync::Semaphore;

use crate::config::{Config, Source};
use crate::process::{get_free_bytes, raise_open_file_limit};

/// Open files that the process needs besides the copies that it keeps open: sockets, files
/// that are copied, and reads of copies that are not kept open.
const OTHER_OPEN_FILES: u64 = 512;

/// The part of the free disk that the local stores may use: files take whole blocks, and the
/// file system needs some of the disk itself.
const USABLE_DISK_PERCENT: u64 = 95;

/// How long one request to the store may take. A connection that dies without a word would
/// otherwise hold its caller for as long as the kernel waits, which is many minutes. The
/// largest read is one range of a copy.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// A store whose requests have a limit of time, and whose reads can have a limit of how many
/// are in flight: a search of an index that is not local makes thousands at once.
struct LimitedStore {
   inner: Arc<dyn BlobStore>,
   reads: Option<Semaphore>,
}

async fn limit_time<T>(request: impl Future<Output = Result<T>>) -> Result<T> {
   let timeout = |_| QuarryError::Other(format!("the store did not answer in {} seconds", REQUEST_TIMEOUT.as_secs()));

   tokio::time::timeout(REQUEST_TIMEOUT, request).await.map_err(timeout)?
}

#[async_trait]
impl BlobStore for LimitedStore {
   async fn get(&self, key: &str, range: Option<ByteRange>) -> Result<Bytes> {
      let _permit = match &self.reads {
         Some(reads) => Some(reads.acquire().await.map_err(QuarryError::other)?),
         None => None,
      };

      limit_time(self.inner.get(key, range)).await
   }

   async fn head(&self, key: &str) -> Result<Option<BlobMetadata>> {
      limit_time(self.inner.head(key)).await
   }

   async fn list(&self, prefix: &str, options: ListOptions) -> Result<ListResult> {
      limit_time(self.inner.list(prefix, options)).await
   }

   async fn put_if_absent(&self, key: &str, body: Bytes, crc64nvme: &str) -> Result<PutResult> {
      limit_time(self.inner.put_if_absent(key, body, crc64nvme)).await
   }

   async fn delete(&self, key: &str) -> Result<()> {
      limit_time(self.inner.delete(key)).await
   }
}

pub struct Stores {
   pub durable: Arc<dyn BlobStore>,
   pub replica: Arc<ReplicaStore>,
   pub disk_cache: Arc<DiskCache>,
   pub heat: Arc<IndexHeat>,
}

/// Opens the local stores in front of `durable`. Fails when the disk cannot hold them, so
/// that a wrong limit is found at the start and not when the disk is full.
pub fn open_local(durable: Arc<dyn BlobStore>, config: &Config) -> std::result::Result<Stores, String> {
   let heat = Arc::new(IndexHeat::new(config.hot_indexes));
   let limited = Arc::new(LimitedStore { inner: durable.clone(), reads: Some(Semaphore::new(config.max_sockets)) });
   let durable = Arc::new(LimitedStore { inner: durable, reads: None });
   let cache_options = DiskCacheOptions::new(config.local_directory.clone(), config.disk_cache_bytes);
   let disk_cache = Arc::new(DiskCache::new(limited, cache_options).map_err(|err| err.to_string())?);
   let max_open_copies = (raise_open_file_limit().saturating_sub(OTHER_OPEN_FILES) as usize).clamp(1, config.max_open_copies);
   let replica_options = ReplicaOptions {
      streams: config.replica_streams,
      suffixes: Vec::new(),
      heat: Some(heat.clone()),
      eviction: Eviction::LeastRecentlyQueried,
      max_open_copies,
      reads_in_flight: config.replica_reads_in_flight,
      ..ReplicaOptions::new(config.local_directory.clone(), config.replica_bytes)
   };
   let replica = Arc::new(ReplicaStore::new(disk_cache.clone(), replica_options).map_err(|err| err.to_string())?);

   // Both stores have emptied their folders, so what is free now is what they can use.
   let free = get_free_bytes(&config.local_directory).map_err(|err| format!("cannot read the size of LOCAL_DIRECTORY: {err}"))?;
   let wanted = config.replica_bytes.saturating_add(config.disk_cache_bytes);

   if wanted > free / 100 * USABLE_DISK_PERCENT {
      let to_mib = |bytes: u64| bytes / (1024 * 1024);

      return Err(format!(
         "REPLICA_MB and DISK_CACHE_MB need {} MiB, more than {USABLE_DISK_PERCENT}% of the {} MiB that LOCAL_DIRECTORY has free",
         to_mib(wanted),
         to_mib(free)
      ));
   }

   Ok(Stores { durable, replica, disk_cache, heat })
}

pub async fn open(config: &Config) -> std::result::Result<Stores, String> {
   let durable: Arc<dyn BlobStore> = match &config.source {
      Source::Bucket(bucket) => Arc::new(S3BlobStore::new(make_s3_client(None).await, bucket.clone())),
      Source::Directory(directory) => Arc::new(FsBlobStore::new(directory)),
   };

   open_local(durable, config)
}
