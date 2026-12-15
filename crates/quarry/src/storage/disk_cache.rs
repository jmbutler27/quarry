//! A read-through cache of small immutable reads kept as local files, such as on a
//! function host's ephemeral storage (docs/query.md#the-disk-cache). Every index a worker
//! serves shares it. A read is kept only the second time it is seen, so reads that never
//! repeat (a rarely searched index's one query) do not displace reads that do; the copy to
//! disk starts after the read returns, so a request never waits on it.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use bytes::Bytes;
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::errors::{QuarryError, Result};
use crate::metrics::read_context::record_local_read;
use crate::storage::blob_store::{BlobMetadata, BlobStore, ByteRange, ListOptions, ListResult, PutResult};

/// The largest read kept when the options leave it out.
pub const DEFAULT_MAX_OBJECT_BYTES: u64 = 4 * 1024 * 1024;

/// How many first sightings are remembered before the memory of them starts over.
const SEEN_LIMIT: usize = 1 << 20;

/// Copies to disk in flight at most; a read that would start another is not kept.
const WRITES_IN_FLIGHT: usize = 32;

/// Kept files larger than this are read on a blocking thread rather than inline.
const INLINE_READ_BYTES: u64 = 64 * 1024;

/// The disk that a file takes is a whole number of blocks of this size. Most kept reads are
/// smaller than one block, so counting only their bytes would fill the disk many times over.
const BLOCK_BYTES: u64 = 4096;

/// The subfolder of `DiskCacheOptions::directory` that holds the files.
const SUBFOLDER: &str = "quarry-disk-cache";

pub struct DiskCacheOptions {
   /// The folder in which the cache keeps its own subfolder, `quarry-disk-cache`. Only the
   /// subfolder is emptied when the cache starts, so a wrong folder loses no other files.
   pub directory: PathBuf,
   /// The most bytes of disk that the files take; past it, the least recently used are removed until the
   /// rest fit in 90% of it.
   pub max_bytes: u64,
   /// The largest read kept; larger reads pass through.
   pub max_object_bytes: u64,
}

impl DiskCacheOptions {
   /// Options with every default.
   pub fn new(directory: PathBuf, max_bytes: u64) -> DiskCacheOptions {
      DiskCacheOptions { directory, max_bytes, max_object_bytes: DEFAULT_MAX_OBJECT_BYTES }
   }
}

type Digest32 = [u8; 32];

struct Entry {
   size: u64,
   last_used: u64,
}

#[derive(Default)]
struct State {
   entries: HashMap<Digest32, Entry>,
   seen: HashSet<Digest32>,

   /// The reads that are being written. Two writers of one read would share a file.
   writing: HashSet<Digest32>,
   bytes: u64,
   tick: u64,
}

struct Shared {
   inner: Arc<dyn BlobStore>,
   options: DiskCacheOptions,
   state: Mutex<State>,
   writes: AtomicUsize,
}

/// What a disk cache holds, for reporting.
#[derive(Debug, Clone, Copy, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiskCacheStats {
   pub objects: usize,
   /// The disk that the files take.
   pub bytes: u64,
}

pub struct DiskCache {
   shared: Arc<Shared>,
}

fn to_error(err: std::io::Error) -> QuarryError {
   QuarryError::Other(format!("disk cache: {err}"))
}

/// The disk that a file of `size` bytes takes.
fn get_disk_bytes(size: u64) -> u64 {
   size.div_ceil(BLOCK_BYTES) * BLOCK_BYTES
}

fn get_digest(key: &str, range: Option<ByteRange>) -> Digest32 {
   let mut hasher = Sha256::new();

   hasher.update(key.as_bytes());
   if let Some(range) = range {
      hasher.update(b"\0");
      hasher.update(range.offset.to_le_bytes());
      hasher.update(range.length.to_le_bytes());
   }
   hasher.finalize().into()
}

impl DiskCache {
   pub fn new(inner: Arc<dyn BlobStore>, options: DiskCacheOptions) -> Result<DiskCache> {
      let options = DiskCacheOptions { directory: options.directory.join(SUBFOLDER), ..options };
      let _ = std::fs::remove_dir_all(&options.directory);

      std::fs::create_dir_all(&options.directory).map_err(to_error)?;

      let shared = Shared { inner, options, state: Mutex::new(State::default()), writes: AtomicUsize::new(0) };

      Ok(DiskCache { shared: Arc::new(shared) })
   }

   pub fn get_stats(&self) -> DiskCacheStats {
      let state = self.shared.lock();

      DiskCacheStats { objects: state.entries.len(), bytes: state.bytes }
   }
}

impl Shared {
   fn lock(&self) -> MutexGuard<'_, State> {
      self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
   }

   fn get_path(&self, digest: &Digest32) -> PathBuf {
      self.options.directory.join(hex::encode(digest))
   }

   /// The size of the digest's file, if it has one, marking it as just used.
   fn get_kept_size(&self, digest: &Digest32) -> Option<u64> {
      let mut state = self.lock();
      let state = &mut *state;
      let entry = state.entries.get_mut(digest)?;

      state.tick += 1;
      entry.last_used = state.tick;
      Some(entry.size)
   }

   async fn read_kept(&self, digest: &Digest32, size: u64) -> std::io::Result<Vec<u8>> {
      let path = self.get_path(digest);

      if size <= INLINE_READ_BYTES {
         return std::fs::read(path);
      }
      tokio::task::spawn_blocking(move || std::fs::read(path)).await.map_err(std::io::Error::other)?
   }

   fn forget(&self, digest: &Digest32) {
      let mut state = self.lock();

      if let Some(entry) = state.entries.remove(digest) {
         state.bytes -= get_disk_bytes(entry.size);
      }
   }

   /// Whether a read just returned should be kept: the second sighting of a small read. The
   /// caller must then `keep` it.
   fn is_admitted(&self, digest: &Digest32, size: u64) -> bool {
      if size > self.options.max_object_bytes || self.writes.load(Ordering::Relaxed) >= WRITES_IN_FLIGHT {
         return false;
      }

      let mut state = self.lock();

      if state.entries.contains_key(digest) || state.writing.contains(digest) {
         return false;
      }
      if state.seen.remove(digest) {
         state.writing.insert(*digest);
         return true;
      }
      if state.seen.len() >= SEEN_LIMIT {
         state.seen.clear();
      }
      state.seen.insert(*digest);
      false
   }

   /// Record a written file, then remove the least recently used past the bound. Files are
   /// deleted after the lock is released, since every read takes it.
   fn add(&self, digest: Digest32, size: u64) {
      let victims = self.record(digest, size);

      for digest in victims {
         let _ = std::fs::remove_file(self.get_path(&digest));
      }
   }

   fn record(&self, digest: Digest32, size: u64) -> Vec<Digest32> {
      let mut state = self.lock();

      state.tick += 1;

      let tick = state.tick;

      if let Some(replaced) = state.entries.insert(digest, Entry { size, last_used: tick }) {
         state.bytes -= get_disk_bytes(replaced.size);
      }
      state.bytes += get_disk_bytes(size);

      if state.bytes <= self.options.max_bytes {
         return Vec::new();
      }

      let target = self.options.max_bytes / 10 * 9;
      let mut oldest: Vec<(u64, Digest32)> = state.entries.iter().map(|(digest, entry)| (entry.last_used, *digest)).collect();

      oldest.sort_unstable();

      let mut victims = Vec::new();

      for (_, digest) in oldest {
         if state.bytes <= target {
            break;
         }
         if let Some(entry) = state.entries.remove(&digest) {
            state.bytes -= get_disk_bytes(entry.size);
            victims.push(digest);
         }
      }
      victims
   }

   fn keep(self: &Arc<Self>, digest: Digest32, bytes: Bytes) {
      let shared = self.clone();

      self.writes.fetch_add(1, Ordering::Relaxed);
      tokio::task::spawn_blocking(move || {
         let path = shared.get_path(&digest);
         let partial = path.with_extension("part");
         let written = std::fs::write(&partial, &bytes).and_then(|()| std::fs::rename(&partial, &path));

         match written {
            Ok(()) => shared.add(digest, bytes.len() as u64),
            Err(_) => {
               let _ = std::fs::remove_file(&partial);
            }
         }
         shared.lock().writing.remove(&digest);
         shared.writes.fetch_sub(1, Ordering::Relaxed);
      });
   }
}

#[async_trait]
impl BlobStore for DiskCache {
   async fn get(&self, key: &str, range: Option<ByteRange>) -> Result<Bytes> {
      let is_small = range.is_none_or(|range| range.length <= self.shared.options.max_object_bytes);

      if !is_small {
         return self.shared.inner.get(key, range).await;
      }

      let digest = get_digest(key, range);

      if let Some(size) = self.shared.get_kept_size(&digest) {
         match self.shared.read_kept(&digest, size).await {
            Ok(bytes) if bytes.len() as u64 == size => {
               record_local_read(size);
               return Ok(Bytes::from(bytes));
            }
            Ok(_) | Err(_) => self.shared.forget(&digest),
         }
      }

      let bytes = self.shared.inner.get(key, range).await?;

      if self.shared.is_admitted(&digest, bytes.len() as u64) {
         self.shared.keep(digest, bytes.clone());
      }
      Ok(bytes)
   }

   async fn head(&self, key: &str) -> Result<Option<BlobMetadata>> {
      self.shared.inner.head(key).await
   }

   async fn list(&self, prefix: &str, options: ListOptions) -> Result<ListResult> {
      self.shared.inner.list(prefix, options).await
   }

   async fn put_if_absent(&self, key: &str, body: Bytes, crc64nvme: &str) -> Result<PutResult> {
      self.shared.inner.put_if_absent(key, body, crc64nvme).await
   }

   async fn delete(&self, key: &str) -> Result<()> {
      self.shared.inner.delete(key).await
   }
}

#[cfg(test)]
mod tests {
   use std::time::Duration;

   use super::*;
   use crate::storage::fs_blob_store::FsBlobStore;

   fn make_root() -> PathBuf {
      let mut random = [0u8; 8];

      getrandom::fill(&mut random).unwrap();
      std::env::temp_dir().join(format!("quarry-disk-cache-test-{}", hex::encode(random)))
   }

   async fn wait_for_objects(cache: &DiskCache, objects: usize) {
      for _ in 0..200 {
         if cache.get_stats().objects == objects {
            return;
         }
         tokio::time::sleep(Duration::from_millis(5)).await;
      }
      panic!("the cache never held {objects} objects");
   }

   #[tokio::test]
   async fn empties_only_its_own_subfolder_when_it_starts() {
      let root = make_root();
      let inner = Arc::new(FsBlobStore::with_sync(root.join("store"), false));

      std::fs::create_dir_all(root.join(SUBFOLDER)).unwrap();
      std::fs::write(root.join("other.txt"), b"keep").unwrap();
      std::fs::write(root.join(SUBFOLDER).join("old"), b"drop").unwrap();

      DiskCache::new(inner, DiskCacheOptions { directory: root.clone(), max_bytes: 1000, max_object_bytes: 50 }).unwrap();

      assert!(root.join("other.txt").exists());
      assert!(!root.join(SUBFOLDER).join("old").exists());

      std::fs::remove_dir_all(&root).unwrap();
   }

   #[tokio::test]
   async fn keeps_a_read_the_second_time_and_serves_it_from_disk() {
      let root = make_root();
      let inner = Arc::new(FsBlobStore::with_sync(root.join("store"), false));
      let body = Bytes::from((0u8..=99).collect::<Vec<u8>>());

      inner.put_if_absent("k", body.clone(), &crate::formats::crc64nvme::crc64nvme_base64(&body)).await.unwrap();

      let options = DiskCacheOptions { directory: root.join("cache"), max_bytes: 10 * BLOCK_BYTES, max_object_bytes: 50 };
      let cache = DiskCache::new(inner, options).unwrap();
      let range = Some(ByteRange { offset: 10, length: 20 });

      cache.get("k", range).await.unwrap();
      tokio::time::sleep(Duration::from_millis(20)).await;
      assert_eq!(cache.get_stats().objects, 0);

      assert_eq!(cache.get("k", range).await.unwrap(), body.slice(10..30));
      wait_for_objects(&cache, 1).await;

      // Too large to keep, however often it is read.
      cache.get("k", None).await.unwrap();
      cache.get("k", None).await.unwrap();
      tokio::time::sleep(Duration::from_millis(20)).await;
      assert_eq!(cache.get_stats().objects, 1);

      std::fs::remove_dir_all(root.join("store")).unwrap();
      assert_eq!(cache.get("k", range).await.unwrap(), body.slice(10..30));
      std::fs::remove_dir_all(&root).unwrap();
   }

   #[tokio::test]
   async fn counts_a_read_kept_twice_once() {
      let root = make_root();
      let inner = Arc::new(FsBlobStore::with_sync(root.join("store"), false));
      let cache = DiskCache::new(inner, DiskCacheOptions::new(root.join("cache"), 10 * BLOCK_BYTES)).unwrap();
      let digest = get_digest("k", None);

      // Many requests at the same time can each start to keep the same read.
      cache.shared.add(digest, 40);
      cache.shared.add(digest, 40);

      assert_eq!((cache.get_stats().objects, cache.get_stats().bytes), (1, BLOCK_BYTES));
      std::fs::remove_dir_all(&root).unwrap();
   }

   #[tokio::test]
   async fn one_read_is_written_by_one_writer_at_a_time() {
      let root = make_root();
      let inner = Arc::new(FsBlobStore::with_sync(root.join("store"), false));
      let cache = DiskCache::new(inner, DiskCacheOptions::new(root.join("cache"), 10 * BLOCK_BYTES)).unwrap();
      let digest = get_digest("k", None);
      let admit = || cache.shared.is_admitted(&digest, 40);

      assert_eq!([admit(), admit(), admit(), admit()], [false, true, false, false], "the second sighting writes the file");

      cache.shared.keep(digest, Bytes::from(vec![1u8; 40]));
      wait_for_objects(&cache, 1).await;
      cache.shared.forget(&digest);
      assert_eq!([admit(), admit()], [false, true], "and can do so again when the file is gone");
      std::fs::remove_dir_all(&root).unwrap();
   }

   #[tokio::test]
   async fn a_file_of_another_length_is_not_an_answer() {
      let root = make_root();
      let inner = Arc::new(FsBlobStore::with_sync(root.join("store"), false));
      let body = Bytes::from(vec![1u8; 40]);

      inner.put_if_absent("k", body.clone(), &crate::formats::crc64nvme::crc64nvme_base64(&body)).await.unwrap();

      let cache = DiskCache::new(inner, DiskCacheOptions::new(root.join("cache"), 10 * BLOCK_BYTES)).unwrap();

      cache.get("k", None).await.unwrap();
      cache.get("k", None).await.unwrap();
      wait_for_objects(&cache, 1).await;
      std::fs::write(cache.shared.get_path(&get_digest("k", None)), [1u8; 7]).unwrap();
      assert_eq!(cache.get("k", None).await.unwrap(), body);
      std::fs::remove_dir_all(&root).unwrap();
   }

   #[tokio::test]
   async fn removes_the_least_recently_used_past_the_bound() {
      let root = make_root();
      let inner = Arc::new(FsBlobStore::with_sync(root.join("store"), false));
      let body = Bytes::from(vec![1u8; 40]);
      let crc = crate::formats::crc64nvme::crc64nvme_base64(&body);

      for key in ["a", "b", "c"] {
         inner.put_if_absent(key, body.clone(), &crc).await.unwrap();
      }

      let options = DiskCacheOptions { directory: root.join("cache"), max_bytes: 5 * BLOCK_BYTES / 2, max_object_bytes: 50 };
      let cache = DiskCache::new(inner, options).unwrap();

      for (key, objects) in [("a", 1), ("b", 2)] {
         cache.get(key, None).await.unwrap();
         cache.get(key, None).await.unwrap();
         wait_for_objects(&cache, objects).await;
      }
      cache.get("a", None).await.unwrap();
      cache.get("c", None).await.unwrap();
      cache.get("c", None).await.unwrap();
      for _ in 0..200 {
         if cache.shared.lock().entries.contains_key(&get_digest("c", None)) {
            break;
         }
         tokio::time::sleep(Duration::from_millis(5)).await;
      }

      let state = cache.shared.lock();

      assert!(state.entries.contains_key(&get_digest("a", None)) && !state.entries.contains_key(&get_digest("b", None)));
      assert_eq!(state.bytes, 2 * BLOCK_BYTES, "each file of 40 bytes takes a block");
      drop(state);
      std::fs::remove_dir_all(&root).unwrap();
   }
}
