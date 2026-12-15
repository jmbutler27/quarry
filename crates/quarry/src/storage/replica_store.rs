//! A store that keeps whole local copies of chosen objects, such as a segment's vector
//! matrices, on local disk (a function host's ephemeral storage). The first read of a
//! chosen object queues a copy and goes to the inner store; a background task copies the
//! object in large ranged reads, a few at a time; once the copy is whole, every read of
//! that object, of any range, comes from the local file. Objects are immutable, so a copy
//! is correct for as long as it exists, and a copy that fails only leaves reads where
//! they were.
//!
//! When one worker serves many indexes, the replica is given their query counts: it copies
//! only objects of indexes queried often enough recently, and makes room by removing the
//! copies of indexes queried less than the one that needs it, so a rarely searched index
//! never displaces a popular one.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use sha2::{Digest, Sha256};

use crate::cache::index_heat::IndexHeat;
use crate::errors::{QuarryError, Result};
use crate::metrics::read_context::record_local_read;
use crate::storage::blob_store::{BlobMetadata, BlobStore, ByteRange, ListOptions, ListResult, PutResult};

fn to_error(err: std::io::Error) -> QuarryError {
   QuarryError::Other(format!("local replica: {err}"))
}

/// How long a failed copy waits before a read may queue it again.
const RETRY_AFTER: Duration = Duration::from_secs(30);

/// The most copies kept open between reads when the options leave it out. A host's process
/// may hold few open files (1,024 on Lambda) and a replica of many indexes holds thousands
/// of copies, but a few hundred copies take nearly all of an index's reads.
pub const DEFAULT_MAX_OPEN_COPIES: usize = 256;

/// The subfolder of `ReplicaOptions::directory` that holds the copies.
const SUBFOLDER: &str = "quarry-replica";

pub struct ReplicaOptions {
   /// The folder in which the store keeps its own subfolder, `quarry-replica`. Only the
   /// subfolder is emptied when the store starts, so a wrong folder loses no other files.
   pub directory: PathBuf,
   /// The most bytes of copies kept; the least recently read are removed to make room.
   pub max_bytes: u64,
   /// Bytes per ranged read while copying.
   pub chunk_bytes: u64,
   /// Ranged reads in flight while copying, kept low so copies leave queries the network.
   pub streams: usize,
   /// Key suffixes of the objects to copy, most wanted first: a copy of an object whose
   /// suffix comes earlier starts before one whose suffix comes later.
   pub suffixes: Vec<String>,
   /// Query counts per index, when the worker serves many; without them every chosen
   /// object is copied on its first read and room is made by least-recent read.
   pub heat: Option<Arc<IndexHeat>>,
   /// With `heat`, the decayed query count an index needs before its objects are copied.
   pub min_queries: f64,
   /// The most copies kept open between reads.
   pub max_open_copies: usize,
}

/// The vector objects of a segment, the signatures and row maps that every probe scans
/// first.
const VECTOR_SUFFIXES: [&str; 3] = ["/binary.bin", "/rowmap.bin", "/i8.bin"];

pub const DEFAULT_CHUNK_BYTES: u64 = 8 * 1024 * 1024;
pub const DEFAULT_STREAMS: usize = 4;
pub const DEFAULT_MIN_QUERIES: f64 = 4.0;

impl ReplicaOptions {
   /// Options with every default, which copy the vector objects that reads ask for.
   pub fn new(directory: PathBuf, max_bytes: u64) -> ReplicaOptions {
      ReplicaOptions {
         directory,
         max_bytes,
         chunk_bytes: DEFAULT_CHUNK_BYTES,
         streams: DEFAULT_STREAMS,
         suffixes: VECTOR_SUFFIXES.iter().map(|suffix| suffix.to_string()).collect(),
         heat: None,
         min_queries: DEFAULT_MIN_QUERIES,
         max_open_copies: DEFAULT_MAX_OPEN_COPIES,
      }
   }
}

enum Entry {
   Queued,
   Copying,
   // A read opens the copy's file and keeps it open for later reads, up to
   // `max_open_copies`. Reads use `pread`, not a map of the file: when memory is short, a
   // map's page faults read ahead and push out pages that other reads need.
   Ready { size: u64, last_read: u64, file: Option<Arc<File>> },
   Failed { at: Instant },
}

#[derive(Default)]
struct State {
   entries: HashMap<String, Entry>,
   /// Keys a host seeded, copied ahead of every suffix's queue.
   seeds: VecDeque<String>,
   /// Every seeded key, with its size when the host knew it. Their copies are pinned:
   /// never removed for another key's.
   seeded: HashMap<String, Option<u64>>,
   queues: Vec<VecDeque<String>>,
   bytes: u64,
   reads: u64,
   /// The keys whose copies are open, so that closing some does not look at every copy.
   open: HashSet<String>,
   is_copying: bool,
}

impl State {
   /// Remove a ready copy's entry, its bytes, and its open file; its size, or `None` when
   /// the key has no ready copy.
   fn remove_ready(&mut self, key: &str) -> Option<u64> {
      let Some(Entry::Ready { size, .. }) = self.entries.get(key) else {
         return None;
      };
      let size = *size;

      self.entries.remove(key);
      self.open.remove(key);
      self.bytes -= size;
      Some(size)
   }

   /// Close the tenth of the open copies that were read least recently, so that a worker
   /// whose reads need more copies than it may keep open does not sort them on each read.
   /// A read that holds a closed copy's file finishes.
   fn close_least_recent(&mut self) {
      let entries = &self.entries;
      let get_last_read = |key: &String| match entries.get(key) {
         Some(Entry::Ready { last_read, .. }) => *last_read,
         _ => 0,
      };
      let mut oldest_first: Vec<(u64, String)> = self.open.iter().map(|key| (get_last_read(key), key.clone())).collect();

      oldest_first.sort_unstable();

      for (_, key) in oldest_first.into_iter().take(self.open.len().div_ceil(10)) {
         self.open.remove(&key);

         if let Some(Entry::Ready { file, .. }) = self.entries.get_mut(&key) {
            *file = None;
         }
      }
   }
}

struct Shared {
   inner: Arc<dyn BlobStore>,
   options: ReplicaOptions,
   state: Mutex<State>,
}

/// What a replica holds, for reporting.
#[derive(Debug, Clone, Copy, Default)]
pub struct ReplicaStats {
   pub ready_objects: usize,
   pub ready_bytes: u64,
   pub pending_objects: usize,
}

pub struct ReplicaStore {
   shared: Arc<Shared>,
}

impl ReplicaStore {
   pub fn new(inner: Arc<dyn BlobStore>, options: ReplicaOptions) -> Result<ReplicaStore> {
      let options = ReplicaOptions { directory: options.directory.join(SUBFOLDER), ..options };
      let _ = std::fs::remove_dir_all(&options.directory);

      std::fs::create_dir_all(&options.directory).map_err(to_error)?;

      let state = State { queues: options.suffixes.iter().map(|_| VecDeque::new()).collect(), ..State::default() };

      Ok(ReplicaStore { shared: Arc::new(Shared { inner, options, state: Mutex::new(state) }) })
   }

   /// Queue copies of these keys, with their sizes when known, in order, ahead of any a
   /// read queued, whatever their suffixes and query counts, and pin them: a host seeds the
   /// objects of the indexes it expects to be busy before their queries arrive
   /// (docs/query.md#warming-a-new-worker). Between two pinned copies, the one made first
   /// stays.
   pub fn seed(&self, keys: impl IntoIterator<Item = (String, Option<u64>)>) {
      let mut state = self.shared.lock();

      for (key, size) in keys {
         if !is_wanted(&state, &key) {
            continue;
         }
         state.entries.insert(key.clone(), Entry::Queued);
         state.seeds.push_back(key.clone());
         state.seeded.insert(key, size);
      }
      self.shared.start_copier(state);
   }

   /// [`seed`](Self::seed) for indexes that a host seeded before: the keys under
   /// `prefixes` that an earlier seed pinned and that `keys` no longer names lose their
   /// copies, so that the objects of an epoch that a merge replaced leave room for those
   /// of the new one. A read of a removed copy goes to the store.
   pub fn reseed(&self, prefixes: &[String], keys: impl IntoIterator<Item = (String, Option<u64>)>) {
      let keys: Vec<(String, Option<u64>)> = keys.into_iter().collect();
      let kept: HashSet<&str> = keys.iter().map(|(key, _)| key.as_str()).collect();

      {
         let mut state = self.shared.lock();
         let is_dropped = |key: &String| prefixes.iter().any(|prefix| key.starts_with(prefix.as_str())) && !kept.contains(key.as_str());
         let dropped: Vec<String> = state.seeded.keys().filter(|key| is_dropped(key)).cloned().collect();

         for key in dropped {
            state.seeded.remove(&key);

            // A copy that runs now ends as an ordinary copy, which later copies displace.
            match state.entries.get(&key) {
               Some(Entry::Ready { .. }) => {
                  state.remove_ready(&key);
                  let _ = std::fs::remove_file(self.shared.get_path(&key, ""));
               }
               Some(Entry::Queued) => {
                  state.entries.remove(&key);
                  state.seeds.retain(|queued| *queued != key);
               }
               _ => {}
            }
         }
      }
      self.seed(keys);
   }

   /// Whether copies are queued or running.
   pub fn is_copying(&self) -> bool {
      self.shared.lock().is_copying
   }

   pub fn get_stats(&self) -> ReplicaStats {
      let state = self.shared.lock();
      let ready = state.entries.values().filter(|entry| matches!(entry, Entry::Ready { .. })).count();
      let pending = state.entries.values().filter(|entry| matches!(entry, Entry::Queued | Entry::Copying)).count();

      ReplicaStats { ready_objects: ready, ready_bytes: state.bytes, pending_objects: pending }
   }
}

impl Shared {
   fn lock(&self) -> MutexGuard<'_, State> {
      self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
   }

   fn get_priority(&self, key: &str) -> Option<usize> {
      self.options.suffixes.iter().position(|suffix| key.ends_with(suffix.as_str()))
   }

   fn get_path(&self, key: &str, suffix: &str) -> PathBuf {
      self.options.directory.join(format!("{}{suffix}", hex::encode(Sha256::digest(key.as_bytes()))))
   }

   /// The local copy of a key, if it is whole, marked as just read: its size, and its file
   /// when it is open.
   fn get_ready(&self, key: &str) -> Option<(u64, Option<Arc<File>>)> {
      let mut state = self.lock();

      state.reads += 1;

      let reads = state.reads;

      match state.entries.get_mut(key) {
         Some(Entry::Ready { size, last_read, file }) => {
            *last_read = reads;
            Some((*size, file.clone()))
         }
         _ => None,
      }
   }

   /// Open a ready copy and keep it open for later reads, closing the least recently read
   /// copies when too many are open; `None` when the copy is gone: a copy can be removed
   /// between the check that it is ready and the read, and the store still has the object.
   fn open_ready(&self, key: &str) -> Result<Option<Arc<File>>> {
      let file = match File::open(self.get_path(key, "")) {
         Ok(file) => Arc::new(file),
         Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
         Err(err) => return Err(to_error(err)),
      };
      let mut state = self.lock();

      if !matches!(state.entries.get(key), Some(Entry::Ready { file: None, .. })) {
         return Ok(Some(file));
      }

      if state.open.len() >= self.options.max_open_copies {
         state.close_least_recent();
      }

      if let Some(Entry::Ready { file: kept, .. }) = state.entries.get_mut(key) {
         *kept = Some(file.clone());
         state.open.insert(key.to_string());
      }

      Ok(Some(file))
   }

   /// The query count of the key's index, or `None` without counts.
   fn get_key_weight(&self, key: &str) -> Option<f64> {
      self.options.heat.as_ref().map(|heat| heat.get_key_weight(key))
   }

   /// Queue a copy of a chosen key, when its index is queried enough.
   fn queue(self: &Arc<Self>, key: &str) {
      let Some(priority) = self.get_priority(key) else {
         return;
      };

      if self.get_key_weight(key).is_some_and(|weight| weight < self.options.min_queries) {
         return;
      }

      let mut state = self.lock();

      if !is_wanted(&state, key) {
         return;
      }

      state.entries.insert(key.to_string(), Entry::Queued);
      state.queues[priority].push_back(key.to_string());
      self.start_copier(state);
   }

   fn start_copier(self: &Arc<Self>, mut state: MutexGuard<'_, State>) {
      if state.is_copying || (state.seeds.is_empty() && state.queues.iter().all(VecDeque::is_empty)) {
         return;
      }

      state.is_copying = true;
      drop(state);

      let shared = self.clone();

      tokio::spawn(async move { shared.copy_queued().await });
   }

   fn take_next(&self) -> Option<String> {
      let mut state = self.lock();
      let next = state.seeds.pop_front().or_else(|| state.queues.iter_mut().find_map(|queue| queue.pop_front()));

      match &next {
         Some(key) => {
            state.entries.insert(key.clone(), Entry::Copying);
         }
         None => state.is_copying = false,
      }
      next
   }

   async fn copy_queued(self: Arc<Self>) {
      while let Some(key) = self.take_next() {
         let entry = match self.copy(&key).await {
            Ok(Some(size)) => Entry::Ready { size, last_read: self.lock().reads, file: None },
            Ok(None) | Err(_) => Entry::Failed { at: Instant::now() },
         };

         self.lock().entries.insert(key, entry);
      }
   }

   /// Remove copies until `size` more bytes fit for `key`; false when the object cannot fit.
   /// Copies of the least queried index go first, then the least recently read, and with
   /// query counts a copy is removed only for an index queried more than its own. Pinned
   /// copies are never removed, and a pinned key outweighs every other.
   fn make_room(&self, key: &str, size: u64) -> bool {
      if size > self.options.max_bytes {
         return false;
      }

      let mut state = self.lock();
      let wanted = if state.seeded.contains_key(key) { Some(f64::INFINITY) } else { self.get_key_weight(key) };

      while state.bytes + size > self.options.max_bytes {
         let victim = state
            .entries
            .iter()
            .filter(|(key, _)| !state.seeded.contains_key(*key))
            .filter_map(|(key, entry)| match entry {
               Entry::Ready { last_read, .. } => Some((self.get_key_weight(key).unwrap_or(0.0), *last_read, key.clone())),
               _ => None,
            })
            .min_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));

         let Some((weight, _, key)) = victim else {
            return false;
         };

         if wanted.is_some_and(|wanted| weight >= wanted) {
            return false;
         }

         if state.remove_ready(&key).is_some() {
            let _ = std::fs::remove_file(self.get_path(&key, ""));
         }
      }

      state.bytes += size;
      true
   }

   /// Copy one object whole into a local file, or `None` when it is gone or cannot fit.
   async fn copy(&self, key: &str) -> Result<Option<u64>> {
      let known = self.lock().seeded.get(key).copied().flatten();
      let size = match known {
         Some(size) => size,
         None => match self.inner.head(key).await? {
            Some(metadata) => metadata.size,
            None => return Ok(None),
         },
      };

      if !self.make_room(key, size) {
         return Ok(None);
      }

      let partial = self.get_path(key, ".part");
      let path = self.get_path(key, "");
      let copied = self.copy_ranges(key, size, &partial).await;

      if let Err(err) = copied {
         let _ = std::fs::remove_file(&partial);

         self.lock().bytes -= size;
         return Err(err);
      }

      std::fs::rename(&partial, &path).map_err(to_error)?;
      Ok(Some(size))
   }

   async fn copy_ranges(&self, key: &str, size: u64, partial: &std::path::Path) -> Result<()> {
      let file = Arc::new(File::create(partial).map_err(to_error)?);
      let chunk = self.options.chunk_bytes.max(1);
      let offsets: Vec<u64> = (0..size).step_by(chunk as usize).collect();

      file.set_len(size).map_err(to_error)?;

      stream::iter(offsets)
         .map(|offset| {
            let file = file.clone();
            let range = ByteRange { offset, length: chunk.min(size - offset) };

            async move {
               let bytes = self.inner.get(key, Some(range)).await?;

               if bytes.len() as u64 != range.length {
                  return Err(QuarryError::Other(format!("short read copying {key} at {offset}")));
               }

               tokio::task::spawn_blocking(move || file.write_all_at(&bytes, offset))
                  .await
                  .map_err(|err| QuarryError::Other(format!("copy task failed: {err}")))?
                  .map_err(to_error)?;
               Ok(())
            }
         })
         .buffer_unordered(self.options.streams.max(1))
         .try_collect::<Vec<()>>()
         .await?;
      Ok(())
   }
}

/// Whether a key needs a copy queued: it has none, or its last copy failed a while ago.
fn is_wanted(state: &State, key: &str) -> bool {
   match state.entries.get(key) {
      None => true,
      Some(Entry::Failed { at }) => at.elapsed() >= RETRY_AFTER,
      Some(_) => false,
   }
}

/// Reads a range of an open copy. The file of a removed copy stays readable while open.
fn read_copy(file: &File, size: u64, range: Option<ByteRange>) -> Result<Bytes> {
   let (offset, length) = match range {
      Some(range) => (range.offset.min(size), range.length.min(size.saturating_sub(range.offset))),
      None => (0, size),
   };
   let mut buffer = vec![0u8; length as usize];

   file.read_exact_at(&mut buffer, offset).map_err(to_error)?;
   Ok(Bytes::from(buffer))
}

#[async_trait]
impl BlobStore for ReplicaStore {
   async fn get(&self, key: &str, range: Option<ByteRange>) -> Result<Bytes> {
      let local = match self.shared.get_ready(key) {
         Some((size, Some(file))) => Some(read_copy(&file, size, range)?),
         Some((size, None)) => match self.shared.open_ready(key)? {
            Some(file) => Some(read_copy(&file, size, range)?),
            None => None,
         },
         None => None,
      };

      if let Some(bytes) = local {
         record_local_read(bytes.len() as u64);
         return Ok(bytes);
      }

      self.shared.queue(key);
      self.shared.inner.get(key, range).await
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
   use super::*;
   use crate::storage::fs_blob_store::FsBlobStore;

   fn make_root() -> PathBuf {
      let mut random = [0u8; 8];

      getrandom::fill(&mut random).unwrap();
      std::env::temp_dir().join(format!("quarry-replica-test-{}", hex::encode(random)))
   }

   fn make_options(directory: PathBuf, max_bytes: u64) -> ReplicaOptions {
      ReplicaOptions {
         directory,
         max_bytes,
         chunk_bytes: 7,
         streams: 2,
         suffixes: vec!["binary.bin".to_string(), "i8.bin".to_string()],
         heat: None,
         min_queries: 0.0,
         max_open_copies: DEFAULT_MAX_OPEN_COPIES,
      }
   }

   #[tokio::test]
   async fn empties_only_its_own_subfolder_when_it_starts() {
      let root = make_root();
      let inner = Arc::new(FsBlobStore::with_sync(root.join("store"), false));

      std::fs::create_dir_all(root.join(SUBFOLDER)).unwrap();
      std::fs::write(root.join("other.txt"), b"keep").unwrap();
      std::fs::write(root.join(SUBFOLDER).join("old"), b"drop").unwrap();

      ReplicaStore::new(inner, make_options(root.clone(), 1000)).unwrap();

      assert!(root.join("other.txt").exists());
      assert!(!root.join(SUBFOLDER).join("old").exists());

      std::fs::remove_dir_all(&root).unwrap();
   }

   async fn wait_until_idle(store: &ReplicaStore) {
      for _ in 0..200 {
         if store.get_stats().pending_objects == 0 {
            return;
         }
         tokio::time::sleep(Duration::from_millis(5)).await;
      }
      panic!("copies never finished");
   }

   #[tokio::test]
   async fn serves_ranges_from_a_whole_copy_once_it_is_made() {
      let root = make_root();
      let inner = Arc::new(FsBlobStore::with_sync(root.join("store"), false));
      let body = Bytes::from((0u8..=200).collect::<Vec<u8>>());

      inner.put_if_absent("s/vec/f/i8.bin", body.clone(), &crate::formats::crc64nvme::crc64nvme_base64(&body)).await.unwrap();

      let store = ReplicaStore::new(inner, make_options(root.join("replica"), 1000)).unwrap();
      let range = Some(ByteRange { offset: 10, length: 20 });

      assert_eq!(store.get("s/vec/f/i8.bin", range).await.unwrap(), body.slice(10..30));
      wait_until_idle(&store).await;
      assert_eq!(store.get_stats().ready_bytes, 201);

      // Served locally now, even with the inner object gone.
      std::fs::remove_dir_all(root.join("store")).unwrap();
      assert_eq!(store.get("s/vec/f/i8.bin", range).await.unwrap(), body.slice(10..30));
      assert_eq!(store.get("s/vec/f/i8.bin", None).await.unwrap(), body);
      std::fs::remove_dir_all(&root).unwrap();
   }

   #[tokio::test]
   async fn keeps_only_the_most_recently_read_copies_open() {
      let root = make_root();
      let inner = Arc::new(FsBlobStore::with_sync(root.join("store"), false));
      let keys: Vec<String> = (0..25).map(|i| format!("s{i}/binary.bin")).collect();
      let get_body = |i: usize| Bytes::from(format!("copy {i}"));

      for (i, key) in keys.iter().enumerate() {
         inner.put_if_absent(key, get_body(i), &crate::formats::crc64nvme::crc64nvme_base64(&get_body(i))).await.unwrap();
      }

      let options = ReplicaOptions { max_open_copies: 20, ..make_options(root.join("replica"), 1_000_000) };
      let store = ReplicaStore::new(inner, options).unwrap();

      store.seed(keys.iter().map(|key| (key.clone(), None)));
      wait_until_idle(&store).await;

      for (i, key) in keys.iter().enumerate() {
         assert_eq!(store.get(key, None).await.unwrap(), get_body(i));
      }

      let state = store.shared.lock();
      let is_open = |key: &String| matches!(state.entries.get(key), Some(Entry::Ready { file: Some(_), .. }));

      // Past 20 open copies, two close at a time: at the 21st, 23rd, and 25th.
      assert_eq!(state.open.len(), 19);
      assert!(keys[..6].iter().all(|key| !is_open(key)), "the least recently read copies are closed");
      assert!(keys[6..].iter().all(is_open), "the most recently read copies are open");
      drop(state);
      std::fs::remove_dir_all(&root).unwrap();
   }

   #[tokio::test]
   async fn copies_only_chosen_objects_within_the_byte_bound() {
      let root = make_root();
      let inner = Arc::new(FsBlobStore::with_sync(root.join("store"), false));
      let body = Bytes::from(vec![7u8; 50]);
      let crc = crate::formats::crc64nvme::crc64nvme_base64(&body);

      for key in ["a/meta.bin", "a/binary.bin", "b/binary.bin"] {
         inner.put_if_absent(key, body.clone(), &crc).await.unwrap();
      }

      let store = ReplicaStore::new(inner, make_options(root.join("replica"), 60)).unwrap();

      for key in ["a/meta.bin", "a/binary.bin"] {
         store.get(key, None).await.unwrap();
      }
      wait_until_idle(&store).await;
      assert_eq!((store.get_stats().ready_objects, store.get_stats().ready_bytes), (1, 50));

      // A second copy displaces the first, since both do not fit.
      store.get("b/binary.bin", None).await.unwrap();
      wait_until_idle(&store).await;
      assert_eq!((store.get_stats().ready_objects, store.get_stats().ready_bytes), (1, 50));
      std::fs::remove_dir_all(&root).unwrap();
   }

   #[tokio::test]
   async fn copies_only_indexes_queried_enough_and_keeps_the_busier_one() {
      let root = make_root();
      let inner = Arc::new(FsBlobStore::with_sync(root.join("store"), false));
      let body = Bytes::from(vec![7u8; 50]);
      let crc = crate::formats::crc64nvme::crc64nvme_base64(&body);
      let heat = Arc::new(IndexHeat::new(10));

      for key in ["indexes/busy/s/binary.bin", "indexes/rare/s/binary.bin"] {
         inner.put_if_absent(key, body.clone(), &crc).await.unwrap();
      }

      let options = ReplicaOptions { heat: Some(heat.clone()), min_queries: 2.0, ..make_options(root.join("replica"), 60) };
      let store = ReplicaStore::new(inner, options).unwrap();

      // One query is not enough to copy.
      heat.record("busy");
      store.get("indexes/busy/s/binary.bin", None).await.unwrap();
      wait_until_idle(&store).await;
      assert_eq!(store.get_stats().ready_objects, 0);

      for index in ["busy", "busy", "rare", "rare"] {
         heat.record(index);
      }
      store.get("indexes/busy/s/binary.bin", None).await.unwrap();
      wait_until_idle(&store).await;
      assert_eq!(store.get_stats().ready_bytes, 50);

      // The rarer index does not displace the busier one's copy.
      store.get("indexes/rare/s/binary.bin", None).await.unwrap();
      wait_until_idle(&store).await;
      assert!(store.shared.get_ready("indexes/busy/s/binary.bin").is_some());
      assert!(store.shared.get_ready("indexes/rare/s/binary.bin").is_none());
      std::fs::remove_dir_all(&root).unwrap();
   }

   #[tokio::test]
   async fn copies_seeded_objects_first_and_keeps_pinned_copies() {
      let root = make_root();
      let inner = Arc::new(FsBlobStore::with_sync(root.join("store"), false));
      let body = Bytes::from(vec![7u8; 50]);
      let crc = crate::formats::crc64nvme::crc64nvme_base64(&body);

      for key in ["indexes/warm/s/post/0000.bin", "indexes/other/s/binary.bin"] {
         inner.put_if_absent(key, body.clone(), &crc).await.unwrap();
      }

      let store = ReplicaStore::new(inner, make_options(root.join("replica"), 60)).unwrap();

      // Seeded objects copy whatever their suffix, before any read asks for them.
      store.seed([("indexes/warm/s/post/0000.bin".to_string(), Some(50))]);
      wait_until_idle(&store).await;
      assert!(store.shared.get_ready("indexes/warm/s/post/0000.bin").is_some());

      // Another index's copy cannot displace a pinned one.
      store.get("indexes/other/s/binary.bin", None).await.unwrap();
      wait_until_idle(&store).await;
      assert!(store.shared.get_ready("indexes/warm/s/post/0000.bin").is_some());
      assert!(store.shared.get_ready("indexes/other/s/binary.bin").is_none());
      std::fs::remove_dir_all(&root).unwrap();
   }

   #[tokio::test]
   async fn reseeding_an_index_drops_the_copies_it_no_longer_names() {
      let root = make_root();
      let inner = Arc::new(FsBlobStore::with_sync(root.join("store"), false));
      let body = Bytes::from(vec![7u8; 50]);
      let crc = crate::formats::crc64nvme::crc64nvme_base64(&body);
      let old = "indexes/warm/old/post/0000.bin".to_string();
      let new = "indexes/warm/new/post/0000.bin".to_string();
      let other = "indexes/other/s/post/0000.bin".to_string();

      for key in [&old, &new, &other] {
         inner.put_if_absent(key, body.clone(), &crc).await.unwrap();
      }

      // Room for two copies: the new one fits only once the old one is gone.
      let store = ReplicaStore::new(inner, make_options(root.join("replica"), 110)).unwrap();

      store.seed([(old.clone(), Some(50)), (other.clone(), Some(50))]);
      wait_until_idle(&store).await;
      store.reseed(&["indexes/warm/".to_string()], [(new.clone(), Some(50))]);
      wait_until_idle(&store).await;

      assert!(store.shared.get_ready(&old).is_none());
      assert!(store.shared.get_ready(&new).is_some());
      assert!(store.shared.get_ready(&other).is_some());
      assert_eq!(store.get_stats().ready_bytes, 100);

      // A read of the removed copy comes from the store.
      assert_eq!(store.get(&old, None).await.unwrap(), body);
      std::fs::remove_dir_all(&root).unwrap();
   }
}
