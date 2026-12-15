//! What each search server tells of itself in storage: which epochs are on its disk, so that a
//! producer can see when a new index or epoch is on every server (docs/server.md#the-server-status).
//!
//! It is a report and not a lock. A server can stop at any time, so nothing that keeps data
//! safe, such as garbage collection, may wait for it or trust it.

use std::collections::{BTreeMap, HashMap};

use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};

use crate::build::log::list_all;
use crate::clock::Clock;
use crate::errors::{QuarryError, Result};
use crate::servers::assert_valid_list;
use crate::storage::blob_store::{BlobStore, ListEntry};
use crate::storage::create_with_confirmation::create_with_confirmation;

pub const STATUS_FORMAT: u32 = 1;

/// A server writes at least this often.
pub const MAX_STATUS_INTERVAL_SECONDS: u64 = 60;

/// A server that has written nothing for this long is gone.
pub const GONE_MILLIS: i64 = 180_000;

/// How long the object of a server that died stays.
const KEEP_MILLIS: i64 = 24 * 3_600_000;

const READ_CONCURRENCY: usize = 16;
const READ_ATTEMPTS: usize = 3;

fn is_false(value: &bool) -> bool {
   !value
}

/// What a server has of one index.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeldIndex {
   /// The epoch that is whole on the server's disk.
   pub local: Option<u64>,

   /// The epoch that its searches read last, and the newest that it knows.
   pub served: Option<u64>,
   pub newest: Option<u64>,

   /// The epoch that it copies now.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub copying: Option<u64>,

   /// Why the server will not hold an index of the warm list: the disk has no room for it, or
   /// it does not exist.
   #[serde(default, skip_serializing_if = "is_false")]
   pub is_too_large: bool,
   #[serde(default, skip_serializing_if = "is_false")]
   pub is_missing: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiskUse {
   pub bytes: u64,
   pub max_bytes: u64,
}

/// The status of one server.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerStatus {
   pub format: u32,

   /// A name that no other process has.
   pub server: String,

   /// The version of Quarry.
   pub version: String,

   /// The warm list that it follows, and the version of it that it has read.
   pub list: String,
   pub warm_list: Option<String>,

   /// Whether every index of the newest version is on its disk, but for those that are
   /// missing or too large. It goes false when a new version asks for more. It says nothing
   /// of whether the server takes requests: `/readyz` does.
   pub has_warm_list: bool,

   /// Why it could not read the newest version.
   pub warm_list_error: Option<String>,

   /// Milliseconds since the Unix epoch, by its own clock.
   pub started_at: i64,
   pub disk: DiskUse,
   pub indexes: BTreeMap<String, HeldIndex>,
}

fn get_list_prefix(list: &str) -> String {
   format!("servers/status/{list}/")
}

/// Writes the status of one server. Each write is a new object, numbered from 0, after which
/// the one before is removed.
pub struct StatusWriter {
   prefix: String,
   next: u64,

   /// The objects to remove after the next write.
   written: Vec<u64>,
}

fn get_key(prefix: &str, number: u64) -> String {
   format!("{prefix}{number:012}.json")
}

impl StatusWriter {
   pub fn new(list: &str, server: &str) -> StatusWriter {
      StatusWriter { prefix: format!("{}{server}/", get_list_prefix(list)), next: 0, written: Vec::new() }
   }

   pub async fn write(&mut self, store: &dyn BlobStore, status: &ServerStatus) -> Result<()> {
      let body = Bytes::from(serde_json::to_vec(status).map_err(QuarryError::other)?);

      let number = self.next;

      // Not the same number again: a write whose answer was lost can have made the object.
      self.next += 1;
      create_with_confirmation(store, &get_key(&self.prefix, number), body).await?;

      // The status is written, whatever comes of the old ones. Each is tried again later.
      for previous in std::mem::replace(&mut self.written, vec![number]) {
         if let Err(err) = store.delete(&get_key(&self.prefix, previous)).await {
            eprintln!("cannot remove an old server status: {err}");
            self.written.push(previous);
         }
      }

      Ok(())
   }

   /// Remove the status of a server that stops.
   pub async fn remove(&mut self, store: &dyn BlobStore) -> Result<()> {
      for entry in list_all(store, &self.prefix, None, None).await?.entries {
         store.delete(&entry.key).await?;
      }

      Ok(())
   }
}

/// Remove what servers of a list left that died more than a day ago.
pub async fn remove_dead_servers(store: &dyn BlobStore, clock: &dyn Clock, list: &str) -> Result<()> {
   for entry in list_all(store, &get_list_prefix(list), None, None).await?.entries {
      if clock.now() - entry.last_modified > KEEP_MILLIS {
         store.delete(&entry.key).await?;
      }
   }

   Ok(())
}

/// Read the newest status of a server from its objects. It can be replaced meanwhile, and then
/// there is a newer one.
async fn read_newest(store: &dyn BlobStore, prefix: &str, mut entries: Vec<ListEntry>, now: i64) -> Result<Option<ServerStatus>> {
   for _ in 0..READ_ATTEMPTS {
      let newest = entries.iter().max_by(|a, b| a.key.cmp(&b.key)).filter(|entry| now - entry.last_modified < GONE_MILLIS);
      let Some(newest) = newest else {
         return Ok(None);
      };

      match store.get(&newest.key, None).await {
         Ok(bytes) => {
            return serde_json::from_slice(&bytes)
               .map(Some)
               .map_err(|err| QuarryError::CorruptData(format!("the server status {} is not valid: {err}", newest.key)))
         }
         Err(QuarryError::NotFound(_)) => entries = list_all(store, prefix, None, None).await?.entries,
         Err(err) => return Err(err),
      }
   }

   Ok(None)
}

/// The status of each server that follows a list and is not gone, by name.
pub async fn list_servers(store: &dyn BlobStore, clock: &dyn Clock, list: &str) -> Result<Vec<ServerStatus>> {
   assert_valid_list(list)?;

   let prefix = get_list_prefix(list);
   let mut servers: HashMap<String, Vec<ListEntry>> = HashMap::new();

   for entry in list_all(store, &prefix, None, None).await?.entries {
      if let Some((folder, _)) = entry.key.rsplit_once('/') {
         servers.entry(format!("{folder}/")).or_default().push(entry);
      }
   }

   let now = clock.now();
   let mut found: Vec<ServerStatus> = stream::iter(servers)
      .map(|(prefix, entries)| async move { read_newest(store, &prefix, entries, now).await })
      .buffer_unordered(READ_CONCURRENCY)
      .try_filter_map(|status| async move { Ok(status) })
      .try_collect()
      .await?;

   found.sort_by(|a, b| a.server.cmp(&b.server));
   Ok(found)
}

#[cfg(test)]
mod tests {
   use super::*;
   use crate::testing::fixed_clock::FixedClock;
   use crate::testing::memory_blob_store::MemoryBlobStore;
   use std::sync::Arc;

   fn make_status(server: &str, has_warm_list: bool) -> ServerStatus {
      let held = HeldIndex { local: Some(3), served: Some(3), newest: Some(3), ..HeldIndex::default() };

      ServerStatus {
         format: STATUS_FORMAT,
         server: server.to_string(),
         list: "main".to_string(),
         has_warm_list,
         indexes: [("news".to_string(), held)].into(),
         ..ServerStatus::default()
      }
   }

   #[tokio::test]
   async fn lists_the_newest_status_of_each_server_that_is_not_gone() {
      let clock = Arc::new(FixedClock::new(1_790_000_000_000));
      let store = MemoryBlobStore::with_storage_time(clock.clone());
      let (mut a, mut b) = (StatusWriter::new("main", "a"), StatusWriter::new("main", "b"));

      a.write(&store, &make_status("a", false)).await.unwrap();

      // More than ten in one second: the number gives their order.
      for round in 0..12 {
         b.write(&store, &make_status("b", round == 11)).await.unwrap();
      }

      let list = || async { list_servers(&store, clock.as_ref(), "main").await.unwrap() };

      assert_eq!(list().await, [make_status("a", false), make_status("b", true)]);
      assert_eq!(store.list_keys().len(), 2, "one object for each server");
      assert_eq!(list_servers(&store, clock.as_ref(), "other").await.unwrap(), []);

      // `a` dies, and `b` stops in order.
      clock.advance(GONE_MILLIS - 1);
      b.write(&store, &make_status("b", true)).await.unwrap();
      clock.advance(1);
      assert_eq!(list().await, [make_status("b", true)]);
      b.remove(&store).await.unwrap();
      assert_eq!(list().await, []);

      remove_dead_servers(&store, clock.as_ref(), "main").await.unwrap();
      assert_eq!(store.list_keys().len(), 1);
      clock.advance(KEEP_MILLIS);
      remove_dead_servers(&store, clock.as_ref(), "main").await.unwrap();
      assert!(store.list_keys().is_empty());
   }
}
