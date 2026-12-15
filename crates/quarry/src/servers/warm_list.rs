//! The list of the indexes that a group of search servers must hold
//! (docs/server.md#the-warm-list). Objects are never overwritten, so each change writes a
//! whole new version, named by a KSUID, and the newest name wins.

use std::collections::HashSet;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::build::log::list_all;
use crate::cache::warm_objects::WarmObjects;
use crate::clock::Clock;
use crate::errors::{QuarryError, Result};
use crate::ids::ksuid::{generate_ksuid_at, get_ksuid_timestamp_seconds, is_ksuid, RandomSource};
use crate::servers::assert_valid_list;
use crate::storage::blob_store::{BlobStore, ListEntry, PutResult};
use crate::storage::create_with_confirmation::create_with_confirmation;
use crate::storage::keys::assert_valid_index_id;

const FORMAT: u32 = 1;

/// How old a version must be before a newer one removes it, for servers that are reading it.
const KEEP_MILLIS: i64 = 24 * 3_600_000;

/// How often a read starts again because the version that it found was removed.
const READ_ATTEMPTS: usize = 3;

/// One index of a list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WarmIndex {
   pub index: String,

   /// Which of its objects to hold; what the server is set to when omitted.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub objects: Option<WarmObjects>,
}

#[derive(Serialize, Deserialize)]
struct Body {
   format: u32,
   indexes: Vec<WarmIndex>,
}

/// A version of a list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WarmList {
   /// The name of the version. A later version has a name that sorts after it.
   pub version: String,

   /// Most wanted first.
   pub indexes: Vec<WarmIndex>,
}

fn get_prefix(list: &str) -> String {
   format!("servers/warm/{list}/")
}

fn check_indexes(indexes: &[WarmIndex]) -> Result<()> {
   let mut seen = HashSet::new();

   for WarmIndex { index, objects } in indexes {
      assert_valid_index_id(index)?;

      if !seen.insert(index) {
         return Err(QuarryError::InvalidRequest(format!("the warm list names {index} twice")));
      }

      if *objects == Some(WarmObjects::None) {
         return Err(QuarryError::InvalidRequest(format!("the warm list asks for none of the objects of {index}; leave it out")));
      }
   }

   Ok(())
}

/// The versions of a list, oldest first, each with its name.
async fn list_versions(store: &dyn BlobStore, list: &str) -> Result<Vec<(String, ListEntry)>> {
   let prefix = get_prefix(list);
   let entries = list_all(store, &prefix, None, None).await?.entries;
   let mut versions: Vec<(String, ListEntry)> = entries
      .into_iter()
      .filter_map(|entry| {
         let name = entry.key.strip_prefix(&prefix)?.strip_suffix(".json").filter(|name| is_ksuid(name))?.to_string();

         Some((name, entry))
      })
      .collect();

   versions.sort_by(|(a, _), (b, _)| a.cmp(b));
   Ok(versions)
}

/// The name of the newest version of a list, or `None` when the list does not exist.
pub async fn find_newest_version(store: &dyn BlobStore, list: &str) -> Result<Option<String>> {
   assert_valid_list(list)?;
   Ok(list_versions(store, list).await?.pop().map(|(name, _)| name))
}

/// Write a new version of a list, and return its name. Versions older than a day that are not
/// the newest are removed.
pub async fn put_warm_list(
   store: &dyn BlobStore,
   clock: &dyn Clock,
   random: &dyn RandomSource,
   list: &str,
   indexes: &[WarmIndex],
) -> Result<String> {
   assert_valid_list(list)?;
   check_indexes(indexes)?;

   let versions = list_versions(store, list).await?;
   let now = clock.now();

   // The names of one second are in no order, and a clock can be behind the last writer's.
   // Either could hide this version behind an older one.
   let newest = versions.last().map(|(name, _)| get_ksuid_timestamp_seconds(name)).transpose()?;
   let time = newest.map_or(now, |seconds| now.max((seconds + 1) * 1000));
   let version = generate_ksuid_at(time, random)?.into_string();
   let body = serde_json::to_vec(&Body { format: FORMAT, indexes: indexes.to_vec() }).map_err(QuarryError::other)?;

   if create_with_confirmation(store, &format!("{}{version}.json", get_prefix(list)), Bytes::from(body)).await? != PutResult::Created {
      return Err(QuarryError::Other(format!("another warm list already has the name {version}")));
   }

   for (_, entry) in versions.iter().filter(|(_, entry)| now - entry.last_modified > KEEP_MILLIS) {
      store.delete(&entry.key).await?;
   }

   Ok(version)
}

/// Read the newest version of a list, or `None` when the list does not exist.
pub async fn get_warm_list(store: &dyn BlobStore, list: &str) -> Result<Option<WarmList>> {
   for _ in 0..READ_ATTEMPTS {
      let Some(version) = find_newest_version(store, list).await? else {
         return Ok(None);
      };

      match store.get(&format!("{}{version}.json", get_prefix(list)), None).await {
         Ok(bytes) => return parse(list, version, &bytes).map(Some),
         Err(QuarryError::NotFound(_)) => {}
         Err(err) => return Err(err),
      }
   }

   Err(QuarryError::Other(format!("the versions of the warm list {list} are removed faster than they can be read")))
}

fn parse(list: &str, version: String, bytes: &[u8]) -> Result<WarmList> {
   let invalid = |reason: String| QuarryError::CorruptData(format!("version {version} of the warm list {list} is not valid: {reason}"));
   let body: Body = serde_json::from_slice(bytes).map_err(|err| invalid(err.to_string()))?;

   if body.format != FORMAT {
      return Err(invalid(format!("its format is {}", body.format)));
   }

   check_indexes(&body.indexes).map_err(|err| invalid(err.to_string()))?;
   Ok(WarmList { version, indexes: body.indexes })
}

#[cfg(test)]
mod tests {
   use super::*;
   use crate::ids::ksuid::SystemRandom;
   use crate::testing::fixed_clock::FixedClock;
   use crate::testing::memory_blob_store::MemoryBlobStore;
   use std::sync::Arc;

   fn name(index: &str) -> WarmIndex {
      WarmIndex { index: index.to_string(), objects: None }
   }

   #[tokio::test]
   async fn the_last_write_wins_also_in_one_second_and_with_a_slow_clock() {
      let clock = Arc::new(FixedClock::new(1_790_000_000_000));
      let store = MemoryBlobStore::with_storage_time(clock.clone());
      let slow = FixedClock::new(1_789_999_000_000);

      assert_eq!(get_warm_list(&store, "main").await.unwrap(), None);

      for round in 0..10 {
         let writer: &dyn Clock = if round % 2 == 0 { clock.as_ref() } else { &slow };
         let indexes = [name("a"), name(&format!("b{round}"))];
         let version = put_warm_list(&store, writer, &SystemRandom, "main", &indexes).await.unwrap();
         let found = get_warm_list(&store, "main").await.unwrap().unwrap();

         assert_eq!((found.version, found.indexes), (version, indexes.to_vec()));
      }

      assert_eq!(get_warm_list(&store, "other").await.unwrap(), None);

      // Old versions go, and the newest stays however old it is.
      clock.advance(2 * KEEP_MILLIS);
      put_warm_list(&store, clock.as_ref(), &SystemRandom, "main", &[]).await.unwrap();
      assert_eq!(store.list_keys().len(), 1);
   }

   #[tokio::test]
   async fn refuses_a_list_that_no_server_could_follow() {
      let store = MemoryBlobStore::new();
      let clock = FixedClock::new(1_790_000_000_000);
      let none = WarmIndex { objects: Some(WarmObjects::None), ..name("a") };

      for (list, indexes) in [("main", vec![name("a"), name("a")]), ("main", vec![name("a/b")]), ("main", vec![none]), ("a/b", vec![])] {
         let refused = put_warm_list(&store, &clock, &SystemRandom, list, &indexes).await;

         assert!(matches!(refused, Err(QuarryError::InvalidRequest(_))), "{list} {indexes:?}");
      }
      assert!(store.list_keys().is_empty());

      let key = format!("servers/warm/main/{}.json", generate_ksuid_at(1_790_000_000_000, &SystemRandom).unwrap());

      create_with_confirmation(&store, &key, Bytes::from_static(br#"{"format":2,"indexes":[]}"#)).await.unwrap();
      assert!(matches!(get_warm_list(&store, "main").await, Err(QuarryError::CorruptData(_))));
   }
}
