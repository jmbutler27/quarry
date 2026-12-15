//! Deletion notices: how garbage collection and a mirror agree on an object that no epoch
//! of the bucket references, when the mirror is about to commit an epoch that does
//! (docs/garbage-collection.md#deletion-notices).
//!
//! Each side first writes what it wants, and then reads what the other wrote. The collector
//! writes a notice of what it will delete, and then reads the markers. The mirror writes a
//! marker of what it needs, and then reads the notices. Storage is strongly consistent, so
//! at least one of them sees the other: the collector keeps the object, or the mirror waits.

use std::collections::HashSet;
use std::time::Duration;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::build::log::{get_index_prefix, list_all};
use crate::clock::Clock;
use crate::errors::{QuarryError, Result};
use crate::ids::ksuid::{generate_ksuid, RandomSource};
use crate::storage::blob_store::{BlobStore, PutResult};
use crate::storage::create_with_confirmation::create_with_confirmation;

/// How long after its notice a collector may still delete. What is left waits for the next
/// run.
pub const DELETE_LIMIT: Duration = Duration::from_secs(30 * 60);

/// How old a notice is when it counts no more, such as one of a collector that crashed. It
/// is twice the limit, which leaves half an hour for the skew between clocks.
pub const NOTICE_LIFE_MILLIS: i64 = 60 * 60 * 1000;

#[derive(Serialize, Deserialize)]
struct Notice {
   /// The objects, relative to `indexes/{indexId}/`.
   objects: Vec<String>,
}

/// The folder of an index's deletion notices.
pub fn get_notices_prefix(index_id: &str) -> String {
   format!("{}sweeps/", get_index_prefix(index_id))
}

/// Write a notice that a collector is about to delete these objects, and return its key.
pub async fn write_notice(
   store: &dyn BlobStore,
   index_id: &str,
   objects: Vec<String>,
   clock: &dyn Clock,
   random: &dyn RandomSource,
) -> Result<String> {
   let key = format!("{}{}.json", get_notices_prefix(index_id), generate_ksuid(clock, random)?);
   let body = Bytes::from(serde_json::to_vec(&Notice { objects }).map_err(QuarryError::other)?);

   match create_with_confirmation(store, &key, body).await? {
      PutResult::Created => Ok(key),
      PutResult::Exists => Err(QuarryError::Other(format!("deletion notice {key} exists with other content"))),
   }
}

/// The objects that collectors are about to delete, or are deleting now.
pub async fn list_noticed_objects(store: &dyn BlobStore, index_id: &str, clock: &dyn Clock) -> Result<HashSet<String>> {
   let listing = list_all(store, &get_notices_prefix(index_id), None, None).await?;
   let now = clock.now();
   let mut objects = HashSet::new();

   for entry in listing.entries.into_iter().filter(|entry| now - entry.last_modified < NOTICE_LIFE_MILLIS) {
      let bytes = match store.get(&entry.key, None).await {
         Ok(bytes) => bytes,
         // The collector finished since the listing.
         Err(QuarryError::NotFound(_)) => continue,
         Err(err) => return Err(err),
      };
      let notice: Notice =
         serde_json::from_slice(&bytes).map_err(|err| QuarryError::CorruptData(format!("invalid deletion notice {}: {err}", entry.key)))?;

      objects.extend(notice.objects);
   }

   Ok(objects)
}
