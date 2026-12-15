//! A hold on the objects of an epoch that is not in a store's log yet, for a writer that
//! commits objects that the store may have already, such as a mirror.
//!
//! The hold is a garbage-collection marker, and the wait for collectors that announced a
//! delete before they could see it ([`notice`](crate::gc::notice)). The holder must commit
//! while the hold [`is_valid`](Hold::is_valid), and otherwise take another and look at each
//! object again.

use std::collections::HashSet;
use std::time::Duration;

use crate::clock::Clock;
use crate::errors::Result;
use crate::gc::collect::{list_referenced_objects, write_marker};
use crate::gc::notice::list_noticed_objects;
use crate::ids::ksuid::RandomSource;
use crate::manifest::manifest::Manifest;
use crate::storage::blob_store::BlobStore;

/// How long to wait for a collector that is deleting an object of the epoch.
const NOTICE_WAIT: Duration = Duration::from_secs(60);
const NOTICE_POLL: Duration = Duration::from_secs(2);

pub struct Hold {
   taken_at: i64,
   grace_millis: f64,
}

impl Hold {
   /// Take a hold on every object that the manifest references. Returns `None` when a
   /// collector still deletes one of them after a wait, or when `is_out_of_time` says to stop
   /// waiting. From a hold on, no collector deletes one of them while it is valid.
   pub async fn take(
      store: &dyn BlobStore,
      index_id: &str,
      manifest: &Manifest,
      clock: &dyn Clock,
      random: &dyn RandomSource,
      is_out_of_time: impl Fn() -> bool,
   ) -> Result<Option<Hold>> {
      // The marker comes before the notices are read: that order is what makes the hold safe.
      let taken_at = clock.now();
      let grace_millis = write_marker(store, index_id, manifest, clock, random).await?;
      let held: HashSet<String> = list_referenced_objects(manifest).into_iter().collect();
      let mut waited = Duration::ZERO;

      while !list_noticed_objects(store, index_id, clock).await?.is_disjoint(&held) {
         if waited >= NOTICE_WAIT || is_out_of_time() {
            return Ok(None);
         }

         tokio::time::sleep(NOTICE_POLL).await;
         waited += NOTICE_POLL;
      }

      Ok(Some(Hold { taken_at, grace_millis }))
   }

   /// Whether the epoch can still be committed under this hold: until half of the grace
   /// period has passed, which leaves the other half for the commit itself and for the skew
   /// between clocks.
   pub fn is_valid(&self, now: i64) -> bool {
      ((now - self.taken_at) as f64) < self.grace_millis / 2.0
   }
}
