//! Rollback: restore an earlier epoch M by committing a copy of its manifest as epoch
//! N + 1, with a new state object whose `rebuildFloor` keeps a rolled-back replace from
//! being applied again (docs/builder.md#rollback).

use bytes::Bytes;
use serde_json::{json, Value};

use crate::build::builder::{read_epoch, read_newest_epoch, BuildOutcome, BuildRecord, EpochSnapshot};
use crate::build::claims::{claim_epoch, ClaimKind, ClaimOutcome, ClaimTarget};
use crate::build::log::get_index_prefix;
use crate::build::state::{serialize_state, StateObject};
use crate::errors::{QuarryError, Result};
use crate::formats::crc64nvme::crc64nvme_base64;
use crate::formats::document_store::SOURCE_PREFIX;
use crate::gc::collect::list_epoch_objects;
use crate::ids::ksuid::generate_ksuid;
use crate::manifest::manifest::{format_created_at, get_log_key, EpochKind};
use crate::schema::canonical_json::to_js_json_pretty;
use crate::storage::blob_store::{BlobStore, PutResult};
use crate::storage::create_with_confirmation::create_with_confirmation;

use super::builder::Builder;

/// Get the restored epoch's state: M's, with `rebuildFloor` the greatest of N's
/// `lastRebuild`, N's floor, and M's floor.
pub fn get_rollback_state(newest: &StateObject, restored: &StateObject) -> StateObject {
   let floor =
      [newest.last_rebuild.as_str(), newest.get_rebuild_floor(), restored.get_rebuild_floor()].into_iter().max().unwrap_or_default();

   StateObject { rebuild_floor: Some(floor.to_string()), ..restored.clone() }
}

/// Every object an epoch references, relative to the index, and whether it must be on
/// the serving tier too: every segment object (source rows live on the durable tier
/// only) and the epoch's one list of other objects. Delete versions and state objects
/// are checked on the durable tier only, which is all a rollback needs of them.
pub fn list_referenced_objects(snapshot: &EpochSnapshot) -> Vec<(String, bool)> {
   let mut objects = Vec::new();

   for segment in snapshot.get_raw_segments() {
      let id = segment.get("id").and_then(Value::as_str).unwrap_or_default();

      for key in segment.get("objects").and_then(Value::as_object).into_iter().flat_map(|objects| objects.keys()) {
         objects.push((format!("segments/{id}/{key}"), !key.starts_with(SOURCE_PREFIX)));
      }
   }

   for key in list_epoch_objects(&snapshot.manifest) {
      let is_durable_only = key.starts_with("deletes/") || key.starts_with("state/");

      objects.push((key, !is_durable_only));
   }

   objects
}

async fn find_missing(
   durable: &dyn BlobStore,
   copy_tier: Option<&dyn BlobStore>,
   prefix: &str,
   objects: &[(String, bool)],
) -> Result<Option<String>> {
   for (key, is_served) in objects {
      let full_key = format!("{prefix}{key}");
      let is_on_durable = durable.head(&full_key).await?.is_some();
      let is_on_serving = match copy_tier.filter(|_| *is_served) {
         Some(serving) => serving.head(&full_key).await?.is_some(),
         None => true,
      };

      if !is_on_durable || !is_on_serving {
         return Ok(Some(key.clone()));
      }
   }

   Ok(None)
}

/// Roll an index back to epoch `target`, committing a copy of its manifest as the next
/// epoch.
pub async fn roll_back(builder: &Builder, index_id: &str, target: u64) -> Result<BuildRecord> {
   let durable = builder.get_durable().as_ref();
   let copy_tier = builder.get_copy_tier();
   let clock = builder.get_clock().as_ref();
   let random = builder.get_random().as_ref();
   let prefix = get_index_prefix(index_id);
   let Some(newest) = read_newest_epoch(durable, index_id).await? else {
      return Ok(BuildRecord::new(index_id, 1, BuildOutcome::Failed).with_outcome(BuildOutcome::Failed, "the index has no epochs"));
   };
   let epoch = newest.epoch + 1;
   let mut record = BuildRecord::new(index_id, epoch, BuildOutcome::Committed);

   record.kind = Some(EpochKind::Rollback);

   if target >= newest.epoch {
      return Ok(record.with_outcome(BuildOutcome::Failed, format!("epoch {target} is not earlier than the newest epoch")));
   }

   let context = builder.get_claim_context(&newest.settings);
   let held = match claim_epoch(&context, index_id, epoch, ClaimTarget::of(ClaimKind::Rollback)).await? {
      ClaimOutcome::Claimed(held) => held,
      ClaimOutcome::Held(_) | ClaimOutcome::Lost => {
         return Ok(record.with_outcome(BuildOutcome::ClaimHeld, "another builder holds the next epoch"))
      }
      ClaimOutcome::Exhausted => {
         return Ok(record.with_outcome(BuildOutcome::Failed, "attempt 999 at this epoch expired; an operator must look"))
      }
   };

   // M is read only after claiming, so the claim's build limit bounds the time from this
   // read to the commit, and garbage collection's longer grace period keeps M's objects.
   let restored = match read_epoch(durable, index_id, target).await {
      Ok(restored) => restored,
      Err(QuarryError::NotFound(_)) => {
         return Ok(record.with_outcome(BuildOutcome::Failed, format!("epoch {target} is not in the retention set")))
      }
      Err(err) => return Err(err),
   };

   if let Some(missing) = find_missing(durable, copy_tier, &prefix, &list_referenced_objects(&restored)).await? {
      return Ok(record.with_outcome(BuildOutcome::Failed, format!("epoch {target} references {missing}, which no longer exists")));
   }

   let state = get_rollback_state(&newest.state, &restored.state);
   let state_bytes = Bytes::from(serialize_state(&state));
   let state_key = format!("state/{}.json", generate_ksuid(clock, random)?);
   let mut manifest = restored.raw.clone();
   let mut objects = restored.raw.get("objects").and_then(serde_json::Value::as_object).cloned().unwrap_or_default();

   objects.remove(&restored.manifest.state);
   objects.insert(state_key.clone(), json!({ "bytes": state_bytes.len(), "crc64nvme": crc64nvme_base64(&state_bytes) }));
   manifest.insert("epoch".into(), json!(epoch));
   manifest.insert("parentEpoch".into(), json!(newest.epoch));
   manifest.insert("kind".into(), json!("rollback"));
   manifest.insert("createdAt".into(), json!(format_created_at(clock.now())?));
   manifest.insert("builder".into(), json!(builder.get_builder_id()));
   manifest.insert("state".into(), json!(state_key));
   manifest.insert("objects".into(), serde_json::Value::Object(objects));

   for store in [durable].into_iter().chain(copy_tier) {
      if clock.now() > held.deadline {
         return Ok(record.with_outcome(BuildOutcome::AbandonedTimeout, "the build limit passed while writing"));
      }

      if create_with_confirmation(store, &format!("{prefix}{state_key}"), state_bytes.clone()).await? != PutResult::Created {
         return Ok(record.with_outcome(BuildOutcome::Failed, format!("another object already holds {state_key}")));
      }
   }

   if clock.now() > held.deadline {
      return Ok(record.with_outcome(BuildOutcome::AbandonedTimeout, "the build limit passed before the commit"));
   }

   let log_key = format!("{prefix}{}", get_log_key(epoch));

   if create_with_confirmation(durable, &log_key, Bytes::from(to_js_json_pretty(&manifest, 1)?)).await? != PutResult::Created {
      record.conflicts.commits_lost = 1;
      return Ok(record.with_outcome(BuildOutcome::CommitLost, "another builder committed this epoch first"));
   }

   Ok(record)
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn raises_the_rebuild_floor() {
      let newest = StateObject { last_rebuild: "C".into(), rebuild_floor: Some("B".into()), ..StateObject::default() };
      let restored = StateObject { last_rebuild: "A".into(), watermark: Some("W".into()), ..StateObject::default() };
      let state = get_rollback_state(&newest, &restored);

      assert_eq!(state.rebuild_floor.as_deref(), Some("C"));
      assert_eq!(state.last_rebuild, "A");
      assert_eq!(state.watermark.as_deref(), Some("W"));
   }
}
