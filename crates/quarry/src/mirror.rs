//! Copies the newest epoch of an index from one store to another, such as a bucket in
//! another region (docs/mirror.md).
//!
//! Every object is copied before the log entry that names it, so a reader of the target
//! sees an epoch only when it is whole. Nothing is stored about a run: what is in the target
//! is the record, so any run can stop anywhere, and any number can run at once.

use std::collections::HashSet;

use futures::stream::{self, StreamExt, TryStreamExt};
use serde::Serialize;

use crate::build::log::{get_index_prefix, get_newest_epoch, write_log_entry};
use crate::clock::Clock;
use crate::errors::{QuarryError, Result};
use crate::formats::document_store::SOURCE_PREFIX;
use crate::gc::collect::list_referenced_objects;
use crate::gc::hold::Hold;
use crate::ids::ksuid::RandomSource;
use crate::manifest::manifest::{get_log_key, parse_manifest, Manifest};
use crate::storage::blob_store::BlobStore;
use crate::storage::keys::assert_valid_index_id;

pub struct MirrorOptions<'a> {
   pub source: &'a dyn BlobStore,
   pub target: &'a dyn BlobStore,
   pub clock: &'a dyn Clock,
   pub random: &'a dyn RandomSource,

   /// Objects copied at the same time.
   pub streams: usize,

   /// The run starts no copy after this time, in milliseconds since the Unix epoch, and
   /// reports `inProgress`. A later run copies only what is missing.
   pub deadline_millis: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum MirrorOutcome {
   /// The target had the source's newest epoch already.
   UpToDate,

   /// This run wrote the source's newest epoch to the target's log.
   Copied,

   /// The deadline passed with objects left to copy.
   InProgress,

   /// The epoch was replaced and collected in the source during the run, or a collector in
   /// the target was deleting an object that it needs. The next run starts over.
   Retry,

   /// The target has an object that is not the source's, or a newer epoch than the source. A
   /// person must look.
   Failed,
}

/// What one run did (docs/mirror.md#records).
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MirrorRecord {
   #[serde(rename = "type")]
   pub record_type: &'static str,
   pub index: String,

   /// The newest epoch of each store, or 0 when its log is empty.
   pub source_epoch: u64,
   pub target_epoch_before: u64,
   pub target_epoch_after: u64,
   pub outcome: MirrorOutcome,
   pub objects_copied: u64,
   pub bytes_copied: u64,

   /// Objects that the target had already.
   pub objects_present: u64,

   /// How long after the source's log entry the target's was written, when this run wrote it.
   #[serde(skip_serializing_if = "Option::is_none")]
   pub lag_seconds: Option<f64>,
   pub ms: i64,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub reason: Option<String>,
}

/// An object of the epoch, with what its manifest says of it.
#[derive(PartialEq, Eq, Hash)]
struct Wanted {
   /// Relative to `indexes/{indexId}/`.
   path: String,
   bytes: u64,
   crc64nvme: String,
}

/// What became of one object.
enum Placed {
   Present,
   Copied(u64),
   OutOfTime,

   /// One of the stores lost it during the run.
   Gone,
   Different,
}

/// The objects of an epoch that the target needs: what queries read, and the state and
/// delete-versions objects, which garbage collection reads or keeps. The source rows of
/// segments, which only builds read, stay in the source.
fn list_wanted(manifest: &Manifest) -> Result<Vec<Wanted>> {
   let find = |path: &str| {
      let own = manifest.objects.get(path).map(|object| (object.bytes, object.crc64nvme.clone()));

      own.or_else(|| {
         let (id, key) = path.strip_prefix("segments/")?.split_once('/')?;
         let segment = manifest.segments.iter().find(|segment| segment.id == id)?;

         segment.objects.get(key).map(|object| (object.bytes, object.crc64nvme.clone()))
      })
   };
   let is_source_row = |path: &String| {
      path.strip_prefix("segments/").and_then(|rest| rest.split_once('/')).is_some_and(|(_, key)| key.starts_with(SOURCE_PREFIX))
   };

   list_referenced_objects(manifest)
      .into_iter()
      .filter(|path| !is_source_row(path))
      .map(|path| match find(&path) {
         Some((bytes, crc64nvme)) => Ok(Wanted { path, bytes, crc64nvme }),
         None => Err(QuarryError::CorruptData(format!("epoch {} has no object record for {path}", manifest.epoch))),
      })
      .collect()
}

struct Run<'a> {
   options: &'a MirrorOptions<'a>,
   prefix: String,
   started_at: i64,
   record: MirrorRecord,
}

/// The objects of the target's newest epoch, which the target has while it is the newest, and
/// keeps under a hold taken before: an epoch shares most objects with the one before it, and
/// they need no look.
async fn read_held(target: &dyn BlobStore, index_id: &str, epoch: u64) -> Result<HashSet<Wanted>> {
   if epoch == 0 {
      return Ok(HashSet::new());
   }

   match target.get(&format!("{}{}", get_index_prefix(index_id), get_log_key(epoch)), None).await {
      Ok(bytes) => Ok(list_wanted(&parse_manifest(&bytes)?)?.into_iter().collect()),
      Err(QuarryError::NotFound(_)) => Ok(HashSet::new()),
      Err(err) => Err(err),
   }
}

impl Run<'_> {
   fn is_out_of_time(&self) -> bool {
      self.options.deadline_millis.is_some_and(|deadline| self.options.clock.now() >= deadline)
   }

   fn end(mut self, outcome: MirrorOutcome, reason: Option<String>) -> MirrorRecord {
      self.record.outcome = outcome;
      self.record.reason = reason;
      self.record.ms = self.options.clock.now() - self.started_at;
      self.record
   }

   async fn is_in_target(&self, object: &Wanted, key: &str) -> Result<Option<bool>> {
      let found = self.options.target.head(key).await?;

      Ok(found.map(|found| found.size == object.bytes && found.crc64nvme == object.crc64nvme))
   }

   /// Make sure that the target has an object, and that it is the right one.
   async fn place(&self, object: &Wanted, held: &HashSet<Wanted>) -> Result<Placed> {
      if held.contains(object) {
         return Ok(Placed::Present);
      }

      if self.is_out_of_time() {
         return Ok(Placed::OutOfTime);
      }

      let key = format!("{}{}", self.prefix, object.path);

      match self.is_in_target(object, &key).await? {
         Some(true) => return Ok(Placed::Present),
         Some(false) => return Ok(Placed::Different),
         None => {}
      }

      // Another run can create the object first, which the check below covers.
      match self.options.target.copy_if_absent(self.options.source, &key).await {
         Ok(_) => {}
         Err(QuarryError::NotFound(_)) => return Ok(Placed::Gone),
         Err(err) => return Err(err),
      }

      match self.is_in_target(object, &key).await? {
         Some(true) => Ok(Placed::Copied(object.bytes)),
         Some(false) => Ok(Placed::Different),
         None => Ok(Placed::Gone),
      }
   }

   /// Place every object. Returns how the run ends when the epoch is not whole.
   async fn place_all(&mut self, wanted: &[Wanted], held: &HashSet<Wanted>) -> Result<Option<(MirrorOutcome, Option<String>)>> {
      let this = &*self;
      let placed: Vec<(&Wanted, Placed)> = stream::iter(0..wanted.len())
         .map(|position| async move { Ok::<_, QuarryError>((&wanted[position], this.place(&wanted[position], held).await?)) })
         .buffer_unordered(this.options.streams.max(1))
         .try_collect()
         .await?;
      let copied_before = self.record.objects_copied;
      let mut present: u64 = 0;
      let mut end = None;

      for (object, placed) in placed {
         match placed {
            Placed::Present => present += 1,
            Placed::Copied(bytes) => {
               self.record.objects_copied += 1;
               self.record.bytes_copied += bytes;
            }
            Placed::Different => {
               let reason = format!("{} in the target is not the object that the source has", object.path);

               return Ok(Some((MirrorOutcome::Failed, Some(reason))));
            }
            Placed::Gone => {
               end =
                  Some((MirrorOutcome::Retry, Some(format!("{} is missing from the source, or was deleted during the run", object.path))))
            }
            Placed::OutOfTime => end = end.or(Some((MirrorOutcome::InProgress, None))),
         }
      }

      // A second pass finds the copies of the first.
      self.record.objects_present = present.saturating_sub(copied_before);
      Ok(end)
   }
}

/// Copy the newest epoch of an index to the target, unless the target has it.
pub async fn mirror_index(index_id: &str, options: &MirrorOptions<'_>) -> Result<MirrorRecord> {
   assert_valid_index_id(index_id)?;

   let started_at = options.clock.now();
   let (source_epoch, target_epoch) =
      futures::try_join!(get_newest_epoch(options.source, index_id), get_newest_epoch(options.target, index_id))?;
   let (source_epoch, target_epoch) = (source_epoch.unwrap_or(0), target_epoch.unwrap_or(0));
   let mut run = Run {
      options,
      prefix: get_index_prefix(index_id),
      started_at,
      record: MirrorRecord {
         record_type: "mirror",
         index: index_id.to_string(),
         source_epoch,
         target_epoch_before: target_epoch,
         target_epoch_after: target_epoch,
         outcome: MirrorOutcome::UpToDate,
         objects_copied: 0,
         bytes_copied: 0,
         objects_present: 0,
         lag_seconds: None,
         ms: 0,
         reason: None,
      },
   };

   // Another run can have copied an epoch that the source got since it was listed. Otherwise,
   // the source is not the index that the target was copied from, such as one that was
   // deleted and built again.
   if target_epoch > source_epoch && get_newest_epoch(options.source, index_id).await?.unwrap_or(0) < target_epoch {
      let reason = format!("the target has epoch {target_epoch}, which is newer than the source's {source_epoch}");

      return Ok(run.end(MirrorOutcome::Failed, Some(reason)));
   }

   if target_epoch >= source_epoch {
      return Ok(run.end(MirrorOutcome::UpToDate, None));
   }

   let log_key = format!("{}{}", run.prefix, get_log_key(source_epoch));
   let bytes = match options.source.get(&log_key, None).await {
      Ok(bytes) => bytes,
      Err(QuarryError::NotFound(_)) => {
         return Ok(run.end(MirrorOutcome::Retry, Some("the source no longer has the epoch".to_string())));
      }
      Err(err) => return Err(err),
   };
   let manifest = parse_manifest(&bytes)?;
   let wanted = list_wanted(&manifest)?;

   loop {
      let is_out_of_time = || run.is_out_of_time();
      let Some(hold) = Hold::take(options.target, index_id, &manifest, options.clock, options.random, is_out_of_time).await? else {
         let reason = "a garbage collection in the target is deleting objects that the epoch needs".to_string();

         return Ok(run.end(MirrorOutcome::Retry, Some(reason)));
      };

      // Read under each hold, and not before: during a long copy, another run can replace the
      // target's newest epoch, and a collector can delete what only that one had.
      let newest = get_newest_epoch(options.target, index_id).await?.unwrap_or(0);
      let held = read_held(options.target, index_id, newest).await?;

      if let Some((outcome, reason)) = run.place_all(&wanted, &held).await? {
         return Ok(run.end(outcome, reason));
      }

      if hold.is_valid(options.clock.now()) {
         break;
      }

      if run.is_out_of_time() {
         return Ok(run.end(MirrorOutcome::InProgress, None));
      }
   }

   // Another run can have written this epoch, or a newer one, in the meantime.
   let newest = get_newest_epoch(options.target, index_id).await?.unwrap_or(0);

   if newest >= source_epoch {
      run.record.target_epoch_after = newest;
      return Ok(run.end(MirrorOutcome::UpToDate, None));
   }

   if !write_log_entry(options.target, index_id, source_epoch, bytes).await? {
      let reason = format!("the target's log has another entry for epoch {source_epoch}");

      return Ok(run.end(MirrorOutcome::Failed, Some(reason)));
   }

   let (written, copied) = (options.source.head(&log_key).await?, options.target.head(&log_key).await?);

   run.record.target_epoch_after = source_epoch;
   run.record.lag_seconds =
      written.zip(copied).map(|(written, copied)| (copied.last_modified - written.last_modified).max(0) as f64 / 1000.0);
   Ok(run.end(MirrorOutcome::Copied, None))
}
