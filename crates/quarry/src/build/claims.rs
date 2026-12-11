//! Claims on epochs (`claims/{epoch}-{attempt}.json`): creating them, their leases and
//! deadlines, and counting failed claims (docs/builder.md#claims).

use std::collections::BTreeMap;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;

use crate::build::log::{get_index_prefix, list_all};
use crate::build::settings::IndexSettings;
use crate::clock::Clock;
use crate::errors::{QuarryError, Result};
use crate::ids::ksuid::RandomSource;
use crate::manifest::manifest::get_log_key;
use crate::storage::blob_store::{BlobStore, PutResult};
use crate::storage::create_with_confirmation::create_with_confirmation;
use crate::storage::run_bounded::map_bounded;

pub const LEASE_MARGIN_SECONDS: f64 = 300.0;
pub const MAX_ATTEMPT: u32 = 999;
pub const FAILED_CLAIM_WINDOW_MILLIS: i64 = 24 * 3600 * 1000;

/// Claim and log reads in flight at once while the builder lists failed claims.
const CLAIM_READ_CONCURRENCY: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ClaimKind {
   Delta,
   Merge,
   Rebuild,
   Rollback,
}

/// A claim object's body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClaimBody {
   pub builder: String,
   pub nonce: String,
   pub kind: ClaimKind,

   /// For a rebuild claim, the commit ID of the replace it applies or rejects.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub rebuild: Option<String>,

   /// For a delta claim of a transaction over the epoch caps, its commit ID.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub transaction: Option<String>,

   /// For a delta attempt with a halved batch, the most transactions it takes.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub max_transactions: Option<u64>,

   /// With `max_transactions`, the first pending commit record when the attempt claimed.
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub first: Option<String>,
}

/// What a builder is about to claim an epoch for; the builder and nonce are added when
/// the claim is created.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimTarget {
   pub kind: ClaimKind,
   pub rebuild: Option<String>,
   pub transaction: Option<String>,
   pub max_transactions: Option<u64>,
   pub first: Option<String>,
}

impl ClaimTarget {
   pub fn of(kind: ClaimKind) -> ClaimTarget {
      ClaimTarget { kind, rebuild: None, transaction: None, max_transactions: None, first: None }
   }
}

/// Get a claim's build limit: `maxMergeSeconds` for merges, rebuilds, and deltas of a
/// transaction over the epoch caps, `maxDeltaSeconds` otherwise.
pub fn get_build_limit_seconds(kind: ClaimKind, has_transaction: bool, settings: &IndexSettings) -> f64 {
   match kind {
      ClaimKind::Merge | ClaimKind::Rebuild => settings.max_merge_seconds,
      ClaimKind::Delta if has_transaction => settings.max_merge_seconds,
      ClaimKind::Delta | ClaimKind::Rollback => settings.max_delta_seconds,
   }
}

impl ClaimBody {
   pub fn get_build_limit_millis(&self, settings: &IndexSettings) -> i64 {
      (get_build_limit_seconds(self.kind, self.transaction.is_some(), settings) * 1000.0) as i64
   }

   pub fn get_lease_millis(&self, settings: &IndexSettings) -> i64 {
      self.get_build_limit_millis(settings) + (LEASE_MARGIN_SECONDS * 1000.0) as i64
   }
}

/// A claim found in storage.
#[derive(Debug, Clone)]
pub struct ListedClaim {
   pub epoch: u64,
   pub attempt: u32,
   pub key: String,
   pub last_modified: i64,
   pub body: ClaimBody,
}

impl ListedClaim {
   /// Whether the claim's lease has run out by the builder's clock: local clock minus the
   /// claim's storage time, so no builder compares its clock with another's.
   pub fn is_expired(&self, now: i64, settings: &IndexSettings) -> bool {
      now - self.last_modified >= self.body.get_lease_millis(settings)
   }
}

/// A claim this builder holds on an epoch.
#[derive(Debug, Clone)]
pub struct HeldClaim {
   pub key: String,
   pub body: ClaimBody,

   /// The claim's storage last-modified time; the deadline is measured from it.
   pub claimed_at: i64,
   pub deadline: i64,
}

impl HeldClaim {
   pub fn is_past_deadline(&self, clock: &dyn Clock) -> bool {
      clock.now() > self.deadline
   }
}

/// The state of an epoch's claims as one listing found them.
#[derive(Debug, Clone)]
pub enum ClaimSlot {
   /// No live claim: the next attempt is free to create.
   Free { attempt: u32 },

   /// Another builder's live claim.
   Held(ListedClaim),

   /// Attempt 999 has expired; an operator must look.
   Exhausted,
}

pub(crate) fn get_claims_prefix(index_id: &str) -> String {
   format!("{}claims/", get_index_prefix(index_id))
}

fn get_epoch_prefix(index_id: &str, epoch: u64) -> String {
   format!("{}{epoch:012}-", get_claims_prefix(index_id))
}

/// Parse `{epoch}-{attempt}.json` from the end of a claim key.
fn parse_claim_name(key: &str) -> Option<(u64, u32)> {
   let name = key.rsplit('/').next()?.strip_suffix(".json")?;
   let (epoch, attempt) = name.split_once('-')?;
   let is_shaped = epoch.len() == 12 && attempt.len() == 3;

   is_shaped.then(|| Some((epoch.parse().ok()?, attempt.parse().ok()?))).flatten()
}

async fn read_claim(store: &dyn BlobStore, key: &str, last_modified: i64) -> Result<Option<ListedClaim>> {
   let Some((epoch, attempt)) = parse_claim_name(key) else {
      return Ok(None);
   };
   let bytes = match store.get(key, None).await {
      Ok(bytes) => bytes,
      Err(QuarryError::NotFound(_)) => return Ok(None),
      Err(err) => return Err(err),
   };
   let body: ClaimBody = serde_json::from_slice(&bytes).map_err(|err| QuarryError::CorruptData(format!("invalid claim {key}: {err}")))?;

   Ok(Some(ListedClaim { epoch, attempt, key: key.to_string(), last_modified, body }))
}

/// List one epoch's claims, in attempt order.
pub async fn list_epoch_claims(store: &dyn BlobStore, index_id: &str, epoch: u64) -> Result<Vec<ListedClaim>> {
   let listing = list_all(store, &get_epoch_prefix(index_id, epoch), None, None).await?;
   let mut claims = Vec::with_capacity(listing.entries.len());

   for entry in &listing.entries {
      claims.extend(read_claim(store, &entry.key, entry.last_modified).await?);
   }

   claims.sort_by_key(|claim| claim.attempt);
   Ok(claims)
}

/// Decide whether an epoch can be claimed, from its claims listing.
pub fn inspect_slot(claims: &[ListedClaim], now: i64, settings: &IndexSettings) -> ClaimSlot {
   let Some(newest) = claims.last() else {
      return ClaimSlot::Free { attempt: 0 };
   };

   if !newest.is_expired(now, settings) {
      return ClaimSlot::Held(newest.clone());
   }

   if newest.attempt >= MAX_ATTEMPT {
      return ClaimSlot::Exhausted;
   }

   ClaimSlot::Free { attempt: newest.attempt + 1 }
}

/// Get 16 random hexadecimal digits, so two builders' claims never share their bytes.
pub fn generate_nonce(random: &dyn RandomSource) -> String {
   let mut bytes = [0u8; 8];

   random.fill(&mut bytes);
   hex::encode(bytes)
}

/// The context every claim needs.
pub struct ClaimContext<'a> {
   pub store: &'a dyn BlobStore,
   pub clock: &'a dyn Clock,
   pub random: &'a dyn RandomSource,
   pub settings: &'a IndexSettings,
   pub builder_id: &'a str,
}

/// Create attempt `attempt` of an epoch's claim with create with confirmation; `None`
/// when another builder's claim already holds that name.
pub async fn create_claim(
   context: &ClaimContext<'_>,
   index_id: &str,
   epoch: u64,
   attempt: u32,
   target: ClaimTarget,
) -> Result<Option<HeldClaim>> {
   let key = format!("{}{attempt:03}.json", get_epoch_prefix(index_id, epoch));
   let body = ClaimBody {
      builder: context.builder_id.to_string(),
      nonce: generate_nonce(context.random),
      kind: target.kind,
      rebuild: target.rebuild,
      transaction: target.transaction,
      max_transactions: target.max_transactions,
      first: target.first,
   };
   let bytes = Bytes::from(serde_json::to_vec(&body).expect("a claim always serializes"));

   if create_with_confirmation(context.store, &key, bytes).await? != PutResult::Created {
      return Ok(None);
   }

   let claimed_at = context.store.head(&key).await?.map(|metadata| metadata.last_modified).unwrap_or_else(|| context.clock.now());
   let deadline = claimed_at + body.get_build_limit_millis(context.settings);

   Ok(Some(HeldClaim { key, body, claimed_at, deadline }))
}

/// What one claim attempt came to.
#[derive(Debug, Clone)]
pub enum ClaimOutcome {
   Claimed(HeldClaim),
   Held(ListedClaim),
   Lost,
   Exhausted,
}

/// Claim an epoch: create the next attempt unless a live claim holds it
/// (docs/builder.md#claims).
pub async fn claim_epoch(context: &ClaimContext<'_>, index_id: &str, epoch: u64, target: ClaimTarget) -> Result<ClaimOutcome> {
   let claims = list_epoch_claims(context.store, index_id, epoch).await?;

   claim_listed(context, index_id, epoch, &claims, target).await
}

/// Claim an epoch from a claims listing the caller already holds.
pub async fn claim_listed(
   context: &ClaimContext<'_>,
   index_id: &str,
   epoch: u64,
   claims: &[ListedClaim],
   target: ClaimTarget,
) -> Result<ClaimOutcome> {
   match inspect_slot(claims, context.clock.now(), context.settings) {
      ClaimSlot::Held(claim) => Ok(ClaimOutcome::Held(claim)),
      ClaimSlot::Exhausted => Ok(ClaimOutcome::Exhausted),
      ClaimSlot::Free { attempt } => {
         let created = create_claim(context, index_id, epoch, attempt, target).await?;

         Ok(created.map(ClaimOutcome::Claimed).unwrap_or(ClaimOutcome::Lost))
      }
   }
}

#[derive(Deserialize)]
struct CommittedBy {
   builder: String,
}

/// Find who committed an epoch: its log entry's `builder`, or, once garbage collection
/// removed the entry, a marker's.
async fn get_committing_builder(store: &dyn BlobStore, index_id: &str, epoch: u64) -> Result<Option<String>> {
   let prefix = get_index_prefix(index_id);
   let read = |bytes: Bytes| serde_json::from_slice::<CommittedBy>(&bytes).ok().map(|parsed| parsed.builder);

   match store.get(&format!("{prefix}{}", get_log_key(epoch)), None).await {
      Ok(bytes) => return Ok(read(bytes)),
      Err(QuarryError::NotFound(_)) => {}
      Err(err) => return Err(err),
   }

   let markers = list_all(store, &format!("{prefix}gc/{epoch}-"), None, None).await?;

   for marker in markers.entries.iter().rev() {
      match store.get(&marker.key, None).await {
         Ok(bytes) => return Ok(read(bytes)),
         Err(QuarryError::NotFound(_)) => continue,
         Err(err) => return Err(err),
      }
   }

   Ok(None)
}

/// List the failed claims less than 24 hours old (docs/builder.md#failed-claims). A
/// claim failed when a later attempt exists for its epoch, or when its epoch's log entry
/// or a garbage-collection marker names a different builder. `claiming` names an epoch
/// whose next attempt the caller is about to create: that attempt will be the later one,
/// so every existing claim of that epoch counts as failed.
pub async fn list_failed_claims(store: &dyn BlobStore, index_id: &str, now: i64, claiming: Option<u64>) -> Result<Vec<ListedClaim>> {
   let listing = list_all(store, &get_claims_prefix(index_id), None, None).await?;
   let recent: Vec<_> = listing.entries.iter().filter(|entry| now - entry.last_modified < FAILED_CLAIM_WINDOW_MILLIS).collect();
   let read = map_bounded(&recent, CLAIM_READ_CONCURRENCY, |entry| read_claim(store, &entry.key, entry.last_modified)).await?;
   let mut by_epoch: BTreeMap<u64, Vec<ListedClaim>> = BTreeMap::new();
   let mut failed = Vec::new();

   for claim in read.into_iter().flatten() {
      by_epoch.entry(claim.epoch).or_default().push(claim);
   }

   let epochs: Vec<u64> = by_epoch.keys().copied().filter(|epoch| claiming != Some(*epoch)).collect();
   let committers = map_bounded(&epochs, CLAIM_READ_CONCURRENCY, |&epoch| get_committing_builder(store, index_id, epoch)).await?;
   let committers: BTreeMap<u64, Option<String>> = epochs.into_iter().zip(committers).collect();

   for (epoch, mut claims) in by_epoch {
      claims.sort_by_key(|claim| claim.attempt);

      let newest = claims.pop().expect("every listed epoch has a claim");
      let committer = committers.get(&epoch).and_then(Option::as_deref);
      let is_newest_failed = claiming == Some(epoch) || committer.is_some_and(|builder| builder != newest.body.builder);

      failed.extend(claims);

      if is_newest_failed {
         failed.push(newest);
      }
   }

   Ok(failed)
}

/// The failed claims of an index, listed on first use, so a build that never asks reads no
/// claims.
pub struct FailedClaims<'a> {
   store: &'a dyn BlobStore,
   index_id: &'a str,
   now: i64,
   claiming: u64,
   listed: OnceCell<Vec<ListedClaim>>,
}

impl<'a> FailedClaims<'a> {
   /// `claiming` names the epoch whose next attempt the caller is about to create.
   pub fn new(store: &'a dyn BlobStore, index_id: &'a str, now: i64, claiming: u64) -> FailedClaims<'a> {
      FailedClaims { store, index_id, now, claiming, listed: OnceCell::new() }
   }

   /// Count the failed claims that `is_counted` accepts.
   pub async fn count(&self, is_counted: impl Fn(&ListedClaim) -> bool) -> Result<f64> {
      let listed = self.listed.get_or_try_init(|| list_failed_claims(self.store, self.index_id, self.now, Some(self.claiming))).await?;

      Ok(listed.iter().filter(|claim| is_counted(claim)).count() as f64)
   }
}

#[cfg(test)]
mod tests {
   use super::*;
   use crate::build::settings::DEFAULT_SETTINGS;
   use crate::testing::fixed_clock::FixedClock;
   use crate::testing::memory_blob_store::MemoryBlobStore;
   use std::sync::Arc;

   struct Counter(std::sync::atomic::AtomicU8);

   impl RandomSource for Counter {
      fn fill(&self, buf: &mut [u8]) {
         let next = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

         buf.fill(next);
      }
   }

   fn context<'a>(store: &'a MemoryBlobStore, clock: &'a FixedClock, random: &'a Counter, builder_id: &'a str) -> ClaimContext<'a> {
      ClaimContext { store, clock, random, settings: &DEFAULT_SETTINGS, builder_id }
   }

   #[test]
   fn parses_claim_names() {
      assert_eq!(parse_claim_name("indexes/a/claims/000000000012-003.json"), Some((12, 3)));
      assert_eq!(parse_claim_name("indexes/a/claims/12-003.json"), None);
      assert_eq!(parse_claim_name("indexes/a/claims/000000000012-003.txt"), None);
   }

   #[test]
   fn leases_follow_the_build_limit() {
      let body = |kind, transaction: Option<&str>| ClaimBody {
         builder: "b".into(),
         nonce: "n".into(),
         kind,
         rebuild: None,
         transaction: transaction.map(str::to_string),
         max_transactions: None,
         first: None,
      };

      assert_eq!(body(ClaimKind::Delta, None).get_lease_millis(&DEFAULT_SETTINGS), 900_000);
      assert_eq!(body(ClaimKind::Rollback, None).get_lease_millis(&DEFAULT_SETTINGS), 900_000);
      assert_eq!(body(ClaimKind::Delta, Some("t")).get_lease_millis(&DEFAULT_SETTINGS), 3_900_000);
      assert_eq!(body(ClaimKind::Merge, None).get_lease_millis(&DEFAULT_SETTINGS), 3_900_000);
      assert_eq!(
         serde_json::to_string(&body(ClaimKind::Delta, Some("t"))).unwrap(),
         r#"{"builder":"b","nonce":"n","kind":"delta","transaction":"t"}"#
      );
   }

   #[tokio::test]
   async fn one_builder_wins_a_claim_and_the_next_waits_out_its_lease() {
      let clock = Arc::new(FixedClock::new(1_793_460_000_000));
      let store = MemoryBlobStore::with_storage_time(clock.clone());
      let random = Counter(Default::default());
      let first = context(&store, &clock, &random, "build-a");
      let second = context(&store, &clock, &random, "build-b");

      let won = claim_epoch(&first, "i", 2, ClaimTarget::of(ClaimKind::Delta)).await.unwrap();
      let ClaimOutcome::Claimed(held) = won else { panic!("expected a claim") };

      assert_eq!(held.key, "indexes/i/claims/000000000002-000.json");
      assert_eq!(held.deadline, 1_793_460_000_000 + 600_000);
      assert!(matches!(claim_epoch(&second, "i", 2, ClaimTarget::of(ClaimKind::Delta)).await.unwrap(), ClaimOutcome::Held(_)));

      clock.advance(900_000);

      let ClaimOutcome::Claimed(next) = claim_epoch(&second, "i", 2, ClaimTarget::of(ClaimKind::Merge)).await.unwrap() else {
         panic!("expected the next attempt")
      };

      assert_eq!(next.key, "indexes/i/claims/000000000002-001.json");

      let failed = list_failed_claims(&store, "i", clock.now(), None).await.unwrap();

      assert_eq!(failed.iter().map(|claim| claim.attempt).collect::<Vec<_>>(), vec![0]);

      let all = list_failed_claims(&store, "i", clock.now(), Some(2)).await.unwrap();

      assert_eq!(all.len(), 2);
      clock.advance(FAILED_CLAIM_WINDOW_MILLIS);
      assert!(list_failed_claims(&store, "i", clock.now(), Some(2)).await.unwrap().is_empty());
   }

   #[tokio::test]
   async fn a_claim_whose_epoch_another_builder_committed_failed() {
      let clock = Arc::new(FixedClock::new(1_793_460_000_000));
      let store = MemoryBlobStore::with_storage_time(clock.clone());
      let random = Counter(Default::default());
      let mine = context(&store, &clock, &random, "build-a");

      assert!(matches!(claim_epoch(&mine, "i", 1, ClaimTarget::of(ClaimKind::Merge)).await.unwrap(), ClaimOutcome::Claimed(_)));
      assert!(list_failed_claims(&store, "i", clock.now(), None).await.unwrap().is_empty());

      let log = Bytes::from_static(br#"{"builder":"build-z"}"#);

      create_with_confirmation(&store, "indexes/i/log/000000000001.json", log).await.unwrap();
      assert_eq!(list_failed_claims(&store, "i", clock.now(), None).await.unwrap().len(), 1);
   }
}
