//! Opens the two storage tiers a local command runs over: two directories in local mode,
//! or development S3 buckets in local-against-remote mode, which only starts when every
//! bucket is on the allow list (docs/run-modes.md#the-safety-allow-list).

use std::path::PathBuf;
use std::sync::Arc;

use quarry::storage::blob_store::BlobStore;
use quarry::storage::fs_blob_store::FsBlobStore;
use quarry::storage::s3_blob_store::S3BlobStore;
use quarry::storage::s3_client::make_s3_client;

/// Where the tiers live, as the command line gave it.
pub struct StoreConfig {
   pub data: PathBuf,
   pub durable_bucket: Option<String>,
   pub serving_bucket: Option<String>,
   pub allowed_buckets: Vec<String>,
}

/// Which mode the stores run in, for what wakes builders and what garbage collection
/// cleans up.
pub enum Tiers {
   Local { durable_root: PathBuf, serving_root: PathBuf },
   Remote,
}

pub struct Stores {
   pub tiers: Tiers,
   pub durable: Arc<dyn BlobStore>,
   pub serving: Arc<dyn BlobStore>,
}

/// Checks the buckets against the allow list. It runs before any client exists, so a
/// mistaken configuration fails before any storage call.
pub fn check_allowed(buckets: &[&str], allowed: &[String]) -> Result<(), String> {
   let refused: Vec<&str> = buckets.iter().copied().filter(|bucket| !allowed.iter().any(|name| name == bucket)).collect();

   if refused.is_empty() {
      return Ok(());
   }

   Err(format!(
      "refusing to run against buckets missing from the allow list (--allow-bucket or QUARRY_ALLOWED_BUCKETS): {}",
      refused.join(", ")
   ))
}

impl Stores {
   /// The run mode records name (docs/run-modes.md#the-three-modes).
   pub fn get_mode(&self) -> &'static str {
      match self.tiers {
         Tiers::Local { .. } => "local",
         Tiers::Remote => "local-remote",
      }
   }

   pub fn list_local_roots(&self) -> Vec<PathBuf> {
      match &self.tiers {
         Tiers::Local { durable_root, serving_root } => vec![durable_root.clone(), serving_root.clone()],
         Tiers::Remote => Vec::new(),
      }
   }
}

pub async fn open_stores(config: &StoreConfig) -> Result<Stores, String> {
   match (&config.durable_bucket, &config.serving_bucket) {
      (None, None) => Ok(open_local(&config.data)),
      (Some(durable), Some(serving)) => open_remote(durable, serving, &config.allowed_buckets).await,
      _ => Err("--durable-bucket and --serving-bucket must be given together".to_string()),
   }
}

fn open_local(data: &std::path::Path) -> Stores {
   let root = std::path::absolute(data).unwrap_or_else(|_| data.to_path_buf());
   let durable_root = root.join("durable");
   let serving_root = root.join("serving");

   Stores {
      durable: Arc::new(FsBlobStore::new(&durable_root)),
      serving: Arc::new(FsBlobStore::new(&serving_root)),
      tiers: Tiers::Local { durable_root, serving_root },
   }
}

async fn open_remote(durable: &str, serving: &str, allowed: &[String]) -> Result<Stores, String> {
   check_allowed(&[durable, serving], allowed)?;

   let client = make_s3_client(None).await;

   Ok(Stores {
      tiers: Tiers::Remote,
      durable: Arc::new(S3BlobStore::new(client.clone(), durable.to_string())),
      serving: Arc::new(S3BlobStore::new(client, serving.to_string())),
   })
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn refuses_every_bucket_without_an_allow_list() {
      assert!(check_allowed(&["dev-durable", "dev-serving"], &[]).is_err());
   }

   #[test]
   fn refuses_when_any_bucket_is_missing() {
      let allowed = vec!["dev-durable".to_string()];
      let err = check_allowed(&["dev-durable", "prod-serving"], &allowed).unwrap_err();

      assert!(err.contains("prod-serving"));
      assert!(!err.contains("dev-durable,"));
   }

   #[test]
   fn allows_listed_buckets() {
      let allowed = vec!["dev-durable".to_string(), "dev-serving".to_string()];

      assert!(check_allowed(&["dev-durable", "dev-serving"], &allowed).is_ok());
   }
}
