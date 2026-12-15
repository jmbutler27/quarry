//! `quarry mirror`: copies the newest epoch of one index, or of every index, to another
//! store (docs/mirror.md#the-command).

use std::path::PathBuf;
use std::sync::Arc;

use clap::Args;
use quarry::build::log::{list_index_ids, INDEXES_PREFIX};
use quarry::clock::SystemClock;
use quarry::ids::ksuid::SystemRandom;
use quarry::mirror::{mirror_index, MirrorOptions, MirrorOutcome, MirrorRecord};
use quarry::storage::blob_store::BlobStore;
use quarry::storage::fs_blob_store::FsBlobStore;
use quarry::storage::s3_blob_store::S3BlobStore;
use quarry::storage::s3_client::make_s3_client;

use crate::stores::check_allowed;

#[derive(Args)]
pub struct MirrorArgs {
   /// The index to mirror
   #[arg(required_unless_present = "all", conflicts_with = "all")]
   index: Option<String>,

   /// Mirror every index of the source
   #[arg(long)]
   all: bool,

   /// The bucket to copy from
   #[arg(long, required_unless_present = "from_directory", conflicts_with = "from_directory")]
   from_bucket: Option<String>,

   /// The region of that bucket, when it is not the environment's
   #[arg(long)]
   from_region: Option<String>,

   /// A folder to copy from, in place of a bucket
   #[arg(long)]
   from_directory: Option<PathBuf>,

   /// The bucket to copy to
   #[arg(long, required_unless_present = "to_directory", conflicts_with = "to_directory")]
   to_bucket: Option<String>,

   /// The region of that bucket, when it is not the environment's
   #[arg(long)]
   to_region: Option<String>,

   /// A folder to copy to, in place of a bucket
   #[arg(long)]
   to_directory: Option<PathBuf>,

   /// Objects copied at the same time
   #[arg(long, default_value_t = 16)]
   streams: usize,
}

async fn open(bucket: Option<String>, region: Option<String>, directory: Option<PathBuf>) -> Result<Arc<dyn BlobStore>, String> {
   match (bucket, directory) {
      (Some(bucket), None) => Ok(Arc::new(S3BlobStore::new(make_s3_client(region).await, bucket))),
      (None, Some(directory)) => Ok(Arc::new(FsBlobStore::new(directory))),
      _ => Err("give a bucket or a directory for each side".to_string()),
   }
}

/// Mirrors the indexes that the arguments name. An index that fails does not stop the
/// others, and then fails the command.
pub async fn mirror(args: MirrorArgs, allowed_buckets: &[String], print: impl Fn(&MirrorRecord)) -> Result<(), String> {
   let buckets: Vec<&str> = [&args.from_bucket, &args.to_bucket].into_iter().flatten().map(String::as_str).collect();

   check_allowed(&buckets, allowed_buckets)?;

   let source = open(args.from_bucket, args.from_region, args.from_directory).await?;
   let target = open(args.to_bucket, args.to_region, args.to_directory).await?;
   let indexes = match args.index {
      Some(index) => vec![index],
      None => list_index_ids(&*source, INDEXES_PREFIX).await.map_err(|err| err.to_string())?,
   };
   let options = MirrorOptions {
      source: &*source,
      target: &*target,
      clock: &SystemClock,
      random: &SystemRandom,
      streams: args.streams,
      deadline_millis: None,
   };
   let mut failures = Vec::new();

   for index in indexes {
      match mirror_index(&index, &options).await {
         Ok(record) => {
            print(&record);

            if !matches!(record.outcome, MirrorOutcome::UpToDate | MirrorOutcome::Copied) {
               failures.push(format!("{index}: {}", record.reason.unwrap_or_else(|| "not finished".to_string())));
            }
         }
         Err(err) => failures.push(format!("{index}: {err}")),
      }
   }

   if failures.is_empty() {
      return Ok(());
   }

   Err(format!("not mirrored: {}", failures.join("; ")))
}

#[cfg(test)]
mod tests {
   use std::sync::Mutex;

   use clap::Parser;
   use quarry::engine::{Engine, EngineOptions};
   use quarry::producer::producer::Producer;
   use quarry::schema::index_schema::parse_index_schema;
   use serde_json::json;

   use super::*;

   #[derive(Parser)]
   struct Cli {
      #[command(flatten)]
      mirror: MirrorArgs,
   }

   fn parse(arguments: &[&str]) -> Result<MirrorArgs, clap::Error> {
      Cli::try_parse_from(["mirror"].iter().chain(arguments)).map(|cli| cli.mirror)
   }

   #[tokio::test]
   async fn refuses_buckets_that_are_not_allowed() {
      let args = parse(&["articles", "--from-bucket", "dev", "--to-bucket", "prod"]).unwrap();
      let err = mirror(args, &["dev".to_string()], |_| {}).await.unwrap_err();

      assert!(err.contains("allow list") && err.contains("prod"), "{err}");
   }

   #[test]
   fn needs_an_index_or_all_and_both_sides() {
      let sides = ["--from-directory", "a", "--to-directory", "b"];

      assert!(parse(&sides).is_err());
      assert!(parse(&[&["articles", "--all"][..], &sides].concat()).is_err());
      assert!(parse(&["articles", "--from-directory", "a"]).is_err());
      assert!(parse(&[&["--all"][..], &sides].concat()).is_ok());
   }

   #[tokio::test]
   async fn mirrors_every_index_between_folders() {
      let mut random = [0u8; 8];

      getrandom::fill(&mut random).unwrap();

      let root = std::env::temp_dir().join(format!("quarry-mirror-test-{:x}", u64::from_le_bytes(random)));
      let source: Arc<dyn BlobStore> = Arc::new(FsBlobStore::with_sync(root.join("from"), false));
      let schema = parse_index_schema(json!({ "fields": { "tag": { "kind": "keyword" } } })).unwrap();

      for index in ["articles", "notes"] {
         let mut transaction = Producer::new(source.clone()).begin_replace(index, Some(schema.clone()), Some(1)).await.unwrap();

         transaction.upsert_value(&json!({ "id": "a", "fields": { "tag": [ "x" ] } }), Some(1)).unwrap();
         transaction.commit().await.unwrap();
         Engine::new(EngineOptions::with_one_tier(source.clone())).build(index).await.unwrap();
      }

      let (from, to) = (root.join("from"), root.join("to"));
      let args = parse(&["--all", "--from-directory", from.to_str().unwrap(), "--to-directory", to.to_str().unwrap()]).unwrap();
      let records = Mutex::new(Vec::new());

      mirror(args, &[], |record| records.lock().unwrap().push(record.clone())).await.unwrap();

      let copied: Vec<(String, MirrorOutcome)> =
         records.into_inner().unwrap().into_iter().map(|record| (record.index, record.outcome)).collect();

      assert_eq!(copied, [("articles".to_string(), MirrorOutcome::Copied), ("notes".to_string(), MirrorOutcome::Copied)]);

      let target: Arc<dyn BlobStore> = Arc::new(FsBlobStore::new(&to));
      let found = Engine::new(EngineOptions::with_one_tier(target)).get("notes", &["a".to_string()], None, None).await.unwrap();

      assert_eq!(found.documents.len(), 1);
      std::fs::remove_dir_all(&root).unwrap();
   }
}
