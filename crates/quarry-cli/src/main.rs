//! The `quarry` command: the local host for every engine entry point
//! (docs/run-modes.md#hosts), over two local directories or, behind the safety allow
//! list, development S3 buckets.

mod load;
mod mirror;
mod stores;
mod watch;
mod workers;

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::{Args, Parser, Subcommand, ValueEnum};
use quarry::build::builder::BuilderHost;
use quarry::build::rebuild_job::{RebuildMode, RebuildTask};
use quarry::engine::{Engine, EngineOptions, GcOptions};
use quarry::query::request::{Claim, SearchRequest};
use serde_json::Value;

use crate::stores::{open_stores, StoreConfig, Stores};

#[derive(Parser)]
#[command(name = "quarry", about = "Build, query, and maintain Quarry indexes from the command line")]
struct Cli {
   #[command(flatten)]
   storage: StorageArgs,

   #[command(flatten)]
   build: BuildArgs,

   #[command(subcommand)]
   command: Command,
}

#[derive(Args)]
struct StorageArgs {
   /// Local data directory holding durable/ and serving/
   #[arg(long, global = true, env = "QUARRY_DATA", default_value = "./quarry-data")]
   data: PathBuf,

   /// Run against this S3 bucket as the durable tier instead of --data
   #[arg(long, global = true, env = "QUARRY_DURABLE_BUCKET")]
   durable_bucket: Option<String>,

   /// Run against this S3 bucket as the serving tier instead of --data
   #[arg(long, global = true, env = "QUARRY_SERVING_BUCKET")]
   serving_bucket: Option<String>,

   /// Use the durable bucket as the serving tier too, so builds copy no objects
   #[arg(long, global = true, env = "QUARRY_ONE_BUCKET")]
   one_bucket: bool,

   /// A development bucket the command may use; every bucket must be listed
   #[arg(long = "allow-bucket", global = true, env = "QUARRY_ALLOWED_BUCKETS", value_delimiter = ',')]
   allowed_buckets: Vec<String>,
}

#[derive(Args)]
struct BuildArgs {
   /// How a replace's rebuild runs
   #[arg(long, global = true, value_enum, default_value_t = ModeArg::Single)]
   rebuild_mode: ModeArg,

   /// Seconds a serial rebuild runs per invocation
   #[arg(long = "rebuild-budget", global = true, default_value_t = 600)]
   rebuild_budget_seconds: u64,

   /// Units (documents plus children) per base segment
   #[arg(long, global = true)]
   max_segment_units: Option<u64>,

   /// MiB that the documents of one segment can take in memory while it is written
   #[arg(long, global = true, value_parser = clap::value_parser!(u64).range(1..))]
   max_segment_mb: Option<u64>,

   /// With --rebuild-mode parallel, run stored rebuild tasks in this many child processes
   #[arg(long, global = true)]
   rebuild_workers: Option<usize>,
}

#[derive(Clone, Copy, ValueEnum)]
enum ModeArg {
   Single,
   Serial,
   Parallel,
}

#[derive(Subcommand)]
enum Command {
   /// Build one index until nothing is due, or with --watch, every index woken
   Build {
      index: Option<String>,

      /// Watch for commit records (or poll remote storage) and build every index woken
      #[arg(long, conflicts_with = "index")]
      watch: bool,

      /// Seconds between sweeps that wake every index
      #[arg(long = "sweep", default_value_t = 600)]
      sweep_seconds: u64,

      /// Seconds between polls of remote storage
      #[arg(long = "poll", default_value_t = 5)]
      poll_seconds: u64,
   },

   /// Run one search request (JSON, @file, or - for standard input) and print the response
   Query { request: String },

   /// Print the words a search request's wildcards and repair would change, without searching
   Suggest { request: String },

   /// Print the stored fields and versions of the documents with these IDs
   Get {
      index: String,

      #[arg(required = true)]
      ids: Vec<String>,

      /// Read this epoch instead of the newest
      #[arg(long)]
      epoch: Option<u64>,

      /// The caller's claims, as a JSON array (JSON, @file, or -)
      #[arg(long)]
      claims: Option<String>,
   },

   /// Collect one index's garbage, sweeping the serving tier too
   Gc { index: String },

   /// Copy the newest epoch of an index to another bucket, such as one in another region
   Mirror(mirror::MirrorArgs),

   /// Restore an epoch in the retention set as the next epoch
   Rollback { index: String, epoch: u64 },

   /// Commit the upserts in JSON Lines files as one replace, to load a test corpus
   Load {
      index: String,

      #[arg(required = true)]
      files: Vec<PathBuf>,

      /// The index schema, or a JSON object whose `schema` holds it
      #[arg(long)]
      schema: PathBuf,

      /// Remove documents the load does not carry whose versions are below this one;
      /// required when the files' upserts carry their own versions
      #[arg(long)]
      replace_version: Option<u64>,

      /// Compress each part with gzip before uploading it, for a slow link to storage
      #[arg(long)]
      compress_parts: bool,
   },

   /// Commit the upserts in JSON Lines files as one transaction, after optional filter deletes
   Write {
      index: String,

      files: Vec<PathBuf>,

      /// Delete every document whose keyword field holds one of the values first:
      /// `field=value[,value...]`; several are combined with AND
      #[arg(long = "delete-where", value_parser = load::parse_filter)]
      delete_where: Vec<quarry::producer::format::Filter>,

      /// The filter deletes' version; required when the files' upserts carry their own
      #[arg(long)]
      delete_version: Option<u64>,

      /// Compress each part with gzip before uploading it, for a slow link to storage
      #[arg(long)]
      compress_parts: bool,
   },

   /// Run one stored rebuild task (JSON); --rebuild-workers starts these
   #[command(hide = true)]
   RebuildTask { task: String },
}

/// Prints a value as pretty JSON on standard output.
pub fn print_json(value: &impl serde::Serialize) {
   match serde_json::to_string_pretty(value) {
      Ok(text) => println!("{text}"),
      Err(err) => eprintln!("cannot print a result: {err}"),
   }
}

/// Reads a JSON argument given inline, as `@path`, or as `-` for standard input.
fn read_json_argument(argument: &str) -> Result<Value, String> {
   let text = match argument {
      "-" => std::io::read_to_string(std::io::stdin()).map_err(|err| format!("cannot read standard input: {err}"))?,
      _ if argument.starts_with('@') => {
         std::fs::read_to_string(&argument[1..]).map_err(|err| format!("cannot read {}: {err}", &argument[1..]))?
      }
      _ => argument.to_string(),
   };

   serde_json::from_str(&text).map_err(|err| format!("not valid JSON: {err}"))
}

fn to_rebuild_mode(mode: ModeArg) -> RebuildMode {
   match mode {
      ModeArg::Single => RebuildMode::Single,
      ModeArg::Serial => RebuildMode::Serial,
      ModeArg::Parallel => RebuildMode::Parallel,
   }
}

fn make_engine(stores: &Stores, args: &BuildArgs, host: Option<Arc<dyn BuilderHost>>) -> Engine {
   Engine::new(EngineOptions {
      host,
      max_segment_units: args.max_segment_units,
      max_segment_bytes: args.max_segment_mb.map(|mb| mb * 1024 * 1024),
      rebuild_mode: Some(to_rebuild_mode(args.rebuild_mode)),
      rebuild_budget_millis: Some(args.rebuild_budget_seconds * 1000),
      has_one_tier: stores.has_one_tier,
      ..EngineOptions::new(stores.durable.clone(), stores.serving.clone())
   })
}

async fn run(cli: Cli) -> Result<(), String> {
   // A mirror has two stores of its own, so it opens neither tier.
   if let Command::Mirror(args) = cli.command {
      return mirror::mirror(args, &cli.storage.allowed_buckets, print_json).await;
   }

   let config = StoreConfig {
      data: cli.storage.data.clone(),
      durable_bucket: cli.storage.durable_bucket.clone(),
      serving_bucket: cli.storage.serving_bucket.clone(),
      has_one_bucket: cli.storage.one_bucket,
      allowed_buckets: cli.storage.allowed_buckets.clone(),
   };
   let stores = open_stores(&config).await?;
   let host = cli.build.rebuild_workers.filter(|workers| *workers > 0).map(|workers| {
      let host: Arc<dyn BuilderHost> = Arc::new(workers::WorkerHost::new(workers::child_arguments(&cli.storage, &cli.build), workers));

      host
   });
   let engine = make_engine(&stores, &cli.build, host);

   match cli.command {
      Command::Build { watch: true, sweep_seconds, poll_seconds, .. } => {
         let options = watch::WatchOptions { sweep: Duration::from_secs(sweep_seconds), poll: Duration::from_secs(poll_seconds) };

         watch::watch_and_build(Arc::new(engine), &stores, options).await
      }
      Command::Build { index: Some(index), .. } => {
         print_json(&engine.build(&index).await.map_err(|err| err.to_string())?);
         Ok(())
      }
      Command::Build { .. } => Err("build needs an index, or --watch".to_string()),
      Command::Query { request } => {
         let request: SearchRequest =
            serde_json::from_value(read_json_argument(&request)?).map_err(|err| format!("not a search request: {err}"))?;

         print_json(&engine.search(request).await.map_err(|err| err.to_string())?);
         Ok(())
      }
      Command::Suggest { request } => {
         let request: SearchRequest =
            serde_json::from_value(read_json_argument(&request)?).map_err(|err| format!("not a search request: {err}"))?;

         print_json(&engine.suggest(request).await.map_err(|err| err.to_string())?);
         Ok(())
      }
      Command::Get { index, ids, epoch, claims } => {
         let claims: Option<Vec<Claim>> = match claims {
            Some(claims) => {
               Some(serde_json::from_value(read_json_argument(&claims)?).map_err(|err| format!("not a list of claims: {err}"))?)
            }
            None => None,
         };

         print_json(&engine.get(&index, &ids, epoch, claims).await.map_err(|err| err.to_string())?);
         Ok(())
      }
      Command::Gc { index } => {
         let options =
            GcOptions { sweep_serving: true, local_roots: stores.list_local_roots(), trace_id: None, mode: stores.get_mode().to_string() };

         print_json(&engine.gc_with(&index, options).await.map_err(|err| err.to_string())?);
         Ok(())
      }
      Command::Mirror(_) => Err("a mirror opens its own stores".to_string()),
      Command::Rollback { index, epoch } => {
         print_json(&engine.rollback(&index, epoch).await.map_err(|err| err.to_string())?);
         Ok(())
      }
      Command::Load { index, files, schema, replace_version, compress_parts } => {
         print_json(&load::load(&stores, &index, &files, &schema, replace_version, compress_parts).await?);
         Ok(())
      }
      Command::Write { index, files, delete_where, delete_version, compress_parts } => {
         print_json(&load::write(&stores, &index, &files, &delete_where, delete_version, compress_parts).await?);
         Ok(())
      }
      Command::RebuildTask { task } => {
         let task: RebuildTask = serde_json::from_value(read_json_argument(&task)?).map_err(|err| format!("not a rebuild task: {err}"))?;

         engine.run_rebuild_task(task).await.map_err(|err| err.to_string())
      }
   }
}

#[tokio::main]
async fn main() -> ExitCode {
   match run(Cli::parse()).await {
      Ok(()) => ExitCode::SUCCESS,
      Err(message) => {
         eprintln!("{message}");
         ExitCode::FAILURE
      }
   }
}
