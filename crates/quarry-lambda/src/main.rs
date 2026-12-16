//! One `bootstrap` binary for the five function hosts, selected by `QUARRY_HOST`:
//!
//! * `query` (the default) answers searches and gets by ID ([`query`]);
//! * `build` is the build coordinator, which builds the indexes its event names and fans
//!   a parallel rebuild's stored tasks out to the task function ([`build`]);
//! * `task` runs one stored rebuild task ([`task`]);
//! * `gc` runs garbage collection for one index or for every index ([`gc`]);
//! * `mirror` copies new epochs to a bucket in another region ([`mirror`]), and reads
//!   none of the variables below but `THREADS` (docs/mirror.md#the-lambda-host).
//!
//! Every other host reads `DURABLE_BUCKET`, `SERVING_BUCKET`, `ONE_BUCKET` (which makes the durable
//! bucket the serving tier too), `THREADS`, `MAX_SOCKETS`, and
//! `CACHE_MB`; the build and task hosts also read `MAX_SEGMENT_UNITS` and `MAX_SEGMENT_MB`; the query host also reads `REPLICA_MB`, `REPLICA_STREAMS`,
//! `READ_ONLY_SERVING` (which makes the serving tier's sessions read-only),
//! `REPLICA_MIN_QUERIES`, `DISK_CACHE_MB`, `HOT_INDEXES` (which turns on query counts
//! per index), `WARM_INDEXES` (indexes to copy to the replica as an environment starts,
//! most wanted first), and `WARM_AFTER_MS` (how long after each response background
//! copies may run), and the build host `TASK_FUNCTION`.

mod build;
mod build_queue;
mod gc;
mod invocation;
mod mirror;
mod query;
mod task;
mod walk;

use std::sync::{Arc, OnceLock};
use std::time::Instant;

use lambda_runtime::{service_fn, Diagnostic, Error, LambdaEvent};
use quarry_after_response as after_response;
use serde_json::Value;

static LOADED_AT: OnceLock<Instant> = OnceLock::new();

/// What every host reads from its environment.
#[cfg_attr(test, derive(Default))]
pub struct Settings {
   pub durable_bucket: String,
   pub serving_bucket: String,

   /// Whether the durable bucket is the serving tier too.
   pub has_one_bucket: bool,
   pub max_sockets: usize,
   pub cache_bytes: Option<u64>,
   pub warm_serving: bool,
   pub read_only_serving: bool,
   pub task_function: Option<String>,
   pub max_tasks_in_flight: usize,
   pub build_queue_url: Option<String>,
   pub replica_bytes: Option<u64>,
   pub replica_streams: usize,
   pub replica_min_queries: f64,
   pub disk_cache_bytes: Option<u64>,
   pub hot_indexes: Option<usize>,
   pub warm_indexes: Vec<String>,
   pub warm_after: std::time::Duration,
   pub max_segment_units: Option<u64>,
   pub max_segment_bytes: Option<u64>,
}

/// What the documents of one segment can take in memory. A write takes about twice that, and
/// a function has at most 10 GB.
const DEFAULT_MAX_SEGMENT_BYTES: u64 = 3072 * 1024 * 1024;

pub fn env_opt<T: std::str::FromStr>(name: &str) -> Option<T> {
   std::env::var(name).ok().and_then(|value| value.parse().ok())
}

pub fn env_or<T: std::str::FromStr>(name: &str, fallback: T) -> T {
   env_opt(name).unwrap_or(fallback)
}

/// A comma-separated list from the environment, empty when unset.
fn env_list(name: &str) -> Vec<String> {
   std::env::var(name).unwrap_or_default().split(',').map(str::trim).filter(|item| !item.is_empty()).map(String::from).collect()
}

/// A size in MiB from the environment, in bytes.
fn env_mb(name: &str) -> Option<u64> {
   env_opt::<u64>(name).map(|mb| mb * 1024 * 1024)
}

/// Processor time this process has used, across every thread, in milliseconds.
pub fn cpu_millis() -> f64 {
   let mut usage: libc::rusage = unsafe { std::mem::zeroed() };

   unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };

   let seconds = (usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) as f64;
   let micros = (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) as f64;

   seconds * 1000.0 + micros / 1000.0
}

pub fn millis_since(at: Instant) -> f64 {
   at.elapsed().as_secs_f64() * 1000.0
}

pub fn loaded_at() -> Instant {
   *LOADED_AT.get_or_init(Instant::now)
}

/// A failure the runtime reports under its own error type, so a workflow can tell a
/// yield from a failure.
pub fn diagnostic(error_type: &str, message: impl std::fmt::Display) -> Diagnostic {
   Diagnostic { error_type: error_type.to_string(), error_message: message.to_string() }
}

/// The failure every host reports for an error it does not name itself.
pub fn failure(message: impl std::fmt::Display) -> Diagnostic {
   diagnostic("QuarryError", message)
}

#[derive(Clone, Copy)]
enum HostKind {
   Query,
   Build,
   Task,
   Gc,
   Mirror,
}

fn read_host_kind() -> Result<HostKind, Error> {
   match std::env::var("QUARRY_HOST").as_deref() {
      Err(_) | Ok("query") => Ok(HostKind::Query),
      Ok("build") => Ok(HostKind::Build),
      Ok("task") => Ok(HostKind::Task),
      Ok("gc") => Ok(HostKind::Gc),
      Ok("mirror") => Ok(HostKind::Mirror),
      Ok(other) => Err(format!("QUARRY_HOST must be query, build, task, gc, or mirror, not {other}").into()),
   }
}

fn read_settings() -> Result<Settings, Error> {
   let durable_bucket = std::env::var("DURABLE_BUCKET")?;
   let has_one_bucket = std::env::var("ONE_BUCKET").is_ok_and(|value| value == "true");
   let serving_bucket = if has_one_bucket { durable_bucket.clone() } else { std::env::var("SERVING_BUCKET")? };

   Ok(Settings {
      durable_bucket,
      serving_bucket,
      has_one_bucket,
      max_sockets: env_or("MAX_SOCKETS", 64),
      cache_bytes: env_mb("CACHE_MB"),
      warm_serving: std::env::var("WARM_SERVING").map_or(true, |value| value != "false"),
      read_only_serving: std::env::var("READ_ONLY_SERVING").is_ok_and(|value| value == "true"),
      task_function: std::env::var("TASK_FUNCTION").ok().filter(|name| !name.is_empty()),
      max_tasks_in_flight: env_or("MAX_TASKS_IN_FLIGHT", 100),
      build_queue_url: std::env::var("BUILD_QUEUE_URL").ok().filter(|url| !url.is_empty()),
      replica_bytes: env_mb("REPLICA_MB"),
      replica_streams: env_or("REPLICA_STREAMS", 1),
      replica_min_queries: env_or("REPLICA_MIN_QUERIES", 4.0),
      disk_cache_bytes: env_mb("DISK_CACHE_MB"),
      hot_indexes: env_opt("HOT_INDEXES"),
      warm_indexes: env_list("WARM_INDEXES"),
      warm_after: std::time::Duration::from_millis(env_or("WARM_AFTER_MS", 5000)),
      max_segment_units: env_opt::<u64>("MAX_SEGMENT_UNITS").filter(|units| *units > 0),
      max_segment_bytes: env_mb("MAX_SEGMENT_MB").filter(|bytes| *bytes > 0).or(Some(DEFAULT_MAX_SEGMENT_BYTES)),
   })
}

async fn serve(kind: HostKind) -> Result<(), Error> {
   match kind {
      HostKind::Query => {
         let settings = read_settings()?;
         let warm_after = settings.warm_after;
         let host = Arc::new(query::QueryHost::new(settings));
         let busy = host.clone();
         let responses = if warm_after.is_zero() { None } else { Some(after_response::start(warm_after, move || busy.is_busy()).await?) };

         lambda_runtime::run(service_fn(move |event: LambdaEvent<Value>| {
            let host = host.clone();
            let responses = responses.clone();

            async move {
               let answer = host.handle(event.payload).await;

               if let Some(responses) = responses {
                  responses.record();
               }
               answer
            }
         }))
         .await
      }
      HostKind::Build => {
         let host = Arc::new(build::BuildHost::new(read_settings()?).await);

         lambda_runtime::run(service_fn(move |event: LambdaEvent<Value>| {
            let host = host.clone();

            async move { host.handle(event).await }
         }))
         .await
      }
      HostKind::Task => {
         let host = Arc::new(task::TaskHost::new(read_settings()?).await);

         lambda_runtime::run(service_fn(move |event: LambdaEvent<Value>| {
            let host = host.clone();

            async move { host.handle(event.payload).await }
         }))
         .await
      }
      HostKind::Gc => {
         let host = Arc::new(gc::GcHost::new(read_settings()?).await);

         lambda_runtime::run(service_fn(move |event: LambdaEvent<Value>| {
            let host = host.clone();

            async move { host.handle(event).await }
         }))
         .await
      }
      HostKind::Mirror => {
         let host = Arc::new(mirror::MirrorHost::from_env().await?);

         lambda_runtime::run(service_fn(move |event: LambdaEvent<Value>| {
            let host = host.clone();

            async move { host.handle(event).await }
         }))
         .await
      }
   }
}

fn main() -> Result<(), Error> {
   loaded_at();

   let kind = read_host_kind()?;
   let threads: usize = env_or("THREADS", 1);

   rustls::crypto::ring::default_provider().install_default().map_err(|_| "a TLS provider is already installed")?;

   // One thread matches a single event loop; more show what all of the function's cores
   // would buy.
   let runtime = if threads == 1 {
      tokio::runtime::Builder::new_current_thread().enable_all().build()?
   } else {
      tokio::runtime::Builder::new_multi_thread().worker_threads(threads).enable_all().build()?
   };

   runtime.block_on(serve(kind))
}
