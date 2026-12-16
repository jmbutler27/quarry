//! An opt-in trace of every read a query makes, for finding where a query's reads go. When
//! the environment variable `QUARRY_READ_TRACE` names a file, each read appends one JSON
//! line to it: the key, the range, the bytes returned, the microseconds the read took, and
//! whether a local copy answered it. Without the variable, tracing costs one check.

use std::fs::{File, OpenOptions};
use std::future::Future;
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use crate::storage::blob_store::ByteRange;

static TRACE: OnceLock<Option<Mutex<File>>> = OnceLock::new();

fn get_trace() -> Option<&'static Mutex<File>> {
   TRACE
      .get_or_init(|| {
         let path = std::env::var_os("QUARRY_READ_TRACE")?;

         OpenOptions::new().create(true).append(true).open(path).ok().map(Mutex::new)
      })
      .as_ref()
}

/// Whether reads are traced, so callers can skip the work of measuring them.
pub fn is_tracing() -> bool {
   get_trace().is_some()
}

tokio::task_local! {
    static IS_LOCAL: Arc<AtomicBool>;
}

/// Run one read, and return whether a local copy answered it.
pub async fn run_traced_read<F: Future>(read: F) -> (F::Output, bool) {
   let flag = Arc::new(AtomicBool::new(false));
   let output = IS_LOCAL.scope(flag.clone(), read).await;

   (output, flag.load(Ordering::Relaxed))
}

/// Mark the read that `run_traced_read` runs as answered by a local copy.
pub fn mark_local_read() {
   let _ = IS_LOCAL.try_with(|flag| flag.store(true, Ordering::Relaxed));
}

/// Append one read to the trace, if tracing is on.
pub fn trace_read(key: &str, range: Option<ByteRange>, bytes: u64, micros: u64, is_local: bool) {
   let Some(trace) = get_trace() else {
      return;
   };
   let (offset, length) = range.map_or((None, None), |range| (Some(range.offset), Some(range.length)));
   let line = serde_json::json!({ "key": key, "offset": offset, "length": length, "bytes": bytes, "us": micros, "local": is_local });
   let mut file = trace.lock().unwrap_or_else(|poisoned| poisoned.into_inner());

   let _ = writeln!(file, "{line}");
}
