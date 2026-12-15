//! What the operating system tells the server about itself: memory, page faults, open files,
//! free disk, and processor time.

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use serde::Serialize;

const CGROUP_MEMORY: &str = "/sys/fs/cgroup/memory.stat";

/// The container's limit of memory, in versions 2 and 1 of cgroups. It is no number, or a
/// very large one, when there is none.
const CGROUP_LIMITS: [&str; 2] = ["/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"];

/// Memory and reads from disk. A value that the system does not give is absent: the memory
/// of the container and the open files are known only on Linux.
#[derive(Debug, Clone, Copy, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessStats {
   #[serde(skip_serializing_if = "Option::is_none")]
   pub resident_bytes: Option<u64>,

   /// The container's memory that is not files, and its page cache.
   #[serde(skip_serializing_if = "Option::is_none")]
   pub anonymous_bytes: Option<u64>,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub page_cache_bytes: Option<u64>,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub open_files: Option<u64>,
   pub major_faults: u64,

   /// Bytes that the process made the disk read, which page-cache hits are not.
   #[serde(skip_serializing_if = "Option::is_none")]
   pub disk_read_bytes: Option<u64>,
}

/// The number after a name at the start of a line, as `/proc` and cgroup files have it.
fn find_number(text: &str, name: &str) -> Option<u64> {
   text.lines().find_map(|line| line.strip_prefix(name)?.split_whitespace().next()?.parse().ok())
}

fn get_usage() -> libc::rusage {
   let mut usage: libc::rusage = unsafe { std::mem::zeroed() };

   unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
   usage
}

pub fn read_process_stats() -> ProcessStats {
   let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
   let cgroup = std::fs::read_to_string(CGROUP_MEMORY).unwrap_or_default();
   let io = std::fs::read_to_string("/proc/self/io").unwrap_or_default();

   ProcessStats {
      resident_bytes: find_number(&status, "VmRSS:").map(|kibibytes| kibibytes * 1024),
      anonymous_bytes: find_number(&cgroup, "anon "),
      page_cache_bytes: find_number(&cgroup, "file "),
      open_files: std::fs::read_dir("/proc/self/fd").ok().map(|files| files.count() as u64),
      major_faults: get_usage().ru_majflt as u64,
      disk_read_bytes: find_number(&io, "read_bytes:"),
   }
}

/// The memory that the system leaves for the page cache, beside this process: the limit of the
/// container, or the memory of the machine when that is less, without what the process holds.
/// `None` when the system does not tell.
pub fn find_page_cache_room() -> Option<u64> {
   let read = |path: &str| std::fs::read_to_string(path).unwrap_or_default();
   let total = find_number(&read("/proc/meminfo"), "MemTotal:")? * 1024;
   let held = find_number(&read("/proc/self/status"), "RssAnon:")? * 1024;
   let limits = CGROUP_LIMITS.iter().filter_map(|path| read(path).trim().parse::<u64>().ok());

   Some(limits.fold(total, u64::min).saturating_sub(held))
}

/// Raise the process's limit of open files as far as the system allows, and return it.
pub fn raise_open_file_limit() -> u64 {
   let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };

   unsafe {
      if libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) != 0 {
         return 1024;
      }

      let raised = libc::rlimit { rlim_cur: limit.rlim_max, ..limit };

      if libc::setrlimit(libc::RLIMIT_NOFILE, &raised) == 0 {
         return limit.rlim_max;
      }
   }

   limit.rlim_cur
}

/// The bytes free for this process on the file system that holds a folder.
// The fields' types differ between systems, so a cast that one needs is none on another.
#[allow(clippy::unnecessary_cast)]
pub fn get_free_bytes(folder: &Path) -> std::io::Result<u64> {
   use std::os::unix::ffi::OsStrExt;

   let path = std::ffi::CString::new(folder.as_os_str().as_bytes()).map_err(std::io::Error::other)?;
   let mut stats: libc::statvfs = unsafe { std::mem::zeroed() };

   match unsafe { libc::statvfs(path.as_ptr(), &mut stats) } {
      0 => Ok(stats.f_bavail as u64 * stats.f_frsize as u64),
      _ => Err(std::io::Error::last_os_error()),
   }
}

fn get_thread_time() -> Duration {
   let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };

   unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) };
   Duration::new(time.tv_sec as u64, time.tv_nsec as u32)
}

/// A future with the processor time that its polls take. A future can move between threads,
/// so the time is taken at each poll. It does not include work on other threads.
pub struct CpuTimed<F> {
   inner: Pin<Box<F>>,
   cpu: Duration,
}

impl<F: Future> CpuTimed<F> {
   pub fn new(inner: F) -> CpuTimed<F> {
      CpuTimed { inner: Box::pin(inner), cpu: Duration::ZERO }
   }
}

impl<F: Future> Future for CpuTimed<F> {
   type Output = (F::Output, Duration);

   fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
      let started = get_thread_time();
      let polled = self.inner.as_mut().poll(context);

      self.cpu += get_thread_time().saturating_sub(started);

      match polled {
         Poll::Ready(output) => Poll::Ready((output, self.cpu)),
         Poll::Pending => Poll::Pending,
      }
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn finds_numbers_in_system_files() {
      let text = "anon 4096\nfile 123\nanon_thp 7\nVmRSS:\t  2048 kB\n";

      assert_eq!(find_number(text, "anon "), Some(4096));
      assert_eq!(find_number(text, "VmRSS:"), Some(2048));
      assert_eq!(find_number(text, "none "), None);
   }

   #[test]
   fn finds_free_disk() {
      assert!(get_free_bytes(&std::env::temp_dir()).unwrap() > 0);
      assert!(get_free_bytes(Path::new("/no/such/folder")).is_err());
   }

   #[tokio::test]
   async fn times_the_processor_and_not_the_wait() {
      let ((), cpu) = CpuTimed::new(async {
         tokio::time::sleep(Duration::from_millis(60)).await;

         let started = get_thread_time();

         while get_thread_time() - started < Duration::from_millis(20) {
            std::hint::spin_loop();
         }
      })
      .await;

      assert!(cpu >= Duration::from_millis(20) && cpu < Duration::from_millis(60), "{cpu:?}");
   }
}
