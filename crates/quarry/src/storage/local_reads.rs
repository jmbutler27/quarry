//! Reads of the local copies that a replica keeps open.
//!
//! A search starts many reads at once, but a blocking read inside a future runs them one
//! after another. That is the cheapest way when the page cache has them, and the slowest
//! when a disk with a long latency does not. With a number of reads in flight, only a read
//! that the page cache cannot answer whole goes to a thread that can wait for the disk.

use std::fs::File;
use std::io::Result;
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::Semaphore;

pub struct LocalReads {
   /// The reads that may wait for the disk at once, or `None` to wait on the caller's thread.
   slots: Option<Arc<Semaphore>>,
}

impl LocalReads {
   /// `in_flight` is how many reads may wait for the disk at once, for all searches together;
   /// 0 reads on the caller's thread.
   pub fn new(in_flight: usize) -> LocalReads {
      LocalReads { slots: (in_flight > 0).then(|| Arc::new(Semaphore::new(in_flight.min(Semaphore::MAX_PERMITS)))) }
   }

   pub async fn read(&self, file: &Arc<File>, offset: u64, length: u64) -> Result<Bytes> {
      let Some(slots) = &self.slots else {
         let mut buffer = vec![0u8; length as usize];

         file.read_exact_at(&mut buffer, offset)?;
         return Ok(Bytes::from(buffer));
      };

      if let Some(bytes) = read_cached(file, offset, length) {
         return Ok(bytes);
      }

      let slot = slots.clone().acquire_owned().await.map_err(std::io::Error::other)?;
      let file = file.clone();

      // The buffer is made only now, because a search starts thousands of reads at once, and
      // here, because an allocator keeps memory for each thread that allocates.
      let mut buffer = vec![0u8; length as usize];

      tokio::task::spawn_blocking(move || {
         // Held until the read ends, also when the search that asked for it is gone.
         let _slot = slot;

         file.read_exact_at(&mut buffer, offset)?;
         Ok(Bytes::from(buffer))
      })
      .await
      .map_err(std::io::Error::other)?
   }
}

/// A range that the page cache has whole, read without waiting for the disk.
#[cfg(target_os = "linux")]
fn read_cached(file: &File, offset: u64, length: u64) -> Option<Bytes> {
   use std::os::fd::AsRawFd;

   let mut buffer = vec![0u8; length as usize];
   let part = libc::iovec { iov_base: buffer.as_mut_ptr().cast(), iov_len: buffer.len() };

   // SAFETY: `part` is the whole of `buffer`, which outlives the call, and the descriptor is
   // open while `file` lives.
   let read = unsafe { libc::preadv2(file.as_raw_fd(), &part, 1, offset as libc::off_t, libc::RWF_NOWAIT) };

   // An error is a read that would wait, or a file system that cannot tell. The read on the
   // other thread reports any other fault.
   usize::try_from(read).is_ok_and(|read| read == buffer.len()).then(|| Bytes::from(buffer))
}

/// Other systems cannot tell, so every read goes to another thread.
#[cfg(not(target_os = "linux"))]
fn read_cached(_: &File, _: u64, _: u64) -> Option<Bytes> {
   None
}

#[cfg(test)]
mod tests {
   use super::*;

   #[tokio::test]
   async fn reads_the_same_on_the_callers_thread_and_on_others() {
      let mut random = [0u8; 8];

      getrandom::fill(&mut random).unwrap();

      let path = std::env::temp_dir().join(format!("quarry-local-reads-test-{}", hex::encode(random)));
      let body: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();

      std::fs::write(&path, &body).unwrap();

      let file = Arc::new(File::open(&path).unwrap());

      for in_flight in [0, 1, 4, usize::MAX] {
         let reads = LocalReads::new(in_flight);
         let ranges = [(0, 100_000), (5, 10), (4096, 8192), (99_999, 1), (50, 0)];
         let read = ranges.map(|(offset, length)| reads.read(&file, offset, length));

         for ((offset, length), bytes) in ranges.into_iter().zip(futures::future::join_all(read).await) {
            assert_eq!(bytes.unwrap(), body[offset as usize..(offset + length) as usize], "{in_flight} in flight");
         }
         assert!(reads.read(&file, 99_999, 2).await.is_err(), "a read past the end fails");
      }
      std::fs::remove_file(&path).unwrap();
   }
}
