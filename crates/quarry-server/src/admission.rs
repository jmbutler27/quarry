//! How many searches run at once. Past that, a few wait for a short time, and the rest are
//! refused at once, so that a server with too much work does not answer all of it slowly
//! (docs/server.md#admission).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub struct Admission {
   running: Arc<Semaphore>,
   max_in_flight: usize,
   waiting: AtomicUsize,
   max_queued: usize,
   max_queue: Duration,
}

/// Counts a waiting search until it is dropped, also when the caller goes away.
struct Waiting<'a>(&'a AtomicUsize);

impl Drop for Waiting<'_> {
   fn drop(&mut self) {
      self.0.fetch_sub(1, Ordering::SeqCst);
   }
}

impl Admission {
   pub fn new(max_in_flight: usize, max_queued: usize, max_queue: Duration) -> Admission {
      Admission { running: Arc::new(Semaphore::new(max_in_flight)), max_in_flight, waiting: AtomicUsize::new(0), max_queued, max_queue }
   }

   /// A permit to run, or `None` when the caller should try another server.
   pub async fn admit(&self) -> Option<OwnedSemaphorePermit> {
      if let Ok(permit) = self.running.clone().try_acquire_owned() {
         return Some(permit);
      }

      let waiting = Waiting(&self.waiting);

      if self.waiting.fetch_add(1, Ordering::SeqCst) >= self.max_queued {
         return None;
      }

      let permit = tokio::time::timeout(self.max_queue, self.running.clone().acquire_owned()).await;

      drop(waiting);
      permit.ok()?.ok()
   }

   pub fn count_in_flight(&self) -> usize {
      self.max_in_flight - self.running.available_permits()
   }

   pub fn count_waiting(&self) -> usize {
      self.waiting.load(Ordering::SeqCst)
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[tokio::test(start_paused = true)]
   async fn runs_queues_and_refuses() {
      let admission = Arc::new(Admission::new(1, 1, Duration::from_millis(200)));
      let first = admission.admit().await.unwrap();
      let queued = tokio::spawn({
         let admission = admission.clone();

         async move { admission.admit().await.is_some() }
      });

      tokio::task::yield_now().await;
      assert_eq!((admission.count_in_flight(), admission.count_waiting()), (1, 1));
      assert!(admission.admit().await.is_none(), "the queue is full");

      drop(first);
      assert!(queued.await.unwrap(), "the queued search ran when the first ended");

      let _running = admission.admit().await.unwrap();

      assert!(admission.admit().await.is_none(), "the wait has a limit");
      assert_eq!(admission.count_waiting(), 0);
   }
}
