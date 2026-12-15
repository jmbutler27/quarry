//! What one invocation of the build host lets the builder do: run the tasks of a rebuild or
//! a merge, each in an invocation of the task function, for as long as the time covers.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use aws_sdk_lambda::operation::invoke::InvokeError;
use aws_sdk_lambda::primitives::Blob;
use quarry::build::builder::{BuilderHost, TaskRun};
use quarry::build::rebuild_job::{RebuildStage, RebuildTask};
use quarry::errors::{QuarryError, Result};
use quarry::ids::ksuid::{RandomSource, SystemRandom};
use serde_json::json;
use tokio::time::Instant;

/// The time that a task can take when none of its stage has ended yet: the write of a slice
/// takes up to about 11 minutes.
const TASK_RESERVE: Duration = Duration::from_secs(12 * 60);

/// What follows a stage, such as the commit, takes up to a few minutes.
const COMMIT_RESERVE: Duration = Duration::from_secs(8 * 60);

/// The time to keep for an epoch, besides half as much again as the longest so far.
const EPOCH_RESERVE: Duration = Duration::from_secs(60);

/// The time to stop in order while workers still run. They go on, and store their outputs.
const STOP_RESERVE: Duration = Duration::from_secs(20);

/// The waits before a throttled invoke is tried again. All builds share the workers, so the
/// waits differ at random, or every build would ask again at the same moments.
const FIRST_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(20);

pub enum Invoked {
   Done,

   /// The function ended with an error, or was stopped, so it does nothing more.
   Failed(String),

   /// No worker was free, so nothing ran.
   Throttled,

   /// No answer: the function can still run.
   Unknown(String),
}

#[async_trait]
pub trait TaskInvoker: Send + Sync {
   async fn invoke(&self, payload: Vec<u8>) -> Invoked;
}

/// Invokes the task function.
pub struct LambdaInvoker {
   pub client: aws_sdk_lambda::Client,
   pub function: String,
}

#[async_trait]
impl TaskInvoker for LambdaInvoker {
   async fn invoke(&self, payload: Vec<u8>) -> Invoked {
      let output = match self.client.invoke().function_name(&self.function).payload(Blob::new(payload)).send().await {
         Ok(output) => output,
         Err(err) if err.as_service_error().is_some_and(InvokeError::is_too_many_requests_exception) => return Invoked::Throttled,
         Err(err) => {
            return Invoked::Unknown(format!("cannot invoke {}: {}", self.function, aws_sdk_lambda::error::DisplayErrorContext(err)))
         }
      };

      match output.function_error() {
         Some(_) => {
            Invoked::Failed(output.payload().map(|payload| String::from_utf8_lossy(payload.as_ref()).into_owned()).unwrap_or_default())
         }
         None => Invoked::Done,
      }
   }
}

pub struct Invocation {
   /// `None` without a task function.
   invoker: Option<Arc<dyn TaskInvoker>>,
   max_tasks: usize,
   deadline: Instant,
   started: AtomicUsize,
   can_wait: bool,

   /// The longest task of each stage that has ended here.
   longest: Mutex<HashMap<RebuildStage, Duration>>,
   yielded: AtomicBool,
   epochs: Mutex<Epochs>,
}

/// The epochs that were committed here: when the last one was, and the longest wait for one.
struct Epochs {
   count: usize,
   last_at: Instant,
   longest: Duration,
}

impl Invocation {
   pub fn new(invoker: Option<Arc<dyn TaskInvoker>>, max_tasks: usize, deadline: Instant) -> Invocation {
      Invocation {
         invoker,
         max_tasks: max_tasks.max(1),
         deadline,
         started: AtomicUsize::new(0),
         can_wait: true,
         longest: Mutex::default(),
         yielded: AtomicBool::new(false),
         epochs: Mutex::new(Epochs { count: 0, last_at: Instant::now(), longest: Duration::ZERO }),
      }
   }

   /// For a build that comes from a queue, which can come back to what another builder does.
   pub fn without_waits(self) -> Invocation {
      Invocation { can_wait: false, ..self }
   }

   /// Whether a task ended, or an epoch was committed, here.
   pub fn has_progress(&self) -> bool {
      !self.longest.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).is_empty() || self.lock_epochs().count > 0
   }

   fn lock_epochs(&self) -> std::sync::MutexGuard<'_, Epochs> {
      self.epochs.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
   }

   pub fn has_yielded(&self) -> bool {
      self.yielded.load(Ordering::SeqCst)
   }

   fn get_remaining(&self) -> Duration {
      self.deadline.saturating_duration_since(Instant::now())
   }

   fn yield_now(&self, message: String) -> QuarryError {
      self.yielded.store(true, Ordering::SeqCst);
      QuarryError::Other(message)
   }

   /// The time to keep for a task of a stage: half as much again as the longest so far.
   fn get_reserve(&self, stage: RebuildStage) -> Duration {
      let longest = self.longest.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).get(&stage).copied();

      longest.map_or(TASK_RESERVE, |longest| longest.mul_f64(1.5)).min(TASK_RESERVE) + STOP_RESERVE
   }

   /// Invoke the task function, and while no worker is free, wait and try again.
   async fn invoke_when_free(&self, invoker: &dyn TaskInvoker, stage: RebuildStage, payload: Vec<u8>) -> Option<Invoked> {
      let mut wait = FIRST_RETRY;

      loop {
         let started = Instant::now();
         let invoked = invoker.invoke(payload.clone()).await;

         match invoked {
            Invoked::Throttled => {}
            Invoked::Done => {
               let mut longest = self.longest.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
               let longest = longest.entry(stage).or_default();

               *longest = (*longest).max(started.elapsed());
               return Some(Invoked::Done);
            }
            other => return Some(other),
         }

         let delay = wait.mul_f64(get_random_share());

         if self.get_remaining() < self.get_reserve(stage) + delay {
            return None;
         }

         tokio::time::sleep(delay).await;
         wait = (wait * 2).min(MAX_RETRY);
      }
   }
}

/// A random number from 0.5 to 1.
fn get_random_share() -> f64 {
   let mut byte = [0u8; 1];

   SystemRandom.fill(&mut byte);
   0.5 + f64::from(byte[0]) / 510.0
}

#[async_trait]
impl BuilderHost for Invocation {
   fn can_merge(&self) -> bool {
      true
   }

   // A merge can need more than one invocation's time, so it runs here as stored tasks
   // that resume across invocations, as replaces and oversized transactions do.
   fn can_merge_in_process(&self) -> bool {
      false
   }

   fn can_wait(&self) -> bool {
      self.can_wait
   }

   fn count_task_workers(&self) -> usize {
      self.max_tasks
   }

   /// The first tasks of an invocation, as many as run at once, always start, so that each
   /// invocation makes progress.
   fn check_task_time(&self, stage: RebuildStage) -> Result<()> {
      if self.started.load(Ordering::SeqCst) > 0 && self.get_remaining() < self.get_reserve(stage) {
         return Err(self.yield_now(format!("leaving the rest of the {} stage to the next invocation", stage.as_str())));
      }

      Ok(())
   }

   async fn run_rebuild_task(&self, task: &RebuildTask) -> TaskRun {
      let Some(invoker) = &self.invoker else {
         return TaskRun::Unknown(QuarryError::Other("TASK_FUNCTION is not set".to_string()));
      };
      let payload = match serde_json::to_vec(task) {
         Ok(payload) => payload,
         Err(err) => return TaskRun::Unknown(QuarryError::other(err)),
      };

      self.started.fetch_add(1, Ordering::SeqCst);

      let stage = task.stage.as_str();
      let answer = self.invoke_when_free(invoker.as_ref(), task.stage, payload);

      match tokio::time::timeout(self.get_remaining().saturating_sub(STOP_RESERVE), answer).await {
         Ok(Some(Invoked::Done)) => TaskRun::Done,
         Ok(Some(Invoked::Failed(error))) => {
            println!("{}", json!({ "failedTask": task, "error": error }));
            TaskRun::Failed
         }
         Ok(Some(Invoked::Unknown(error))) => TaskRun::Unknown(QuarryError::Other(error)),
         Ok(Some(Invoked::Throttled) | None) => TaskRun::Unknown(self.yield_now(format!("no worker was free for the {stage} stage"))),
         Err(_) => TaskRun::Unknown(self.yield_now(format!("leaving a task of the {stage} stage that still runs"))),
      }
   }

   /// A large fill is many epochs in a row. Without this, the function would end in the middle
   /// of one, and its claim would hold up the index until the lease ends.
   fn check_epoch_time(&self) -> Result<()> {
      let mut epochs = self.lock_epochs();
      let now = Instant::now();

      epochs.count += 1;
      epochs.longest = epochs.longest.max(now - epochs.last_at);
      epochs.last_at = now;

      if self.get_remaining() < epochs.longest.mul_f64(1.5) + EPOCH_RESERVE {
         return Err(self.yield_now("leaving the next epoch to the next invocation".to_string()));
      }

      Ok(())
   }

   fn finish_stage(&self, stage: RebuildStage) -> Result<()> {
      if self.get_remaining() < COMMIT_RESERVE {
         return Err(self.yield_now(format!("leaving what follows the {} stage to the next invocation", stage.as_str())));
      }

      Ok(())
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   /// Answers each invoke after `millis` with the next of `answers`, and then with `Done`.
   struct FakeInvoker {
      answers: Mutex<Vec<Invoked>>,
      millis: u64,
      invokes: AtomicUsize,
   }

   const MINUTE: Duration = Duration::from_secs(60);

   fn make(answers: Vec<Invoked>, millis: u64, time: Duration) -> (Arc<FakeInvoker>, Invocation) {
      let invoker = Arc::new(FakeInvoker { answers: Mutex::new(answers), millis, invokes: AtomicUsize::new(0) });

      (invoker.clone(), Invocation::new(Some(invoker), 100, Instant::now() + time))
   }

   #[async_trait]
   impl TaskInvoker for FakeInvoker {
      async fn invoke(&self, _payload: Vec<u8>) -> Invoked {
         let mut answers = std::mem::take(&mut *self.answers.lock().unwrap());
         let answer = if answers.is_empty() { Invoked::Done } else { answers.remove(0) };

         *self.answers.lock().unwrap() = answers;
         self.invokes.fetch_add(1, Ordering::SeqCst);

         if !matches!(answer, Invoked::Throttled) {
            tokio::time::sleep(Duration::from_millis(self.millis)).await;
         }
         answer
      }
   }

   fn task() -> RebuildTask {
      RebuildTask {
         index_id: "news".to_string(),
         commit: "merge".to_string(),
         parent_epoch: 1,
         stage: RebuildStage::Write,
         index: 0,
         salt: Some(0),
         runner: Some("r".to_string()),
      }
   }

   #[tokio::test(start_paused = true)]
   async fn waits_for_a_free_worker_and_does_not_call_that_a_failure() {
      let (invoker, invocation) = make((0..8).map(|_| Invoked::Throttled).collect(), 1000, 15 * MINUTE);
      let started = Instant::now();

      assert!(matches!(invocation.run_rebuild_task(&task()).await, TaskRun::Done));
      assert_eq!(invoker.invokes.load(Ordering::SeqCst), 9);

      // The waits are 1, 2, 4, 8, 16, 20, 20, and 20 seconds, each cut by up to half.
      let waited = (started.elapsed() - Duration::from_secs(1)).as_secs_f64();

      assert!((45.5..=91.0).contains(&waited), "{waited}");
      assert!(!invocation.has_yielded());
   }

   #[tokio::test(start_paused = true)]
   async fn yields_when_no_worker_comes_free_in_time() {
      let (invoker, invocation) = make((0..1000).map(|_| Invoked::Throttled).collect(), 0, 15 * MINUTE);
      let run = invocation.run_rebuild_task(&task()).await;

      assert!(matches!(run, TaskRun::Unknown(_)), "{run:?}");
      assert!(invocation.has_yielded());
      assert!(invoker.invokes.load(Ordering::SeqCst) > 5);
      assert!(invocation.get_remaining() >= TASK_RESERVE, "a worker that came free later could not have finished");
   }

   #[tokio::test(start_paused = true)]
   async fn starts_no_task_that_the_time_left_cannot_cover() {
      let (_, invocation) = make(Vec::new(), 2 * 60_000, 15 * MINUTE);

      // The first task always starts. It takes 2 minutes, so the next needs 3, and the
      // 20 seconds to stop in order.
      assert!(invocation.check_task_time(RebuildStage::Write).is_ok());
      assert!(matches!(invocation.run_rebuild_task(&task()).await, TaskRun::Done));
      assert!(invocation.check_task_time(RebuildStage::Write).is_ok());

      tokio::time::sleep_until(invocation.deadline - 3 * MINUTE - STOP_RESERVE).await;
      assert!(invocation.check_task_time(RebuildStage::Write).is_ok());
      assert!(!invocation.has_yielded());
      tokio::time::sleep(Duration::from_secs(1)).await;
      assert!(invocation.check_task_time(RebuildStage::Write).is_err());
      assert!(invocation.has_yielded());
   }

   #[tokio::test(start_paused = true)]
   async fn starts_no_epoch_that_the_time_left_cannot_cover() {
      let (_, invocation) = make(Vec::new(), 0, 15 * MINUTE);

      assert!(!invocation.has_progress());

      // Each epoch takes 2 minutes, so the next needs 3, and a minute more: after 10 minutes
      // there are 5 left, and after 12 only 3.
      for epoch in 1..=6 {
         tokio::time::sleep(2 * MINUTE).await;
         assert_eq!(invocation.check_epoch_time().is_ok(), epoch <= 5, "epoch {epoch}");
      }
      assert!(invocation.has_yielded() && invocation.has_progress());
   }

   #[tokio::test(start_paused = true)]
   async fn tells_a_failed_worker_from_one_that_can_still_run() {
      let (_, failing) = make(vec![Invoked::Failed("out of memory".to_string())], 0, 15 * MINUTE);

      assert!(matches!(failing.run_rebuild_task(&task()).await, TaskRun::Failed));

      let (_, lost) = make(vec![Invoked::Unknown("the connection closed".to_string())], 0, 15 * MINUTE);

      assert!(matches!(lost.run_rebuild_task(&task()).await, TaskRun::Unknown(_)));
      assert!(!lost.has_yielded(), "a lost answer is an error, and not a yield");

      // A worker that outlives the invocation goes on, and the coordinator stops in time.
      let (_, slow) = make(Vec::new(), 60 * 60_000, 15 * MINUTE);

      assert!(matches!(slow.run_rebuild_task(&task()).await, TaskRun::Unknown(_)));
      assert!(slow.has_yielded());
      assert_eq!(slow.get_remaining(), STOP_RESERVE);
   }
}
