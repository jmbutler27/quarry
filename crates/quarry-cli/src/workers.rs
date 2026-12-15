//! A builder host that runs each stored rebuild task in a child process of this command,
//! a few at a time, so every task has its own memory as it would on a function host
//! (docs/builder.md#rebuild-modes).

use async_trait::async_trait;
use quarry::build::builder::{BuilderHost, TaskRun};
use quarry::build::rebuild_job::RebuildTask;
use quarry::errors::QuarryError;

use crate::{BuildArgs, StorageArgs};

pub struct WorkerHost {
   arguments: Vec<String>,
   workers: usize,
}

/// The options a child needs to open the same stores and build the same way.
pub fn child_arguments(storage: &StorageArgs, build: &BuildArgs) -> Vec<String> {
   let mut arguments = vec!["--data".to_string(), storage.data.to_string_lossy().into_owned()];

   if let Some(durable) = &storage.durable_bucket {
      arguments.extend(["--durable-bucket".to_string(), durable.clone()]);
      arguments.extend(storage.serving_bucket.iter().flat_map(|serving| ["--serving-bucket".to_string(), serving.clone()]));
      arguments.extend(storage.one_bucket.then(|| "--one-bucket".to_string()));
      arguments.extend(["--allow-bucket".to_string(), storage.allowed_buckets.join(",")]);
   }

   if let Some(units) = build.max_segment_units {
      arguments.extend(["--max-segment-units".to_string(), units.to_string()]);
   }

   if let Some(mb) = build.max_segment_mb {
      arguments.extend(["--max-segment-mb".to_string(), mb.to_string()]);
   }

   arguments
}

impl WorkerHost {
   pub fn new(arguments: Vec<String>, workers: usize) -> WorkerHost {
      WorkerHost { arguments, workers }
   }

   async fn run_child(&self, encoded: &str) -> std::io::Result<std::process::ExitStatus> {
      tokio::process::Command::new(std::env::current_exe()?).args(&self.arguments).arg("rebuild-task").arg(encoded).status().await
   }
}

#[async_trait]
impl BuilderHost for WorkerHost {
   fn can_merge(&self) -> bool {
      true
   }

   fn count_task_workers(&self) -> usize {
      self.workers
   }

   async fn run_rebuild_task(&self, task: &RebuildTask) -> TaskRun {
      let encoded = match serde_json::to_string(task) {
         Ok(encoded) => encoded,
         Err(err) => return TaskRun::Unknown(QuarryError::other(err)),
      };

      match self.run_child(&encoded).await {
         Ok(status) if status.success() => TaskRun::Done,
         Ok(status) => {
            eprintln!("rebuild task failed with {status}: {encoded}");
            TaskRun::Failed
         }
         Err(err) => TaskRun::Unknown(QuarryError::other(err)),
      }
   }
}

#[cfg(test)]
mod tests {
   use super::*;
   use crate::ModeArg;

   #[test]
   fn passes_the_store_and_segment_options_to_children() {
      let storage = StorageArgs {
         data: "/data".into(),
         durable_bucket: Some("dev-durable".to_string()),
         serving_bucket: Some("dev-serving".to_string()),
         one_bucket: false,
         allowed_buckets: vec!["dev-durable".to_string(), "dev-serving".to_string()],
      };
      let build = BuildArgs {
         rebuild_mode: ModeArg::Parallel,
         rebuild_budget_seconds: 600,
         max_segment_units: Some(1000),
         max_segment_mb: Some(512),
         rebuild_workers: Some(4),
      };

      assert_eq!(
         child_arguments(&storage, &build),
         [
            "--data",
            "/data",
            "--durable-bucket",
            "dev-durable",
            "--serving-bucket",
            "dev-serving",
            "--allow-bucket",
            "dev-durable,dev-serving",
            "--max-segment-units",
            "1000",
            "--max-segment-mb",
            "512"
         ]
      );
   }

   #[test]
   fn passes_the_one_bucket_option_to_children() {
      let storage = StorageArgs {
         data: "data".into(),
         durable_bucket: Some("dev".to_string()),
         serving_bucket: None,
         one_bucket: true,
         allowed_buckets: vec!["dev".to_string()],
      };
      let build = BuildArgs {
         rebuild_mode: ModeArg::Parallel,
         rebuild_budget_seconds: 600,
         max_segment_units: None,
         max_segment_mb: None,
         rebuild_workers: Some(2),
      };

      assert_eq!(child_arguments(&storage, &build), ["--data", "data", "--durable-bucket", "dev", "--one-bucket", "--allow-bucket", "dev"]);
   }
}
