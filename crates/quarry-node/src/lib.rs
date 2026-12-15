//! A Node.js binding for Quarry: the producer API (docs/producers.md) and the engine's
//! entry points (docs/run-modes.md#hosts) over one long-lived engine and producer.
//! Requests, responses, documents, and records cross as JSON text, and every method
//! resolves with a [`JsOutcome`]. `index.js` wraps these classes in the API that
//! `index.d.ts` declares: it writes and parses the JSON, and rejects with Quarry's error.

mod after;
mod outcome;
mod stores;

use std::future::Future;
use std::sync::{Arc, OnceLock};

use indexmap::IndexMap;
use napi::bindgen_prelude::*;
use napi_derive::napi;
use quarry::cache::warm_objects::WarmObjects;
use quarry::errors::QuarryError;
use quarry::formats::permissions::Claim;
use quarry::ids::ksuid::Ksuid;
use quarry::producer::format::Filter;
use quarry::producer::producer::{Producer, Status as CommitStatus, Transaction as OpenTransaction};
use quarry::query::request::SearchRequest;
use quarry::schema::index_schema::parse_index_schema;
use quarry::servers::warm_list::WarmIndex;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::Mutex;

use outcome::{from_json, invalid_arg, options_from_json, settle, to_integer, to_json, Failure, JsOutcome, Settled};
use stores::Opened;

/// Part writes a transaction leaves running while it takes more documents, which bounds
/// the parts it holds in memory.
const PARTS_IN_FLIGHT: usize = 4;

/// `beginReplace`'s options.
#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ReplaceOptions {
   schema: Option<Value>,
   replace_version: Option<f64>,
}

/// `get`'s options.
#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct GetOptions {
   epoch: Option<f64>,
   claims: Option<Vec<Claim>>,
}

/// `indexStatus`'s options.
#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct IndexStatusOptions {
   rejected_after: Option<f64>,
}

/// `warm`'s options.
#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WarmOptions {
   objects: Option<WarmObjects>,
}

/// Registers the extension that keeps each Lambda invocation open after its response
/// while copies to a local replica remain, for up to `budget_ms`. It blocks until Lambda
/// answers, because Lambda takes the registration only while the function starts.
/// Returns false outside Lambda.
#[napi]
pub fn start_after_response(budget_ms: f64) -> Result<bool> {
   if !budget_ms.is_finite() || budget_ms < 0.0 {
      return Err(Error::new(Status::InvalidArg, "budgetMs must be a number of milliseconds, 0 or more"));
   }

   after::start(std::time::Duration::from_millis(budget_ms as u64)).map_err(|message| Error::new(Status::GenericFailure, message))
}

/// Tells the extension that the handler's response has gone.
#[napi]
pub fn record_response() {
   after::record_response();
}

fn optional_options<T: serde::de::DeserializeOwned + Default>(text: Option<String>, what: &str) -> std::result::Result<T, Failure> {
   text.map_or_else(|| Ok(T::default()), |text| options_from_json(&text, what))
}

fn status_json(status: CommitStatus) -> Value {
   match status {
      CommitStatus::Pending => json!({ "state": "pending" }),
      CommitStatus::Applied { epoch } => json!({ "state": "applied", "epoch": epoch }),
      CommitStatus::Rejected { report } => json!({ "state": "rejected", "report": report }),
   }
}

/// One engine and one producer over the stores `open` names. `index.js` makes one,
/// opens it, and hands out its wrapper; nothing else is usable before `open` resolves.
#[napi]
#[derive(Default)]
pub struct Quarry {
   opened: Arc<OnceLock<Opened>>,
}

fn get_opened(opened: &OnceLock<Opened>) -> std::result::Result<&Opened, Failure> {
   opened.get().ok_or_else(|| invalid_arg("this Quarry is not open"))
}

impl Quarry {
   fn get_opened(&self) -> std::result::Result<&Opened, Failure> {
      get_opened(&self.opened)
   }

   async fn try_open(&self, options: String) -> Settled {
      let opened = stores::open(options_from_json(&options, "open's options")?).await?;

      self.opened.set(opened).map_err(|_| invalid_arg("this Quarry is already open"))?;

      // The copies of the warm indexes start now and go on in the background.
      let opened = self.opened.clone();

      tokio::spawn(async move {
         if let Some(opened) = opened.get().filter(|opened| !opened.warm_indexes.is_empty()) {
            opened.warm(&opened.warm_indexes, opened.warm_objects).await;
         }
      });
      Ok(None)
   }

   async fn try_status(&self, index_id: String, commit_id: String) -> Settled {
      let commit_id = Ksuid::parse(&commit_id)?;

      to_json(&status_json(self.get_opened()?.producer.status(&index_id, &commit_id).await?))
   }

   async fn try_index_status(&self, index_id: String, options: Option<String>) -> Settled {
      let options: IndexStatusOptions = optional_options(options, "indexStatus's options")?;
      let rejected_after = to_integer(options.rejected_after, "rejectedAfter")?;

      to_json(&self.get_opened()?.producer.index_status(&index_id, rejected_after).await?)
   }

   async fn try_delete_index(&self, index_id: String) -> Settled {
      to_json(&json!({ "epoch": self.get_opened()?.producer.delete_index(&index_id).await? }))
   }

   async fn try_put_warm_list(&self, list: String, indexes: String) -> Settled {
      let indexes: Vec<WarmIndex> = from_json(&indexes, "a list of warm indexes")?;

      to_json(&self.get_opened()?.producer.put_warm_list(&list, &indexes).await?)
   }

   async fn try_get_warm_list(&self, list: String) -> Settled {
      to_json(&self.get_opened()?.producer.get_warm_list(&list).await?)
   }

   async fn try_list_servers(&self, list: String) -> Settled {
      to_json(&self.get_opened()?.producer.list_servers(&list).await?)
   }

   async fn try_set_settings(&self, index_id: String, settings: String) -> Settled {
      let settings: IndexMap<String, f64> = from_json(&settings, "a map of setting names to numbers")?;

      to_json(&self.get_opened()?.producer.set_settings(&index_id, &settings).await?.as_str())
   }

   async fn try_commit_shared(&self, index_id: String, begin: String, writers: Vec<String>) -> Settled {
      to_json(&self.get_opened()?.producer.commit_shared(&index_id, &begin, &writers).await?.as_str())
   }

   async fn try_search(&self, request: String) -> Settled {
      let request: SearchRequest = from_json(&request, "a search request")?;
      let response = self.get_opened()?.engine.search(request).await?;

      self.follow_epoch(&response.index, response.epoch);
      to_json(&response)
   }

   /// Copies the objects of a warm index again, in the background, when a search read a
   /// new epoch of it.
   fn follow_epoch(&self, index: &str, epoch: u64) {
      let Some(objects) = self.opened.get().and_then(|opened| opened.take_new_epoch(index, epoch)) else {
         return;
      };
      let opened = self.opened.clone();
      let index = index.to_string();

      tokio::spawn(async move {
         if let Some(opened) = opened.get() {
            opened.warm_again(&index, objects).await;
         }
      });
   }

   async fn try_suggest(&self, request: String) -> Settled {
      let request: SearchRequest = from_json(&request, "a search request")?;

      to_json(&self.get_opened()?.engine.suggest(request).await?)
   }

   async fn try_get(&self, index_id: String, ids: Vec<String>, options: Option<String>) -> Settled {
      let options: GetOptions = optional_options(options, "get's options")?;
      let epoch = to_integer(options.epoch, "epoch")?;

      to_json(&self.get_opened()?.engine.get(&index_id, &ids, epoch, options.claims).await?)
   }

   /// Runs maintenance on a thread that may block. A build or a collection run holds a
   /// processor for as long as it takes, which must not hold up the threads that answer
   /// queries, and its future is not one napi can move between threads.
   async fn maintain<F>(&self, run: impl FnOnce(Arc<OnceLock<Opened>>) -> F + Send + 'static) -> Settled
   where
      F: Future<Output = Settled>,
   {
      let opened = self.opened.clone();
      let runtime = tokio::runtime::Handle::current();

      tokio::task::spawn_blocking(move || runtime.block_on(run(opened))).await.map_err(QuarryError::other)?
   }

   async fn try_warm(&self, indexes: Vec<String>, options: Option<String>) -> Settled {
      let options: WarmOptions = optional_options(options, "warm's options")?;
      let opened = self.get_opened()?;

      to_json(&json!({ "objects": opened.warm(&indexes, options.objects.unwrap_or(opened.warm_objects)).await }))
   }

   fn try_stats(&self) -> Settled {
      let replica = self.get_opened()?.replica.as_ref().map(|replica| replica.get_stats()).map(
         |stats| json!({ "readyObjects": stats.ready_objects, "readyBytes": stats.ready_bytes, "pendingObjects": stats.pending_objects }),
      );

      to_json(&json!({ "replica": replica, "isAfterResponseStarted": after::is_started() }))
   }

   async fn try_build(&self, index_id: String) -> Settled {
      self.maintain(|opened| async move { to_json(&get_opened(&opened)?.engine.build(&index_id).await?) }).await
   }

   async fn try_gc(&self, index_id: String) -> Settled {
      self
         .maintain(|opened| async move {
            let opened = get_opened(&opened)?;

            to_json(&opened.engine.gc_with(&index_id, opened.gc_options()).await?)
         })
         .await
   }
}

#[napi]
impl Quarry {
   #[napi(constructor)]
   pub fn new() -> Quarry {
      Quarry::default()
   }

   /// Opens the stores, the engine, and the producer. `options` is the JSON of
   /// `QuarryOptions`.
   #[napi]
   pub async fn open(&self, options: String) -> Result<JsOutcome> {
      settle(self.try_open(options).await)
   }

   /// A transaction that is not begun yet; its `begin` or `beginReplace` begins it.
   #[napi]
   pub fn transaction(&self) -> Result<Transaction> {
      let opened = self.opened.get().ok_or_else(|| Error::new(Status::InvalidArg, "this Quarry is not open"))?;

      Ok(Transaction { producer: opened.producer.clone(), open: Mutex::new(None) })
   }

   #[napi]
   pub async fn status(&self, index_id: String, commit_id: String) -> Result<JsOutcome> {
      settle(self.try_status(index_id, commit_id).await)
   }

   #[napi]
   pub async fn index_status(&self, index_id: String, options: Option<String>) -> Result<JsOutcome> {
      settle(self.try_index_status(index_id, options).await)
   }

   #[napi]
   pub async fn delete_index(&self, index_id: String) -> Result<JsOutcome> {
      settle(self.try_delete_index(index_id).await)
   }

   #[napi]
   pub async fn put_warm_list(&self, list: String, indexes: String) -> Result<JsOutcome> {
      settle(self.try_put_warm_list(list, indexes).await)
   }

   #[napi]
   pub async fn get_warm_list(&self, list: String) -> Result<JsOutcome> {
      settle(self.try_get_warm_list(list).await)
   }

   #[napi]
   pub async fn list_servers(&self, list: String) -> Result<JsOutcome> {
      settle(self.try_list_servers(list).await)
   }

   #[napi]
   pub async fn set_settings(&self, index_id: String, settings: String) -> Result<JsOutcome> {
      settle(self.try_set_settings(index_id, settings).await)
   }

   /// Resolves with the commit ID of a shared transaction, with the parts of `writers`.
   #[napi]
   pub async fn commit_shared(&self, index_id: String, begin: String, writers: Vec<String>) -> Result<JsOutcome> {
      settle(self.try_commit_shared(index_id, begin, writers).await)
   }

   #[napi]
   pub async fn search(&self, request: String) -> Result<JsOutcome> {
      settle(self.try_search(request).await)
   }

   #[napi]
   pub async fn suggest(&self, request: String) -> Result<JsOutcome> {
      settle(self.try_suggest(request).await)
   }

   #[napi]
   pub async fn get(&self, index_id: String, ids: Vec<String>, options: Option<String>) -> Result<JsOutcome> {
      settle(self.try_get(index_id, ids, options).await)
   }

   #[napi]
   pub async fn warm(&self, indexes: Vec<String>, options: Option<String>) -> Result<JsOutcome> {
      settle(self.try_warm(indexes, options).await)
   }

   #[napi]
   pub async fn stats(&self) -> Result<JsOutcome> {
      settle(self.try_stats())
   }

   #[napi]
   pub async fn build(&self, index_id: String) -> Result<JsOutcome> {
      settle(self.try_build(index_id).await)
   }

   #[napi]
   pub async fn gc(&self, index_id: String) -> Result<JsOutcome> {
      settle(self.try_gc(index_id).await)
   }
}

/// One producer transaction. Rust's `Transaction` changes as it takes operations and is
/// consumed by its commit, so it sits behind a lock that is empty before the transaction
/// begins and after it commits.
#[napi]
pub struct Transaction {
   producer: Producer,
   open: Mutex<Option<OpenTransaction>>,
}

fn not_open() -> Failure {
   invalid_arg("this transaction is committed, or its commit failed; begin a new one")
}

impl Transaction {
   async fn try_begin(&self, index_id: String) -> Settled {
      *self.open.lock().await = Some(self.producer.begin(&index_id).await?);
      Ok(None)
   }

   async fn try_begin_replace(&self, index_id: String, options: Option<String>) -> Settled {
      let options: ReplaceOptions = optional_options(options, "beginReplace's options")?;
      let replace_version = to_integer(options.replace_version, "replaceVersion")?;
      let schema = options.schema.map(parse_index_schema).transpose()?;

      *self.open.lock().await = Some(self.producer.begin_replace(&index_id, schema, replace_version).await?);
      Ok(None)
   }

   async fn try_join(&self, index_id: String, begin: String) -> Settled {
      *self.open.lock().await = Some(self.producer.join(&index_id, &begin).await?);
      Ok(None)
   }

   /// Runs one change against the transaction, which stays open whether or not the
   /// change is valid.
   async fn change(&self, run: impl FnOnce(&mut OpenTransaction) -> quarry::errors::Result<()>) -> Settled {
      run(self.open.lock().await.as_mut().ok_or_else(not_open)?)?;
      Ok(None)
   }

   async fn try_upsert(&self, document: String, version: Option<f64>) -> Settled {
      let document: Value = from_json(&document, "a document")?;
      let version = to_integer(version, "version")?;
      let mut open = self.open.lock().await;
      let transaction = open.as_mut().ok_or_else(not_open)?;

      transaction.upsert_value(&document, version)?;
      transaction.wait_for_parts(PARTS_IN_FLIGHT).await?;
      Ok(None)
   }

   async fn try_delete(&self, id: String, version: Option<f64>) -> Settled {
      let version = to_integer(version, "version")?;

      self.change(|transaction| transaction.delete(&id, version)).await
   }

   async fn try_delete_where(&self, filters: String, version: Option<f64>) -> Settled {
      let filters: Vec<Filter> = from_json(&filters, "a list of filters")?;
      let version = to_integer(version, "version")?;

      self.change(|transaction| transaction.delete_where(&filters, version)).await
   }

   async fn try_set_analysis(&self, fingerprints: String) -> Settled {
      let fingerprints: IndexMap<String, String> = from_json(&fingerprints, "a map of field variants to fingerprints")?;

      self
         .change(|transaction| {
            transaction.set_analysis(fingerprints);
            Ok(())
         })
         .await
   }

   async fn try_set_settings(&self, settings: String) -> Settled {
      let settings: IndexMap<String, f64> = from_json(&settings, "a map of setting names to numbers")?;

      self.change(|transaction| transaction.set_settings(&settings)).await
   }

   async fn try_flush(&self) -> Settled {
      self.open.lock().await.as_mut().ok_or_else(not_open)?.flush().await?;
      Ok(None)
   }

   async fn try_commit(&self) -> Settled {
      let transaction = self.open.lock().await.take().ok_or_else(not_open)?;

      to_json(&transaction.commit().await?.as_str())
   }

   async fn try_share(&self) -> Settled {
      let transaction = self.open.lock().await.take().ok_or_else(not_open)?;

      to_json(&transaction.share().await?.as_str())
   }

   async fn try_finish(&self) -> Settled {
      let transaction = self.open.lock().await.take().ok_or_else(not_open)?;

      to_json(&transaction.finish().await?.as_str())
   }
}

#[napi]
impl Transaction {
   #[napi]
   pub async fn begin(&self, index_id: String) -> Result<JsOutcome> {
      settle(self.try_begin(index_id).await)
   }

   /// `options` is the JSON of `{ schema, replaceVersion }`, both optional.
   #[napi]
   pub async fn begin_replace(&self, index_id: String, options: Option<String>) -> Result<JsOutcome> {
      settle(self.try_begin_replace(index_id, options).await)
   }

   /// Joins the shared transaction that `begin` names, as one more writer.
   #[napi]
   pub async fn join(&self, index_id: String, begin: String) -> Result<JsOutcome> {
      settle(self.try_join(index_id, begin).await)
   }

   #[napi]
   pub async fn upsert(&self, document: String, version: Option<f64>) -> Result<JsOutcome> {
      settle(self.try_upsert(document, version).await)
   }

   #[napi]
   pub async fn delete(&self, id: String, version: Option<f64>) -> Result<JsOutcome> {
      settle(self.try_delete(id, version).await)
   }

   #[napi]
   pub async fn delete_where(&self, filters: String, version: Option<f64>) -> Result<JsOutcome> {
      settle(self.try_delete_where(filters, version).await)
   }

   #[napi]
   pub async fn set_analysis(&self, fingerprints: String) -> Result<JsOutcome> {
      settle(self.try_set_analysis(fingerprints).await)
   }

   #[napi]
   pub async fn set_settings(&self, settings: String) -> Result<JsOutcome> {
      settle(self.try_set_settings(settings).await)
   }

   #[napi]
   pub async fn flush(&self) -> Result<JsOutcome> {
      settle(self.try_flush().await)
   }

   /// Resolves with the commit ID. The transaction is empty afterwards, whether or not
   /// the commit succeeded.
   #[napi]
   pub async fn commit(&self) -> Result<JsOutcome> {
      settle(self.try_commit().await)
   }

   /// Resolves with the begin ID that writers join. The transaction is empty afterwards.
   #[napi]
   pub async fn share(&self) -> Result<JsOutcome> {
      settle(self.try_share().await)
   }

   /// Resolves with the writer ID of a writer of a shared transaction. The transaction is
   /// empty afterwards.
   #[napi]
   pub async fn finish(&self) -> Result<JsOutcome> {
      settle(self.try_finish().await)
   }
}
