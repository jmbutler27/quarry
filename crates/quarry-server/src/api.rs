//! The HTTP routes (docs/server.md#the-api). The server adds nothing to a response's body:
//! what it knows itself goes in headers.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::rejection::BytesRejection;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use bytes::Bytes;
use futures::FutureExt;
use quarry::cache::warm_objects::WarmObjects;
use quarry::clock::SystemClock;
use quarry::engine::Engine;
use quarry::formats::permissions::Claim;
use quarry::ids::ksuid::{generate_ksuid, SystemRandom};
use quarry::query::request::SearchRequest;
use quarry::query::search::ReadCounts;
use quarry::storage::keys::assert_valid_index_id;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::time::Instant;
use tower_http::compression::predicate::SizeAbove;
use tower_http::compression::CompressionLayer;

use crate::app::App;
use crate::errors::ApiError;
use crate::process::CpuTimed;
use crate::records::{to_millis, RequestRecord};

const REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");
const DEADLINE: HeaderName = HeaderName::from_static("quarry-deadline-ms");
const EPOCH: HeaderName = HeaderName::from_static("quarry-epoch");
const SERVER_TIMING: HeaderName = HeaderName::from_static("server-timing");

/// The longest request ID that the server takes from a caller into its log.
const MAX_REQUEST_ID: usize = 128;

/// The smallest body to compress. A smaller one fits in one packet anyway.
const MIN_COMPRESSED_BYTES: u64 = 1024;

type RequestBody = Result<Bytes, BytesRejection>;

pub fn make_router(app: Arc<App>) -> Router {
   Router::new()
      .route("/v1/indexes/{index}/search", post(search))
      .route("/v1/indexes/{index}/suggest", post(suggest))
      .route("/v1/indexes/{index}/get", post(get_documents))
      .route("/v1/warm", post(warm))
      .route("/v1/stats", get(stats))
      .route("/healthz", get(|| async { "ok" }))
      .route("/readyz", get(ready))
      .fallback(|| async { ApiError { status: StatusCode::NOT_FOUND, ..ApiError::invalid("no such route") } })
      .layer(DefaultBodyLimit::max(app.config.max_body_bytes))
      .layer(CompressionLayer::new().compress_when(SizeAbove::new(MIN_COMPRESSED_BYTES)))
      .with_state(app)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct GetRequest {
   ids: Vec<String>,
   epoch: Option<u64>,
   claims: Option<Vec<Claim>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WarmRequest {
   indexes: Vec<String>,
   objects: Option<WarmObjects>,
   #[serde(default)]
   pin: bool,
}

enum Operation {
   Search(Box<SearchRequest>),
   Suggest(Box<SearchRequest>),
   Get(GetRequest),
}

/// A response's body, with what the log and the headers say of it.
#[derive(Default)]
struct Answer {
   body: Vec<u8>,
   epoch: u64,
   reads: Option<ReadCounts>,
   candidates: Option<usize>,
   hits: Option<usize>,
}

fn parse<T: DeserializeOwned>(body: &[u8]) -> Result<T, ApiError> {
   serde_json::from_slice(body).map_err(|err| ApiError::invalid(format!("the request body is not valid: {err}")))
}

/// A search request whose index is the path's. A body can name the index too, but not
/// another one, so that whatever routes requests can go by the path alone.
fn parse_search(index: &str, body: &[u8]) -> Result<Box<SearchRequest>, ApiError> {
   let mut request: Value = parse(body)?;
   let Some(fields) = request.as_object_mut() else {
      return Err(ApiError::invalid("the request body is not an object"));
   };

   if let Some(named) = fields.insert("index".to_string(), json!(index)).filter(|named| named != index) {
      return Err(ApiError::invalid(format!("the request body names the index {named}, and the path names \"{index}\"")));
   }

   serde_json::from_value(request).map(Box::new).map_err(|err| ApiError::invalid(format!("the request body is not valid: {err}")))
}

fn read_body(app: &App, body: RequestBody) -> Result<Bytes, ApiError> {
   body.map_err(|rejection| match rejection.status() {
      StatusCode::PAYLOAD_TOO_LARGE => ApiError::too_large(app.config.max_body_bytes),
      _ => ApiError::invalid("the request body could not be read"),
   })
}

fn to_body(response: &impl Serialize) -> Result<Vec<u8>, ApiError> {
   serde_json::to_vec(response).map_err(|err| ApiError::internal(err.to_string()))
}

async fn execute(engine: &Engine, index: &str, operation: Operation) -> Result<Answer, ApiError> {
   match operation {
      Operation::Search(request) => {
         let response = engine.search(*request).await?;

         Ok(Answer {
            body: to_body(&response)?,
            epoch: response.epoch,
            reads: Some(response.reads),
            candidates: Some(response.candidates),
            hits: Some(response.hits.len()),
         })
      }
      Operation::Suggest(request) => {
         let response = engine.suggest(*request).await?;

         Ok(Answer { body: to_body(&response)?, epoch: response.epoch, ..Answer::default() })
      }
      Operation::Get(request) => {
         let response = engine.get(index, &request.ids, request.epoch, request.claims).await?;

         Ok(Answer {
            body: to_body(&response)?,
            epoch: response.epoch,
            reads: Some(response.reads),
            hits: Some(response.documents.len()),
            ..Answer::default()
         })
      }
   }
}

/// The caller's request ID, when it is safe to log, or a new one.
fn get_request_id(headers: &HeaderMap) -> String {
   let given = headers.get(REQUEST_ID).and_then(|value| value.to_str().ok());
   let is_plain = |id: &&str| !id.is_empty() && id.len() <= MAX_REQUEST_ID && id.chars().all(|character| character.is_ascii_graphic());

   match given.filter(is_plain) {
      Some(id) => id.to_string(),
      None => generate_ksuid(&SystemClock, &SystemRandom).map(|id| id.to_string()).unwrap_or_default(),
   }
}

fn get_deadline(app: &App, headers: &HeaderMap) -> Result<Duration, ApiError> {
   let Some(value) = headers.get(DEADLINE) else {
      return Ok(app.config.default_deadline);
   };
   let millis = value.to_str().ok().and_then(|value| value.parse().ok());

   millis.map(Duration::from_millis).ok_or_else(|| ApiError::invalid("Quarry-Deadline-Ms is not a number of milliseconds"))
}

/// What a request took, besides its answer.
#[derive(Default)]
struct Timing {
   queue: Duration,
   cpu: Duration,
}

async fn run(
   app: &App,
   index: &str,
   deadline: Duration,
   timing: &mut Timing,
   make_operation: impl FnOnce() -> Result<Operation, ApiError>,
) -> Result<Answer, ApiError> {
   let started = Instant::now();

   if app.is_closed() {
      return Err(ApiError::stopping());
   }
   assert_valid_index_id(index)?;

   let permit = tokio::time::timeout(deadline, app.admission.admit()).await;

   timing.queue = started.elapsed();

   let _permit = permit.map_err(|_| ApiError::deadline())?.ok_or_else(ApiError::overloaded)?;

   // The request is parsed under its permit too, so the parsing of many large requests is
   // part of the work that admission limits.
   let work = CpuTimed::new(AssertUnwindSafe(async { execute(&app.engine, index, make_operation()?).await }).catch_unwind());
   let (answer, cpu) = tokio::time::timeout(deadline.saturating_sub(timing.queue), work).await.map_err(|_| ApiError::deadline())?;

   timing.cpu = cpu;
   answer.unwrap_or_else(|_| Err(ApiError::internal("the search panicked")))
}

/// The status that the log gives a request whose caller went away, as proxies do.
const CALLER_GONE: u16 = 499;

/// Logs a request whose caller goes away before its answer: the server then drops the
/// request's future, and nothing after the next wait runs.
struct Unanswered<'a> {
   app: &'a App,
   started: Instant,

   /// The record to log, until the request has its answer.
   record: Option<RequestRecord>,
}

impl Drop for Unanswered<'_> {
   fn drop(&mut self) {
      if let Some(mut record) = self.record.take() {
         record.status = CALLER_GONE;
         record.error = Some("callerGone");
         record.ms = to_millis(self.started.elapsed());
         finish_record(self.app, &record);
      }
   }
}

fn finish_record(app: &App, record: &RequestRecord) {
   app.metrics.add(record);

   if let Ok(line) = serde_json::to_string(record) {
      println!("{line}");
   }
}

/// Answer one query, log it, and count it.
async fn respond(
   app: &App,
   route: &'static str,
   index: String,
   headers: &HeaderMap,
   body: RequestBody,
   make_operation: impl FnOnce(&str, &[u8]) -> Result<Operation, ApiError>,
) -> Response {
   let started = Instant::now();
   let record = RequestRecord {
      record_type: "request",
      request_id: get_request_id(headers),
      route,
      index: index.clone(),
      ..RequestRecord::default()
   };
   let mut unanswered = Unanswered { app, started, record: Some(record) };
   let mut timing = Timing::default();
   let mut logged_body = None;
   let answer = match (read_body(app, body), get_deadline(app, headers)) {
      (Ok(body), Ok(deadline)) => {
         logged_body = app.config.log_requests.then(|| serde_json::from_slice(&body).unwrap_or(Value::Null));
         run(app, &index, deadline, &mut timing, || make_operation(&index, &body)).await
      }
      (Err(err), _) | (_, Err(err)) => Err(err),
   };

   if answer.is_ok() {
      app.keeper.record_search(&index);
   }

   let mut record = RequestRecord {
      ms: to_millis(started.elapsed()),
      cpu_ms: to_millis(timing.cpu),
      queue_ms: to_millis(timing.queue),
      request: logged_body,
      ..unanswered.record.take().unwrap_or_default()
   };
   let mut response = match answer {
      Ok(answer) => {
         record.status = 200;
         record.epoch = Some(answer.epoch);
         record.reads = answer.reads;
         record.candidates = answer.candidates;
         record.hits = answer.hits;

         let mut response = ([(header::CONTENT_TYPE, "application/json")], Body::from(answer.body)).into_response();

         response.headers_mut().insert(EPOCH, HeaderValue::from(answer.epoch));
         response
      }
      Err(err) => {
         record.status = err.status.as_u16();
         record.error = Some(err.kind);
         record.detail = err.detail.clone();
         err.into_response()
      }
   };
   let server_timing = format!("total;dur={}, cpu;dur={}, queue;dur={}", record.ms, record.cpu_ms, record.queue_ms);

   for (name, value) in [(SERVER_TIMING, server_timing.as_str()), (REQUEST_ID, record.request_id.as_str())] {
      if let Ok(value) = HeaderValue::from_str(value) {
         response.headers_mut().insert(name, value);
      }
   }

   finish_record(app, &record);
   response
}

async fn search(State(app): State<Arc<App>>, Path(index): Path<String>, headers: HeaderMap, body: RequestBody) -> Response {
   respond(&app, "search", index, &headers, body, |index, body| Ok(Operation::Search(parse_search(index, body)?))).await
}

async fn suggest(State(app): State<Arc<App>>, Path(index): Path<String>, headers: HeaderMap, body: RequestBody) -> Response {
   respond(&app, "suggest", index, &headers, body, |index, body| Ok(Operation::Suggest(parse_search(index, body)?))).await
}

async fn get_documents(State(app): State<Arc<App>>, Path(index): Path<String>, headers: HeaderMap, body: RequestBody) -> Response {
   respond(&app, "get", index, &headers, body, |_, body| Ok(Operation::Get(parse(body)?))).await
}

async fn warm(State(app): State<Arc<App>>, body: RequestBody) -> Result<axum::Json<Value>, ApiError> {
   let request: WarmRequest = parse(&read_body(&app, body)?)?;

   for index in &request.indexes {
      assert_valid_index_id(index)?;
   }

   // A task of its own, so that a caller that goes away does not stop it partway.
   let keeper = app.keeper.clone();
   let warming = tokio::spawn(async move { keeper.warm(&request.indexes, request.objects, request.pin).await });
   let (queued, failures) = warming.await.map_err(|err| ApiError::internal(err.to_string()))?;
   let failed: Vec<Value> = failures
      .into_iter()
      .map(|failure| {
         let error = ApiError::from(failure.error);

         if let Some(detail) = error.detail {
            eprintln!("cannot warm {}: {detail}", failure.index);
         }
         json!({ "index": failure.index, "error": error.message })
      })
      .collect();

   Ok(axum::Json(json!({ "queued": queued, "failed": failed })))
}

async fn stats(State(app): State<Arc<App>>) -> axum::Json<Value> {
   axum::Json(app.get_stats())
}

async fn ready(State(app): State<Arc<App>>) -> (StatusCode, &'static str) {
   match app.is_ready() {
      true => (StatusCode::OK, "ready"),
      false => (StatusCode::SERVICE_UNAVAILABLE, "not ready"),
   }
}
