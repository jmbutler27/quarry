//! The errors a caller gets: an HTTP status and `{ "error": { "kind", "message" } }`
//! (docs/server.md#errors).

use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use quarry::errors::QuarryError;
use serde_json::json;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiError {
   pub status: StatusCode,
   pub kind: &'static str,
   pub message: String,

   /// The cause, for the log only: a storage error can name buckets, keys, and request IDs.
   pub detail: Option<String>,
}

impl ApiError {
   fn new(status: StatusCode, kind: &'static str, message: impl Into<String>) -> ApiError {
      ApiError { status, kind, message: message.into(), detail: None }
   }

   pub fn invalid(message: impl Into<String>) -> ApiError {
      ApiError::new(StatusCode::BAD_REQUEST, "invalid", message)
   }

   pub fn too_large(max_bytes: usize) -> ApiError {
      ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "invalid", format!("the request body is larger than {max_bytes} bytes"))
   }

   pub fn overloaded() -> ApiError {
      ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "overloaded", "the server has too many searches; try again")
   }

   pub fn stopping() -> ApiError {
      ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "stopping", "the server is stopping; try again")
   }

   pub fn deadline() -> ApiError {
      ApiError::new(StatusCode::GATEWAY_TIMEOUT, "deadline", "the request's deadline passed")
   }

   pub fn internal(detail: impl Into<String>) -> ApiError {
      let error = ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, "internal", "the request failed; the server's log has the cause");

      ApiError { detail: Some(detail.into()), ..error }
   }
}

/// Whether a missing name is an object of an epoch, and not an index or a log entry. An epoch
/// in the log always has its objects, so that is a fault of the index, not of the request.
fn is_epoch_object(name: &str) -> bool {
   name.strip_prefix("indexes/").and_then(|rest| rest.split_once('/')).is_some_and(|(_, path)| !path.starts_with("log/"))
}

impl From<QuarryError> for ApiError {
   fn from(err: QuarryError) -> ApiError {
      match err {
         QuarryError::InvalidRequest(_) | QuarryError::TermKeyCollision(_) => ApiError::invalid(err.to_string()),
         QuarryError::NotFound(name) if is_epoch_object(&name) => {
            ApiError::from(QuarryError::CorruptData(format!("an object of the epoch is missing: {name}")))
         }
         QuarryError::NotFound(_) => ApiError::new(StatusCode::NOT_FOUND, "notFound", err.to_string()),
         QuarryError::CorruptData(detail) => {
            let error =
               ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, "corrupt", "the index has corrupt data; the server's log has the cause");

            ApiError { detail: Some(detail), ..error }
         }
         QuarryError::Other(detail) => {
            let message = "the index's storage could not be read; the server's log has the cause";

            ApiError { detail: Some(detail), ..ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "unavailable", message) }
         }
      }
   }
}

impl IntoResponse for ApiError {
   fn into_response(self) -> Response {
      let body = json!({ "error": { "kind": self.kind, "message": self.message } }).to_string();
      let mut response = (self.status, [(header::CONTENT_TYPE, "application/json")], body).into_response();

      if matches!(self.kind, "overloaded" | "stopping") {
         response.headers_mut().insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
      }
      response
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn keeps_the_detail_of_storage_and_data_errors_from_the_caller() {
      for (err, status, kind) in
         [(QuarryError::Other("bucket b".into()), 503, "unavailable"), (QuarryError::CorruptData("bucket b".into()), 500, "corrupt")]
      {
         let error = ApiError::from(err);

         assert_eq!((error.status.as_u16(), error.kind), (status, kind));
         assert!(!error.message.contains("bucket b"));
         assert_eq!(error.detail.as_deref(), Some("bucket b"));
      }

      let missing = ApiError::from(QuarryError::NotFound("indexes/articles/segments/a/meta.bin".into()));

      assert_eq!((missing.status.as_u16(), missing.kind), (500, "corrupt"));
      assert!(!missing.message.contains("meta.bin") && missing.detail.unwrap().contains("meta.bin"));

      for name in ["indexes/articles/log/", "indexes/articles/log/000000000001.json", "epoch 1 of articles is too old to pin"] {
         assert_eq!(ApiError::from(QuarryError::NotFound(name.into())).status.as_u16(), 404);
      }

      let error = ApiError::from(QuarryError::InvalidRequest("k is too large".into()));

      assert!(error.message.contains("k is too large") && error.detail.is_none());
   }
}
