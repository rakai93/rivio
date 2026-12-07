//! JSON body traits for requests and responses.
//!
//! Provides [`JsonBody`] for deserializing JSON from incoming bodies,
//! [`SendJsonBody`] for serializing and sending JSON with a client request, and
//! [`JsonResponseBody`] for building a JSON server response.
//!
//! # Examples
//!
//! Deserializing a JSON request body (server):
//!
//! ```no_run
//! use rivio_http::prelude::*;
//! use rivio_http::body::json::JsonBody;
//!
//! #[derive(serde::Deserialize)]
//! struct Payload {
//!     name: String,
//! }
//!
//! async fn handler(req: IncomingRequest<IncomingBody<impl rivio::prelude::SocketMethods>>) {
//!     let payload: Payload = req.json().await.unwrap();
//! }
//! ```
//!
//! Building a JSON response (server):
//!
//! ```no_run
//! use rivio_http::prelude::*;
//! use rivio_http::body::json::JsonResponseBody;
//!
//! #[derive(serde::Serialize)]
//! struct ApiResponse {
//!     id: u64,
//! }
//!
//! fn json_response() -> OutgoingResponse<Full<rivio::memory::io::UsingIoBufferWrite>> {
//!     ResponseBuilder::new(StatusCode::OK).json_body(&ApiResponse { id: 1 }).unwrap()
//! }
//! ```

use error_stack::{Report, ResultExt};
use rivio::memory::io::UsingIoBufferWrite;
use rivio::prelude::SocketMethods;

use crate::body::BodyError;
use crate::body::incoming::{BoundIncomingBody, IncomingBody};
use crate::body::outgoing::Full;
use crate::request::IncomingRequest;
use crate::response::{IncomingResponse, OutgoingResponse, ResponseBuilder};

#[cfg(feature = "client")]
use crate::client::ClientError;
#[cfg(feature = "client")]
use crate::client::request_types::ConnectionRequest;

/// Extension trait for deserializing JSON from incoming bodies.
///
/// Collects the entire body and deserializes it as JSON.
#[allow(async_fn_in_trait)]
pub trait JsonBody {
    /// Collects the body and deserializes it as JSON into type `T`.
    ///
    /// # Errors
    ///
    /// Returns [`BodyError::Io`] or framing errors if reading the body fails,
    /// or [`BodyError::Serde`] if JSON deserialization fails.
    async fn json<T: serde_core::de::DeserializeOwned>(self) -> Result<T, Report<BodyError>>;
}

impl<S: SocketMethods> JsonBody for IncomingRequest<IncomingBody<S>> {
    async fn json<T: serde_core::de::DeserializeOwned>(self) -> Result<T, Report<BodyError>> {
        let mut body = self.into_body();
        let buf = body.full_body().await?;
        serde_json::from_slice(buf.as_ref())
            .map_err(|e| Report::new(e).change_context(BodyError::Serde))
    }
}

impl<S: SocketMethods> JsonBody for IncomingResponse<IncomingBody<S>> {
    async fn json<T: serde_core::de::DeserializeOwned>(self) -> Result<T, Report<BodyError>> {
        let mut body = self.into_body();
        let buf = body.full_body().await?;
        serde_json::from_slice(buf.as_ref())
            .map_err(|e| Report::new(e).change_context(BodyError::Serde))
    }
}

impl<S: SocketMethods> JsonBody for IncomingResponse<BoundIncomingBody<'_, S>> {
    async fn json<T: serde_core::de::DeserializeOwned>(self) -> Result<T, Report<BodyError>> {
        let mut body = self.into_body();
        let buf = body.full_body().await?;
        serde_json::from_slice(buf.as_ref())
            .map_err(|e| Report::new(e).change_context(BodyError::Serde))
    }
}

/// Extension trait for building a JSON response body.
///
/// Sets `Content-Type: application/json` and serializes the value into the body.
pub trait JsonResponseBody {
    /// The output type produced after attaching the JSON body.
    type Output;

    /// Serializes `value` as JSON, sets `Content-Type: application/json`, and
    /// produces the final response.
    ///
    /// # Errors
    ///
    /// Returns [`BodyError::Serde`] if JSON serialization fails.
    fn json_body<T: serde_core::Serialize>(
        self,
        value: &T,
    ) -> Result<Self::Output, Report<BodyError>>;
}

impl JsonResponseBody for ResponseBuilder {
    type Output = OutgoingResponse<Full<UsingIoBufferWrite>>;

    fn json_body<T: serde_core::Serialize>(
        mut self,
        value: &T,
    ) -> Result<Self::Output, Report<BodyError>> {
        let mut buf = rivio::alloc_io_buffer(128);
        serde_json::to_writer(&mut buf.buf_writer(), value).change_context(BodyError::Serde)?;
        self.header("content-type", b"application/json");
        Ok(self.body(Full::from(buf)))
    }
}

/// Extension trait for sending a JSON-serialized body with a client request.
///
/// Serializes the value, sets `Content-Type: application/json`, and sends the
/// request in one step.
#[cfg(feature = "client")]
#[allow(async_fn_in_trait)]
pub trait SendJsonBody {
    /// The response type returned after sending.
    type Output;

    /// Serializes `value` as JSON and sends the request.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Body`] if JSON serialization fails, or other
    /// [`ClientError`] variants if sending fails.
    async fn send_json<T: serde_core::Serialize>(
        self,
        value: &T,
    ) -> Result<Self::Output, Report<ClientError>>;
}

#[cfg(feature = "client")]
impl<'a, S: SocketMethods> SendJsonBody for ConnectionRequest<'a, S> {
    type Output = IncomingResponse<BoundIncomingBody<'a, S>>;

    async fn send_json<T: serde_core::Serialize>(
        mut self,
        value: &T,
    ) -> Result<Self::Output, Report<ClientError>> {
        let mut buf = rivio::alloc_io_buffer(128);
        serde_json::to_writer(&mut buf.buf_writer(), value)
            .map_err(|e| Report::new(e).change_context(ClientError::Body))?;
        self.header("content-type", b"application/json");
        self.send(Full::from(buf)).await
    }
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};

    use super::*;

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct Payload {
        name: String,
        value: u32,
    }

    struct AlwaysFails;
    impl serde_core::Serialize for AlwaysFails {
        fn serialize<S: serde_core::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde_core::ser::Error::custom("intentional failure"))
        }
    }

    #[test_log::test]
    fn test_json_body_response_builder() {
        let payload = Payload {
            name: "test".into(),
            value: 42,
        };
        let resp = ResponseBuilder::new(crate::status::StatusCode::OK)
            .json_body(&payload)
            .expect("serialization should succeed");
        assert_eq!(resp.status(), 200);
        assert_eq!(
            resp.headers().get("content-type"),
            Some(&b"application/json"[..])
        );
    }

    #[test_log::test]
    fn test_json_body_serialization_error() {
        let result = ResponseBuilder::new(crate::status::StatusCode::OK).json_body(&AlwaysFails);
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            matches!(err.current_context(), BodyError::Serde),
            "expected Serde error, got: {err:?}"
        );
    }
}
