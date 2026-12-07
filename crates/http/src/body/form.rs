//! URL-encoded form body traits for requests and responses.
//!
//! Provides [`FormBody`] for deserializing form data from incoming bodies,
//! [`SendFormBody`] for serializing and sending form data with a client request,
//! and [`FormResponseBody`] for building a form-encoded server response.
//!
//! # Examples
//!
//! Deserializing a form POST body (server):
//!
//! ```no_run
//! use rivio_http::prelude::*;
//! use rivio_http::body::form::FormBody;
//!
//! #[derive(serde::Deserialize)]
//! struct LoginParams {
//!     username: String,
//!     password: String,
//! }
//!
//! async fn handler(req: IncomingRequest<IncomingBody<impl rivio::prelude::SocketMethods>>) {
//!     let params: LoginParams = req.form().await.unwrap();
//! }
//! ```

use error_stack::{Report, ResultExt};
use rivio::memory::io::{IoBuffer, UsingIoBufferWrite};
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

/// Extension trait for deserializing URL-encoded form data from incoming bodies.
///
/// Collects the entire body and deserializes it as
/// `application/x-www-form-urlencoded`.
#[allow(async_fn_in_trait)]
pub trait FormBody {
    /// Collects the body and deserializes it as URL-encoded form data.
    ///
    /// # Errors
    ///
    /// Returns [`BodyError::Io`] or framing errors if reading the body fails,
    /// or [`BodyError::Serde`] if form deserialization fails.
    async fn form<T: serde_core::de::DeserializeOwned>(self) -> Result<T, Report<BodyError>>;
}

impl<S: SocketMethods> FormBody for IncomingRequest<IncomingBody<S>> {
    async fn form<T: serde_core::de::DeserializeOwned>(self) -> Result<T, Report<BodyError>> {
        let mut body = self.into_body();
        let buf = body.full_body().await?;
        serde_urlencoded::from_bytes(buf.as_ref())
            .map_err(|e| Report::new(e).change_context(BodyError::Serde))
    }
}

impl<S: SocketMethods> FormBody for IncomingResponse<IncomingBody<S>> {
    async fn form<T: serde_core::de::DeserializeOwned>(self) -> Result<T, Report<BodyError>> {
        let mut body = self.into_body();
        let buf = body.full_body().await?;
        serde_urlencoded::from_bytes(buf.as_ref())
            .map_err(|e| Report::new(e).change_context(BodyError::Serde))
    }
}

impl<S: SocketMethods> FormBody for IncomingResponse<BoundIncomingBody<'_, S>> {
    async fn form<T: serde_core::de::DeserializeOwned>(self) -> Result<T, Report<BodyError>> {
        let mut body = self.into_body();
        let buf = body.full_body().await?;
        serde_urlencoded::from_bytes(buf.as_ref())
            .map_err(|e| Report::new(e).change_context(BodyError::Serde))
    }
}

/// Extension trait for building a URL-encoded form response body.
///
/// Sets `Content-Type: application/x-www-form-urlencoded` and serializes the
/// value into the body.
pub trait FormResponseBody {
    /// The output type produced after attaching the form body.
    type Output;

    /// Serializes `value` as URL-encoded form data, sets
    /// `Content-Type: application/x-www-form-urlencoded`, and produces the
    /// final response.
    ///
    /// # Errors
    ///
    /// Returns [`BodyError::Serde`] if form encoding fails.
    fn form_body<T: serde_core::Serialize>(
        self,
        value: &T,
    ) -> Result<Self::Output, Report<BodyError>>;
}

impl FormResponseBody for ResponseBuilder {
    type Output = OutgoingResponse<Full<UsingIoBufferWrite>>;

    fn form_body<T: serde_core::Serialize>(
        mut self,
        value: &T,
    ) -> Result<Self::Output, Report<BodyError>> {
        let encoded = serde_urlencoded::to_string(value).change_context(BodyError::Serde)?;
        self.header("content-type", b"application/x-www-form-urlencoded");
        Ok(self.body(Full::from(IoBuffer::copy_from_slice(encoded.as_bytes()))))
    }
}

/// Extension trait for sending URL-encoded form data with a client request.
///
/// Serializes the value, sets `Content-Type: application/x-www-form-urlencoded`,
/// and sends the request in one step.
#[cfg(feature = "client")]
#[allow(async_fn_in_trait)]
pub trait SendFormBody {
    /// The response type returned after sending.
    type Output;

    /// Serializes `value` as URL-encoded form data and sends the request.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Body`] if form encoding fails, or other
    /// [`ClientError`] variants if sending fails.
    async fn send_form<T: serde_core::Serialize>(
        self,
        value: &T,
    ) -> Result<Self::Output, Report<ClientError>>;
}

#[cfg(feature = "client")]
impl<'a, S: SocketMethods> SendFormBody for ConnectionRequest<'a, S> {
    type Output = IncomingResponse<BoundIncomingBody<'a, S>>;

    async fn send_form<T: serde_core::Serialize>(
        mut self,
        value: &T,
    ) -> Result<Self::Output, Report<ClientError>> {
        let encoded = serde_urlencoded::to_string(value)
            .map_err(|e| Report::new(e).change_context(ClientError::Body))?;
        self.header("content-type", b"application/x-www-form-urlencoded");
        self.send(Full::from(IoBuffer::copy_from_slice(encoded.as_bytes())))
            .await
    }
}

#[cfg(test)]
mod tests {
    use serde::Serialize;

    use super::*;

    #[derive(Serialize)]
    struct Params {
        name: String,
        value: u32,
    }

    #[derive(Serialize)]
    struct EmptyParams {}

    #[test_log::test]
    fn test_form_body_response_builder() {
        let params = Params {
            name: "hello world".into(),
            value: 42,
        };
        let resp = ResponseBuilder::new(crate::status::StatusCode::OK)
            .form_body(&params)
            .expect("serialization should succeed");
        assert_eq!(resp.status(), 200);
        assert_eq!(
            resp.headers().get("content-type"),
            Some(&b"application/x-www-form-urlencoded"[..])
        );
    }

    #[test_log::test]
    fn test_form_body_empty_struct() {
        let resp = ResponseBuilder::new(crate::status::StatusCode::OK)
            .form_body(&EmptyParams {})
            .expect("serialization should succeed");
        assert_eq!(resp.status(), 200);
    }
}
