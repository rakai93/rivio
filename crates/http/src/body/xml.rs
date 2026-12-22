//! XML body traits for requests and responses.
//!
//! Provides [`XmlBody`] for deserializing XML from incoming bodies,
//! [`SendXmlBody`] for serializing and sending XML with a client request, and
//! [`XmlResponseBody`] for building an XML server response.
//!
//! # Examples
//!
//! Deserializing an XML request body (server):
//!
//! ```no_run
//! use rivio_http::prelude::*;
//! use rivio_http::body::xml::XmlBody;
//!
//! #[derive(serde::Deserialize)]
//! struct Payload {
//!     name: String,
//! }
//!
//! async fn handler(req: IncomingRequest<IncomingBody<impl rivio::prelude::SocketMethods>>) {
//!     let payload: Payload = req.xml().await.unwrap();
//! }
//! ```
//!
//! Building an XML response (server):
//!
//! ```no_run
//! use rivio_http::prelude::*;
//! use rivio_http::body::xml::XmlResponseBody;
//!
//! #[derive(serde::Serialize)]
//! struct ApiResponse {
//!     id: u64,
//! }
//!
//! fn xml_response() -> OutgoingResponse<Full<rivio::memory::io::UsingIoBufferWrite>> {
//!     ResponseBuilder::new(StatusCode::OK).xml_body(&ApiResponse { id: 1 }).unwrap()
//! }
//! ```

use std::str;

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

/// Extension trait for deserializing XML from incoming bodies.
///
/// Collects the entire body and deserializes it as XML.
#[allow(async_fn_in_trait)]
pub trait XmlBody {
    /// Collects the body and deserializes it as XML into type `T`.
    ///
    /// # Errors
    ///
    /// Returns [`BodyError::Io`] or framing errors if reading the body fails,
    /// or [`BodyError::Serde`] if XML deserialization fails.
    async fn xml<T: serde_core::de::DeserializeOwned>(self) -> Result<T, Report<BodyError>>;
}

impl<S: SocketMethods> XmlBody for IncomingRequest<IncomingBody<S>> {
    async fn xml<T: serde_core::de::DeserializeOwned>(self) -> Result<T, Report<BodyError>> {
        let mut body = self.into_body();
        let buf = body.full_body().await?;
        let text = str::from_utf8(buf.as_ref()).change_context(BodyError::Serde)?;
        quick_xml::de::from_str(text).change_context(BodyError::Serde)
    }
}

impl<S: SocketMethods> XmlBody for IncomingResponse<IncomingBody<S>> {
    async fn xml<T: serde_core::de::DeserializeOwned>(self) -> Result<T, Report<BodyError>> {
        let mut body = self.into_body();
        let buf = body.full_body().await?;
        let text = str::from_utf8(buf.as_ref()).change_context(BodyError::Serde)?;
        quick_xml::de::from_str(text).change_context(BodyError::Serde)
    }
}

impl<S: SocketMethods> XmlBody for IncomingResponse<BoundIncomingBody<'_, S>> {
    async fn xml<T: serde_core::de::DeserializeOwned>(self) -> Result<T, Report<BodyError>> {
        let mut body = self.into_body();
        let buf = body.full_body().await?;
        let text = str::from_utf8(buf.as_ref()).change_context(BodyError::Serde)?;
        quick_xml::de::from_str(text).change_context(BodyError::Serde)
    }
}

/// Extension trait for building an XML response body.
///
/// Sets `Content-Type: application/xml` and serializes the value into the body.
pub trait XmlResponseBody {
    /// The output type produced after attaching the XML body.
    type Output;

    /// Serializes `value` as XML, sets `Content-Type: application/xml`, and
    /// produces the final response.
    ///
    /// # Errors
    ///
    /// Returns [`BodyError::Serde`] if XML serialization fails.
    fn xml_body<T: serde_core::Serialize>(
        self,
        value: &T,
    ) -> Result<Self::Output, Report<BodyError>>;
}

impl XmlResponseBody for ResponseBuilder {
    type Output = OutgoingResponse<Full<UsingIoBufferWrite>>;

    fn xml_body<T: serde_core::Serialize>(
        mut self,
        value: &T,
    ) -> Result<Self::Output, Report<BodyError>> {
        let mut buf = rivio::alloc_io_buffer(128);
        let writer = quick_xml::se::Utf8Writer(buf.buf_writer());
        quick_xml::se::to_writer(writer, value).change_context(BodyError::Serde)?;
        self.header("content-type", b"application/xml");
        Ok(self.body(Full::from(buf)))
    }
}

/// Extension trait for sending an XML-serialized body with a client request.
///
/// Serializes the value, sets `Content-Type: application/xml`, and sends the
/// request in one step.
#[cfg(feature = "client")]
#[allow(async_fn_in_trait)]
pub trait SendXmlBody {
    /// The response type returned after sending.
    type Output;

    /// Serializes `value` as XML and sends the request.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Body`] if XML serialization fails, or other
    /// [`ClientError`] variants if sending fails.
    async fn send_xml<T: serde_core::Serialize>(
        self,
        value: &T,
    ) -> Result<Self::Output, Report<ClientError>>;
}

#[cfg(feature = "client")]
impl<'a, S: SocketMethods> SendXmlBody for ConnectionRequest<'a, S> {
    type Output = IncomingResponse<BoundIncomingBody<'a, S>>;

    async fn send_xml<T: serde_core::Serialize>(
        mut self,
        value: &T,
    ) -> Result<Self::Output, Report<ClientError>> {
        let mut buf = rivio::alloc_io_buffer(128);
        let writer = quick_xml::se::Utf8Writer(buf.buf_writer());
        quick_xml::se::to_writer(writer, value).change_context(ClientError::Body)?;
        self.header("content-type", b"application/xml");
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

    #[derive(Serialize)]
    struct EmptyPayload {}

    struct AlwaysFails;
    impl serde_core::Serialize for AlwaysFails {
        fn serialize<S: serde_core::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde_core::ser::Error::custom("intentional failure"))
        }
    }

    #[test_log::test]
    fn test_xml_body_response_builder() {
        let payload = Payload {
            name: "test".into(),
            value: 42,
        };
        let resp = ResponseBuilder::new(crate::status::StatusCode::OK)
            .xml_body(&payload)
            .expect("serialization should succeed");
        assert_eq!(resp.status(), 200);
        assert_eq!(
            resp.headers().get("content-type"),
            Some(&b"application/xml"[..])
        );
    }

    #[test_log::test]
    fn test_xml_body_serialization_error() {
        let result = ResponseBuilder::new(crate::status::StatusCode::OK).xml_body(&AlwaysFails);
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            matches!(err.current_context(), BodyError::Serde),
            "expected Serde error, got: {err:?}"
        );
    }

    #[test_log::test]
    fn test_xml_body_empty_struct() {
        let resp = ResponseBuilder::new(crate::status::StatusCode::OK)
            .xml_body(&EmptyPayload {})
            .expect("serialization should succeed");
        assert_eq!(resp.status(), 200);
    }
}
