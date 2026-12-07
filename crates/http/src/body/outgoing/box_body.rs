//! Type-erased outgoing body.
//!
//! [`BoxBody`] wraps any [`OutgoingBody`] behind a trait object, erasing the
//! concrete body type while fixing the socket type `S`. This allows services
//! (client request pipeline, server router) to operate on a single concrete
//! body type regardless of the actual body implementation.

use std::convert::Infallible;
use std::fmt;

use error_stack::Report;
use futures_util::future::LocalBoxFuture;
use rivio::net::socket::SocketMethods;

use crate::headers::OwnedHeaders;

use super::{BodyWriter, OutgoingBody};

/// Object-safe body writing trait for a fixed socket type.
///
/// [`OutgoingBody::write_to`] uses `impl Future` in return position which
/// makes `OutgoingBody` non-object-safe. This trait fixes `S` at the trait
/// level, enabling type erasure via `dyn DynOutgoingBody<S>`.
pub(crate) trait DynOutgoingBody<S: SocketMethods> {
    fn content_length(&self) -> Option<u64>;
    fn trailers(&self) -> Option<OwnedHeaders>;
    fn is_inline_safe(&self) -> bool;
    fn write_to_dyn<'a>(
        self: Box<Self>,
        writer: &'a mut BodyWriter<'_, S>,
    ) -> LocalBoxFuture<'a, Result<(), Report<rivio::Error>>>;
}

/// Helper trait to convert body errors into `Report<rivio::Error>`.
///
/// Implemented for `Report<rivio::Error>` (identity) and `Infallible`
/// (unreachable). Body types with either error type can be boxed.
pub trait IntoBodyError: 'static {
    fn into_body_error(self) -> Report<rivio::Error>;
}

impl IntoBodyError for Report<rivio::Error> {
    fn into_body_error(self) -> Report<rivio::Error> {
        self
    }
}

impl IntoBodyError for Infallible {
    fn into_body_error(self) -> Report<rivio::Error> {
        match self {}
    }
}

impl<S: SocketMethods, B: OutgoingBody<S> + 'static> DynOutgoingBody<S> for B
where
    B::Error: IntoBodyError,
{
    fn content_length(&self) -> Option<u64> {
        OutgoingBody::content_length(self)
    }

    fn trailers(&self) -> Option<OwnedHeaders> {
        OutgoingBody::trailers(self)
    }

    fn is_inline_safe(&self) -> bool {
        OutgoingBody::is_inline_safe(self)
    }

    fn write_to_dyn<'a>(
        self: Box<Self>,
        writer: &'a mut BodyWriter<'_, S>,
    ) -> LocalBoxFuture<'a, Result<(), Report<rivio::Error>>> {
        Box::pin(async move {
            (*self)
                .write_to(writer)
                .await
                .map_err(IntoBodyError::into_body_error)
        })
    }
}

/// A type-erased outgoing body parameterized only on the socket type.
///
/// Wraps any `B: OutgoingBody<S>` whose error converts into
/// `Report<rivio::Error>` into a uniform type that pipelines can process
/// without knowing the concrete body type. The boxing cost (one heap
/// allocation) is negligible compared to network I/O.
pub struct BoxBody<S: SocketMethods> {
    inner: Box<dyn DynOutgoingBody<S>>,
}

impl<S: SocketMethods> BoxBody<S> {
    /// Wraps any outgoing body into a `BoxBody`.
    ///
    /// The body's error type must be convertible into `Report<rivio::Error>`.
    pub fn new<B>(body: B) -> Self
    where
        B: OutgoingBody<S> + 'static,
        B::Error: IntoBodyError,
    {
        Self {
            inner: Box::new(body),
        }
    }
}

impl<S: SocketMethods> OutgoingBody<S> for BoxBody<S> {
    type Error = Report<rivio::Error>;

    fn content_length(&self) -> Option<u64> {
        self.inner.content_length()
    }

    fn trailers(&self) -> Option<OwnedHeaders> {
        self.inner.trailers()
    }

    #[inline]
    fn is_inline_safe(&self) -> bool {
        self.inner.is_inline_safe()
    }

    fn write_to(
        self,
        writer: &mut BodyWriter<'_, S>,
    ) -> impl Future<Output = Result<(), Self::Error>> {
        self.inner.write_to_dyn(writer)
    }
}

impl<S: SocketMethods> fmt::Debug for BoxBody<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoxBody")
            .field("content_length", &self.inner.content_length())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::body::outgoing::{Empty, Full, OutgoingBody};

    #[test_log::test]
    fn test_empty_body_content_length() {
        let body: BoxBody<rivio::net::TcpStream> = BoxBody::new(Empty);
        assert_eq!(
            OutgoingBody::content_length(&body),
            Some(0),
            "empty body must report zero length"
        );
    }

    #[test_log::test]
    fn test_full_body_content_length() {
        let body: BoxBody<rivio::net::TcpStream> = BoxBody::new(Full::from("hello"));
        assert_eq!(
            OutgoingBody::content_length(&body),
            Some(5),
            "full body must report byte length of content"
        );
    }

    #[test_log::test]
    fn test_empty_body_has_no_trailers() {
        let body: BoxBody<rivio::net::TcpStream> = BoxBody::new(Empty);
        assert!(
            OutgoingBody::trailers(&body).is_none(),
            "empty body must not have trailers"
        );
    }
}
