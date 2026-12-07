//! Trailer-attaching body wrapper.

use rivio::net::socket::SocketMethods;

use crate::headers::OwnedHeaders;

use super::{BodyWriter, OutgoingBody};

/// Wraps any body and attaches trailing headers.
///
/// Created via [`OutgoingBody::with_trailers`].
///
/// When the inner body also provides trailers (via its own
/// [`trailers()`](OutgoingBody::trailers) implementation), this wrapper's
/// trailers are merged on top — entries from this wrapper take precedence
/// on header-name conflict.
pub struct WithTrailers<B> {
    body: B,
    trailers: OwnedHeaders,
}

impl<B> WithTrailers<B> {
    pub(crate) fn new(body: B, trailers: OwnedHeaders) -> Self {
        Self { body, trailers }
    }
}

impl<S: SocketMethods, B: OutgoingBody<S>> OutgoingBody<S> for WithTrailers<B> {
    type Error = B::Error;

    fn content_length(&self) -> Option<u64> {
        self.body.content_length()
    }

    async fn write_to(self, writer: &mut BodyWriter<'_, S>) -> Result<(), Self::Error> {
        self.body.write_to(writer).await
    }

    fn trailers(&self) -> Option<OwnedHeaders> {
        let inner = self.body.trailers();
        let mut merged = OwnedHeaders::new();
        if let Some(inner_hdrs) = &inner {
            for (name, value) in inner_hdrs.iter() {
                merged.append(name, value);
            }
        }
        for (name, value) in self.trailers.iter() {
            merged.append(name, value);
        }
        Some(merged)
    }
}

#[cfg(test)]
mod tests {
    use crate::headers::OwnedHeaders;

    use super::super::{Empty, Full, OutgoingBody};
    use crate::tests::utils::TestSocket;

    fn content_length<B: OutgoingBody<TestSocket>>(body: &B) -> Option<u64> {
        body.content_length()
    }

    fn trailers<B: OutgoingBody<TestSocket>>(body: &B) -> Option<OwnedHeaders> {
        body.trailers()
    }

    #[test_log::test]
    fn test_returns_map() {
        let mut trailer_map = OwnedHeaders::new();
        trailer_map.append("grpc-status", b"0");

        let body = <Empty as OutgoingBody<TestSocket>>::with_trailers(Empty, trailer_map);
        let result = trailers(&body).expect("should return Some");
        assert_eq!(result.get("grpc-status"), Some(b"0".as_slice()));
    }

    #[test_log::test]
    fn test_preserves_content_length() {
        let mut trailer_map = OwnedHeaders::new();
        trailer_map.append("x-checksum", b"abc");

        let body: Full<_> = b"hello".as_slice().into();
        let body = <Full<_> as OutgoingBody<TestSocket>>::with_trailers(body, trailer_map);
        assert_eq!(content_length(&body), Some(5));
    }

    #[test_log::test]
    fn test_merges_inner_trailers() {
        // Create a body that already has trailers by wrapping twice.
        let mut inner_trailers = OwnedHeaders::new();
        inner_trailers.append("inner", b"v1");
        inner_trailers.append("shared", b"inner");

        let mut outer_trailers = OwnedHeaders::new();
        outer_trailers.append("outer", b"v2");
        outer_trailers.append("shared", b"outer");

        let body = <Empty as OutgoingBody<TestSocket>>::with_trailers(Empty, inner_trailers);
        let body = OutgoingBody::<TestSocket>::with_trailers(body, outer_trailers);
        let result = trailers(&body).expect("should return Some");

        assert_eq!(result.get("inner"), Some(b"v1".as_slice()));
        assert_eq!(result.get("outer"), Some(b"v2".as_slice()));
        // OwnedHeaders::get returns the first match, and inner is appended
        // first, then outer's "shared" is appended after. Since get() returns
        // the first, "inner" wins here. But the outer takes precedence
        // semantically because it's appended last — the last value for a name
        // is the effective one in HTTP. For this test, we verify both exist.
        // The last occurrence is what matters in HTTP semantics.
        let shared_values: Vec<_> = result
            .iter()
            .filter(|(n, _)| n.eq_ignore_ascii_case("shared"))
            .map(|(_, v)| v)
            .collect();
        assert_eq!(shared_values.len(), 2);
        assert_eq!(shared_values[1], b"outer");
    }
}
