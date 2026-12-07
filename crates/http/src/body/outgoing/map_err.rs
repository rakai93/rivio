//! Error-mapping body wrapper.

use rivio::net::socket::SocketMethods;

use crate::headers::OwnedHeaders;

use super::{BodyWriter, OutgoingBody};

/// A body wrapper that maps the error type using a closure.
///
/// Created via [`OutgoingBody::map_err`].
pub struct MapErr<B, F> {
    body: B,
    f: F,
}

impl<B, F> MapErr<B, F> {
    pub(crate) fn new(body: B, f: F) -> Self {
        Self { body, f }
    }
}

impl<S: SocketMethods, B, F, E> OutgoingBody<S> for MapErr<B, F>
where
    B: OutgoingBody<S>,
    F: FnOnce(B::Error) -> E,
{
    type Error = E;

    fn content_length(&self) -> Option<u64> {
        self.body.content_length()
    }

    async fn write_to(self, writer: &mut BodyWriter<'_, S>) -> Result<(), E> {
        self.body.write_to(writer).await.map_err(self.f)
    }

    fn trailers(&self) -> Option<OwnedHeaders> {
        self.body.trailers()
    }
}
