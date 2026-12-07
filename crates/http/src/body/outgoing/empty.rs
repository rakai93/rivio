//! Empty body implementation.

use std::convert::Infallible;

use rivio::net::socket::SocketMethods;

use super::{BodyWriter, OutgoingBody};

/// An empty body (no content). Used for GET, HEAD, DELETE requests.
#[derive(Debug, Clone, Copy)]
pub struct Empty;

impl<S: SocketMethods> OutgoingBody<S> for Empty {
    type Error = Infallible;

    fn content_length(&self) -> Option<u64> {
        Some(0)
    }

    fn write_to(
        self,
        _writer: &mut BodyWriter<'_, S>,
    ) -> impl Future<Output = Result<(), Infallible>> {
        std::future::ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "http1")]
    use crate::tests::utils::TestSocket;

    #[test_log::test]
    fn test_content_length_is_zero() {
        assert_eq!(
            <Empty as OutgoingBody<crate::tests::utils::TestSocket>>::content_length(&Empty),
            Some(0)
        );
    }

    #[cfg(feature = "http1")]
    #[rivio::test(test = test_log::test)]
    async fn test_write_to_sends_nothing() {
        let socket = TestSocket::new();
        let mut writer = BodyWriter::http1(&socket, false);
        Empty.write_to(&mut writer).await.unwrap();
        assert!(socket.sent().is_empty());
    }
}
