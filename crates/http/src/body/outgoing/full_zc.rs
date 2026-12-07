//! Single-buffer body sent in one zero-copy operation.

use std::fmt;

use rivio::net::socket::SocketMethods;
use rivio::uring::op::{IntoSendZcKind, ResumableSendZcKind, SendFlags, SendZcKind};

use super::{BodyWriter, OutgoingBody};

/// A body sent as a single zero-copy send operation.
///
/// Generic over any [`IntoSendZcKind`] type — the user chooses the send mechanism
/// at construction time. Use the [`From`] conversion to create a `FullZc`
/// from any [`IntoSendZcKind`] type:
///
/// ```
/// use rivio::memory::io::IoBuffer;
/// use rivio::uring::op::using_buf;
/// use rivio_http::body::outgoing::FullZc;
///
/// // From an IoBuffer:
/// let buf = IoBuffer::copy_from_slice(b"request body");
/// let body: FullZc<_> = using_buf(buf).into();
///
/// // From a static byte slice:
/// let body: FullZc<_> = b"static payload".as_slice().into();
///
/// // From a String:
/// let body: FullZc<_> = String::from("hello").into();
/// ```
///
/// # kTLS incompatibility
///
/// `FullZc` does **not** work on sockets with kTLS enabled. The kernel cannot
/// perform zero-copy send when it needs to encrypt data in-flight, and returns
/// `EOPNOTSUPP` on the first CQE. Attempting to use `FullZc` on a kTLS socket
/// (e.g. via HTTPS) will result in an I/O error. Use [`Full`](super::Full)
/// instead for TLS connections.
pub struct FullZc<K> {
    kind: K,
    len: u64,
}

impl<K> fmt::Debug for FullZc<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FullZc")
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

impl<K: SendZcKind, I: IntoSendZcKind<Kind = K>> From<I> for FullZc<K> {
    fn from(input: I) -> Self {
        let kind = input.into_send_zc_kind();
        let len = kind.remaining() as u64;
        Self { kind, len }
    }
}

impl<S: SocketMethods, K: ResumableSendZcKind> OutgoingBody<S> for FullZc<K> {
    type Error = error_stack::Report<rivio::Error>;

    fn content_length(&self) -> Option<u64> {
        Some(self.len)
    }

    #[inline]
    fn is_inline_safe(&self) -> bool {
        false
    }

    async fn write_to(
        self,
        writer: &mut BodyWriter<'_, S>,
    ) -> Result<(), error_stack::Report<rivio::Error>> {
        if self.len > 0 {
            writer.send_zc(self.kind, SendFlags::empty()).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rivio::memory::io::IoBuffer;
    use rivio::uring::op::using_buf;

    use super::*;

    use crate::tests::utils::TestSocket;

    fn content_length<B: OutgoingBody<TestSocket>>(body: &B) -> Option<u64> {
        body.content_length()
    }

    #[test_log::test]
    fn test_from_slice_content_length() {
        let body: FullZc<_> = b"hello".as_slice().into();
        assert_eq!(content_length(&body), Some(5));
    }

    #[test_log::test]
    fn test_from_io_buffer_content_length() {
        let buf = IoBuffer::copy_from_slice(b"test data");
        let body: FullZc<_> = using_buf(buf).into();
        assert_eq!(content_length(&body), Some(9));
    }

    #[test_log::test]
    fn test_from_string() {
        let body: FullZc<_> = String::from("hello world").into();
        assert_eq!(content_length(&body), Some(11));
    }

    #[test_log::test]
    fn test_debug_shows_len() {
        let body: FullZc<_> = b"abc".as_slice().into();
        let debug = format!("{body:?}");
        assert!(
            debug.contains("len: 3"),
            "debug should show len, got: {debug}"
        );
    }

    #[cfg(feature = "http1")]
    #[rivio::test(test = test_log::test)]
    async fn test_write_to_sends_data() {
        let socket = TestSocket::new();
        let mut writer = BodyWriter::http1(&socket, false);
        let body: FullZc<_> = using_buf(IoBuffer::copy_from_slice(b"hello world")).into();
        body.write_to(&mut writer).await.unwrap();

        let sent = socket.sent();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, b"hello world");
    }

    #[cfg(feature = "http1")]
    #[rivio::test(test = test_log::test)]
    async fn test_write_to_zero_length_sends_nothing() {
        let socket = TestSocket::new();
        let mut writer = BodyWriter::http1(&socket, false);
        let buf = rivio::alloc_io_buffer(8);
        let body: FullZc<_> = using_buf(buf).into();
        assert_eq!(content_length(&body), Some(0));
        body.write_to(&mut writer).await.unwrap();
        assert!(socket.sent().is_empty());
    }
}
