//! Single-buffer body sent in one operation.

use std::fmt;

use rivio::net::socket::SocketMethods;
use rivio::uring::op::{IntoSendKind, ResumableSendKind, SendFlags, SendKind};

use super::{BodyWriter, OutgoingBody};

/// A body sent as a single send operation.
///
/// Generic over any [`IntoSendKind`] type — the user chooses the send mechanism
/// at construction time. Use the [`From`] conversion to create a `Full`
/// from any [`IntoSendKind`] type:
///
/// ```
/// use rivio::memory::io::IoBuffer;
/// use rivio_http::body::outgoing::Full;
///
/// // From an IoBuffer (uses registered memory send):
/// let buf = IoBuffer::copy_from_slice(b"request body");
/// let body: Full<_> = buf.into();
///
/// // From a static byte slice:
/// let body: Full<_> = b"static payload".as_slice().into();
///
/// // From a String:
/// let body: Full<_> = String::from("hello").into();
/// ```
pub struct Full<K> {
    kind: K,
    len: u64,
}

impl<K: Clone> Clone for Full<K> {
    fn clone(&self) -> Self {
        Self {
            kind: self.kind.clone(),
            len: self.len,
        }
    }
}

impl<K> fmt::Debug for Full<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Full")
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

impl<K: SendKind, I: IntoSendKind<Kind = K>> From<I> for Full<K> {
    fn from(input: I) -> Self {
        let kind = input.into_send_kind();
        let len = kind.remaining() as u64;
        Self { kind, len }
    }
}

impl<S: SocketMethods, K: ResumableSendKind> OutgoingBody<S> for Full<K> {
    type Error = error_stack::Report<rivio::Error>;

    fn content_length(&self) -> Option<u64> {
        Some(self.len)
    }

    #[allow(clippy::inline_always)] // profiled hot path: called for every HTTP response body
    #[inline(always)]
    async fn write_to(
        self,
        writer: &mut BodyWriter<'_, S>,
    ) -> Result<(), error_stack::Report<rivio::Error>> {
        if self.len > 0 {
            // Full sends everything in one call — signal END_STREAM on the
            // DATA frame itself to avoid a separate empty end frame.
            #[cfg(feature = "http2")]
            {
                writer.end_stream = true;
            }
            writer.send(self.kind, SendFlags::empty()).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rivio::memory::io::IoBuffer;

    use super::*;

    use crate::tests::utils::TestSocket;

    fn content_length<B: OutgoingBody<TestSocket>>(body: &B) -> Option<u64> {
        body.content_length()
    }

    #[test_log::test]
    fn test_from_slice_content_length() {
        let body: Full<_> = b"hello".as_slice().into();
        assert_eq!(content_length(&body), Some(5));
    }

    #[test_log::test]
    fn test_from_io_buffer_content_length() {
        let buf = IoBuffer::copy_from_slice(b"test data");
        let body: Full<_> = buf.into();
        assert_eq!(content_length(&body), Some(9));
    }

    #[test_log::test]
    fn test_from_string() {
        let body: Full<_> = String::from("hello world").into();
        assert_eq!(content_length(&body), Some(11));
    }

    #[test_log::test]
    fn test_debug_shows_len() {
        let body: Full<_> = b"abc".as_slice().into();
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
        let body: Full<_> = IoBuffer::copy_from_slice(b"hello world").into();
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
        let body: Full<_> = buf.into();
        assert_eq!(content_length(&body), Some(0));
        body.write_to(&mut writer).await.unwrap();
        assert!(socket.sent().is_empty());
    }

    #[cfg(feature = "http1")]
    #[rivio::test(test = test_log::test)]
    async fn test_write_to_handles_partial_send() {
        let socket = TestSocket::new();
        // Simulate a kernel partial send: only 4 bytes accepted per send call.
        socket.set_send_limit(Some(4));
        let mut writer = BodyWriter::http1(&socket, false);
        let body: Full<_> = IoBuffer::copy_from_slice(b"hello world!").into();
        body.write_to(&mut writer).await.unwrap();

        // All 12 bytes must have been sent (possibly across multiple calls).
        let total_sent: Vec<u8> = socket.sent_bytes();
        assert_eq!(
            total_sent.as_slice(),
            b"hello world!",
            "all body bytes must be sent even when the kernel accepts partial writes"
        );
    }
}
