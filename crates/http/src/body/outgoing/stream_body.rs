//! Streaming body sent as a sequence of data chunks.
//!
//! Each stream item is sent zero-copy via its [`IntoSendKind`] mechanism.
//! The [`BodyWriter`] handles protocol-specific framing — chunked TE for
//! HTTP/1.1, DATA frames for HTTP/2.

use std::fmt;

use error_stack::Report;
use futures_util::{Stream, StreamExt};
use rivio::net::socket::SocketMethods;
use rivio::uring::op::{IntoSendKind, ResumableSendKind, SendFlags};

use super::{BodyWriter, OutgoingBody};

/// A streaming body of unknown length.
///
/// Each item from the wrapped [`Stream`] is sent zero-copy via its
/// [`IntoSendKind`] implementation. The content length is unknown, so the
/// connection layer uses chunked transfer-encoding (HTTP/1.1) or unframed
/// DATA frames (HTTP/2). Protocol framing is handled by [`BodyWriter`].
///
/// The stream yields items implementing both [`Buf`] (to determine chunk
/// size) and [`IntoSendKind`] (to control the send mechanism).
pub struct StreamBody<S> {
    stream: S,
}

impl<S> fmt::Debug for StreamBody<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamBody").finish_non_exhaustive()
    }
}

impl<S> StreamBody<S> {
    /// Creates a new streaming body from a [`Stream`] of byte buffers.
    ///
    /// Each yielded item will be sent via the connection's body writer,
    /// which applies protocol-appropriate framing.
    pub fn new(stream: S) -> Self {
        Self { stream }
    }
}

impl<Sock, S, K, E> OutgoingBody<Sock> for StreamBody<S>
where
    Sock: SocketMethods,
    S: Stream<Item = Result<K, E>> + Unpin,
    K: IntoSendKind + 'static,
    K::Kind: ResumableSendKind,
    E: Into<Report<rivio::Error>>,
{
    type Error = Report<rivio::Error>;

    fn content_length(&self) -> Option<u64> {
        None
    }

    async fn write_to(
        mut self,
        writer: &mut BodyWriter<'_, Sock>,
    ) -> Result<(), Report<rivio::Error>> {
        while let Some(result) = self.stream.next().await {
            let item = result.map_err(Into::into)?;
            writer.send(item, SendFlags::MORE).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rivio::memory::io::IoBuffer;
    #[cfg(feature = "http1")]
    use rivio::uring::op::SendFlags;

    use super::*;

    #[cfg(feature = "http1")]
    use crate::tests::utils::TestSocket;

    #[cfg(feature = "http1")]
    fn assert_flags(actual: SendFlags, expected: SendFlags) {
        assert_eq!(
            actual.bits(),
            expected.bits(),
            "expected flags {expected:?}, got {actual:?}"
        );
    }

    #[test_log::test]
    fn test_content_length_is_none() {
        let stream = futures_util::stream::empty::<Result<IoBuffer, Report<rivio::Error>>>();
        let body = StreamBody::new(stream);
        assert_eq!(
            <StreamBody<_> as OutgoingBody<TestSocket>>::content_length(&body),
            None
        );
    }

    #[test_log::test]
    fn test_debug_format() {
        let stream = futures_util::stream::empty::<Result<IoBuffer, Report<rivio::Error>>>();
        let body = StreamBody::new(stream);
        let debug = format!("{body:?}");
        assert!(
            debug.contains("StreamBody"),
            "debug should show type name, got: {debug}"
        );
    }

    #[cfg(feature = "http1")]
    #[rivio::test(test = test_log::test)]
    async fn test_write_to_empty_stream() {
        let socket = TestSocket::new();
        let mut writer = BodyWriter::http1(&socket, true);
        let stream = futures_util::stream::empty::<Result<IoBuffer, Report<rivio::Error>>>();
        StreamBody::new(stream).write_to(&mut writer).await.unwrap();
        writer.finish(None).await.unwrap();

        let sent = socket.sent();
        // Empty stream: just the chunked terminator "0\r\n\r\n"
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, b"0\r\n\r\n");
        assert_flags(sent[0].1, SendFlags::empty());
    }

    #[cfg(feature = "http1")]
    #[rivio::test(test = test_log::test)]
    async fn test_write_to_single_chunk() {
        let socket = TestSocket::new();
        let mut writer = BodyWriter::http1(&socket, true);
        let chunks: Vec<Result<IoBuffer, Report<rivio::Error>>> =
            vec![Ok(IoBuffer::copy_from_slice(b"hello"))];
        StreamBody::new(futures_util::stream::iter(chunks))
            .write_to(&mut writer)
            .await
            .unwrap();
        writer.finish(None).await.unwrap();

        let sent = socket.sent();
        // chunk header "5\r\n" + data "hello" + terminator "\r\n0\r\n\r\n"
        assert_eq!(sent.len(), 3);
        assert_eq!(sent[0].0, b"5\r\n");
        assert_flags(sent[0].1, SendFlags::MORE);
        assert_eq!(sent[1].0, b"hello");
        assert_flags(sent[1].1, SendFlags::MORE);
        assert_eq!(sent[2].0, b"\r\n0\r\n\r\n");
        assert_flags(sent[2].1, SendFlags::empty());
    }

    #[cfg(feature = "http1")]
    #[rivio::test(test = test_log::test)]
    async fn test_write_to_multiple_chunks() {
        let socket = TestSocket::new();
        let mut writer = BodyWriter::http1(&socket, true);
        let chunks: Vec<Result<IoBuffer, Report<rivio::Error>>> = vec![
            Ok(IoBuffer::copy_from_slice(b"foo")),
            Ok(IoBuffer::copy_from_slice(b"bar!")),
        ];
        StreamBody::new(futures_util::stream::iter(chunks))
            .write_to(&mut writer)
            .await
            .unwrap();
        writer.finish(None).await.unwrap();

        let wire = socket.sent_bytes();
        assert_eq!(wire, b"3\r\nfoo\r\n4\r\nbar!\r\n0\r\n\r\n");
    }
}
