//! Zero-copy file serving via kernel splice.

use rivio::fs::IoDescriptor;
use rivio::net::socket::SocketMethods;

use super::{BodyWriter, OutgoingBody};

/// A body that transfers content directly from a file descriptor to the socket.
///
/// Uses `splice(fd → pipe → socket)` for zero-copy transfer. When kTLS
/// is active on the connection, the kernel encrypts transparently during
/// splice. Any type implementing [`IoDescriptor`] can be used as the source.
pub struct FileSend<F> {
    fd: F,
    offset: u64,
    len: u64,
}

impl<F> FileSend<F> {
    /// Creates a body that sends `len` bytes from `fd` starting at `offset`.
    pub fn new(fd: F, offset: u64, len: u64) -> Self {
        Self { fd, offset, len }
    }
}

impl<S: SocketMethods, F: IoDescriptor> OutgoingBody<S> for FileSend<F> {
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
            writer.sendfile(&self.fd, self.offset, self.len).await?;
        }
        Ok(())
    }
}
