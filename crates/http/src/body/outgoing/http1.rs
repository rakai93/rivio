use std::ptr;

use bytes::BufMut;
use rivio::memory::io::IoBuffer;
use rivio::net::socket::SocketMethods;
use rivio::uring::op::SendFlags;

use crate::headers::OwnedHeaders;

/// HTTP/1.1 body writer mode data.
///
/// Holds a reference to the socket and whether chunked transfer-encoding
/// is active.
pub(crate) struct Http1Mode<'conn, S> {
    pub(super) socket: &'conn S,
    pub(super) chunked: bool,
}

/// Sends the terminal chunk and optional trailers, completing a chunked body.
///
/// The terminal chunk is `0\r\n` preceded by `\r\n` (closing the previous
/// chunk's data) if any data was previously sent. Optional trailer headers
/// follow the terminal chunk, terminated by a final `\r\n`.
pub(super) async fn finish_chunked<S: SocketMethods>(
    socket: &S,
    has_sent: bool,
    trailers: Option<&OwnedHeaders>,
) -> rivio::Result<()> {
    // Terminal chunk: "\r\n0\r\n" (with leading CRLF to close previous chunk)
    // or "0\r\n" if nothing was sent yet.
    let terminal: &[u8] = if has_sent { b"\r\n0\r\n" } else { b"0\r\n" };

    if let Some(headers) = trailers.filter(|h| !h.is_empty()) {
        // terminal + trailers + final CRLF
        let trailer_size: usize = headers
            .iter()
            .map(|(k, v)| k.len() + 2 + v.len() + 2)
            .sum::<usize>()
            + 2; // final \r\n

        let total = terminal.len() + trailer_size;
        let mut buf = rivio::alloc_io_buffer(total);
        buf.put_slice(terminal);
        for (name, value) in headers.iter() {
            let hdr_len = name.len() + 2 + value.len() + 2;
            // SAFETY: total capacity accounts for all headers; each iteration
            // writes exactly `hdr_len` bytes within remaining space.
            unsafe {
                let dst = buf.chunk_mut().as_mut_ptr();
                let name_bytes = name.as_bytes();
                ptr::copy_nonoverlapping(name_bytes.as_ptr(), dst, name_bytes.len());
                ptr::copy_nonoverlapping(b": ".as_ptr(), dst.add(name_bytes.len()), 2);
                ptr::copy_nonoverlapping(
                    value.as_ptr(),
                    dst.add(name_bytes.len() + 2),
                    value.len(),
                );
                let crlf_off = name_bytes.len() + 2 + value.len();
                ptr::copy_nonoverlapping(b"\r\n".as_ptr(), dst.add(crlf_off), 2);
                buf.advance_mut(hdr_len);
            }
        }
        buf.put_slice(b"\r\n");
        socket.send(buf, SendFlags::empty()).await?;
    } else {
        // terminal + final CRLF (no trailers)
        let total = terminal.len() + 2;
        let mut buf = rivio::alloc_io_buffer(total);
        buf.put_slice(terminal);
        buf.put_slice(b"\r\n");
        socket.send(buf, SendFlags::empty()).await?;
    }

    Ok(())
}

/// Zero-copy file transfer via splice.
///
/// Transfers data directly from page cache to socket via
/// `splice(file -> pipe -> socket)`. When kTLS is active on the
/// connection, the kernel encrypts transparently during splice.
pub(super) async fn sendfile<S: SocketMethods>(
    socket: &S,
    src: &impl rivio::fs::IoDescriptor,
    offset: u64,
    len: u64,
) -> rivio::Result<u64> {
    rivio::zerocopy::sendfile(src, socket, offset, len).await
}

const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

/// Writes the lowercase hex representation of `n` into `buf`.
/// Returns the number of bytes written.
fn write_hex(mut n: usize, buf: &mut [u8; 16]) -> usize {
    if n == 0 {
        buf[0] = b'0';
        return 1;
    }

    let mut pos = 0;
    while n > 0 {
        buf[pos] = HEX_DIGITS[n & 0xF];
        pos += 1;
        n >>= 4;
    }
    buf[..pos].reverse();
    pos
}

/// Builds the chunk size header for the first chunk: `<hex-size>\r\n`.
pub(super) fn chunk_header_first(size: usize) -> IoBuffer {
    let mut hex_buf = [0u8; 16];
    let hex_len = write_hex(size, &mut hex_buf);

    let total = hex_len + 2;
    let mut buf = rivio::alloc_io_buffer(total);
    // SAFETY: buffer was allocated with exactly `total` capacity.
    unsafe {
        let dst = buf.chunk_mut().as_mut_ptr();
        ptr::copy_nonoverlapping(hex_buf.as_ptr(), dst, hex_len);
        ptr::copy_nonoverlapping(b"\r\n".as_ptr(), dst.add(hex_len), 2);
        buf.advance_mut(total);
    }
    buf
}

/// Builds a joined framing buffer for subsequent chunks: `\r\n<hex-size>\r\n`.
///
/// The trailing CRLF from the previous chunk is joined with the size line
/// for the current chunk into one small buffer, reducing send count.
pub(super) fn chunk_header_continuation(size: usize) -> IoBuffer {
    let mut hex_buf = [0u8; 16];
    let hex_len = write_hex(size, &mut hex_buf);

    let total = 2 + hex_len + 2;
    let mut buf = rivio::alloc_io_buffer(total);
    // SAFETY: buffer was allocated with exactly `total` capacity.
    unsafe {
        let dst = buf.chunk_mut().as_mut_ptr();
        ptr::copy_nonoverlapping(b"\r\n".as_ptr(), dst, 2);
        ptr::copy_nonoverlapping(hex_buf.as_ptr(), dst.add(2), hex_len);
        ptr::copy_nonoverlapping(b"\r\n".as_ptr(), dst.add(2 + hex_len), 2);
        buf.advance_mut(total);
    }
    buf
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_write_hex_zero() {
        let mut buf = [0u8; 16];
        let len = write_hex(0, &mut buf);
        assert_eq!(&buf[..len], b"0");
    }

    #[test_log::test]
    fn test_write_hex_small() {
        let mut buf = [0u8; 16];
        let len = write_hex(5, &mut buf);
        assert_eq!(&buf[..len], b"5");
    }

    #[test_log::test]
    fn test_write_hex_multi_digit() {
        let mut buf = [0u8; 16];
        let len = write_hex(255, &mut buf);
        assert_eq!(&buf[..len], b"ff");
    }

    #[test_log::test]
    fn test_write_hex_large() {
        let mut buf = [0u8; 16];
        let len = write_hex(0xDEAD_BEEF, &mut buf);
        assert_eq!(&buf[..len], b"deadbeef");
    }

    #[rivio::test(test = test_log::test)]
    async fn test_chunk_header_first() {
        let buf = chunk_header_first(5);
        assert_eq!(buf.as_ref(), b"5\r\n");
    }

    #[rivio::test(test = test_log::test)]
    async fn test_chunk_header_first_hex() {
        let buf = chunk_header_first(255);
        assert_eq!(buf.as_ref(), b"ff\r\n");
    }

    #[rivio::test(test = test_log::test)]
    async fn test_chunk_header_continuation() {
        let buf = chunk_header_continuation(10);
        assert_eq!(buf.as_ref(), b"\r\na\r\n");
    }
}
