use std::{
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::{Stream, ready, stream::FusedStream};
use pin_project::pin_project;
use rivio_uring::{
    memory::provided_buffer::Group,
    op::{RecvMsgFlags, RecvMsgMultishotModifier, RecvMsgMultishotResult, using_group},
};

use crate::{
    Result,
    memory::io::{IoBuffer, IoMemory},
    net::socket::SocketMethods,
};

/// Wrapper around a socket or socket-like object that implement's [`Stream`].
///
/// This wrapper receives messages from the socket via [`SocketMethods::recvmsg_many`]
/// into [`IoBuffer`] objects. Since the underlying operation is a multishot operation,
/// this stream needs a [`Group`] to acquire new buffers from.
#[pin_project]
pub struct SocketRecvMsgManyStream<S>
where
    S: SocketMethods,
{
    socket: Option<S>,
    group: Group<IoMemory>,
    control_len: usize,
    #[pin]
    recv_stream: Option<S::RecvMsgManyStream<'static, IoMemory>>,
}

impl<S> SocketRecvMsgManyStream<S>
where
    S: SocketMethods,
{
    /// Creates a new socket stream.
    #[inline]
    pub fn new(socket: S, group: Group<IoMemory>, control_len: usize) -> Self {
        Self {
            socket: Some(socket),
            group,
            control_len,
            recv_stream: None,
        }
    }

    /// Returns a reference to the inner socket.
    ///
    /// # Panics
    ///
    /// This method panics if this stream is already done.
    #[inline]
    pub fn get_ref(&self) -> &S {
        self.socket.as_ref().expect("already terminated")
    }
}

impl<S> Stream for SocketRecvMsgManyStream<S>
where
    S: SocketMethods,
{
    type Item = Result<RecvMsgMultishotResult<S::Addr, IoBuffer>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        let socket = this
            .socket
            .as_mut()
            .expect("stream polled already completion");

        if this.recv_stream.is_none() {
            // SAFETY: The socket outlives the stream because both are stored in this struct.
            // The stream's lifetime parameter is purely phantom (the fd is erased to 'static
            // inside the concrete `recvmsg_many` implementation).
            this.recv_stream.set(Some(unsafe {
                std::mem::transmute(socket.recvmsg_many(
                    using_group(this.group),
                    *this.control_len,
                    RecvMsgFlags::default(),
                    RecvMsgMultishotModifier::default(),
                ))
            }));
        }
        let stream = this
            .recv_stream
            .as_mut()
            .as_pin_mut()
            .expect("recv_stream should be Some");

        let result = match ready!(stream.poll_next(cx)) {
            Some(Ok(buffer)) => {
                if !buffer.buffer_ref().as_ref().is_empty() {
                    return Poll::Ready(Some(Ok(buffer)));
                }
                None
            }
            result => result,
        };

        this.recv_stream.set(None);
        *this.socket = None;
        Poll::Ready(result)
    }
}

impl<S> FusedStream for SocketRecvMsgManyStream<S>
where
    S: SocketMethods,
{
    fn is_terminated(&self) -> bool {
        // socket is only unset when the stream is done
        self.socket.is_none()
    }
}

#[cfg(test)]
mod tests {
    use std::os::fd::AsRawFd;
    use std::{cell::Cell, rc::Rc};

    use bytes::Buf as _;
    use futures_util::StreamExt as _;
    use futures_util::stream::FusedStream as _;
    use rivio_uring::{
        NoSocketAddr,
        liburing::io_uring_recvmsg_out,
        op::{SocketDomain, SocketType},
        probe::UringOperation,
    };

    use crate::utils::tests::cqe_with_result;
    use crate::{executor::Executor, net::socket::Socket, utils::tests::make_executor};

    use super::SocketRecvMsgManyStream;

    /// Creates a mock socket using `NoSocketAddr` so that `RecvMsgMultishot` sets
    /// `msg_namelen = 0`, keeping the buffer layout simple (no name field in the chunk).
    async fn create_socket() -> Socket<NoSocketAddr> {
        Socket::create(SocketDomain::Inet, SocketType::STREAM, 0, 0)
            .await
            .expect("socket creation should succeed")
    }

    /// Writes a mock `io_uring_recvmsg_out` header followed by `payload` bytes into
    /// `ptr` and returns the total number of bytes written (header + payload).
    ///
    /// # Safety
    ///
    /// `ptr` must be valid for at least `size_of::<io_uring_recvmsg_out>() + payload.len()` bytes.
    #[allow(clippy::cast_possible_truncation)]
    unsafe fn write_recvmsg_out(ptr: *mut u8, payload: &[u8]) -> i32 {
        let header_size = std::mem::size_of::<io_uring_recvmsg_out>();
        let out = io_uring_recvmsg_out {
            namelen: 0,
            controllen: 0,
            payloadlen: payload.len() as u32,
            flags: 0,
        };
        // SAFETY: caller guarantees `ptr` is valid for `header_size + payload.len()` bytes
        unsafe {
            std::ptr::write(ptr.cast(), out);
            std::ptr::copy_nonoverlapping(payload.as_ptr(), ptr.add(header_size), payload.len());
        }
        i32::try_from(header_size + payload.len()).expect("buffer size exceeds i32::MAX")
    }

    #[test_log::test]
    fn test_new_is_not_terminated() {
        let executor = make_executor();
        executor
            .block_on(async {
                let socket = create_socket().await;
                let group = Executor::current()
                    .unwrap()
                    .provided_buffer_groups_mut()
                    .alloc_group(4096, 512);
                let stream = SocketRecvMsgManyStream::new(socket, group, 0);
                assert!(
                    !stream.is_terminated(),
                    "newly created SocketRecvMsgManyStream should not be terminated"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_get_ref_returns_socket() {
        let executor = make_executor();
        executor
            .block_on(async {
                let socket = create_socket().await;
                let fd = AsRawFd::as_raw_fd(&socket);
                let group = Executor::current()
                    .unwrap()
                    .provided_buffer_groups_mut()
                    .alloc_group(4096, 512);
                let stream = SocketRecvMsgManyStream::new(socket, group, 0);
                assert_eq!(
                    AsRawFd::as_raw_fd(stream.get_ref()),
                    fd,
                    "get_ref() should return a reference to the inner socket"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_yields_payload() {
        // A single CQE (without MORE flag) with a non-empty payload:
        // the stream should yield the payload, then terminate on the next poll.

        let executor = make_executor();

        // Share the group's buffer start pointer between the async block and the expect_sqe closure
        let buf_ptr: Rc<Cell<*mut u8>> = Rc::new(Cell::new(std::ptr::null_mut()));
        let buf_ptr_clone = buf_ptr.clone();

        executor.expect_op(UringOperation::Socket, rivio_uring::Cqe::ZEROED);
        // The RecvMsg SQE fires once; write mock header + payload into chunk 0
        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::RecvMsg {
                return None;
            }
            let ptr = buf_ptr_clone.get();
            if ptr.is_null() {
                return None;
            }
            // SAFETY: group buffer is at least header + 5 bytes large
            let total = unsafe { write_recvmsg_out(ptr, b"hello") };
            let mut cqe = cqe_with_result(total);
            cqe.flags.set_buffer_index(0);
            // No MORE flag: multishot op completes after this CQE
            Some(cqe)
        });

        executor
            .block_on(async {
                let socket = create_socket().await;
                let group = Executor::current()
                    .unwrap()
                    .provided_buffer_groups_mut()
                    .alloc_group(256, 64);
                group.mark_all_as_provided();
                buf_ptr.set(group.start().as_ptr().cast());

                let mut stream = std::pin::pin!(SocketRecvMsgManyStream::new(socket, group, 0));
                let item = stream
                    .as_mut()
                    .next()
                    .await
                    .expect("stream should yield Some after a non-empty recvmsg")
                    .expect("yielded item should be Ok");
                assert_eq!(
                    item.buffer_ref().remaining(),
                    5,
                    "payload should contain 5 bytes"
                );
                // After yielding, stream terminates on next poll (inner op has no MORE flag)
                let next = stream.as_mut().next().await;
                assert!(
                    next.is_none(),
                    "stream should terminate when inner op has no MORE flag"
                );
                assert!(
                    stream.is_terminated(),
                    "stream should be marked as terminated"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_terminates_on_empty_payload() {
        // A single CQE with a zero-length payload terminates the stream immediately.

        let executor = make_executor();

        let buf_ptr: Rc<Cell<*mut u8>> = Rc::new(Cell::new(std::ptr::null_mut()));
        let buf_ptr_clone = buf_ptr.clone();

        executor.expect_op(UringOperation::Socket, rivio_uring::Cqe::ZEROED);
        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::RecvMsg {
                return None;
            }
            let ptr = buf_ptr_clone.get();
            if ptr.is_null() {
                return None;
            }
            // Write header with 0-byte payload; stream should terminate immediately
            // SAFETY: group buffer is at least sizeof(io_uring_recvmsg_out) bytes large
            let total = unsafe { write_recvmsg_out(ptr, b"") };
            let mut cqe = cqe_with_result(total);
            cqe.flags.set_buffer_index(0);
            Some(cqe)
        });

        executor
            .block_on(async {
                let socket = create_socket().await;
                let group = Executor::current()
                    .unwrap()
                    .provided_buffer_groups_mut()
                    .alloc_group(256, 64);
                group.mark_all_as_provided();
                buf_ptr.set(group.start().as_ptr().cast());

                let mut stream = std::pin::pin!(SocketRecvMsgManyStream::new(socket, group, 0));
                let item = stream.as_mut().next().await;
                assert!(
                    item.is_none(),
                    "stream should terminate immediately when recvmsg returns empty payload"
                );
                assert!(
                    stream.is_terminated(),
                    "stream should be marked as terminated after empty payload"
                );
            })
            .expect("block_on should succeed");
    }
}
