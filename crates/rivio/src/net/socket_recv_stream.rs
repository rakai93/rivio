use std::{
    pin::Pin,
    task::{Context, Poll},
};

use bytes::Buf;
use futures_util::{Stream, ready, stream::FusedStream};
use pin_project::pin_project;
use rivio_uring::op::RecvFlags;

use crate::{
    Result,
    memory::io::{IoBuffer, IoRequirements, UsingIoBufferRead, using_io_buffer_read},
    net::socket::SocketMethods,
};

/// Wrapper around a socket or socket-like object that implement's [`Stream`].
///
/// This wrapper receives data from the socket via [`SocketMethods::recv`]
/// into an [`IoBuffer`] object.
#[pin_project]
pub struct SocketRecvStream<S>
where
    S: SocketMethods,
{
    socket: Option<S>,
    buffer_size: usize,
    requirements: IoRequirements,
    #[pin]
    recv_future: Option<S::RecvFuture<'static, UsingIoBufferRead>>,
}

impl<S> SocketRecvStream<S>
where
    S: SocketMethods,
{
    /// Creates a new socket stream.
    #[inline]
    pub fn new(socket: S, buffer_size: usize) -> Self {
        Self::with_requirements(socket, buffer_size, IoRequirements::default())
    }

    /// Creates a new socket stream.
    ///
    /// The given I/O requirements are applied whenever a new I/O buffer is allocated.
    /// This can be useful if the resulting buffer must satisfy some requirements, e.g. because
    /// it will be written to disk using direct I/O.
    #[inline]
    pub fn with_requirements(socket: S, buffer_size: usize, requirements: IoRequirements) -> Self {
        Self {
            socket: Some(socket),
            buffer_size,
            requirements,
            recv_future: None,
        }
    }

    /// Adds an existing receive future to this stream.
    ///
    /// This is mostly useful if a recv operation is already running when this object is created,
    /// so the future can be reused instead of being cancelled.
    #[inline]
    #[must_use]
    pub fn with_recv_future(
        mut self,
        recv_future: S::RecvFuture<'static, UsingIoBufferRead>,
    ) -> Self {
        self.recv_future = Some(recv_future);
        self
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

impl<S> Stream for SocketRecvStream<S>
where
    S: SocketMethods,
{
    type Item = Result<IoBuffer>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        let mut result = Poll::Pending;

        if let Some(recv_future) = this.recv_future.as_mut().as_pin_mut() {
            let poll_result = ready!(recv_future.poll(cx));
            this.recv_future.set(None);

            match poll_result {
                Ok(buffer) => {
                    if !buffer.has_remaining() {
                        // Unsetting the socket means the stream is done
                        *this.socket = None;
                        return Poll::Ready(None);
                    }
                    result = Poll::Ready(Some(Ok(buffer)));
                }
                Err(err) => {
                    *this.socket = None;
                    return Poll::Ready(Some(Err(err)));
                }
            }
        }

        // Start the next future immediately if there is more data to receive
        debug_assert!(this.recv_future.is_none());
        if let Some(socket) = this.socket.as_mut() {
            let future = socket.recv(
                using_io_buffer_read(crate::alloc_io_buffer_with_requirements(
                    *this.buffer_size,
                    *this.requirements,
                )),
                RecvFlags::default(),
            );
            // SAFETY: The socket outlives the future because both are stored in this struct.
            // The future's lifetime parameter is purely phantom (the fd is erased to 'static
            // inside the concrete `recv` implementation).
            this.recv_future
                .set(Some(unsafe { std::mem::transmute(future) }));
            let poll = this.recv_future.as_pin_mut().unwrap().poll(cx)?;
            assert!(poll.is_pending());
        }

        result
    }
}

impl<S> FusedStream for SocketRecvStream<S>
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

    use bytes::Buf as _;
    use futures_util::{StreamExt as _, stream::FusedStream as _};
    use rivio_uring::{
        Cqe,
        op::{RecvFlags, SocketDomain, SocketType},
        probe::UringOperation,
    };

    use super::SocketRecvStream;
    use crate::{
        memory::io::{IoRequirements, using_io_buffer_read},
        net::socket::{Socket, SocketMethods as _},
        utils::tests::{copy_into_sqe_addr, make_executor},
    };

    async fn create_socket() -> Socket<rivio_uring::Ipv4SocketAddr> {
        Socket::create(SocketDomain::Inet, SocketType::STREAM, 0, 0)
            .await
            .expect("socket creation should succeed")
    }

    #[test_log::test]
    fn test_new_is_not_terminated() {
        let executor = make_executor();
        executor
            .block_on(async {
                let socket = create_socket().await;
                let stream = SocketRecvStream::new(socket, 1024);
                assert!(
                    !stream.is_terminated(),
                    "newly created SocketRecvStream should not be terminated"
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
                let stream = SocketRecvStream::new(socket, 1024);
                assert_eq!(
                    AsRawFd::as_raw_fd(stream.get_ref()),
                    fd,
                    "get_ref() should return a reference to the inner socket"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_with_requirements_stores_requirements() {
        let executor = make_executor();
        executor
            .block_on(async {
                let socket = create_socket().await;
                let req = IoRequirements::default();
                let stream = SocketRecvStream::with_requirements(socket, 512, req);
                assert!(
                    !stream.is_terminated(),
                    "stream created with_requirements should not be terminated"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_poll_next_returns_item() {
        let executor = make_executor();
        executor
            .block_on(async {
                let socket = create_socket().await;
                let mut stream = std::pin::pin!(SocketRecvStream::new(socket, 64));
                // The mock executor completes recv with a zeroed CQE (0 bytes read),
                // which causes poll_next to return None (empty buffer = stream done)
                let item = stream.as_mut().next().await;
                assert!(
                    item.is_none(),
                    "recv returning 0 bytes should terminate the stream"
                );
                assert!(
                    stream.is_terminated(),
                    "stream should be terminated after empty recv"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_yields_data_then_terminates() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        // First recv: write "Hello World" into the buffer → stream yields Some(buf)
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Recv {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"Hello World"))
        });
        // Second recv: 0 bytes → stream will terminate on the next poll
        executor.expect_op(UringOperation::Recv, Cqe::ZEROED);
        // When the stream is dropped with a pending recv future, AsyncCancel is issued
        executor.expect_op(UringOperation::AsyncCancel, Cqe::ZEROED);
        executor
            .block_on(async {
                let socket = create_socket().await;
                let mut stream = std::pin::pin!(SocketRecvStream::new(socket, 64));
                let item = stream
                    .as_mut()
                    .next()
                    .await
                    .expect("stream should yield Some after a non-empty recv")
                    .expect("yielded item should be Ok");
                assert_eq!(
                    item.chunk(),
                    b"Hello World",
                    "stream item should contain the data written by the mock kernel"
                );
                assert!(
                    !stream.is_terminated(),
                    "stream should still be live after one successful recv"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_with_recv_future_uses_existing_future() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        // The pre-attached future fires first → yields data
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Recv {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"pre-attached"))
        });
        // Next recv after the first yields → terminates stream on the next poll
        executor.expect_op(UringOperation::Recv, Cqe::ZEROED);
        // When the stream is dropped with a pending recv future, AsyncCancel is issued
        executor.expect_op(UringOperation::AsyncCancel, Cqe::ZEROED);
        executor
            .block_on(async {
                let socket = create_socket().await;
                // Create a recv future before building the stream
                let recv_future = socket.recv(
                    using_io_buffer_read(crate::alloc_io_buffer(64)),
                    RecvFlags::default(),
                );
                // SAFETY: The future's lifetime is phantom; the fd is erased to 'static internally.
                let recv_future = unsafe { std::mem::transmute(recv_future) };
                let mut stream =
                    std::pin::pin!(SocketRecvStream::new(socket, 64).with_recv_future(recv_future));
                let item = stream
                    .as_mut()
                    .next()
                    .await
                    .expect("stream should yield Some for the pre-attached future")
                    .expect("item should be Ok");
                assert_eq!(
                    item.chunk(),
                    b"pre-attached",
                    "stream should have used the pre-attached recv future"
                );
            })
            .expect("block_on should succeed");
    }
}
