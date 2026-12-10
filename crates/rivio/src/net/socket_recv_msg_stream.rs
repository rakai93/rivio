use std::{
    pin::Pin,
    task::{Context, Poll},
};

use bytes::Buf;
use futures_util::{Stream, ready, stream::FusedStream};
use pin_project::pin_project;
use rivio_uring::{
    NoSocketAddr,
    op::{RecvMsgFlags, RecvMsgResult, UsingBufMutIovec, using_buf_mut},
};

use crate::{
    Result,
    memory::io::{IoBuffer, IoRequirements},
    net::socket::SocketMethods,
};

/// Wrapper around a socket or socket-like object that implement's [`Stream`].
///
/// This wrapper receives messages from the socket via [`SocketMethods::recvmsg`]
/// into an [`IoBuffer`] object.
#[pin_project]
pub struct SocketRecvMsgStream<S>
where
    S: SocketMethods,
{
    socket: Option<S>,
    buffer_size: usize,
    requirements: IoRequirements,
    #[pin]
    recv_future: Option<S::RecvMsgFuture<'static, UsingBufMutIovec<IoBuffer>>>,
}

impl<S> SocketRecvMsgStream<S>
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
        recv_future: S::RecvMsgFuture<'static, UsingBufMutIovec<IoBuffer>>,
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

impl<S: SocketMethods> rivio_uring::fd::AsFd for SocketRecvMsgStream<S> {
    /// Returns the [`Fd`](rivio_uring::fd::Fd) token of the underlying socket.
    ///
    /// # Panics
    ///
    /// Panics if this stream is already done.
    #[inline]
    fn as_fd(&self) -> rivio_uring::fd::Fd<'_> {
        self.get_ref().as_fd()
    }
}

impl<S> Stream for SocketRecvMsgStream<S>
where
    S: SocketMethods,
{
    type Item = Result<RecvMsgResult<NoSocketAddr, IoBuffer>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        let mut poll = Poll::Pending;

        if let Some(recv_future) = this.recv_future.as_mut().as_pin_mut() {
            let result = ready!(recv_future.poll(cx));
            this.recv_future.set(None);
            let msg = result?;

            if !msg.buffer_ref().has_remaining() && !msg.has_cmsgs() {
                // Unsetting the socket means the stream is done
                *this.socket = None;
                return Poll::Ready(None);
            }

            poll = Poll::Ready(Some(Ok(msg)));
        }

        // Start the next future immediately if there is more data to receive
        debug_assert!(this.recv_future.is_none());
        if let Some(socket) = this.socket.as_mut() {
            let future = socket.recvmsg(
                using_buf_mut(crate::alloc_io_buffer_with_requirements(
                    *this.buffer_size,
                    *this.requirements,
                )),
                RecvMsgFlags::default(),
            );
            // SAFETY: The socket outlives the future because both are stored in this struct.
            // The future's lifetime parameter is purely phantom (the fd is erased to 'static
            // inside the concrete `recvmsg` implementation).
            this.recv_future
                .set(Some(unsafe { std::mem::transmute(future) }));
            let poll = this.recv_future.as_pin_mut().unwrap().poll(cx)?;
            assert!(poll.is_pending());
        }

        poll
    }
}

impl<S> FusedStream for SocketRecvMsgStream<S>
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
        Cqe, NoSocketAddr,
        op::{RecvMsgFlags, SocketDomain, SocketType, using_buf_mut},
        probe::UringOperation,
    };

    use super::SocketRecvMsgStream;
    use crate::{
        memory::io::IoRequirements,
        net::socket::{Socket, SocketMethods as _},
        utils::tests::{cqe_with_result, make_executor},
    };

    async fn create_socket() -> Socket<NoSocketAddr> {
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
                let stream = SocketRecvMsgStream::new(socket, 1024);
                assert!(
                    !stream.is_terminated(),
                    "newly created SocketRecvMsgStream should not be terminated"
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
                let stream = SocketRecvMsgStream::new(socket, 1024);
                assert_eq!(
                    AsRawFd::as_raw_fd(stream.get_ref()),
                    fd,
                    "get_ref() should return a reference to the inner socket"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_with_requirements_is_not_terminated() {
        let executor = make_executor();
        executor
            .block_on(async {
                let socket = create_socket().await;
                let stream =
                    SocketRecvMsgStream::with_requirements(socket, 512, IoRequirements::default());
                assert!(
                    !stream.is_terminated(),
                    "stream created with_requirements should not be terminated"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_poll_next_terminates_on_empty_msg() {
        let executor = make_executor();
        executor
            .block_on(async {
                let socket = create_socket().await;
                let mut stream = std::pin::pin!(SocketRecvMsgStream::new(socket, 64));
                // The mock executor completes recvmsg with a zeroed CQE (0 bytes, no cmsgs),
                // which causes poll_next to return None (empty buffer + no cmsgs = stream done)
                let item = stream.as_mut().next().await;
                assert!(
                    item.is_none(),
                    "recvmsg returning 0 bytes with no cmsgs should terminate the stream"
                );
                assert!(
                    stream.is_terminated(),
                    "stream should be terminated after empty recvmsg"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_yields_msg_with_data() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        // First recvmsg: result=5 means 5 bytes were received → buffer.has_remaining() = true → yields Some
        // The buffer memory is zeroed from allocation; advance_mut(5) is called in complete().
        executor.expect_op(UringOperation::RecvMsg, cqe_with_result(5));
        // Second recvmsg: 0 bytes → terminates on the next poll
        executor.expect_op(UringOperation::RecvMsg, Cqe::ZEROED);
        // When the stream is dropped with a pending recvmsg future, AsyncCancel is issued
        executor.expect_op(UringOperation::AsyncCancel, Cqe::ZEROED);
        executor
            .block_on(async {
                let socket = create_socket().await;
                let mut stream = std::pin::pin!(SocketRecvMsgStream::new(socket, 64));
                let item = stream
                    .as_mut()
                    .next()
                    .await
                    .expect("stream should yield Some after a non-empty recvmsg")
                    .expect("yielded item should be Ok");
                assert_eq!(
                    item.buffer_ref().remaining(),
                    5,
                    "RecvMsgResult buffer should report 5 bytes remaining"
                );
                assert!(
                    !stream.is_terminated(),
                    "stream should still be live after one successful recvmsg"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_with_recv_future_uses_existing_future() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        // The pre-attached future: result=3 → yields Some
        executor.expect_op(UringOperation::RecvMsg, cqe_with_result(3));
        // Next recvmsg after yields → terminates
        executor.expect_op(UringOperation::RecvMsg, Cqe::ZEROED);
        // When the stream is dropped with a pending recvmsg future, AsyncCancel is issued
        executor.expect_op(UringOperation::AsyncCancel, Cqe::ZEROED);
        executor
            .block_on(async {
                let socket = create_socket().await;
                // Create a recvmsg future before building the stream
                let recv_future = socket.recvmsg(
                    using_buf_mut(crate::alloc_io_buffer(64)),
                    RecvMsgFlags::default(),
                );
                // SAFETY: The future's lifetime is phantom; the fd is erased to 'static internally.
                let recv_future = unsafe { std::mem::transmute(recv_future) };
                let mut stream = std::pin::pin!(
                    SocketRecvMsgStream::new(socket, 64).with_recv_future(recv_future)
                );
                let item = stream
                    .as_mut()
                    .next()
                    .await
                    .expect("stream should yield Some for the pre-attached future")
                    .expect("item should be Ok");
                assert_eq!(
                    item.buffer_ref().remaining(),
                    3,
                    "pre-attached future result should report 3 bytes in the buffer"
                );
            })
            .expect("block_on should succeed");
    }
}
