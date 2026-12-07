use std::{
    pin::Pin,
    task::{Context, Poll},
};

use bytes::Buf;
use error_stack::Report;
use futures_util::{Sink, ready};
use pin_project::pin_project;
use rivio_uring::op::SendFlags;

use crate::{
    Error,
    memory::io::{IoBuffer, UsingIoBufferWrite, using_io_buffer_write},
    net::socket::SocketMethods,
};

/// Wrapper around a socket or socket-like object that implement's [`Sink`].
///
/// This wrapper accepts [`IoBuffer`] objects and uses [`SocketMethods::send`]
/// to send the data over the socket. Only one buffer is processed at a time.
// TODO: We could link multiple send requests instead of awaiting every single one
#[pin_project]
pub struct SocketSendSink<S>
where
    S: SocketMethods,
{
    socket: Option<S>,
    #[pin]
    send_future: Option<S::SendFuture<'static, UsingIoBufferWrite>>,
    #[pin]
    close_future: Option<S::CloseFuture>,
}

impl<S> SocketSendSink<S>
where
    S: SocketMethods,
{
    /// Creates a new socket sink using the given socket.
    #[inline]
    pub fn new(socket: S) -> Self {
        Self {
            socket: Some(socket),
            send_future: None,
            close_future: None,
        }
    }
}

impl<S> Sink<IoBuffer> for SocketSendSink<S>
where
    S: SocketMethods,
{
    type Error = Report<Error>;

    #[inline]
    fn poll_ready(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        self.poll_flush(cx)
    }

    #[inline]
    fn start_send(self: Pin<&mut Self>, item: IoBuffer) -> std::result::Result<(), Self::Error> {
        let mut this = self.project();
        assert!(
            this.send_future.is_none(),
            "`SocketSendSink::start_send` called but send future already in progress"
        );
        let socket = this
            .socket
            .as_ref()
            .expect("`SocketSendSink::start_send` called but sink already closed");

        this.send_future.set(Some(
            // SAFETY: The socket outlives the future because both are stored in this struct.
            // The future's lifetime parameter is purely phantom (the fd is erased to 'static
            // inside the concrete `send` implementation).
            unsafe {
                std::mem::transmute(socket.send(using_io_buffer_write(item), SendFlags::default()))
            },
        ));
        Ok(())
    }

    #[inline]
    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        let mut this = self.as_mut().project();
        let Some(mut future) = this.send_future.as_mut().as_pin_mut() else {
            return Poll::Ready(Ok(()));
        };

        loop {
            let (buffer, _) = ready!(future.poll(cx)?);
            this.send_future.set(None);

            if !buffer.has_remaining() {
                return Poll::Ready(Ok(()));
            }
            self.as_mut().start_send(buffer)?;

            this = self.as_mut().project();
            future = this.send_future.as_mut().as_pin_mut().unwrap();
        }
    }

    #[inline]
    fn poll_close(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        loop {
            let mut this = self.as_mut().project();
            if let Some(future) = this.close_future.as_mut().as_pin_mut() {
                ready!(future.poll(cx)?);
                this.close_future.set(None);
                return Poll::Ready(Ok(()));
            }

            ready!(self.as_mut().poll_flush(cx)?);

            this = self.as_mut().project();
            this.close_future.set(Some(
                this.socket
                    .take()
                    .expect("`SocketSendSink::poll_close` called on closed sink")
                    .close(),
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::BufMut as _;
    use futures_util::SinkExt as _;
    use rivio_uring::{
        Cqe,
        op::{SocketDomain, SocketType},
        probe::UringOperation,
    };

    use super::SocketSendSink;
    use crate::{
        memory::io::IoBuffer,
        net::socket::Socket,
        utils::tests::{cqe_with_result, make_executor, sqe_addr_as_slice},
    };

    async fn create_socket() -> Socket<rivio_uring::Ipv4SocketAddr> {
        Socket::create(SocketDomain::Inet, SocketType::STREAM, 0, 0)
            .await
            .expect("socket creation should succeed")
    }

    #[test_log::test]
    fn test_new_initial_state() {
        let executor = make_executor();
        executor
            .block_on(async {
                let socket = create_socket().await;
                let _sink = SocketSendSink::new(socket);
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_close_empty_completes() {
        let executor = make_executor();
        executor
            .block_on(async {
                let socket = create_socket().await;
                let mut sink = std::pin::pin!(SocketSendSink::new(socket));
                sink.as_mut()
                    .close()
                    .await
                    .expect("closing empty sink should succeed");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_send_one_buffer_and_close() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Send {
                return None;
            }
            assert_eq!(
                sqe_addr_as_slice(sqe),
                b"Hello World",
                "send buffer should contain the data put into the IoBuffer"
            );
            Some(cqe_with_result(11))
        });
        executor.expect_op(UringOperation::Close, Cqe::ZEROED);
        executor
            .block_on(async {
                let socket = create_socket().await;
                let mut sink = std::pin::pin!(SocketSendSink::new(socket));

                let mut buf = IoBuffer::alloc_from_current(11, None);
                buf.put_slice(b"Hello World");
                sink.as_mut().send(buf).await.expect("send should succeed");
                sink.as_mut()
                    .close()
                    .await
                    .expect("close after send should succeed");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_poll_ready_flushes_pending_future() {
        // poll_ready delegates to poll_flush; when no future is pending it returns Ready
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Send {
                return None;
            }
            Some(cqe_with_result(
                i32::try_from(sqe_addr_as_slice(sqe).len()).unwrap(),
            ))
        });
        executor.expect_op(UringOperation::Close, Cqe::ZEROED);
        executor
            .block_on(async {
                let socket = create_socket().await;
                let mut sink = std::pin::pin!(SocketSendSink::new(socket));

                // SinkExt::send calls poll_ready → start_send → poll_flush → poll_close
                let mut buf = IoBuffer::alloc_from_current(5, None);
                buf.put_slice(b"world");
                sink.as_mut().send(buf).await.expect("send should succeed");
                sink.as_mut().close().await.expect("close should succeed");
            })
            .expect("block_on should succeed");
    }
}
