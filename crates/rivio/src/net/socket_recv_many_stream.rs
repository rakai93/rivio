use std::{
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::{Stream, ready, stream::FusedStream};
use pin_project::pin_project;
use rivio_uring::{
    memory::provided_buffer::Group,
    op::{RecvFlags, using_group},
};

use crate::{
    Result,
    memory::io::{IoBuffer, IoMemory},
    net::socket::SocketMethods,
};

/// Wrapper around a socket or socket-like object that implement's [`Stream`].
///
/// This wrapper receives data from the socket via [`SocketMethods::recv_many`]
/// into [`IoBuffer`] objects. Since the underlying operation is a multishot operation,
/// this stream needs a [`Group`] to acquire new buffers from.
#[pin_project]
pub struct SocketRecvManyStream<S>
where
    S: SocketMethods,
{
    socket: Option<S>,
    group: Group<IoMemory>,
    #[pin]
    recv_stream: Option<S::RecvManyStream<'static, IoMemory>>,
}

impl<S> SocketRecvManyStream<S>
where
    S: SocketMethods,
{
    /// Creates a new socket stream.
    #[inline]
    pub fn new(socket: S, group: Group<IoMemory>) -> Self {
        Self {
            socket: Some(socket),
            group,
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

impl<S> Stream for SocketRecvManyStream<S>
where
    S: SocketMethods,
{
    type Item = Result<IoBuffer>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        let socket = this
            .socket
            .as_mut()
            .expect("stream polled already completion");

        if this.recv_stream.is_none() {
            // SAFETY: The socket outlives the stream because both are stored in this struct.
            // The stream's lifetime parameter is purely phantom (the fd is erased to 'static
            // inside the concrete `recv_many` implementation).
            this.recv_stream.set(Some(unsafe {
                std::mem::transmute(socket.recv_many(using_group(this.group), RecvFlags::default()))
            }));
        }
        let stream = this
            .recv_stream
            .as_mut()
            .as_pin_mut()
            .expect("recv_stream should be Some");

        let result = match ready!(stream.poll_next(cx)) {
            Some(Ok(buffer)) => {
                if !buffer.as_ref().is_empty() {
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

impl<S> FusedStream for SocketRecvManyStream<S>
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

    use futures_util::{StreamExt as _, stream::FusedStream as _};
    use rivio_uring::op::{SocketDomain, SocketType};

    use super::SocketRecvManyStream;
    use crate::{executor::Executor, net::socket::Socket, utils::tests::make_executor};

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
                let group = Executor::current()
                    .unwrap()
                    .provided_buffer_groups_mut()
                    .alloc_group(4096, 512);
                let stream = SocketRecvManyStream::new(socket, group);
                assert!(
                    !stream.is_terminated(),
                    "newly created SocketRecvManyStream should not be terminated"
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
                let stream = SocketRecvManyStream::new(socket, group);
                assert_eq!(
                    AsRawFd::as_raw_fd(stream.get_ref()),
                    fd,
                    "get_ref() should return a reference to the inner socket"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_poll_next_terminates_on_empty_recv() {
        let executor = make_executor();
        executor
            .block_on(async {
                let socket = create_socket().await;
                let group = Executor::current()
                    .unwrap()
                    .provided_buffer_groups_mut()
                    .alloc_group(4096, 512);
                let mut stream = std::pin::pin!(SocketRecvManyStream::new(socket, group));
                // The mock executor completes with Cqe::ZEROED (0 bytes, no MORE flag),
                // so the multishot op ends with an empty buffer → stream terminates with None
                let item = stream.as_mut().next().await;
                assert!(
                    item.is_none(),
                    "recv_many returning empty buffer should terminate the stream"
                );
                assert!(
                    stream.is_terminated(),
                    "stream should be terminated after empty recv_many"
                );
            })
            .expect("block_on should succeed");
    }
}
