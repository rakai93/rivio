use std::{
    fmt::Debug,
    os::fd::AsRawFd,
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::{FutureExt, future::LocalBoxFuture};
#[cfg(kernel_6_0)]
use rivio_uring::op::{IntoSendZcKind, SendZcKind};
#[cfg(kernel_6_1)]
use rivio_uring::op::{ProvidedBufferSource, RecvMsgMultishotModifier, UsingGroup};
use rivio_uring::op::{SocketOpt, SocketOptLevel, SocketOptValue};
use rivio_uring::{
    AsSocketAddr, Ipv6SocketAddr,
    op::{
        AcceptFlags, IntoReadKind, IntoRecvKind, IntoRecvMsgKind, IntoSendKind, IntoSendMsgKind,
        IntoWriteKind, ReadKind, RecvFlags, RecvKind, RecvMsgFlags, RecvMsgKind, SendFlags,
        SendKind, SendMsgFlags, SendMsgKind, WriteKind,
    },
};
use rivio_uring::{IntoSocketAddr, op::SocketType};

#[cfg(not(kernel_5_19))]
use crate::net::socket::SetSocketOptFuture;
#[cfg(kernel_5_19)]
use crate::net::socket::{AcceptManyStream, SetSocketOptFuture};
#[cfg(kernel_6_1)]
use crate::net::socket::{RecvManyStream, RecvMsgManyStream, RecvViaReadManyStream};
use crate::{
    Result,
    io::{AsyncRead, AsyncWrite},
    net::socket::{
        self, AcceptFuture, BindFuture, ListenFuture, RecvMsgFuture, SendMsgFuture, SocketMethods,
    },
};

use super::socket::{
    CloseFuture, RecvFuture, RecvViaReadFuture, SendFuture, SendViaWriteFuture, Socket,
};

/// TCP stream that connects to a remote address.
///
/// By default, this type uses IPv6 addresses which also support IPv4 via address mapping.
/// To support IPv4 only, [`rivio_uring::socket_addr::Ipv4SocketAddr`] can be passed as generic type.
///
/// This struct is a simple wrapper around a [`Socket`] that is connected either via [`TcpStream::connect`]
/// or by getting accepted, e.g. via [`super::TcpListener`]'s stream implementation.
///
/// # Closing
///
/// Every TCP stream should be closed using [`TcpStream::close`]. If the stream is dropped
/// without an explicit close, the fd table will attempt an asynchronous close and
/// emit a diagnostic warning.
#[derive(Debug)]
pub struct TcpStream<A: AsSocketAddr = Ipv6SocketAddr> {
    socket: Socket<A>,
}

impl<A: AsSocketAddr> TcpStream<A> {
    /// Creates a TCP stream by connecting to a remote address.
    ///
    /// # Panics
    ///
    /// This method panics if called outside of an executor.
    #[inline]
    pub fn connect(addr: impl IntoSocketAddr<SocketAddr = A>) -> ConnectFuture<A> {
        ConnectFuture::new(addr.into_socket_addr())
    }

    /// Returns the perr address to which this TCP stream is connected.
    #[inline]
    pub fn peer_addr(&self) -> A {
        // A `TcpStream` can only be created by connecting to an address, so `socket.peer_addr()` is always `Some`
        #[allow(clippy::missing_panics_doc)]
        self.socket.peer_addr().unwrap()
    }

    /// Returns the local address of this TCP stream, if known.
    ///
    /// The local address is available when the socket was explicitly bound before connecting,
    /// or when the stream was accepted by a listener.
    #[inline]
    pub fn local_addr(&self) -> Option<A> {
        self.socket.local_addr()
    }

    /// Promotes this stream's descriptor to a fixed file for improved I/O performance.
    ///
    /// After promotion, all I/O operations on this stream will use `IOSQE_FIXED_FILE`,
    /// avoiding per-operation `fget`/`fput` overhead in the kernel.
    ///
    /// # Errors
    ///
    /// Returns an error if kernel registration fails.
    ///
    /// # Panics
    ///
    /// Panics if the executor is already gone.
    pub fn promote_to_fixed(&mut self) -> crate::Result<()> {
        self.socket.promote_to_fixed()
    }
}

impl<A: AsSocketAddr> From<Socket<A>> for TcpStream<A> {
    #[inline]
    fn from(socket: Socket<A>) -> Self {
        Self { socket }
    }
}

impl<A: AsSocketAddr> SocketMethods for TcpStream<A> {
    type Addr = A;
    type AcceptResult = Socket<A>;

    type BindFuture<'s>
        = BindFuture<'s, A>
    where
        Self: 's;
    type ListenFuture<'s>
        = ListenFuture<'s>
    where
        Self: 's;
    type AcceptFuture<'s>
        = AcceptFuture<'s, A>
    where
        Self: 's;
    #[cfg(kernel_5_19)]
    type AcceptManyStream<'s>
        = AcceptManyStream<'s, A>
    where
        Self: 's;
    type ConnectFuture<'s>
        = socket::ConnectFuture<'s, A>
    where
        Self: 's;
    type SendFuture<'s, K: SendKind>
        = SendFuture<'s, K>
    where
        Self: 's;
    #[cfg(kernel_6_0)]
    type SendZcFuture<'s, K: SendZcKind>
        = super::socket::SendZcFuture<'s, K>
    where
        Self: 's;
    #[cfg(kernel_6_0)]
    type SendMsgZcFuture<'s, K: SendMsgKind>
        = super::socket::SendMsgZcFuture<'s, K>
    where
        Self: 's;
    type RecvFuture<'s, K: RecvKind>
        = RecvFuture<'s, K>
    where
        Self: 's;
    #[cfg(kernel_6_1)]
    type RecvManyStream<'s, S: ProvidedBufferSource + Debug + Unpin + 'static>
        = RecvManyStream<'s, S>
    where
        Self: 's;
    type RecvMsgFuture<'s, K: RecvMsgKind>
        = RecvMsgFuture<'s, K>
    where
        Self: 's;
    type SendMsgFuture<'s, K: SendMsgKind>
        = SendMsgFuture<'s, K>
    where
        Self: 's;
    #[cfg(kernel_6_1)]
    type RecvMsgManyStream<'s, S: ProvidedBufferSource + Debug + Unpin + 'static>
        = RecvMsgManyStream<'s, A, S>
    where
        Self: 's;
    type CloseFuture = CloseFuture;
    type SetSocketOptFuture<'s, V: SocketOptValue>
        = SetSocketOptFuture<'s, V>
    where
        Self: 's;

    #[inline]
    fn local_addr(&self) -> Option<A> {
        self.socket.local_addr()
    }

    #[inline]
    fn peer_addr(&self) -> Option<A> {
        self.socket.peer_addr()
    }

    #[inline]
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        AsRawFd::as_raw_fd(self)
    }

    #[inline]
    fn bind(&self, addr: A) -> BindFuture<'_, A> {
        self.socket.bind(addr)
    }

    #[inline]
    fn listen(&self, backlog: i32) -> Self::ListenFuture<'_> {
        self.socket.listen(backlog)
    }

    #[inline]
    fn accept(&self, flags: AcceptFlags) -> Self::AcceptFuture<'_> {
        self.socket.accept(flags)
    }

    #[inline]
    #[cfg(kernel_5_19)]
    fn accept_many(&self, flags: AcceptFlags) -> Self::AcceptManyStream<'_> {
        self.socket.accept_many(flags)
    }

    #[inline]
    fn connect(&self, addr: A) -> socket::ConnectFuture<'_, A> {
        self.socket.connect(addr)
    }

    #[inline]
    fn send<K: IntoSendKind + 'static>(
        &self,
        kind: K,
        flags: SendFlags,
    ) -> Self::SendFuture<'_, K::Kind> {
        self.socket.send(kind, flags)
    }

    #[cfg(kernel_6_0)]
    #[inline]
    fn send_zc<K: IntoSendZcKind + 'static>(
        &self,
        kind: K,
        flags: SendFlags,
    ) -> Self::SendZcFuture<'_, K::Kind> {
        self.socket.send_zc(kind, flags)
    }

    #[cfg(kernel_6_0)]
    #[inline]
    fn sendmsg_zc<K: IntoSendMsgKind + 'static>(
        &self,
        kind: K,
        flags: SendMsgFlags,
    ) -> Self::SendMsgZcFuture<'_, K::Kind> {
        self.socket.sendmsg_zc(kind, flags)
    }

    #[inline]
    fn recv<K: IntoRecvKind + 'static>(
        &self,
        kind: K,
        flags: RecvFlags,
    ) -> Self::RecvFuture<'_, K::Kind> {
        self.socket.recv(kind, flags)
    }

    #[inline]
    #[cfg(kernel_6_1)]
    fn recv_many<S: ProvidedBufferSource + Debug + Unpin + 'static>(
        &self,
        group: UsingGroup<S>,
        flags: RecvFlags,
    ) -> Self::RecvManyStream<'_, S> {
        self.socket.recv_many(group, flags)
    }

    #[inline]
    fn recvmsg<K: IntoRecvMsgKind + 'static>(
        &self,
        kind: K,
        flags: RecvMsgFlags,
    ) -> Self::RecvMsgFuture<'_, K::Kind> {
        self.socket.recvmsg(kind, flags)
    }

    #[inline]
    fn sendmsg<K: IntoSendMsgKind + 'static>(
        &self,
        kind: K,
        flags: SendMsgFlags,
    ) -> Self::SendMsgFuture<'_, K::Kind> {
        self.socket.sendmsg(kind, flags)
    }

    #[inline]
    #[cfg(kernel_6_1)]
    fn recvmsg_many<S: ProvidedBufferSource + Debug + Unpin + 'static>(
        &self,
        group: UsingGroup<S>,
        control_len: usize,
        flags: RecvMsgFlags,
        modifier: RecvMsgMultishotModifier,
    ) -> Self::RecvMsgManyStream<'_, S> {
        self.socket
            .recvmsg_many(group, control_len, flags, modifier)
    }

    #[inline]
    fn set_socket_opt<V: SocketOptValue>(
        &self,
        level: SocketOptLevel,
        optname: SocketOpt,
        value: V,
    ) -> Self::SetSocketOptFuture<'_, V> {
        self.socket.set_socket_opt(level, optname, value)
    }

    #[inline]
    fn close(self) -> CloseFuture {
        self.socket.close()
    }
}

impl<A: AsSocketAddr> crate::close_guard::SilentClose for TcpStream<A> {
    #[inline]
    fn close_silently(self) {
        let _ = Box::pin(SocketMethods::close(self)).detach();
    }
}

impl<A: AsSocketAddr> AsyncRead for TcpStream<A> {
    type ReadFuture<'s, K: ReadKind>
        = RecvViaReadFuture<'s, K>
    where
        Self: 's;
    #[cfg(kernel_6_1)]
    type ReadManyStream<'s, S: ProvidedBufferSource + Debug + Unpin + 'static>
        = RecvViaReadManyStream<'s, S>
    where
        Self: 's;

    /// Reads data from this TCP stream.
    ///
    /// This operation is equal to using [`TcpStream::recv`] without flags, but using the `read` operation
    /// instead of a `recv` operation.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone
    /// or if the given offset is not zero.
    #[inline]
    fn read<K: IntoReadKind>(&self, offset: u64, kind: K) -> Self::ReadFuture<'_, K::Kind> {
        self.socket.read(offset, kind)
    }

    /// Reads data repeatedly from this TCP stream.
    ///
    /// This operation is equal to using [`TcpStream::recv_many`] without flags, but using the `read` operation
    /// instead of a `recv` operation.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone
    /// or if the given offset is not zero.
    #[cfg(kernel_6_1)]
    #[inline]
    fn read_many<S: ProvidedBufferSource + Debug + Unpin + 'static>(
        &self,
        offset: u64,
        group: UsingGroup<S>,
    ) -> Self::ReadManyStream<'_, S> {
        self.socket.read_many(offset, group)
    }
}

impl<A: AsSocketAddr> AsyncWrite for TcpStream<A> {
    type WriteFuture<'s, K: WriteKind>
        = SendViaWriteFuture<'s, K>
    where
        Self: 's;

    /// Writes data into this TCP stream.
    ///
    /// This operation is equal to using [`TcpStream::send`] without flags, but using the `write` operation
    /// instead of a `send` operation.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone
    /// or if the given offset is not zero.
    #[inline]
    fn write<K: IntoWriteKind>(&self, offset: u64, kind: K) -> Self::WriteFuture<'_, K::Kind> {
        self.socket.write(offset, kind)
    }
}

impl<A: AsSocketAddr> AsRawFd for TcpStream<A> {
    #[inline]
    fn as_raw_fd(&self) -> std::os::unix::prelude::RawFd {
        AsRawFd::as_raw_fd(&self.socket)
    }
}

impl<A: AsSocketAddr> rivio_uring::fd::AsFd for TcpStream<A> {
    #[inline]
    fn as_fd(&self) -> rivio_uring::fd::Fd<'_> {
        self.socket.as_fd()
    }
}

/// Future returned by [`TcpStream::connect`].
#[must_use = "futures do nothing unless polled"]
pub struct ConnectFuture<A: AsSocketAddr> {
    inner: LocalBoxFuture<'static, Result<TcpStream<A>>>,
}

impl<A: AsSocketAddr> ConnectFuture<A> {
    #[inline]
    pub fn new(addr: A) -> Self {
        // Create future immediately to early-exit if outside of executor
        let create_future = Socket::create(addr.socket_domain(), SocketType::STREAM, 0, 0);

        // TODO: Avoid boxing
        let inner = async move {
            let socket = create_future.await?;
            socket.connect(addr).await?;
            Ok(TcpStream { socket })
        };
        Self {
            inner: inner.boxed_local(),
        }
    }
}

impl<A: AsSocketAddr> Future for ConnectFuture<A> {
    type Output = Result<TcpStream<A>>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.inner.poll_unpin(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::{net::Ipv4Addr, os::fd::AsRawFd};

    use rivio_uring::{
        AnySocketAddr, AsSocketAddr, Cqe, Ipv4SocketAddr, NoSocketAddr,
        op::{AcceptFlags, RecvMsgFlags, using_buf, using_buf_mut},
        probe::UringOperation,
    };

    use super::TcpStream;
    use crate::{
        io::{AsyncRead, AsyncWrite},
        net::socket::{Socket, SocketMethods},
        prelude::Cursor,
        utils::tests::{copy_into_sqe_addr, cqe_with_result, make_executor, sqe_addr_as_slice},
    };

    fn make_test_addr() -> AnySocketAddr {
        "127.0.0.1:0"
            .parse::<std::net::SocketAddrV4>()
            .unwrap()
            .into()
    }

    /// Helper: creates a `TcpStream` via connect (Socket + Connect ops both complete with ZEROED).
    async fn make_stream() -> TcpStream<AnySocketAddr> {
        TcpStream::connect(make_test_addr())
            .await
            .expect("TcpStream::connect should succeed with mock executor")
    }

    /// Helper: creates a `TcpStream<NoSocketAddr>` for tests that don't verify addresses.
    async fn make_stream_no_addr() -> TcpStream<NoSocketAddr> {
        TcpStream::connect(NoSocketAddr)
            .await
            .expect("TcpStream::connect should succeed with mock executor")
    }

    #[test_log::test]
    fn test_connect_completes() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _stream = make_stream().await;
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_peer_addr_matches_connect_addr() {
        let executor = make_executor();
        executor
            .block_on(async {
                let addr = make_test_addr();
                let stream = TcpStream::connect(addr)
                    .await
                    .expect("TcpStream::connect should succeed with mock executor");
                assert_eq!(
                    stream.peer_addr(),
                    addr,
                    "peer_addr should match the address passed to connect"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_as_raw_fd_is_nonnegative() {
        let executor = make_executor();
        executor
            .block_on(async {
                let stream = make_stream().await;
                assert!(
                    AsRawFd::as_raw_fd(&stream) >= 0,
                    "TcpStream raw fd should be non-negative"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_close_completes() {
        let executor = make_executor();
        executor
            .block_on(async {
                let stream = make_stream().await;
                stream
                    .close()
                    .await
                    .expect("TcpStream::close should succeed");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_from_socket_preserves_addr() {
        let executor = make_executor();
        executor
            .block_on(async {
                let addr = make_test_addr();
                // Create a Socket and connect it, then convert to TcpStream via From<Socket>
                let socket = Socket::create(
                    rivio_uring::op::SocketDomain::Inet,
                    rivio_uring::op::SocketType::STREAM,
                    0,
                    0,
                )
                .await
                .expect("socket creation should succeed");
                socket.connect(addr).await.expect("connect should succeed");
                let stream = TcpStream::from(socket);
                assert_eq!(
                    stream.peer_addr(),
                    addr,
                    "From<Socket> should preserve the peer address"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_socket_methods_addr_returns_some_after_connect() {
        let executor = make_executor();
        executor
            .block_on(async {
                let addr = make_test_addr();
                let stream = TcpStream::connect(addr)
                    .await
                    .expect("connect should succeed");
                assert_eq!(
                    SocketMethods::peer_addr(&stream),
                    Some(addr),
                    "SocketMethods::peer_addr should return the connected address"
                );
                assert_eq!(
                    SocketMethods::local_addr(&stream),
                    None,
                    "SocketMethods::local_addr should be None for a connect-only stream"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_socket_methods_as_raw_fd_is_nonnegative() {
        let executor = make_executor();
        executor
            .block_on(async {
                let stream = make_stream().await;
                assert!(
                    SocketMethods::as_raw_fd(&stream) >= 0,
                    "SocketMethods::as_raw_fd should return a non-negative fd"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_socket_methods_bind_completes() {
        let bind_addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 123);

        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_op(UringOperation::Connect, Cqe::ZEROED);
        executor.expect_op(UringOperation::Bind, Cqe::ZEROED);
        executor.expect_sqe(move |sqe| {
            if sqe.opcode == UringOperation::UringCmd
                && sqe.cmd_op()
                    == rivio_uring::liburing::io_uring_socket_op_SOCKET_URING_OP_GETSOCKNAME
            {
                let addr_ptr = sqe.addr as *mut Ipv4SocketAddr;
                let addrlen_ptr = sqe.addr3 as *mut i32;
                // name_len fits into an i32
                #[allow(clippy::cast_possible_wrap)]
                // SAFETY:
                // * The pointers point to valid addresses set by the getsockname operation
                // * `Ipv4SocketAddr`'s layout is compatible with `sockaddr`
                unsafe {
                    addr_ptr.write(bind_addr);
                    addrlen_ptr.write(Ipv4SocketAddr::name_len() as _);
                }
                Some(Cqe::ZEROED)
            } else {
                None
            }
        });
        executor.expect_op(UringOperation::Close, Cqe::ZEROED);
        executor
            .block_on(async {
                let stream = make_stream().await;
                stream
                    .bind(make_test_addr())
                    .await
                    .expect("bind via SocketMethods should succeed with mock executor");
                stream
                    .close()
                    .await
                    .expect("TcpListener::close should succeed");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_socket_methods_listen_completes() {
        let executor = make_executor();
        executor
            .block_on(async {
                let stream = make_stream().await;
                stream
                    .listen(128)
                    .await
                    .expect("listen via SocketMethods should succeed with mock executor");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_socket_methods_accept_completes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_op(UringOperation::Connect, Cqe::ZEROED);
        executor.expect_op(UringOperation::Accept, cqe_with_result(5));
        executor.expect_op(UringOperation::Close, Cqe::ZEROED);
        executor
            .block_on(async {
                let stream = make_stream_no_addr().await;
                let accepted = stream
                    .accept(AcceptFlags::empty())
                    .await
                    .expect("accept via SocketMethods should succeed");
                accepted
                    .close()
                    .await
                    .expect("closing accepted socket should succeed");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_socket_methods_connect_completes() {
        let executor = make_executor();
        executor
            .block_on(async {
                let stream = make_stream().await;
                stream
                    .connect(make_test_addr())
                    .await
                    .expect("connect via SocketMethods should succeed with mock executor");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_send_completes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_op(UringOperation::Connect, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Send {
                return None;
            }
            assert_eq!(
                sqe_addr_as_slice(sqe),
                b"hello",
                "send buffer should contain the data passed to TcpStream::send"
            );
            Some(cqe_with_result(5))
        });
        executor
            .block_on(async {
                let stream = make_stream().await;
                let result = stream
                    .send(
                        using_buf(b"hello".as_slice()),
                        rivio_uring::op::SendFlags::default(),
                    )
                    .await;
                assert!(result.is_ok(), "TcpStream::send should succeed");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_recv_completes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_op(UringOperation::Connect, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Recv {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"Hello World"))
        });
        executor
            .block_on(async {
                let stream = make_stream().await;
                let result = stream
                    .recv(
                        using_buf_mut(Cursor::new(vec![0u8; 64])),
                        rivio_uring::op::RecvFlags::default(),
                    )
                    .await
                    .expect("TcpStream::recv should succeed");
                assert_eq!(
                    result.as_ref(),
                    b"Hello World",
                    "recv buffer should contain the data written by the mock kernel"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_recvmsg_completes() {
        let executor = make_executor();
        executor
            .block_on(async {
                let stream = make_stream_no_addr().await;
                let result = stream
                    .recvmsg(Cursor::new(vec![0u8; 64]), RecvMsgFlags::default())
                    .await
                    .expect("recvmsg via SocketMethods should succeed with mock executor");
                assert!(
                    !result.has_cmsgs(),
                    "mock recvmsg should return no control messages"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_read_completes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_op(UringOperation::Connect, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"Hello World"))
        });
        executor
            .block_on(async {
                let stream = make_stream().await;
                let result = stream
                    .read(0, using_buf_mut(Cursor::new(vec![0u8; 64])))
                    .await
                    .expect("TcpStream::read should succeed");
                assert_eq!(
                    result.as_ref(),
                    b"Hello World",
                    "read buffer should contain the data written by the mock kernel"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_write_completes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_op(UringOperation::Connect, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            assert_eq!(
                sqe_addr_as_slice(sqe),
                b"hello",
                "write buffer should contain the data passed to TcpStream::write"
            );
            Some(cqe_with_result(5))
        });
        executor
            .block_on(async {
                let stream = make_stream().await;
                let result = stream.write(0, using_buf(b"hello".as_slice())).await;
                assert!(result.is_ok(), "TcpStream::write should succeed");
            })
            .expect("block_on should succeed");
    }

    #[cfg(kernel_5_19)]
    mod since_kernel_5_19 {
        use futures_util::StreamExt as _;
        use rivio_uring::{Cqe, op::AcceptFlags, probe::UringOperation};

        use crate::{
            net::socket::SocketMethods,
            utils::tests::{cqe_with_result, make_executor},
        };

        use super::make_stream_no_addr;

        #[test_log::test]
        fn test_accept_many_yields_item() {
            let executor = make_executor();
            executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
            executor.expect_op(UringOperation::Connect, Cqe::ZEROED);
            executor.expect_op(UringOperation::Accept, cqe_with_result(5));
            executor.expect_op(UringOperation::AsyncCancel, Cqe::ZEROED);
            executor.expect_op(UringOperation::Close, Cqe::ZEROED);
            executor
                .block_on(async {
                    let stream = make_stream_no_addr().await;
                    let mut accept_stream =
                        std::pin::pin!(stream.accept_many(AcceptFlags::empty()));
                    let item = accept_stream
                        .as_mut()
                        .next()
                        .await
                        .expect("accept_many should yield one item")
                        .expect("accepted item should be Ok");
                    item.close()
                        .await
                        .expect("closing accepted socket should succeed");
                })
                .expect("block_on should succeed");
        }
    }

    #[cfg(kernel_6_1)]
    mod since_kernel_6_1 {
        use std::{cell::Cell, rc::Rc};

        use bytes::Buf as _;
        use futures_util::StreamExt as _;
        use rivio_uring::op::{RecvFlags, using_group};
        use rivio_uring::{
            Cqe, NoSocketAddr, liburing::io_uring_recvmsg_out, op::RecvMsgFlags,
            probe::UringOperation,
        };

        use crate::net::socket::Socket;
        use crate::utils::tests::cqe_with_result;
        use crate::{
            executor::Executor, io::AsyncRead, net::socket::SocketMethods,
            utils::tests::make_executor,
        };

        use super::TcpStream;
        use super::make_stream;

        #[test_log::test]
        fn test_recv_many_terminates_on_empty_recv() {
            let executor = make_executor();
            executor
                .block_on(async {
                    let stream = make_stream().await;
                    let group = Executor::current()
                        .unwrap()
                        .provided_buffer_groups_mut()
                        .alloc_group(4096, 512);
                    let mut recv_stream =
                        std::pin::pin!(stream.recv_many(using_group(&group), RecvFlags::default()));
                    let item = recv_stream
                        .as_mut()
                        .next()
                        .await
                        .expect("recv_many should yield one item from the mock CQE")
                        .expect("item should be Ok");
                    assert_eq!(
                        item.remaining(),
                        0,
                        "recv_many with empty CQE should yield a zero-byte buffer"
                    );
                    assert!(
                        recv_stream.as_mut().next().await.is_none(),
                        "recv_many should be done after the empty completion"
                    );
                })
                .expect("block_on should succeed");
        }

        #[test_log::test]
        fn test_recvmsg_many_yields_item() {
            let executor = make_executor();

            let buf_ptr: Rc<Cell<*mut u8>> = Rc::new(Cell::new(std::ptr::null_mut()));
            let buf_ptr_clone = buf_ptr.clone();

            executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
            executor.expect_sqe(move |sqe| {
                if sqe.opcode != UringOperation::RecvMsg {
                    return None;
                }
                let ptr = buf_ptr_clone.get();
                if ptr.is_null() {
                    return None;
                }
                let header_size = std::mem::size_of::<io_uring_recvmsg_out>();
                let out = io_uring_recvmsg_out {
                    namelen: 0,
                    controllen: 0,
                    payloadlen: 0,
                    flags: 0,
                };
                // SAFETY: group chunk is at least sizeof(io_uring_recvmsg_out) bytes
                unsafe {
                    std::ptr::write(ptr.cast(), out);
                }
                let mut cqe = cqe_with_result(
                    i32::try_from(header_size).expect("header size exceeds i32::MAX"),
                );
                cqe.flags.set_buffer_index(0);
                Some(cqe)
            });

            executor
                .block_on(async {
                    let socket = Socket::<NoSocketAddr>::create(
                        rivio_uring::op::SocketDomain::Inet,
                        rivio_uring::op::SocketType::STREAM,
                        0,
                        0,
                    )
                    .await
                    .expect("socket creation should succeed");
                    let stream = TcpStream::from(socket);

                    let group = Executor::current()
                        .unwrap()
                        .provided_buffer_groups_mut()
                        .alloc_group(256, 64);
                    group.mark_all_as_provided();
                    buf_ptr.set(group.start().as_ptr().cast());

                    let mut recv_stream = std::pin::pin!(stream.recvmsg_many(
                        using_group(group),
                        0,
                        RecvMsgFlags::default(),
                        rivio_uring::op::RecvMsgMultishotModifier::default(),
                    ));
                    let item = recv_stream
                        .as_mut()
                        .next()
                        .await
                        .expect("recvmsg_many should yield one item from the mock CQE")
                        .expect("yielded item should be Ok");
                    assert_eq!(
                        item.buffer_ref().remaining(),
                        0,
                        "recvmsg_many with empty payload CQE should yield a zero-byte buffer"
                    );
                    assert!(
                        recv_stream.as_mut().next().await.is_none(),
                        "recvmsg_many should be done after the single CQE without MORE flag"
                    );
                })
                .expect("block_on should succeed");
        }

        #[test_log::test]
        fn test_read_many_terminates_on_empty_read() {
            let executor = make_executor();
            executor
                .block_on(async {
                    let stream = make_stream().await;
                    let group = Executor::current()
                        .unwrap()
                        .provided_buffer_groups_mut()
                        .alloc_group(4096, 512);
                    let mut read_stream = std::pin::pin!(stream.read_many(0, using_group(&group)));
                    let item = read_stream
                        .as_mut()
                        .next()
                        .await
                        .expect("read_many should yield one item from the mock CQE")
                        .expect("item should be Ok");
                    assert_eq!(
                        item.remaining(),
                        0,
                        "read_many with empty CQE should yield a zero-byte buffer"
                    );
                    assert!(
                        read_stream.as_mut().next().await.is_none(),
                        "read_many should be done after the empty completion"
                    );
                })
                .expect("block_on should succeed");
        }
    }
}
