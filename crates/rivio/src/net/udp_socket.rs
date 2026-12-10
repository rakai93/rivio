//! UDP socket convenience type.
//!
//! [`UdpSocket`] wraps a generic [`Socket`] configured for datagram (UDP) communication,
//! providing ergonomic methods for connectionless `send_to`/`recv_from` as well as
//! connected `send`/`recv` patterns.

use std::{
    pin::Pin,
    slice,
    task::{Context, Poll},
};

use futures_util::ready;
use pin_project::pin_project;
use rivio_uring::op::{
    IntoRecvKind, IntoRecvMsgKind, IntoSendKind, IntoSendMsgKind, RecvFlags, RecvMsgFlags,
    RecvMsgKind, RecvMsgSpec, SendFlags, SendMsgFlags, SendMsgSpec,
};
use rivio_uring::{AsSocketAddr, IntoSocketAddr, Ipv6SocketAddr, NoCmsg, OpKey, op::SocketType};

#[cfg(kernel_6_1)]
use rivio_uring::op::{ProvidedBufferSource, RecvMsgMultishotModifier, UsingGroup};

use crate::{
    Result,
    executor::Executor,
    net::socket::{
        BindFuture as SocketBindFuture, CloseFuture, ConnectFuture, CreateFuture,
        IntoSocketMethods, RecvFuture, RecvMsgFuture, SendFuture, SendMsgFuture, Socket,
        SocketMethods,
    },
    op_chain::{ChainableOps, OpPtrs},
};

#[cfg(kernel_6_1)]
use crate::net::socket::RecvMsgManyStream;

/// A UDP socket bound to a local address.
///
/// Provides ergonomic send/receive methods for both connectionless (via [`send_to`](Self::send_to)
/// and [`recv_from`](Self::recv_from)) and connected (via [`send`](Self::send) and
/// [`recv`](Self::recv) after [`connect`](Self::connect)) communication patterns.
///
/// # Example
///
/// ```
/// use std::net::Ipv4Addr;
/// use rivio::{executor::Executor, net::UdpSocket};
/// use rivio::uring::Ipv4SocketAddr;
///
/// # fn main() -> rivio::Result<()> {
/// let executor = Executor::new()?;
/// executor.block_on(async {
///     let socket = UdpSocket::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0)).await?;
///     let _local = socket.local_addr();
///     socket.close().await
/// })?
/// # }
/// ```
pub struct UdpSocket<A: AsSocketAddr = Ipv6SocketAddr> {
    socket: Socket<A>,
}

impl<A: AsSocketAddr> UdpSocket<A> {
    /// Creates a UDP socket by binding to a local address.
    ///
    /// The resulting socket is ready for sending and receiving datagrams.
    ///
    /// # Panics
    ///
    /// This method panics if called outside of an executor.
    #[inline]
    pub fn bind(addr: impl IntoSocketAddr<SocketAddr = A>) -> BindFuture<A> {
        let addr = addr.into_socket_addr();
        let create_future = Socket::create(addr.socket_domain(), SocketType::DGRAM, 0, 0);

        BindFuture {
            state: BindState::Creating {
                future: create_future,
                addr,
            },
        }
    }

    /// Returns the local address to which this socket is bound.
    #[inline]
    pub fn local_addr(&self) -> A {
        // A `UdpSocket` can only be created by binding, so `local_addr()` is always `Some`.
        #[allow(clippy::missing_panics_doc)]
        self.socket.local_addr().unwrap()
    }

    /// Returns the connected peer address, if any.
    ///
    /// Returns `None` before [`connect`](Self::connect) is called, and `Some(addr)` after.
    #[inline]
    pub fn peer_addr(&self) -> Option<A> {
        self.socket.peer_addr()
    }

    /// Closes this UDP socket.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    #[inline]
    pub fn close(self) -> CloseFuture {
        self.socket.close()
    }

    /// Sets a default peer address for this socket.
    ///
    /// After calling this, [`send`](Self::send) and [`recv`](Self::recv) can be used without
    /// specifying an address. The peer address becomes available via [`peer_addr`](Self::peer_addr).
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    #[inline]
    pub fn connect(&self, addr: impl IntoSocketAddr<SocketAddr = A>) -> ConnectFuture<'_, A> {
        self.socket.connect(addr.into_socket_addr())
    }

    /// Sends data to the connected peer.
    ///
    /// Requires a prior call to [`connect`](Self::connect).
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    #[inline]
    pub fn send<K: IntoSendKind + 'static>(
        &self,
        kind: K,
        flags: SendFlags,
    ) -> SendFuture<'_, K::Kind> {
        self.socket.send(kind, flags)
    }

    /// Receives data from the connected peer.
    ///
    /// Requires a prior call to [`connect`](Self::connect).
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    #[inline]
    pub fn recv<K: IntoRecvKind + 'static>(
        &self,
        kind: K,
        flags: RecvFlags,
    ) -> RecvFuture<'_, K::Kind> {
        self.socket.recv(kind, flags)
    }

    /// Sends a datagram to the specified address (connectionless).
    ///
    /// This is the primary send method for unconnected UDP sockets. The destination address
    /// is encoded in the message header via `sendmsg(2)`.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    #[inline]
    pub fn send_to<K: IntoSendMsgKind + 'static>(
        &self,
        kind: K,
        addr: impl IntoSocketAddr<SocketAddr = A>,
    ) -> SendMsgFuture<'_, SendMsgSpec<A, K::Kind, NoCmsg>>
    where
        K::Kind: Unpin,
    {
        self.socket.sendmsg(
            kind.to_address(addr.into_socket_addr()),
            SendMsgFlags::default(),
        )
    }

    /// Receives a datagram and returns the sender's address.
    ///
    /// This is the primary receive method for unconnected UDP sockets. Returns the buffer
    /// with received data and the address of the sender.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    #[inline]
    pub fn recv_from<K: IntoRecvMsgKind + 'static>(
        &self,
        kind: K,
    ) -> RecvFromFuture<'_, RecvMsgSpec<A, K::Kind, NoCmsg>>
    where
        K::Kind: Unpin,
    {
        RecvFromFuture {
            inner: self
                .socket
                .recvmsg(kind.record_address::<A>(), RecvMsgFlags::default()),
        }
    }

    /// Receives datagrams continuously via multishot `recvmsg`.
    ///
    /// Returns a stream that yields received messages with sender addresses.
    /// The kernel picks buffers from the provided group as data arrives.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    #[cfg(kernel_6_1)]
    #[inline]
    pub fn recv_many<S: ProvidedBufferSource + std::fmt::Debug + Unpin + 'static>(
        &self,
        group: UsingGroup<S>,
        flags: RecvMsgFlags,
        modifier: RecvMsgMultishotModifier,
    ) -> RecvMsgManyStream<'_, A, S> {
        self.socket.recvmsg_many(group, 0, flags, modifier)
    }
}

impl<A: AsSocketAddr> crate::close_guard::SilentClose for UdpSocket<A> {
    #[inline]
    fn close_silently(self) {
        let _ = Box::pin(self.close()).detach();
    }
}

impl<A: AsSocketAddr> IntoSocketMethods for UdpSocket<A> {
    type Type = Socket<A>;

    #[inline]
    fn into_socket_methods(self) -> Socket<A> {
        self.socket
    }
}

impl<A: AsSocketAddr> rivio_uring::fd::AsFd for UdpSocket<A> {
    #[inline]
    fn as_fd(&self) -> rivio_uring::fd::Fd<'_> {
        self.socket.as_fd()
    }
}

#[pin_project(project = BindStateProj)]
enum BindState<A: AsSocketAddr> {
    Creating {
        #[pin]
        future: CreateFuture<A>,
        addr: A,
    },
    Binding {
        socket: Option<Socket<A>>,
        addr: A,
        #[pin]
        bind: Option<SocketBindFuture<'static, A>>,
    },
}

/// Future returned by [`UdpSocket::bind`].
///
/// A two-phase state machine: first creates the DGRAM socket, then binds it.
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct BindFuture<A: AsSocketAddr> {
    #[pin]
    state: BindState<A>,
}

impl<A: AsSocketAddr> Future for BindFuture<A> {
    type Output = Result<UdpSocket<A>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        loop {
            let this = self.as_mut().project();
            match this.state.project() {
                BindStateProj::Creating { future, addr } => {
                    let socket = ready!(future.poll(cx)?);
                    let addr_val = *addr;

                    // Move the socket into the enum first. The bind future is created
                    // on the next loop iteration once the socket is at its final pinned
                    // location.
                    self.as_mut().project().state.set(BindState::Binding {
                        socket: Some(socket),
                        addr: addr_val,
                        bind: None,
                    });
                }
                BindStateProj::Binding {
                    socket,
                    addr,
                    mut bind,
                } => {
                    if bind.as_ref().as_pin_ref().is_none() {
                        // The socket is now at its final pinned location within this enum.
                        // Create the bind future by borrowing the stored socket.
                        let s = socket.as_ref().expect("socket already taken");
                        let bind_future: SocketBindFuture<'_, A> = s.bind(*addr);
                        // SAFETY: The socket is stored alongside the bind future in the
                        // same enum variant and outlives it. The outer BindFuture is pinned,
                        // so the socket will not move.
                        let bind_future: SocketBindFuture<'static, A> =
                            unsafe { std::mem::transmute(bind_future) };
                        bind.set(Some(bind_future));
                        continue;
                    }

                    // Poll the bind future to completion.
                    let f = bind.as_pin_mut().unwrap();
                    ready!(f.poll(cx)?);
                    let socket = socket.take().expect("socket already taken");
                    return Poll::Ready(Ok(UdpSocket { socket }));
                }
            }
        }
    }
}

/// Future returned by [`UdpSocket::recv_from`].
///
/// Resolves to `(B, A)` where `B` is the buffer containing received data and `A` is
/// the sender's address.
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct RecvFromFuture<'a, K: RecvMsgKind> {
    #[pin]
    inner: RecvMsgFuture<'a, K>,
}

impl<K: RecvMsgKind> Future for RecvFromFuture<'_, K>
where
    K::Addr: Copy,
{
    type Output = Result<(K::Ok, K::Addr)>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let result = ready!(self.project().inner.poll(cx)?);
        let addr = *result.addr();
        let buffer = result.into_buffer();
        Poll::Ready(Ok((buffer, addr)))
    }
}

impl<K: RecvMsgKind> ChainableOps for RecvFromFuture<'_, K>
where
    K::Addr: Copy,
{
    type Ok = (K::Ok, K::Addr);

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().inner.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().inner.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.inner.executor()
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use rivio_uring::{AnySocketAddr, AsSocketAddr, Cqe, Ipv4SocketAddr, probe::UringOperation};

    use super::UdpSocket;
    use crate::utils::tests::make_executor;

    fn make_test_addr() -> AnySocketAddr {
        "127.0.0.1:0"
            .parse::<std::net::SocketAddrV4>()
            .unwrap()
            .into()
    }

    async fn make_udp_socket() -> UdpSocket<AnySocketAddr> {
        UdpSocket::bind(make_test_addr())
            .await
            .expect("UdpSocket::bind should succeed with mock executor")
    }

    #[cfg(kernel_6_13)]
    #[test_log::test]
    fn test_bind_completes() {
        let bind_addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 123);

        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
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
                let socket = make_udp_socket().await;
                assert_eq!(
                    socket.local_addr(),
                    bind_addr.into(),
                    "local_addr should match the address passed to bind"
                );
                socket
                    .close()
                    .await
                    .expect("UdpSocket::close should succeed");
            })
            .expect("block_on should succeed");
    }

    #[cfg(not(kernel_6_13))]
    #[test_log::test]
    fn test_bind_completes() {
        // On kernels < 6.13, bind/getsockname uses syscalls and the mock executor
        // doesn't support mocking them. The test verifies that binding completes
        // successfully and local_addr() returns the user-provided address since
        // getsockname syscall fails on mock fds, triggering a fallback.
        let test_addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 123);

        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_op(UringOperation::Bind, Cqe::ZEROED);
        executor.expect_op(UringOperation::Close, Cqe::ZEROED);
        executor
            .block_on(async {
                let socket = UdpSocket::bind(test_addr)
                    .await
                    .expect("UdpSocket::bind should succeed with mock executor");
                // On kernels < 6.13, after bind succeeds, the code falls back to
                // the user-provided address because getsockname syscall fails on mock fds.
                assert_eq!(
                    socket.local_addr(),
                    test_addr,
                    "local_addr should match user-provided address when getsockname is unavailable"
                );
                socket
                    .close()
                    .await
                    .expect("UdpSocket::close should succeed");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_peer_addr_none_before_connect() {
        let bind_addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 123);

        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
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
        executor.expect_op(UringOperation::Listen, Cqe::ZEROED);
        executor.expect_op(UringOperation::Close, Cqe::ZEROED);
        executor
            .block_on(async {
                let socket = make_udp_socket().await;
                assert_eq!(
                    socket.peer_addr(),
                    None,
                    "peer_addr should be None before connect"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_peer_addr_some_after_connect() {
        let bind_addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 123);

        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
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
        executor.expect_op(UringOperation::Listen, Cqe::ZEROED);
        executor.expect_op(UringOperation::Connect, Cqe::ZEROED);
        executor.expect_op(UringOperation::Close, Cqe::ZEROED);
        executor
            .block_on(async {
                let socket = make_udp_socket().await;
                let peer = make_test_addr();
                socket.connect(peer).await.expect("connect should succeed");
                assert_eq!(
                    socket.peer_addr(),
                    Some(peer),
                    "peer_addr should be Some after connect"
                );
            })
            .expect("block_on should succeed");
    }
}
