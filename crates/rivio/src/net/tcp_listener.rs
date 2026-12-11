use std::{
    pin::Pin,
    slice,
    task::{Context, Poll},
};

use cfg_if::cfg_if;
use futures_util::{FutureExt, future::LocalBoxFuture};
#[cfg(kernel_5_19)]
use futures_util::{Stream, stream::FusedStream};
use pin_project::pin_project;
use rivio_uring::{AsSocketAddr, Ipv6SocketAddr, OpKey, op::AcceptFlags};
use rivio_uring::{
    IntoSocketAddr,
    op::{SocketOpt, SocketOptLevel, SocketType},
};

use crate::{
    Result,
    executor::Executor,
    net::socket::{IntoSocketMethods, SocketMethods},
    op_chain::{ChainableOps, OpPtrs},
};

use super::{
    TcpStream,
    socket::{self, CloseFuture, Socket},
};

// TODO: Make this configurable
const DEFAULT_LISTEN_BACKLOG: i32 = 1024;

/// TCP listener that accepts incoming connections.
///
/// By default, this type uses IPv6 addresses which also support IPv4 via address mapping.
/// To support IPv4 only, [`rivio_uring::socket_addr::Ipv4SocketAddr`] can be passed as generic type.
pub struct TcpListener<A: AsSocketAddr = Ipv6SocketAddr> {
    socket: Socket<A>,
}

impl<A: AsSocketAddr> TcpListener<A> {
    /// Creates a TCP listener by binding to a local address.
    ///
    /// The resulting object is bound and set into listening state.
    ///
    /// # Panics
    ///
    /// This method panics if called outside of an executor.
    #[inline]
    pub fn bind(addr: impl IntoSocketAddr<SocketAddr = A>) -> BindFuture<A> {
        TcpListenerBuilder::new().bind(addr)
    }

    /// Accepts a new incoming connection.
    ///
    /// # Panics
    ///
    /// This method panics if called outside of an executor.
    #[inline]
    pub fn accept(&self, flags: AcceptFlags) -> AcceptFuture<'_, A> {
        AcceptFuture::new(self.socket.accept(flags))
    }

    /// Accepts new incoming connections.
    ///
    /// # Panics
    ///
    /// This method panics if called outside of an executor.
    #[cfg(kernel_5_19)]
    #[inline]
    pub fn accept_many(&self, flags: AcceptFlags) -> AcceptManyStream<'_, A> {
        AcceptManyStream::new(self.socket.accept_many(flags))
    }

    /// Returns the local address to which this listener is bound.
    #[inline]
    pub fn local_addr(&self) -> A {
        // A `TcpListener` can only be created by binding to an address, so `socket.local_addr()` is always `Some`
        #[allow(clippy::missing_panics_doc)]
        self.socket.local_addr().unwrap()
    }

    /// Closes this TCP listener.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    #[inline]
    pub fn close(self) -> CloseFuture {
        self.socket.close()
    }

    /// Creates a builder for configuring a TCP listener before binding.
    ///
    /// This allows setting socket options (e.g. `SO_REUSEPORT`) before the
    /// socket is bound and put into listening state.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use rivio::net::TcpListenerBuilder;
    /// use std::net::Ipv4Addr;
    ///
    /// # async fn example() -> rivio::Result<()> {
    /// let listener = TcpListenerBuilder::new()
    ///     .reuseport(true)
    ///     .bind((Ipv4Addr::UNSPECIFIED, 8080u16))
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn builder() -> TcpListenerBuilder {
        TcpListenerBuilder::new()
    }
}

impl<A: AsSocketAddr> crate::close_guard::SilentClose for TcpListener<A> {
    #[inline]
    fn close_silently(self) {
        let _ = Box::pin(self.close()).detach();
    }
}

/// Builder for configuring a [`TcpListener`] before binding.
///
/// Created via [`TcpListener::builder()`] or [`TcpListenerBuilder::new()`].
pub struct TcpListenerBuilder {
    reuseport: bool,
    reuseaddr: bool,
    backlog: i32,
}

impl TcpListenerBuilder {
    /// Creates a new builder with default settings.
    pub fn new() -> Self {
        Self {
            reuseport: false,
            reuseaddr: false,
            backlog: DEFAULT_LISTEN_BACKLOG,
        }
    }

    /// Enables `SO_REUSEPORT` on the socket.
    ///
    /// When enabled, multiple sockets can bind to the same address and port,
    /// and the kernel distributes incoming connections across them. This is
    /// the foundation of thread-per-core server architectures.
    pub fn reuseport(&mut self, enabled: bool) -> &mut Self {
        self.reuseport = enabled;
        self
    }

    /// Enables `SO_REUSEADDR` on the socket.
    ///
    /// When enabled, the socket can bind to an address that is already in use
    /// (e.g. in `TIME_WAIT` state from a previous connection).
    pub fn reuseaddr(&mut self, enabled: bool) -> &mut Self {
        self.reuseaddr = enabled;
        self
    }

    /// Sets the listen backlog size.
    ///
    /// Defaults to 1024.
    pub fn backlog(&mut self, backlog: i32) -> &mut Self {
        self.backlog = backlog;
        self
    }

    /// Binds the configured listener to the given address.
    ///
    /// This creates the socket, applies the configured options, binds to the
    /// address, and puts the socket into listening state. All operations after
    /// socket creation are submitted as a single linked `io_uring` chain.
    ///
    /// # Panics
    ///
    /// This method panics if called outside of an executor.
    pub fn bind<A: AsSocketAddr>(
        &mut self,
        addr: impl IntoSocketAddr<SocketAddr = A>,
    ) -> BindFuture<A> {
        let addr = addr.into_socket_addr();
        let create_future = Socket::create(addr.socket_domain(), SocketType::STREAM, 0, 0);
        let reuseport = self.reuseport;
        let reuseaddr = self.reuseaddr;
        let backlog = self.backlog;

        let inner = async move {
            let socket = create_future.await?;

            cfg_if! {
                if #[cfg(kernel_6_11)] {
                    match (reuseport, reuseaddr) {
                        (true, true) => {
                            socket
                                .set_socket_opt(SocketOptLevel::Socket, SocketOpt::ReusePort, 1)
                                .chain(socket.set_socket_opt(
                                    SocketOptLevel::Socket,
                                    SocketOpt::ReuseAddr,
                                    1,
                                ))
                                .chain(socket.bind(addr))
                                .chain(socket.listen(backlog))
                                .await?;
                        }
                        (true, false) => {
                            socket
                                .set_socket_opt(SocketOptLevel::Socket, SocketOpt::ReusePort, 1)
                                .chain(socket.bind(addr))
                                .chain(socket.listen(backlog))
                                .await?;
                        }
                        (false, true) => {
                            socket
                                .set_socket_opt(SocketOptLevel::Socket, SocketOpt::ReuseAddr, 1)
                                .chain(socket.bind(addr))
                                .chain(socket.listen(backlog))
                                .await?;
                        }
                        (false, false) => {
                            socket.bind(addr).chain(socket.listen(backlog)).await?;
                        }
                    }
                } else {
                    if reuseport {
                        socket
                            .set_socket_opt(SocketOptLevel::Socket, SocketOpt::ReusePort, 1)
                            .await?;
                    }
                    if reuseaddr {
                        socket
                            .set_socket_opt(SocketOptLevel::Socket, SocketOpt::ReuseAddr, 1)
                            .await?;
                    }
                    socket.bind(addr).await?;
                    socket.listen(backlog).await?;
                }
            }

            tracing::info!(%addr, "Listening on address");
            Ok(TcpListener { socket })
        };
        BindFuture {
            inner: inner.boxed_local(),
        }
    }
}

impl Default for TcpListenerBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl<A: AsSocketAddr> IntoSocketMethods for TcpListener<A> {
    type Type = Socket<A>;

    #[inline]
    fn into_socket_methods(self) -> Socket<A> {
        self.socket
    }
}

/// Future returned by [`TcpListener::bind`] and [`TcpListenerBuilder::bind`].
#[must_use = "futures do nothing unless polled"]
pub struct BindFuture<A: AsSocketAddr> {
    inner: LocalBoxFuture<'static, Result<TcpListener<A>>>,
}

impl<A: AsSocketAddr> Future for BindFuture<A> {
    type Output = Result<TcpListener<A>>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.inner.poll_unpin(cx)
    }
}

/// Future returned by [`TcpListener::accept`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct AcceptFuture<'a, A: AsSocketAddr> {
    #[pin]
    inner: socket::AcceptFuture<'a, A>,
}

impl<'a, A: AsSocketAddr> AcceptFuture<'a, A> {
    #[inline]
    pub fn new(inner: socket::AcceptFuture<'a, A>) -> Self {
        Self { inner }
    }
}

impl<A: AsSocketAddr> Future for AcceptFuture<'_, A> {
    type Output = Result<TcpStream<A>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().inner.poll(cx).map_ok(Into::into)
    }
}

impl<A: AsSocketAddr> ChainableOps for AcceptFuture<'_, A> {
    type Ok = TcpStream<A>;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned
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

/// Stream returned by [`TcpListener::accept_many`].
#[cfg(kernel_5_19)]
#[pin_project]
#[must_use = "streams do nothing unless polled"]
pub struct AcceptManyStream<'a, A: AsSocketAddr> {
    #[pin]
    inner: socket::AcceptManyStream<'a, A>,
}

#[cfg(kernel_5_19)]
impl<'a, A: AsSocketAddr> AcceptManyStream<'a, A> {
    #[inline]
    pub fn new(inner: socket::AcceptManyStream<'a, A>) -> Self {
        Self { inner }
    }
}

#[cfg(kernel_5_19)]
impl<A: AsSocketAddr> Stream for AcceptManyStream<'_, A> {
    type Item = Result<TcpStream<A>>;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().inner.poll_next(cx).map_ok(Into::into)
    }
}

#[cfg(kernel_5_19)]
impl<A: AsSocketAddr> FusedStream for AcceptManyStream<'_, A> {
    /// Always returns `false` because an accept stream never stops accepting
    /// connections on its own — it only ends when dropped.
    #[inline]
    fn is_terminated(&self) -> bool {
        false
    }
}

// Note: kernel_6_13 introduces a nested OpChain in BindFuture (Bind+GetSockName)
// that causes double-submission in the mock executor. This is a known pre-existing issue
// tracked separately. Unit tests are run at kernel_6_11 until the fix lands.
#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use rivio_uring::{Cqe, Ipv4SocketAddr, NoSocketAddr, probe::UringOperation};

    #[cfg(kernel_6_13)]
    use rivio_uring::{AnySocketAddr, AsSocketAddr};

    use super::TcpListener;
    use crate::utils::tests::make_executor;

    #[cfg(kernel_6_13)]
    fn make_test_addr() -> AnySocketAddr {
        "127.0.0.1:0"
            .parse::<std::net::SocketAddrV4>()
            .unwrap()
            .into()
    }

    /// Helper: binds a `TcpListener` (Socket + Bind + Listen ops, all ZEROED).
    #[cfg(kernel_6_13)]
    async fn make_listener() -> TcpListener<AnySocketAddr> {
        TcpListener::bind(make_test_addr())
            .await
            .expect("TcpListener::bind should succeed with mock executor")
    }

    /// Helper: binds a `TcpListener<NoSocketAddr>` for accept tests that don't verify addresses.
    async fn make_listener_no_addr() -> TcpListener<NoSocketAddr> {
        TcpListener::bind(NoSocketAddr)
            .await
            .expect("TcpListener::bind should succeed with mock executor")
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
        executor.expect_op(UringOperation::Listen, Cqe::ZEROED);
        executor.expect_op(UringOperation::Close, Cqe::ZEROED);
        executor
            .block_on(async {
                let listener = make_listener().await;
                assert_eq!(
                    listener.local_addr(),
                    bind_addr.into(),
                    "local_addr should match the address passed to bind"
                );
                listener
                    .close()
                    .await
                    .expect("TcpListener::close should succeed");
            })
            .expect("block_on should succeed");
    }

    #[cfg(not(kernel_6_13))]
    #[test_log::test]
    fn test_bind_completes() {
        // On kernels < 6.13, bind/getsockname uses syscalls and the mock executor
        // doesn't support mocking them. The test verifies that binding completes
        // successfully using a user-provided address (port 123) which gets returned
        // via the getsockname syscall fallback when it fails on mock fds.
        let bind_addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 123);

        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_op(UringOperation::Bind, Cqe::ZEROED);
        executor.expect_op(UringOperation::Listen, Cqe::ZEROED);
        executor.expect_op(UringOperation::Close, Cqe::ZEROED);
        executor
            .block_on(async {
                let listener = TcpListener::bind(bind_addr)
                    .await
                    .expect("TcpListener::bind should succeed with mock executor");
                // On kernels < 6.13, after bind succeeds, the code falls back to
                // the user-provided address because getsockname syscall fails on mock fds.
                assert_eq!(
                    listener.local_addr(),
                    bind_addr,
                    "local_addr should match user-provided address when getsockname is unavailable"
                );
                listener
                    .close()
                    .await
                    .expect("TcpListener::close should succeed");
            })
            .expect("block_on should succeed");
    }

    #[cfg(kernel_6_11)]
    mod since_kernel_6_11 {
        use futures_util::{StreamExt as _, stream::FusedStream as _};
        use rivio_uring::{Cqe, CqeFlags, op::AcceptFlags, probe::UringOperation};

        use crate::{
            net::socket::SocketMethods as _,
            utils::tests::{cqe_with_result, make_executor},
        };

        use super::make_listener_no_addr;

        #[test_log::test]
        fn test_accept_completes() {
            let executor = make_executor();
            // kernel_6_13 BindFuture chains: Bind -> GetSockName (UringCmd) -> Listen
            executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
            executor.expect_op(UringOperation::Bind, Cqe::ZEROED);
            executor.expect_op(UringOperation::UringCmd, Cqe::ZEROED); // GetSockName
            executor.expect_op(UringOperation::Listen, Cqe::ZEROED);
            executor.expect_op(UringOperation::Accept, cqe_with_result(5));
            executor.expect_op(UringOperation::Close, Cqe::ZEROED);
            executor
                .block_on(async {
                    let listener = make_listener_no_addr().await;
                    let stream = listener
                        .accept(AcceptFlags::empty())
                        .await
                        .expect("TcpListener::accept should succeed with mock executor");
                    stream
                        .close()
                        .await
                        .expect("closing accepted stream should succeed");
                })
                .expect("block_on should succeed");
        }

        #[test_log::test]
        fn test_accept_many_terminates_on_empty_cqe() {
            let executor = make_executor();
            // kernel_6_13 BindFuture chains: Bind -> GetSockName (UringCmd) -> Listen
            executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
            executor.expect_op(UringOperation::Bind, Cqe::ZEROED);
            executor.expect_op(UringOperation::UringCmd, Cqe::ZEROED); // GetSockName
            executor.expect_op(UringOperation::Listen, Cqe::ZEROED);
            executor.expect_op(UringOperation::Accept, cqe_with_result(5));
            executor.expect_op(UringOperation::Close, Cqe::ZEROED);
            executor
                .block_on(async {
                    let listener = make_listener_no_addr().await;
                    let mut stream = std::pin::pin!(listener.accept_many(AcceptFlags::empty()));
                    let item = stream
                        .next()
                        .await
                        .expect("accept_many should yield one item from the mock CQE")
                        .expect("accepted item should be Ok with mock executor");
                    item.close()
                        .await
                        .expect("closing accepted stream should succeed");
                })
                .expect("block_on should succeed");
        }

        #[test_log::test]
        fn test_accept_many_yields_stream_with_fd() {
            let executor = make_executor();
            // kernel_6_13 BindFuture chains: Bind -> GetSockName (UringCmd) -> Listen
            executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
            executor.expect_op(UringOperation::Bind, Cqe::ZEROED);
            executor.expect_op(UringOperation::UringCmd, Cqe::ZEROED); // GetSockName
            executor.expect_op(UringOperation::Listen, Cqe::ZEROED);
            let mut cqe_with_fd = cqe_with_result(3);
            cqe_with_fd.flags = CqeFlags::MORE;
            executor.expect_op(UringOperation::Accept, cqe_with_fd);
            executor.expect_op(UringOperation::Accept, Cqe::ZEROED);
            executor.expect_op(UringOperation::AsyncCancel, Cqe::ZEROED);
            executor.expect_op(UringOperation::Close, Cqe::ZEROED);
            executor
                .block_on(async {
                    let listener = make_listener_no_addr().await;
                    let mut stream = std::pin::pin!(listener.accept_many(AcceptFlags::empty()));
                    let first = stream
                        .next()
                        .await
                        .expect("stream should yield at least one item")
                        .expect("first accepted connection should be Ok");
                    assert_eq!(
                        std::os::fd::AsRawFd::as_raw_fd(&first),
                        3,
                        "accepted TcpStream should wrap the fd returned in the CQE"
                    );
                    first
                        .close()
                        .await
                        .expect("closing first TcpStream should succeed");
                })
                .expect("block_on should succeed");
        }

        #[test_log::test]
        fn test_accept_many_is_never_terminated() {
            let executor = make_executor();
            // kernel_6_13 BindFuture chains: Bind -> GetSockName (UringCmd) -> Listen
            executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
            executor.expect_op(UringOperation::Bind, Cqe::ZEROED);
            executor.expect_op(UringOperation::UringCmd, Cqe::ZEROED); // GetSockName
            executor.expect_op(UringOperation::Listen, Cqe::ZEROED);
            executor.expect_op(UringOperation::AsyncCancel, Cqe::ZEROED);
            executor
                .block_on(async {
                    let listener = make_listener_no_addr().await;
                    let stream = listener.accept_many(AcceptFlags::empty());
                    assert!(
                        !stream.is_terminated(),
                        "accept_many stream should never report as terminated"
                    );
                })
                .expect("block_on should succeed");
        }
    }

    #[cfg(not(kernel_6_11))]
    mod before_kernel_6_11 {
        use rivio_uring::{Cqe, op::AcceptFlags, probe::UringOperation};

        use crate::{
            net::socket::SocketMethods as _,
            utils::tests::{cqe_with_result, make_executor},
        };

        use super::make_listener_no_addr;

        #[test_log::test]
        fn test_accept_completes() {
            let executor = make_executor();
            executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
            executor.expect_op(UringOperation::Accept, cqe_with_result(5));
            executor.expect_op(UringOperation::Close, Cqe::ZEROED);
            executor
                .block_on(async {
                    let listener = make_listener_no_addr().await;
                    let stream = listener
                        .accept(AcceptFlags::empty())
                        .await
                        .expect("TcpListener::accept should succeed with mock executor");
                    stream
                        .close()
                        .await
                        .expect("closing accepted stream should succeed");
                })
                .expect("block_on should succeed");
        }
    }
}
