use std::{
    cell::Cell,
    marker::PhantomData,
    os::fd::AsRawFd,
    pin::Pin,
    rc::Rc,
    slice,
    task::{Context, Poll},
};

#[cfg(not(kernel_6_13))]
use std::mem::MaybeUninit;

#[cfg(kernel_6_1)]
use std::fmt::Debug;

use cfg_if::cfg_if;
use error_stack::Report;
use futures_util::future::FusedFuture;
use futures_util::ready;
use pin_project::pin_project;
use rivio_uring::op::{SocketDomain, SocketOpt, SocketOptLevel, SocketOptValue, SocketType};
use rivio_uring::{
    AsSocketAddr, OpKey,
    fd::Fd,
    op::{
        Accept, AcceptFlags, Close, Connect, IntoReadKind, IntoRecvKind, IntoRecvMsgKind,
        IntoSendKind, IntoSendMsgKind, IntoWriteKind, Op, OpResult, Read, ReadKind, Recv,
        RecvFlags, RecvKind, RecvMsg, RecvMsgFlags, RecvMsgKind, RecvMsgResult, ResumableSendKind,
        Send, SendFlags, SendKind, SendMsg, SendMsgFlags, SendMsgKind, StoresOp, Write, WriteKind,
    },
};

#[cfg(kernel_5_19)]
use futures_util::Stream;
#[cfg(kernel_5_19)]
use futures_util::stream::FusedStream;
#[cfg(kernel_6_13)]
use rivio_uring::op::GetSockName;
#[cfg(kernel_6_7)]
use rivio_uring::op::SetSocketOpt;
#[cfg(kernel_5_19)]
use rivio_uring::op::{AcceptMultishot, Socket as SocketOp};
#[cfg(kernel_6_11)]
use rivio_uring::op::{Bind, Listen};
#[cfg(kernel_6_0)]
use rivio_uring::op::{
    IntoSendZcKind, ResumableSendZcKind, SendMsgZc, SendZc, SendZcFlags, SendZcKind,
};
#[cfg(kernel_6_1)]
use rivio_uring::op::{
    ProvidedBufferSource, ReadMultishot, RecvMsgMultishot, RecvMsgMultishotModifier,
    RecvMsgMultishotResult, UsingGroup,
};

use crate::{
    Error, Result,
    executor::{Executor, WeakExecutor},
    fd_table::FdSlot,
    io::{AsyncRead, AsyncWrite},
    op_chain::{Chainable, ChainableOps, OpPtrs},
    op_future::{OpFuture, RecoverableOpFuture},
    recoverable::RecoverableFuture,
};

#[cfg(kernel_6_13)]
use crate::op_chain::OpChain;
#[cfg(any(kernel_5_19, kernel_6_1))]
use crate::op_stream::OpStream;

/// Boxed address storage for [`Socket`].
///
/// Addresses are rarely accessed on the hot path, and boxing them significantly reduces
/// the size of the socket (and any futures that contain it), cutting `memmove` overhead.
struct SocketAddrs<A: AsSocketAddr> {
    local: Cell<Option<A>>,
    peer: Cell<Option<A>>,
}

impl<A: AsSocketAddr> SocketAddrs<A> {
    #[allow(clippy::unnecessary_box_returns)] // intentionally boxed to reduce Socket size
    fn new(local: Option<A>, peer: Option<A>) -> Box<Self> {
        Box::new(Self {
            local: Cell::new(local),
            peer: Cell::new(peer),
        })
    }
}

/// Wrapper around a socket that uses socket-related ``io_uring`` operations internally.
///
/// # Closing
///
/// Every socket handle should be closed using [`Socket::close`]. If the socket is dropped
/// without an explicit close, the fd table will attempt an asynchronous close and
/// emit a diagnostic warning.
#[derive(derive_more::Debug)]
#[must_use = "sockets are closed when dropped"]
pub struct Socket<A: AsSocketAddr> {
    #[debug(skip)]
    executor: WeakExecutor,
    #[debug(skip)]
    addrs: Box<SocketAddrs<A>>,
    slot: FdSlot,
}

/// Helper trait that collects all methods available on a socket.
pub trait SocketMethods: rivio_uring::fd::AsFd + 'static {
    type Addr: AsSocketAddr;
    type AcceptResult;

    type BindFuture<'s>: Future<Output = Result<()>> + 's
    where
        Self: 's;
    type ListenFuture<'s>: Future<Output = Result<()>> + 's
    where
        Self: 's;
    type AcceptFuture<'s>: Future<Output = Result<Self::AcceptResult>> + 's
    where
        Self: 's;
    #[cfg(kernel_5_19)]
    type AcceptManyStream<'s>: Stream<Item = Result<Self::AcceptResult>> + 's
    where
        Self: 's;
    type ConnectFuture<'s>: Future<Output = Result<()>> + 's
    where
        Self: 's;
    type SendFuture<'s, K: SendKind>: RecoverableFuture<Ok = K::Ok, Recoverable = K>
        + Chainable<Ok = K::Ok>
        + 's
    where
        Self: 's;
    #[cfg(kernel_6_0)]
    type SendZcFuture<'s, K: SendZcKind>: RecoverableFuture<Ok = K::Ok, Recoverable = K>
        + Chainable<Ok = K::Ok>
        + 's
    where
        Self: 's;
    #[cfg(kernel_6_0)]
    type SendMsgZcFuture<'s, K: SendMsgKind>: RecoverableFuture<Ok = K::Ok, Recoverable = K> + 's
    where
        Self: 's;
    type RecvFuture<'s, K: RecvKind>: RecoverableFuture<Ok = K::Ok, Recoverable = K>
        + Chainable<Ok = K::Ok>
        + 's
    where
        Self: 's;
    #[cfg(kernel_6_1)]
    type RecvManyStream<'s, S: ProvidedBufferSource + Debug + Unpin + 'static>: Stream<Item = Result<S::Buffer>>
        + 's
    where
        Self: 's;
    type RecvMsgFuture<'s, K: RecvMsgKind>: Future<Output = Result<RecvMsgResult<K::Addr, K::Ok, K::CmsgBuffer>>>
        + 's
    where
        Self: 's;
    type SendMsgFuture<'s, K: SendMsgKind>: Future<Output = Result<K::Ok>> + 's
    where
        Self: 's;
    #[cfg(kernel_6_1)]
    type RecvMsgManyStream<'s, S: ProvidedBufferSource + Debug + Unpin + 'static>: Stream<Item = Result<RecvMsgMultishotResult<Self::Addr, S::Buffer>>>
        + 's
    where
        Self: 's;
    type CloseFuture: Future<Output = Result<()>>;
    type SetSocketOptFuture<'s, V: SocketOptValue>: Future<Output = Result<()>> + 's
    where
        Self: 's;

    /// Returns the local address to which this socket is bound, if any.
    fn local_addr(&self) -> Option<Self::Addr>;

    /// Returns the remote address to which this socket is connected, if any.
    fn peer_addr(&self) -> Option<Self::Addr>;

    /// Returns the raw file descriptor assigned to this socket.
    fn as_raw_fd(&self) -> std::os::fd::RawFd;

    /// Binds the socket to a given address.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    fn bind(&self, addr: Self::Addr) -> Self::BindFuture<'_>;

    /// Sets this socket into listening state, allowing it to accept new connections via [`Socket::accept`].
    ///
    /// Depending on the socket domain, the socket must be bound using [`Socket::bind`] before listening is possible.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    fn listen(&self, backlog: i32) -> Self::ListenFuture<'_>;

    /// Waits for a new incoming connection.
    ///
    /// The socket must be in a listening state to be able to accept connections.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    fn accept(&self, flags: AcceptFlags) -> Self::AcceptFuture<'_>;

    /// Waits for new incoming connections.
    ///
    /// The socket must be in a listening state to be able to accept connections.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    #[cfg(kernel_5_19)]
    fn accept_many(&self, flags: AcceptFlags) -> Self::AcceptManyStream<'_>;

    /// Connects this socket to a remote address.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    fn connect(&self, addr: Self::Addr) -> Self::ConnectFuture<'_>;

    /// Sends data via this socket.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    fn send<K: IntoSendKind + 'static>(
        &self,
        kind: K,
        flags: SendFlags,
    ) -> Self::SendFuture<'_, K::Kind>;

    /// Sends data via this socket using zero-copy (kernel page pinning).
    ///
    /// Unlike [`send`](Self::send), the kernel pins the user-space buffer pages
    /// and transmits directly without `copy_from_user`. The future resolves only
    /// after the kernel confirms the buffer is safe to reuse (two-phase CQE).
    ///
    /// Beneficial for payloads larger than ~4 KiB. For small payloads the setup
    /// overhead outweighs the copy savings — prefer regular [`send`](Self::send).
    ///
    /// Requires kernel 6.0+.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    #[cfg(kernel_6_0)]
    fn send_zc<K: IntoSendZcKind + 'static>(
        &self,
        kind: K,
        flags: SendFlags,
    ) -> Self::SendZcFuture<'_, K::Kind>;

    /// Sends a message via this socket using zero-copy I/O.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    #[cfg(kernel_6_0)]
    fn sendmsg_zc<K: IntoSendMsgKind + 'static>(
        &self,
        kind: K,
        flags: SendMsgFlags,
    ) -> Self::SendMsgZcFuture<'_, K::Kind>;

    /// Receives data via this socket.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    fn recv<K: IntoRecvKind + 'static>(
        &self,
        kind: K,
        flags: RecvFlags,
    ) -> Self::RecvFuture<'_, K::Kind>;

    /// Receives data continuously via this socket.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    #[cfg(kernel_6_1)]
    fn recv_many<S: ProvidedBufferSource + Debug + Unpin + 'static>(
        &self,
        group: UsingGroup<S>,
        flags: RecvFlags,
    ) -> Self::RecvManyStream<'_, S>;

    /// Receives a message via this socket.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    fn recvmsg<K: IntoRecvMsgKind + 'static>(
        &self,
        kind: K,
        flags: RecvMsgFlags,
    ) -> Self::RecvMsgFuture<'_, K::Kind>;

    /// Sends a message via this socket.
    ///
    /// Unlike [`send`](Self::send), this method supports specifying a destination address
    /// (required for unconnected UDP sockets) and attaching ancillary control data
    /// (e.g. `SCM_RIGHTS` for file descriptor passing) via the [`SendMsgKind`]
    /// implementation or helper combinators like
    /// [`IntoSendMsgKind::to_address`].
    ///
    /// Returns `(remaining_buffer, bytes_sent)` on success. If all bytes were sent,
    /// `remaining_buffer` will be empty.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use rivio::{Result, net::socket::{Socket, SocketMethods}};
    /// # use rivio_uring::{Ipv4SocketAddr, op::{SocketDomain, SocketType, SendMsgFlags, IntoSendMsgKind}};
    /// # use std::net::Ipv4Addr;
    /// #[rivio::main]
    /// async fn main() -> Result<()> {
    ///     let receiver = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    ///     let port = receiver.local_addr().unwrap().port();
    ///     let socket: Socket<Ipv4SocketAddr> =
    ///         Socket::create(SocketDomain::Inet, SocketType::DGRAM, 0, 0).await?;
    ///     let dest = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, port);
    ///     let (_remaining, bytes_sent) = socket
    ///         .sendmsg((&b"hello"[..]).to_address(dest), SendMsgFlags::default())
    ///         .await?;
    ///     assert_eq!(bytes_sent, 5);
    ///     Ok(())
    /// }
    /// ```
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    fn sendmsg<K: IntoSendMsgKind + 'static>(
        &self,
        kind: K,
        flags: SendMsgFlags,
    ) -> Self::SendMsgFuture<'_, K::Kind>;

    /// Receives messages continuously via this socket.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    #[cfg(kernel_6_1)]
    fn recvmsg_many<S: ProvidedBufferSource + Debug + Unpin + 'static>(
        &self,
        group: UsingGroup<S>,
        control_len: usize,
        flags: RecvMsgFlags,
        modifier: RecvMsgMultishotModifier,
    ) -> Self::RecvMsgManyStream<'_, S>;

    /// Sets a socket option.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    fn set_socket_opt<V: SocketOptValue>(
        &self,
        level: SocketOptLevel,
        optname: SocketOpt,
        value: V,
    ) -> Self::SetSocketOptFuture<'_, V>;

    /// Sends data via this socket, retrying on partial sends until the entire
    /// buffer is drained.
    ///
    /// # Errors
    ///
    /// Returns an error if any individual send fails, or [`Error::WriteZero`]
    /// if a send completes with zero bytes while data remains.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use rivio::{Result, net::socket::{Socket, SocketMethods}};
    /// # use rivio_uring::{Ipv4SocketAddr, op::SendFlags};
    /// #[rivio::main]
    /// async fn main() -> Result<()> {
    ///     # let socket: Socket<Ipv4SocketAddr> = todo!();
    ///     let data: &'static [u8] = b"hello world";
    ///     socket.send_all(data, SendFlags::empty()).await?;
    ///     # Ok(())
    /// }
    /// ```
    fn send_all<K: IntoSendKind + 'static>(&self, kind: K, flags: SendFlags) -> SendAll<'_>
    where
        K::Kind: ResumableSendKind,
        Self: Sized,
    {
        let kind = kind.into_send_kind();
        SendAll(Box::pin(async move {
            let mut current = kind;
            loop {
                let remaining_before = SendKind::remaining(&current);
                if remaining_before == 0 {
                    return Ok(());
                }
                let ok = self.send(current, flags).await?;
                match <K::Kind as ResumableSendKind>::resume(ok) {
                    None => return Ok(()),
                    Some(next) => {
                        if SendKind::remaining(&next) >= remaining_before {
                            return Err(Report::new(Error::WriteZero));
                        }
                        current = next;
                    }
                }
            }
        }))
    }

    /// Sends data via this socket using zero-copy, retrying on partial sends
    /// until the entire buffer is drained.
    ///
    /// Requires kernel 6.0+.
    ///
    /// # Errors
    ///
    /// Returns an error if any individual send fails, or [`Error::WriteZero`]
    /// if a send completes with zero bytes while data remains.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use rivio::{Result, net::socket::{Socket, SocketMethods}};
    /// # use rivio_uring::{Ipv4SocketAddr, op::SendFlags};
    /// #[rivio::main]
    /// async fn main() -> Result<()> {
    ///     # let socket: Socket<Ipv4SocketAddr> = todo!();
    ///     let data: &'static [u8] = b"hello world";
    ///     socket.send_zc_all(data, SendFlags::empty()).await?;
    ///     # Ok(())
    /// }
    /// ```
    #[cfg(kernel_6_0)]
    fn send_zc_all<K: IntoSendZcKind + 'static>(&self, kind: K, flags: SendFlags) -> SendZcAll<'_>
    where
        K::Kind: ResumableSendZcKind,
        Self: Sized,
    {
        let kind = kind.into_send_zc_kind();
        SendZcAll(Box::pin(async move {
            let mut current = kind;
            loop {
                let remaining_before = SendZcKind::remaining(&current);
                if remaining_before == 0 {
                    return Ok(());
                }
                let ok = self.send_zc(current, flags).await?;
                match <K::Kind as ResumableSendZcKind>::resume(ok) {
                    None => return Ok(()),
                    Some(next) => {
                        if SendZcKind::remaining(&next) >= remaining_before {
                            return Err(Report::new(Error::WriteZero));
                        }
                        current = next;
                    }
                }
            }
        }))
    }

    /// Transfers file contents to this socket using zero-copy splice through a pipe.
    ///
    /// This is equivalent to calling [`zerocopy::sendfile`](crate::zerocopy::sendfile)
    /// with `self` as the destination. The data flows through a kernel pipe
    /// without being copied into user space. When kTLS is enabled on this
    /// socket, the kernel encrypts the data transparently.
    ///
    /// # Errors
    ///
    /// Returns an error if pipe creation or any splice operation fails.
    ///
    /// # Panics
    ///
    /// Panics if called outside of an executor.
    #[cfg(kernel_5_7)]
    fn sendfile<'a>(
        &'a self,
        src: &'a impl crate::fs::IoDescriptor,
        offset: u64,
        len: u64,
    ) -> crate::zerocopy::SendfileFuture<'a>
    where
        Self: Sized,
    {
        crate::zerocopy::SendfileFuture::new(src, self, offset, len)
    }

    /// Closes this socket.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone.
    fn close(self) -> Self::CloseFuture;
}

/// Conversion trait for types that can provide a [`SocketMethods`] implementor.
///
/// This enables APIs to accept [`TcpListener`](super::TcpListener),
/// [`TcpStream`](super::TcpStream), raw [`Socket`], or any [`SocketMethods`]
/// implementor uniformly.
///
/// A blanket implementation is provided for all types that already implement
/// [`SocketMethods`] (identity conversion).  Types like
/// [`TcpListener`](super::TcpListener) that wrap a socket without implementing
/// [`SocketMethods`] directly provide an explicit implementation that unwraps
/// the inner socket.
pub trait IntoSocketMethods {
    /// The resulting type that implements [`SocketMethods`].
    type Type: SocketMethods;

    /// Converts `self` into a [`SocketMethods`] implementor.
    fn into_socket_methods(self) -> Self::Type;
}

impl<T: SocketMethods> IntoSocketMethods for T {
    type Type = T;

    #[inline]
    fn into_socket_methods(self) -> T {
        self
    }
}

impl<A: AsSocketAddr> Socket<A> {
    /// Creates a socket.
    ///
    /// The socket domain is inferred from the socket address type `A`,
    /// but the type, protocol and flags must be specified.
    ///
    /// The created socket is not yet bound to any address or configured for any purpose.
    ///
    /// # Panics
    ///
    /// This method panics if called outside of an executor.
    #[inline]
    pub fn create(
        domain: SocketDomain,
        r#type: SocketType,
        protocol: i32,
        flags: u32,
    ) -> CreateFuture<A> {
        let executor = Executor::current().expect("`Socket::create` called outside of an executor");
        CreateFuture::new(executor, domain, r#type, protocol, flags)
    }

    /// Creates a socket by wrapping an existing raw file descriptor.
    ///
    /// # Safety
    ///
    /// The caller must ensure that the file descriptor is a valid socket.
    ///
    /// # Panics
    ///
    /// This method panics if called outside of an executor.
    #[inline]
    pub unsafe fn from_raw_fd(raw_fd: std::os::fd::RawFd) -> Self {
        let executor =
            Executor::current().expect("`Socket::from_raw_fd` called outside of an executor");
        let slot = executor.register_fd(raw_fd);
        Self {
            executor: executor.downgrade(),
            addrs: SocketAddrs::new(None, None),
            slot,
        }
    }

    /// Promotes this socket's descriptor to a fixed file for improved I/O performance.
    ///
    /// After promotion, all I/O operations on this socket will use `IOSQE_FIXED_FILE`,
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
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::promote_to_fixed` called but executor is already gone");
        executor.promote_fd_to_fixed(&mut self.slot)
    }
}

impl<A: AsSocketAddr> SocketMethods for Socket<A> {
    type Addr = A;
    type AcceptResult = Self;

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
        = ConnectFuture<'s, A>
    where
        Self: 's;
    type SendFuture<'s, K: SendKind>
        = SendFuture<'s, K>
    where
        Self: 's;
    #[cfg(kernel_6_0)]
    type SendZcFuture<'s, K: SendZcKind>
        = SendZcFuture<'s, K>
    where
        Self: 's;
    #[cfg(kernel_6_0)]
    type SendMsgZcFuture<'s, K: SendMsgKind>
        = SendMsgZcFuture<'s, K>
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
        self.addrs.local.get()
    }

    #[inline]
    fn peer_addr(&self) -> Option<A> {
        self.addrs.peer.get()
    }

    #[inline]
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        AsRawFd::as_raw_fd(self)
    }

    #[inline]
    fn bind(&self, addr: A) -> BindFuture<'_, A> {
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::bind` called but executor is already gone");
        BindFuture::new(
            executor,
            // SAFETY: The FdSlot outlives this future (bound by 's lifetime on &self.addrs.local).
            unsafe { self.slot.token().erase_lifetime() },
            addr,
            &self.addrs.local,
        )
    }

    #[inline]
    fn listen(&self, backlog: i32) -> Self::ListenFuture<'_> {
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::listen` called but executor is already gone");
        ListenFuture::new(executor, self.slot.token(), backlog)
    }

    #[inline]
    fn accept(&self, flags: AcceptFlags) -> Self::AcceptFuture<'_> {
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::accept` called but executor is already gone");
        AcceptFuture::new(executor, self.slot.token(), flags, self.addrs.local.get())
    }

    #[cfg(kernel_5_19)]
    fn accept_many(&self, flags: AcceptFlags) -> Self::AcceptManyStream<'_> {
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::accept_many` called but executor is already gone");
        AcceptManyStream::new(executor, self.slot.token(), flags, self.addrs.local.get())
    }

    #[inline]
    fn connect(&self, addr: A) -> ConnectFuture<'_, A> {
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::connect` called but executor is already gone");
        ConnectFuture::new(
            executor,
            // SAFETY: The FdSlot outlives this future (bound by 's lifetime on &self.addrs.peer).
            unsafe { self.slot.token().erase_lifetime() },
            addr,
            &self.addrs.peer,
        )
    }

    #[inline]
    fn send<K: IntoSendKind + 'static>(
        &self,
        kind: K,
        flags: SendFlags,
    ) -> Self::SendFuture<'_, K::Kind> {
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::send` called but executor is already gone");
        SendFuture::new(executor, self.slot.token(), kind.into_send_kind(), flags)
    }

    #[cfg(kernel_6_0)]
    #[inline]
    fn send_zc<K: IntoSendZcKind + 'static>(
        &self,
        kind: K,
        flags: SendFlags,
    ) -> Self::SendZcFuture<'_, K::Kind> {
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::send_zc` called but executor is already gone");
        SendZcFuture::new(executor, self.slot.token(), kind.into_send_zc_kind(), flags)
    }

    #[cfg(kernel_6_0)]
    #[inline]
    fn sendmsg_zc<K: IntoSendMsgKind + 'static>(
        &self,
        kind: K,
        flags: SendMsgFlags,
    ) -> Self::SendMsgZcFuture<'_, K::Kind> {
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::sendmsg_zc` called but executor is already gone");
        SendMsgZcFuture::new(
            executor,
            self.slot.token(),
            kind.into_send_msg_kind(),
            flags,
        )
    }

    #[inline]
    fn recv<K: IntoRecvKind + 'static>(
        &self,
        kind: K,
        flags: RecvFlags,
    ) -> Self::RecvFuture<'_, K::Kind> {
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::recv` called but executor is already gone");
        RecvFuture::new(executor, self.slot.token(), kind.into_recv_kind(), flags)
    }

    #[cfg(kernel_6_1)]
    #[inline]
    fn recv_many<S: ProvidedBufferSource + Debug + Unpin + 'static>(
        &self,
        group: UsingGroup<S>,
        flags: RecvFlags,
    ) -> Self::RecvManyStream<'_, S> {
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::recv_many` called but executor is already gone");
        RecvManyStream::new(executor, self.slot.token(), group, flags)
    }

    #[inline]
    fn recvmsg<K: IntoRecvMsgKind + 'static>(
        &self,
        kind: K,
        flags: RecvMsgFlags,
    ) -> Self::RecvMsgFuture<'_, K::Kind> {
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::recvmsg` called but executor is already gone");
        RecvMsgFuture::new(
            executor,
            self.slot.token(),
            kind.into_recv_msg_kind(),
            flags,
        )
    }

    #[inline]
    fn sendmsg<K: IntoSendMsgKind + 'static>(
        &self,
        kind: K,
        flags: SendMsgFlags,
    ) -> Self::SendMsgFuture<'_, K::Kind> {
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::sendmsg` called but executor is already gone");
        SendMsgFuture::new(
            executor,
            self.slot.token(),
            kind.into_send_msg_kind(),
            flags,
        )
    }

    #[cfg(kernel_6_1)]
    #[inline]
    fn recvmsg_many<S: ProvidedBufferSource + Debug + Unpin + 'static>(
        &self,
        group: UsingGroup<S>,
        control_len: usize,
        flags: RecvMsgFlags,
        modifier: RecvMsgMultishotModifier,
    ) -> Self::RecvMsgManyStream<'_, S> {
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::recvmsg` called but executor is already gone");
        RecvMsgManyStream::new(
            executor,
            self.slot.token(),
            group,
            control_len,
            flags,
            modifier,
        )
    }

    #[inline]
    fn set_socket_opt<V: SocketOptValue>(
        &self,
        level: SocketOptLevel,
        optname: SocketOpt,
        value: V,
    ) -> SetSocketOptFuture<'_, V> {
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::set_socket_opt` called but executor is already gone");
        SetSocketOptFuture::new(executor, self.slot.token(), level, optname, value)
    }

    #[inline]
    fn close(self) -> CloseFuture {
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::close` called but executor is already gone");
        CloseFuture::from_op_future(executor.close_fd(self.slot))
    }
}

impl<A: AsSocketAddr> crate::close_guard::SilentClose for Socket<A> {
    #[inline]
    fn close_silently(self) {
        let _ = Box::pin(SocketMethods::close(self)).detach();
    }
}

impl<A: AsSocketAddr> AsyncRead for Socket<A> {
    type ReadFuture<'s, K: ReadKind>
        = RecvViaReadFuture<'s, K>
    where
        Self: 's;
    #[cfg(kernel_6_1)]
    type ReadManyStream<'s, S: ProvidedBufferSource + Debug + Unpin + 'static>
        = RecvViaReadManyStream<'s, S>
    where
        Self: 's;

    /// Reads data from this socket.
    ///
    /// This operation is equal to using [`Socket::recv`] without flags, but using the `read` operation
    /// instead of a `recv` operation.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone
    /// or if the given offset is not zero.
    #[inline]
    fn read<K: IntoReadKind>(&self, offset: u64, kind: K) -> Self::ReadFuture<'_, K::Kind> {
        assert_eq!(offset, 0, "sockets do not support offsets, it must be zero");
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::read` called but executor is already gone");
        RecvViaReadFuture::new(executor, self.slot.token(), kind.into_read_kind())
    }

    /// Reads data repeatedly from this socket.
    ///
    /// This operation is equal to using [`Socket::recv_many`] without flags, but using the `read` operation
    /// instead of a `recv` operation.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone
    /// or if the given offset is not zero.
    #[cfg(kernel_6_1)]
    fn read_many<S: ProvidedBufferSource + Debug + Unpin + 'static>(
        &self,
        offset: u64,
        group: UsingGroup<S>,
    ) -> Self::ReadManyStream<'_, S> {
        assert_eq!(offset, 0, "sockets do not support offsets, it must be zero");
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::read_many` called but executor is already gone");
        RecvViaReadManyStream::new(executor, self.slot.token(), group)
    }
}

impl<A: AsSocketAddr> AsyncWrite for Socket<A> {
    type WriteFuture<'s, K: WriteKind>
        = SendViaWriteFuture<'s, K>
    where
        Self: 's;

    /// Writes data into this socket.
    ///
    /// This operation is equal to using [`Socket::send`] without flags, but using the `write` operation
    /// instead of a `send` operation.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this socket is already gone
    /// or if the given offset is not zero.
    #[inline]
    fn write<K: IntoWriteKind>(&self, offset: u64, kind: K) -> Self::WriteFuture<'_, K::Kind> {
        assert_eq!(offset, 0, "sockets do not support offsets, it must be zero");
        let executor = self
            .executor
            .upgrade()
            .expect("`Socket::read` called but executor is already gone");
        SendViaWriteFuture::new(executor, self.slot.token(), kind.into_write_kind())
    }
}

impl<A: AsSocketAddr> AsRawFd for Socket<A> {
    #[inline]
    fn as_raw_fd(&self) -> std::os::unix::prelude::RawFd {
        self.slot.as_raw_fd()
    }
}

impl<A: AsSocketAddr> rivio_uring::fd::AsFd for Socket<A> {
    #[inline]
    fn as_fd(&self) -> rivio_uring::fd::Fd<'_> {
        self.slot.token()
    }
}

/// Holds the data needed for the blocking `socket(2)` fallback when
/// `IORING_OP_SOCKET` is unavailable (kernel < 5.19).
#[cfg(not(kernel_5_19))]
#[cfg_attr(test, allow(dead_code))]
struct BlockingCreate {
    domain: SocketDomain,
    r#type: SocketType,
    protocol: i32,
    flags: u32,
}

/// Future returned by [`Socket::create`].
///
/// On kernels >= 5.19, this uses `IORING_OP_SOCKET` via `io_uring` and implements
/// [`Chainable`]. On older kernels, falls back to a synchronous `socket(2)` syscall
/// and does not support chaining.
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct CreateFuture<A> {
    executor: Executor,
    #[cfg(kernel_5_19)]
    #[pin]
    f: OpFuture<SocketOp>,
    #[cfg(not(kernel_5_19))]
    f: BlockingCreate,
    _marker: PhantomData<A>,
}

impl<A: AsSocketAddr> CreateFuture<A> {
    #[inline]
    pub fn new(
        executor: Executor,
        domain: SocketDomain,
        r#type: SocketType,
        protocol: i32,
        flags: u32,
    ) -> Self {
        cfg_if! {
            if #[cfg(kernel_5_19)] {
                Self {
                    executor: executor.clone(),
                    f: OpFuture::new(executor, SocketOp::new(domain, r#type, protocol, flags)),
                    _marker: PhantomData,
                }
            } else {
                let _ = &executor;
                Self {
                    executor,
                    f: BlockingCreate { domain, r#type, protocol, flags },
                    _marker: PhantomData,
                }
            }
        }
    }
}

impl<A: AsSocketAddr> Future for CreateFuture<A> {
    type Output = Result<Socket<A>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        cfg_if! {
            if #[cfg(kernel_5_19)] {
                let mut this = self.project();
                match this.f.as_mut().poll(cx) {
                    Poll::Ready(Ok(fd)) => {
                        let slot = this.executor.register_fd(fd.as_raw_fd());
                        Poll::Ready(Ok(Socket {
                            executor: this.executor.downgrade(),
                            addrs: SocketAddrs::new(None, None),
                            slot,
                        }))
                    }
                    Poll::Ready(Err(err)) => {
                        Poll::Ready(Err(err))
                    }
                    Poll::Pending => Poll::Pending,
                }
            } else {
                let _ = cx;
                let this = self.project();

                #[cfg(not(test))]
                {
                    // SAFETY: SocketDomain/SocketType map directly to libc constants.
                    let raw_fd = unsafe {
                        libc::socket(
                            this.f.domain.as_raw(),
                            this.f.r#type.as_raw() | i32::try_from(this.f.flags).expect("socket flags exceed i32::MAX"),
                            this.f.protocol,
                        )
                    };
                    crate::blocking_syscall(raw_fd)?;
                    let slot = this.executor.register_fd(raw_fd);
                    Poll::Ready(Ok(Socket {
                        executor: this.executor.downgrade(),
                        addrs: SocketAddrs::new(None, None),
                        slot,
                    }))
                }

                #[cfg(test)]
                {
                    let _ = this;
                    // In unit tests, the mock executor handles socket creation via
                    // its default CQE. We simulate an fd=0 result like the mock.
                    let slot = this.executor.register_fd(0);
                    Poll::Ready(Ok(Socket {
                        executor: this.executor.downgrade(),
                        addrs: SocketAddrs::new(None, None),
                        slot,
                    }))
                }
            }
        }
    }
}

#[cfg(kernel_5_19)]
impl<A: AsSocketAddr> ChainableOps for CreateFuture<A> {
    type Ok = Socket<A>;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        &self.executor
    }
}

/// Queries the local address bound to a socket via `getsockname(2)`.
///
/// This is a blocking syscall but completes instantly for bound sockets.
/// It is needed because `io_uring`'s bind op does not return the kernel-assigned
/// address (e.g. the ephemeral port when binding to port 0) in the CQE.
///
/// Returns `None` if `getsockname` fails (e.g. on mock fds in unit tests).
#[cfg(not(kernel_6_13))]
fn getsockname<A: AsSocketAddr>(fd: std::os::fd::RawFd) -> Option<A> {
    let mut addr = MaybeUninit::<A>::uninit();
    let mut len = A::name_len();
    // SAFETY:
    // - `fd` is a valid bound socket file descriptor (or a mock fd in tests).
    // - `addr` has size/alignment of `sockaddr` (guaranteed by AsSocketAddr).
    // - `len` is initialized to the buffer size and updated by the kernel.
    let ret =
        unsafe { libc::getsockname(fd, addr.as_mut_ptr().cast::<libc::sockaddr>(), &raw mut len) };
    if ret != 0 {
        return None;
    }
    // SAFETY: getsockname succeeded and wrote `len` bytes into addr.
    Some(*unsafe { A::assume_init_mut(&mut addr, len) })
}

/// Holds the data needed for the blocking `bind(2)` fallback when
/// `IORING_OP_BIND` is unavailable (kernel < 6.11).
#[cfg(not(kernel_6_11))]
#[cfg_attr(test, allow(dead_code))]
struct BlockingBind<A> {
    addr: A,
}

/// Future returned by [`Socket::bind`].
///
/// On kernels >= 6.13, this chains `IORING_OP_BIND` with an async
/// `GetSockName` operation to discover the kernel-assigned address without
/// blocking. On kernels 6.11–6.12, uses `IORING_OP_BIND` followed by a
/// blocking `getsockname(2)` syscall. On older kernels, falls back to
/// synchronous `bind(2)` + `getsockname(2)`.
///
/// Implements [`Chainable`] on kernels >= 6.11.
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct BindFuture<'s, A: AsSocketAddr> {
    #[cfg(kernel_6_13)]
    #[pin]
    f: OpChain<OpFuture<Bind<A>>, OpFuture<GetSockName<A>>>,
    #[cfg(all(kernel_6_11, not(kernel_6_13)))]
    #[pin]
    f: OpFuture<Bind<A>>,
    #[cfg(not(kernel_6_11))]
    f: BlockingBind<A>,
    result_slot: &'s Cell<Option<A>>,
    #[cfg(all(kernel_6_11, not(kernel_6_13)))]
    addr: A,
    #[cfg(not(kernel_6_13))]
    raw_fd: std::os::fd::RawFd,
}

impl<'s, A: AsSocketAddr> BindFuture<'s, A> {
    #[inline]
    pub fn new(
        executor: Executor,
        fd: Fd<'static>,
        addr: A,
        result_slot: &'s Cell<Option<A>>,
    ) -> Self {
        cfg_if! {
            if #[cfg(kernel_6_13)] {
                let getsockname_fd = fd;
                let bind_future = OpFuture::new(executor.clone(), Bind::new(fd, addr));
                let getsockname_future = OpFuture::new(executor, GetSockName::new(getsockname_fd));
                Self {
                    f: bind_future.chain(getsockname_future),
                    result_slot,
                }
            } else if #[cfg(kernel_6_11)] {
                let raw_fd = fd.as_raw_fd();
                Self {
                    f: OpFuture::new(executor, Bind::new(fd, addr)),
                    result_slot,
                    addr,
                    raw_fd,
                }
            } else {
                let raw_fd = fd.as_raw_fd();
                let _ = (fd, executor);
                Self {
                    f: BlockingBind { addr },
                    result_slot,
                    raw_fd,
                }
            }
        }
    }
}

impl<A: AsSocketAddr> Future for BindFuture<'_, A> {
    type Output = Result<()>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        cfg_if! {
            if #[cfg(kernel_6_13)] {
                let this = self.project();
                let ((), addr) = ready!(this.f.poll(cx)?);
                this.result_slot.set(Some(addr));
                Poll::Ready(Ok(()))
            } else if #[cfg(kernel_6_11)] {
                let this = self.project();

                // Read the user-provided address before polling (which may move data).
                let fallback_addr = *this.addr;

                ready!(this.f.poll(cx)?);

                // After a successful bind, query the actual bound address via getsockname.
                // This is necessary because binding to port 0 causes the kernel to assign
                // an ephemeral port, and `io_uring`'s bind op does not return the assigned
                // address in the CQE. Falls back to the address from the Bind op if
                // getsockname is unavailable (e.g. in unit tests with mock fds).
                let addr = getsockname::<A>(*this.raw_fd).unwrap_or(fallback_addr);
                this.result_slot.set(Some(addr));

                Poll::Ready(Ok(()))
            } else {
                let _ = cx;
                let this = self.project();
                let raw_fd = *this.raw_fd;
                let addr = this.f.addr;

                #[cfg(not(test))]
                {
                    // SAFETY: `addr` has size/alignment of `sockaddr` (guaranteed by AsSocketAddr).
                    // `raw_fd` is a valid socket file descriptor.
                    let ret = unsafe {
                        libc::bind(
                            raw_fd,
                            std::ptr::from_ref(&addr).cast::<libc::sockaddr>(),
                            A::name_len(),
                        )
                    };
                    crate::blocking_syscall(ret)?;
                }

                // After a successful bind, query the actual bound address via getsockname.
                // Falls back to the user-provided address when getsockname is unavailable
                // (e.g. in unit tests with mock fds).
                let bound_addr = getsockname::<A>(raw_fd).unwrap_or(addr);
                this.result_slot.set(Some(bound_addr));

                Poll::Ready(Ok(()))
            }
        }
    }
}

#[cfg(kernel_6_11)]
impl<A: AsSocketAddr> ChainableOps for BindFuture<'_, A> {
    type Ok = ();

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

/// Holds the data needed for the blocking `listen(2)` fallback when
/// `IORING_OP_LISTEN` is unavailable (kernel < 6.11).
#[cfg(not(kernel_6_11))]
#[cfg_attr(test, allow(dead_code))]
struct BlockingListen {
    raw_fd: std::os::fd::RawFd,
    backlog: i32,
}

/// Future returned by [`Socket::listen`].
///
/// On kernels >= 6.11, this uses `IORING_OP_LISTEN` via `io_uring` and implements
/// [`Chainable`]. On older kernels, falls back to a synchronous `listen(2)` syscall
/// and does not support chaining.
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct ListenFuture<'a> {
    #[cfg(kernel_6_11)]
    #[pin]
    f: OpFuture<Listen>,
    #[cfg(not(kernel_6_11))]
    f: BlockingListen,
    _lifetime: PhantomData<&'a ()>,
}

impl ListenFuture<'_> {
    #[inline]
    #[allow(clippy::needless_pass_by_value)] // executor is consumed in the kernel_6_11 branch
    pub fn new(executor: Executor, fd: Fd<'_>, backlog: i32) -> Self {
        // SAFETY: The lifetime 'a binds this future to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        cfg_if! {
            if #[cfg(kernel_6_11)] {
                Self {
                    f: OpFuture::new(executor, Listen::new(fd, backlog)),
                    _lifetime: PhantomData,
                }
            } else {
                let _ = executor;
                let raw_fd = fd.as_raw_fd();
                Self {
                    f: BlockingListen { raw_fd, backlog },
                    _lifetime: PhantomData,
                }
            }
        }
    }
}

impl Future for ListenFuture<'_> {
    type Output = Result<()>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        cfg_if! {
            if #[cfg(kernel_6_11)] {
                self.project().f.poll(cx)
            } else {
                let _ = cx;
                let this = self.project();

                #[cfg(not(test))]
                {
                    // SAFETY: `raw_fd` is a valid socket file descriptor.
                    let ret = unsafe { libc::listen(this.f.raw_fd, this.f.backlog) };
                    crate::blocking_syscall(ret)?;
                }
                let _ = this;

                Poll::Ready(Ok(()))
            }
        }
    }
}

#[cfg(kernel_6_11)]
impl ChainableOps for ListenFuture<'_> {
    type Ok = ();

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

/// Holds the data needed for the blocking `setsockopt(2)` fallback when
/// `SOCKET_URING_OP_SETSOCKOPT` is unavailable (kernel < 6.7).
#[cfg(not(kernel_6_7))]
#[cfg_attr(test, allow(dead_code))]
struct BlockingSetSocketOpt<V: SocketOptValue> {
    raw_fd: std::os::fd::RawFd,
    level: SocketOptLevel,
    optname: SocketOpt,
    value: V,
}

/// Future returned by [`Socket::set_socket_opt`].
///
/// On kernels >= 6.7, this uses `SOCKET_URING_OP_SETSOCKOPT` via `io_uring` and implements
/// [`Chainable`]. On older kernels, falls back to a synchronous `setsockopt(2)` syscall
/// and does not support chaining.
///
/// Note: while the `IORING_OP_URING_CMD` opcode is available since kernel 5.19,
/// the `SOCKET_URING_OP_SETSOCKOPT` sub-command was only added in 6.7. Kernel
/// 6.7 is therefore used as the compile-time gate for all socket uring commands.
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct SetSocketOptFuture<'a, V: SocketOptValue> {
    #[cfg(kernel_6_7)]
    #[pin]
    f: OpFuture<SetSocketOpt<V>>,
    #[cfg(not(kernel_6_7))]
    f: BlockingSetSocketOpt<V>,
    _lifetime: PhantomData<&'a ()>,
}

impl<V: SocketOptValue> SetSocketOptFuture<'_, V> {
    #[inline]
    #[allow(clippy::needless_pass_by_value)] // executor is consumed in the kernel_5_19 branch
    pub fn new(
        executor: Executor,
        fd: Fd<'_>,
        level: SocketOptLevel,
        optname: SocketOpt,
        value: V,
    ) -> Self {
        // SAFETY: The lifetime 'a binds this future to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        cfg_if! {
            if #[cfg(kernel_6_7)] {
                Self {
                    f: OpFuture::new(executor, SetSocketOpt::new(fd, level, optname, value)),
                    _lifetime: PhantomData,
                }
            } else {
                let _ = executor;
                Self {
                    f: BlockingSetSocketOpt { raw_fd: fd.as_raw_fd(), level, optname, value },
                    _lifetime: PhantomData,
                }
            }
        }
    }
}

impl<V: SocketOptValue> Future for SetSocketOptFuture<'_, V> {
    type Output = Result<()>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        cfg_if! {
            if #[cfg(kernel_6_7)] {
                self.project().f.poll(cx)
            } else {
                let _ = cx;
                let this = self.project();

                #[cfg(not(test))]
                {
                    // SAFETY: `raw_fd` is a valid socket fd. The value pointer is
                    // valid for `opt_len()` bytes as guaranteed by `SocketOptValue`.
                    let ret = unsafe {
                        libc::setsockopt(
                            this.f.raw_fd,
                            this.f.level.as_raw(),
                            this.f.optname.as_raw(),
                            this.f.value.as_opt_ptr(),
                            this.f.value.opt_len().cast_unsigned(),
                        )
                    };
                    crate::blocking_syscall(ret)?;
                }
                let _ = this;

                Poll::Ready(Ok(()))
            }
        }
    }
}

#[cfg(kernel_6_7)]
impl<V: SocketOptValue> ChainableOps for SetSocketOptFuture<'_, V> {
    type Ok = ();

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

/// Future returned by [`Socket::accept`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct AcceptFuture<'a, A: AsSocketAddr> {
    #[pin]
    f: OpFuture<Accept<A>>,
    local_addr: Option<A>,
    _lifetime: PhantomData<&'a ()>,
}

impl<A: AsSocketAddr> AcceptFuture<'_, A> {
    #[inline]
    pub fn new(executor: Executor, fd: Fd<'_>, flags: AcceptFlags, local_addr: Option<A>) -> Self {
        // SAFETY: The lifetime 'a binds this future to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpFuture::new(executor, Accept::new(fd, flags)),
            local_addr,
            _lifetime: PhantomData,
        }
    }
}

impl<A: AsSocketAddr> Future for AcceptFuture<'_, A> {
    type Output = Result<Socket<A>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let (fd, addr) = ready!(this.f.as_mut().poll(cx)?);
        let executor = this.f.executor().clone();
        let slot = executor.register_fd(fd.as_raw_fd());
        let socket = Socket {
            executor: executor.downgrade(),
            addrs: SocketAddrs::new(*this.local_addr, Some(addr)),
            slot,
        };
        tracing::debug!(peer_addr = ?addr, "Accepted new connection");
        Poll::Ready(Ok(socket))
    }
}

impl<A: AsSocketAddr> ChainableOps for AcceptFuture<'_, A> {
    type Ok = Socket<A>;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl<A: AsSocketAddr> FusedFuture for AcceptFuture<'_, A> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

/// Stream returned by [`Socket::accept_many`].
#[cfg(kernel_5_19)]
#[pin_project]
#[must_use = "streams do nothing unless polled"]
pub struct AcceptManyStream<'a, A: AsSocketAddr> {
    #[pin]
    f: OpStream<AcceptMultishot<A>>,
    local_addr: Option<A>,
    _lifetime: PhantomData<&'a ()>,
}

#[cfg(kernel_5_19)]
impl<'a, A: AsSocketAddr> AcceptManyStream<'a, A> {
    #[inline]
    pub fn new(executor: Executor, fd: Fd<'a>, flags: AcceptFlags, local_addr: Option<A>) -> Self {
        // SAFETY: The lifetime 'a binds this stream to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpStream::new(executor, AcceptMultishot::new(fd, flags)),
            local_addr,
            _lifetime: PhantomData,
        }
    }
}

#[cfg(kernel_5_19)]
impl<A: AsSocketAddr> Stream for AcceptManyStream<'_, A> {
    type Item = Result<Socket<A>>;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        let local_addr = *this.local_addr;
        this.f.as_mut().poll_next(cx).map_ok(|(fd, addr)| {
            let executor = this.f.executor().clone();
            let slot = executor.register_fd(fd.as_raw_fd());
            Socket {
                executor: executor.downgrade(),
                addrs: SocketAddrs::new(local_addr, Some(addr)),
                slot,
            }
        })
    }
}

#[cfg(kernel_5_19)]
impl<A: AsSocketAddr> FusedStream for AcceptManyStream<'_, A> {
    #[inline]
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

/// Future returned by [`Socket::connect`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct ConnectFuture<'s, A: AsSocketAddr> {
    #[pin]
    f: OpFuture<Connect<A>>,
    addr: A,
    result_slot: &'s Cell<Option<A>>,
}

impl<'s, A: AsSocketAddr> ConnectFuture<'s, A> {
    #[inline]
    pub fn new(
        executor: Executor,
        fd: Fd<'static>,
        addr: A,
        result_slot: &'s Cell<Option<A>>,
    ) -> Self {
        Self {
            f: OpFuture::new(executor, Connect::new(fd, addr)),
            addr,
            result_slot,
        }
    }
}

impl<A: AsSocketAddr> Future for ConnectFuture<'_, A> {
    type Output = Result<()>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        ready!(this.f.as_mut().poll(cx)?);

        let addr = *this.addr;
        this.result_slot.set(Some(addr));
        tracing::debug!(?addr, "Connected to peer");
        Poll::Ready(Ok(()))
    }
}

impl<A: AsSocketAddr> ChainableOps for ConnectFuture<'_, A> {
    type Ok = ();

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl<A: AsSocketAddr> FusedFuture for ConnectFuture<'_, A> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

/// Future returned by [`Socket::send`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct SendFuture<'a, K>
where
    K: SendKind,
{
    #[pin]
    f: OpFuture<Send<K>>,
    _lifetime: PhantomData<&'a ()>,
}

impl<K: SendKind> SendFuture<'_, K> {
    #[inline]
    pub fn new(executor: Executor, fd: Fd<'_>, kind: K, flags: SendFlags) -> Self {
        // SAFETY: The lifetime 'a binds this future to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpFuture::new(executor, Send::new(fd, kind, flags)),
            _lifetime: PhantomData,
        }
    }
}

impl<K: SendKind> Future for SendFuture<'_, K> {
    type Output = Result<K::Ok>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl<K: SendKind> ChainableOps for SendFuture<'_, K> {
    type Ok = K::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl<K: SendKind> FusedFuture for SendFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

impl<'a, K: SendKind> RecoverableFuture for SendFuture<'a, K> {
    type Ok = K::Ok;
    type Recoverable = K;
    type WithRecovery = RecoverableSendFuture<'a, K>;

    #[inline]
    fn recoverable(self) -> Self::WithRecovery {
        RecoverableSendFuture {
            f: self.f.recoverable(),
            _lifetime: PhantomData,
        }
    }
}

/// A [`SendFuture`] adapter that preserves the send buffer on error.
///
/// Created by [`SendFuture::recoverable`]. On success the result is the same as
/// [`SendFuture`]. On error, the buffer can be reclaimed via [`rivio_uring::op::OpError::into_recoverable`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct RecoverableSendFuture<'a, K: SendKind> {
    #[pin]
    f: RecoverableOpFuture<Send<K>>,
    _lifetime: PhantomData<&'a ()>,
}

impl<K: SendKind> Future for RecoverableSendFuture<'_, K> {
    type Output = OpResult<K::Ok, K, Report<Error>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl<K: SendKind> FusedFuture for RecoverableSendFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

// SAFETY: Projects through `#[pin] f: RecoverableOpFuture<Send<K>>` which implements StoresOp.
unsafe impl<K: SendKind> StoresOp for RecoverableSendFuture<'_, K> {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        self.project().f.op_mut()
    }
}

impl<K: SendKind> RecoverableSendFuture<'_, K> {
    /// Collects the raw operation pointer for linked submission.
    ///
    /// # Safety
    ///
    /// The returned pointer is only valid while `self` is pinned.
    #[inline]
    pub unsafe fn collect_op_ptrs(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Delegates to the inner future which upholds the same contract.
        unsafe { self.project().f.collect_op_ptrs(out) };
    }

    /// Stores an operation key assigned by linked submission.
    #[inline]
    pub fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    /// Returns the executor this future is bound to.
    #[inline]
    pub fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl<K: SendKind> ChainableOps for RecoverableSendFuture<'_, K> {
    type Ok = K::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Delegates to the inner future which upholds the same contract.
        unsafe { self.project().f.collect_op_ptrs(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

/// Future returned by [`SocketMethods::send_zc`].
#[cfg(kernel_6_0)]
#[derive(Debug)]
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct SendZcFuture<'a, K>
where
    K: SendZcKind,
{
    #[pin]
    f: OpFuture<SendZc<K>>,
    _lifetime: PhantomData<&'a ()>,
}

#[cfg(kernel_6_0)]
impl<K: SendZcKind> SendZcFuture<'_, K> {
    #[inline]
    pub(crate) fn new(executor: Executor, fd: Fd<'_>, kind: K, flags: SendFlags) -> Self {
        // SAFETY: The lifetime 'a binds this future to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpFuture::new(
                executor,
                SendZc::new(fd, kind, flags, SendZcFlags::default()),
            ),
            _lifetime: PhantomData,
        }
    }
}

#[cfg(kernel_6_0)]
impl<K: SendZcKind> Future for SendZcFuture<'_, K> {
    type Output = Result<K::Ok>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

#[cfg(kernel_6_0)]
impl<K: SendZcKind> ChainableOps for SendZcFuture<'_, K> {
    type Ok = K::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

#[cfg(kernel_6_0)]
impl<K: SendZcKind> FusedFuture for SendZcFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

#[cfg(kernel_6_0)]
impl<'a, K: SendZcKind> RecoverableFuture for SendZcFuture<'a, K> {
    type Ok = K::Ok;
    type Recoverable = K;
    type WithRecovery = RecoverableSendZcFuture<'a, K>;

    #[inline]
    fn recoverable(self) -> Self::WithRecovery {
        RecoverableSendZcFuture {
            f: self.f.recoverable(),
            _lifetime: PhantomData,
        }
    }
}

/// A [`SendZcFuture`] adapter that preserves the send buffer on error.
#[cfg(kernel_6_0)]
#[derive(Debug)]
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct RecoverableSendZcFuture<'a, K: SendZcKind> {
    #[pin]
    f: RecoverableOpFuture<SendZc<K>>,
    _lifetime: PhantomData<&'a ()>,
}

#[cfg(kernel_6_0)]
impl<K: SendZcKind> Future for RecoverableSendZcFuture<'_, K> {
    type Output = OpResult<K::Ok, K, Report<Error>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

#[cfg(kernel_6_0)]
impl<K: SendZcKind> FusedFuture for RecoverableSendZcFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

// SAFETY: Projects through `#[pin] f: RecoverableOpFuture<SendZc<K>>` which implements StoresOp.
#[cfg(kernel_6_0)]
unsafe impl<K: SendZcKind> StoresOp for RecoverableSendZcFuture<'_, K> {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        self.project().f.op_mut()
    }
}

#[cfg(kernel_6_0)]
impl<K: SendZcKind> RecoverableSendZcFuture<'_, K> {
    /// Collects the raw operation pointer for linked submission.
    ///
    /// # Safety
    ///
    /// The returned pointer is only valid while `self` is pinned.
    #[inline]
    pub unsafe fn collect_op_ptrs(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Delegates to the inner future which upholds the same contract.
        unsafe { self.project().f.collect_op_ptrs(out) };
    }

    /// Stores an operation key assigned by linked submission.
    #[inline]
    pub fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    /// Returns the executor this future is bound to.
    #[inline]
    pub fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

#[cfg(kernel_6_0)]
impl<K: SendZcKind> ChainableOps for RecoverableSendZcFuture<'_, K> {
    type Ok = K::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Delegates to the inner future which upholds the same contract.
        unsafe { self.project().f.collect_op_ptrs(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

/// Future returned by [`SocketMethods::send_all`].
///
/// Retries [`send`](SocketMethods::send) until the buffer is fully drained,
/// or returns [`Error::WriteZero`] if a send makes no progress.
#[must_use = "futures do nothing unless polled"]
pub struct SendAll<'a>(Pin<Box<dyn Future<Output = Result<()>> + 'a>>);

impl Future for SendAll<'_> {
    type Output = Result<()>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.as_mut().poll(cx)
    }
}

/// Future returned by [`SocketMethods::send_zc_all`].
///
/// Retries [`send_zc`](SocketMethods::send_zc) until the buffer is fully drained,
/// or returns [`Error::WriteZero`] if a send makes no progress.
///
/// Requires kernel 6.0+.
#[cfg(kernel_6_0)]
#[must_use = "futures do nothing unless polled"]
pub struct SendZcAll<'a>(Pin<Box<dyn Future<Output = Result<()>> + 'a>>);

#[cfg(kernel_6_0)]
impl Future for SendZcAll<'_> {
    type Output = Result<()>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.as_mut().poll(cx)
    }
}

/// Future returned by [`SocketMethods::sendmsg_zc`].
#[cfg(kernel_6_0)]
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct SendMsgZcFuture<'a, K>
where
    K: SendMsgKind,
{
    #[pin]
    f: OpFuture<SendMsgZc<K>>,
    _lifetime: PhantomData<&'a ()>,
}

#[cfg(kernel_6_0)]
impl<K: SendMsgKind> SendMsgZcFuture<'_, K> {
    #[inline]
    pub(crate) fn new(executor: Executor, fd: Fd<'_>, kind: K, flags: SendMsgFlags) -> Self {
        // SAFETY: The lifetime 'a binds this future to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpFuture::new(executor, SendMsgZc::new(fd, kind, flags)),
            _lifetime: PhantomData,
        }
    }
}

#[cfg(kernel_6_0)]
impl<K: SendMsgKind> Future for SendMsgZcFuture<'_, K> {
    type Output = Result<K::Ok>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

#[cfg(kernel_6_0)]
impl<K: SendMsgKind> ChainableOps for SendMsgZcFuture<'_, K> {
    type Ok = K::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

#[cfg(kernel_6_0)]
impl<K: SendMsgKind> FusedFuture for SendMsgZcFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

#[cfg(kernel_6_0)]
impl<'a, K: SendMsgKind> RecoverableFuture for SendMsgZcFuture<'a, K> {
    type Ok = K::Ok;
    type Recoverable = K;
    type WithRecovery = RecoverableSendMsgZcFuture<'a, K>;

    #[inline]
    fn recoverable(self) -> Self::WithRecovery {
        RecoverableSendMsgZcFuture {
            f: self.f.recoverable(),
            _lifetime: PhantomData,
        }
    }
}

/// Future returned by calling `.recoverable()` on a [`SendMsgZcFuture`].
#[cfg(kernel_6_0)]
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct RecoverableSendMsgZcFuture<'a, K: SendMsgKind> {
    #[pin]
    f: RecoverableOpFuture<SendMsgZc<K>>,
    _lifetime: PhantomData<&'a ()>,
}

#[cfg(kernel_6_0)]
impl<K: SendMsgKind> Future for RecoverableSendMsgZcFuture<'_, K> {
    type Output = OpResult<K::Ok, K, Report<Error>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

#[cfg(kernel_6_0)]
impl<K: SendMsgKind> FusedFuture for RecoverableSendMsgZcFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

// SAFETY: Projects through `#[pin] f: RecoverableOpFuture<SendMsgZc<K>>` which implements StoresOp.
#[cfg(kernel_6_0)]
unsafe impl<K: SendMsgKind> StoresOp for RecoverableSendMsgZcFuture<'_, K> {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        self.project().f.op_mut()
    }
}

#[cfg(kernel_6_0)]
impl<K: SendMsgKind> RecoverableSendMsgZcFuture<'_, K> {
    /// Collects the raw operation pointer for linked submission.
    ///
    /// # Safety
    ///
    /// The returned pointer is only valid while `self` is pinned.
    #[inline]
    pub unsafe fn collect_op_ptrs(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Delegates to the inner future which upholds the same contract.
        unsafe { self.project().f.collect_op_ptrs(out) };
    }

    /// Stores an operation key assigned by linked submission.
    #[inline]
    pub fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    /// Returns the executor this future is bound to.
    #[inline]
    pub fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

#[cfg(kernel_6_0)]
impl<K: SendMsgKind> ChainableOps for RecoverableSendMsgZcFuture<'_, K> {
    type Ok = K::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Delegates to the inner future which upholds the same contract.
        unsafe { self.project().f.collect_op_ptrs(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

/// Future returned by [`Socket::write`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct SendViaWriteFuture<'a, K>
where
    K: WriteKind,
{
    #[pin]
    f: OpFuture<Write<K>>,
    _lifetime: PhantomData<&'a ()>,
}

impl<K: WriteKind> SendViaWriteFuture<'_, K> {
    #[inline]
    pub fn new(executor: Executor, fd: Fd<'_>, kind: K) -> Self {
        // SAFETY: The lifetime 'a binds this future to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpFuture::new(executor, Write::new(fd, 0, kind)),
            _lifetime: PhantomData,
        }
    }
}

impl<K: WriteKind> Future for SendViaWriteFuture<'_, K> {
    type Output = Result<K::Ok>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl<K: WriteKind> ChainableOps for SendViaWriteFuture<'_, K> {
    type Ok = K::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl<K: WriteKind> FusedFuture for SendViaWriteFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

impl<'a, K: WriteKind> RecoverableFuture for SendViaWriteFuture<'a, K> {
    type Ok = K::Ok;
    type Recoverable = K;
    type WithRecovery = RecoverableSendViaWriteFuture<'a, K>;

    #[inline]
    fn recoverable(self) -> Self::WithRecovery {
        RecoverableSendViaWriteFuture {
            f: self.f.recoverable(),
            _lifetime: PhantomData,
        }
    }
}

/// A [`SendViaWriteFuture`] adapter that preserves the write kind on error.
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct RecoverableSendViaWriteFuture<'a, K: WriteKind> {
    #[pin]
    f: RecoverableOpFuture<Write<K>>,
    _lifetime: PhantomData<&'a ()>,
}

impl<K: WriteKind> Future for RecoverableSendViaWriteFuture<'_, K> {
    type Output = OpResult<K::Ok, K, Report<Error>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl<K: WriteKind> FusedFuture for RecoverableSendViaWriteFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

// SAFETY: Projects through `#[pin] f: RecoverableOpFuture<Write<K>>` which implements StoresOp.
unsafe impl<K: WriteKind> StoresOp for RecoverableSendViaWriteFuture<'_, K> {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        self.project().f.op_mut()
    }
}

impl<K: WriteKind> RecoverableSendViaWriteFuture<'_, K> {
    /// Collects the raw operation pointer for linked submission.
    ///
    /// # Safety
    ///
    /// The returned pointer is only valid while `self` is pinned.
    #[inline]
    pub unsafe fn collect_op_ptrs(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Delegates to the inner future which upholds the same contract.
        unsafe { self.project().f.collect_op_ptrs(out) };
    }

    /// Stores an operation key assigned by linked submission.
    #[inline]
    pub fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    /// Returns the executor this future is bound to.
    #[inline]
    pub fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl<K: WriteKind> ChainableOps for RecoverableSendViaWriteFuture<'_, K> {
    type Ok = K::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Delegates to the inner future which upholds the same contract.
        unsafe { self.project().f.collect_op_ptrs(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

/// Future returned by [`Socket::recv`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct RecvFuture<'a, K>
where
    K: RecvKind,
{
    #[pin]
    f: OpFuture<Recv<K>>,
    _lifetime: PhantomData<&'a ()>,
}

impl<K: RecvKind> RecvFuture<'_, K> {
    #[inline]
    pub fn new(executor: Executor, fd: Fd<'_>, kind: K, flags: RecvFlags) -> Self {
        // SAFETY: The lifetime 'a binds this future to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpFuture::new(executor, Recv::new(fd, kind, flags)),
            _lifetime: PhantomData,
        }
    }
}

impl<K: RecvKind> Future for RecvFuture<'_, K> {
    type Output = Result<K::Ok>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl<K: RecvKind> ChainableOps for RecvFuture<'_, K> {
    type Ok = K::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl<K: RecvKind> FusedFuture for RecvFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

impl<'a, K: RecvKind> RecoverableFuture for RecvFuture<'a, K> {
    type Ok = K::Ok;
    type Recoverable = K;
    type WithRecovery = RecoverableRecvFuture<'a, K>;

    #[inline]
    fn recoverable(self) -> Self::WithRecovery {
        RecoverableRecvFuture {
            f: self.f.recoverable(),
            _lifetime: PhantomData,
        }
    }
}

/// A [`RecvFuture`] adapter that preserves the receive buffer on error.
///
/// Created by [`RecvFuture::recoverable`]. On success the result is the same as
/// [`RecvFuture`]. On error, the buffer can be reclaimed via [`rivio_uring::op::OpError::into_recoverable`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct RecoverableRecvFuture<'a, K: RecvKind> {
    #[pin]
    f: RecoverableOpFuture<Recv<K>>,
    _lifetime: PhantomData<&'a ()>,
}

impl<K: RecvKind> Future for RecoverableRecvFuture<'_, K> {
    type Output = OpResult<K::Ok, K, Report<Error>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl<K: RecvKind> FusedFuture for RecoverableRecvFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

// SAFETY: Projects through `#[pin] f: RecoverableOpFuture<Recv<K>>` which implements StoresOp.
unsafe impl<K: RecvKind> StoresOp for RecoverableRecvFuture<'_, K> {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        self.project().f.op_mut()
    }
}

impl<K: RecvKind> RecoverableRecvFuture<'_, K> {
    /// Collects the raw operation pointer for linked submission.
    ///
    /// # Safety
    ///
    /// The returned pointer is only valid while `self` is pinned.
    #[inline]
    pub unsafe fn collect_op_ptrs(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Delegates to the inner future which upholds the same contract.
        unsafe { self.project().f.collect_op_ptrs(out) };
    }

    /// Stores an operation key assigned by linked submission.
    #[inline]
    pub fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    /// Returns the executor this future is bound to.
    #[inline]
    pub fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl<K: RecvKind> ChainableOps for RecoverableRecvFuture<'_, K> {
    type Ok = K::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Delegates to the inner future which upholds the same contract.
        unsafe { self.project().f.collect_op_ptrs(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

/// Stream returned by [`Socket::recv_many`].
#[cfg(kernel_6_1)]
#[pin_project]
#[must_use = "streams do nothing unless polled"]
pub struct RecvManyStream<'a, S: ProvidedBufferSource + Debug + Unpin + 'static> {
    #[pin]
    // Uses ReadMultishot rather than RecvMultishot: newer kernels do not emit a
    // terminating EOF CQE for IORING_OP_RECV multishot, so the stream would
    // hang indefinitely after the peer closes. READ_MULTISHOT reliably delivers
    // the zero-result final CQE. RecvFlags are intentionally not forwarded
    // because READ_MULTISHOT has no flags parameter.
    f: OpStream<ReadMultishot<S>>,
    _lifetime: PhantomData<&'a ()>,
}

#[cfg(kernel_6_1)]
impl<S: ProvidedBufferSource + Debug + Unpin + 'static> RecvManyStream<'_, S> {
    #[inline]
    pub fn new(executor: Executor, fd: Fd<'_>, group: UsingGroup<S>, _flags: RecvFlags) -> Self {
        // SAFETY: The lifetime 'a binds this stream to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpStream::new(executor, ReadMultishot::new(fd, 0, group)),
            _lifetime: PhantomData,
        }
    }
}

#[cfg(kernel_6_1)]
impl<S: ProvidedBufferSource + Debug + Unpin + 'static> Stream for RecvManyStream<'_, S> {
    type Item = Result<S::Buffer>;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().f.poll_next(cx)
    }
}

#[cfg(kernel_6_1)]
impl<S: ProvidedBufferSource + Debug + Unpin + 'static> FusedStream for RecvManyStream<'_, S> {
    #[inline]
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

/// Future returned by [`Socket::recvmsg`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct RecvMsgFuture<'a, K>
where
    K: RecvMsgKind,
{
    #[pin]
    f: OpFuture<RecvMsg<K>>,
    _lifetime: PhantomData<&'a ()>,
}

impl<K> RecvMsgFuture<'_, K>
where
    K: RecvMsgKind,
{
    #[inline]
    pub fn new(executor: Executor, fd: Fd<'_>, kind: K, flags: RecvMsgFlags) -> Self {
        // SAFETY: The lifetime 'a binds this future to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpFuture::new(executor, RecvMsg::new(fd, kind, flags)),
            _lifetime: PhantomData,
        }
    }
}

impl<K> Future for RecvMsgFuture<'_, K>
where
    K: RecvMsgKind,
{
    type Output = Result<RecvMsgResult<K::Addr, K::Ok, K::CmsgBuffer>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl<K> ChainableOps for RecvMsgFuture<'_, K>
where
    K: RecvMsgKind,
{
    type Ok = RecvMsgResult<K::Addr, K::Ok, K::CmsgBuffer>;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl<K: RecvMsgKind> FusedFuture for RecvMsgFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

/// Future returned by [`Socket::sendmsg`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct SendMsgFuture<'a, K>
where
    K: SendMsgKind,
{
    #[pin]
    f: OpFuture<SendMsg<K>>,
    _lifetime: PhantomData<&'a ()>,
}

impl<K> SendMsgFuture<'_, K>
where
    K: SendMsgKind,
{
    #[inline]
    pub fn new(executor: Executor, fd: Fd<'_>, kind: K, flags: SendMsgFlags) -> Self {
        // SAFETY: The lifetime 'a binds this future to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpFuture::new(executor, SendMsg::new(fd, kind, flags)),
            _lifetime: PhantomData,
        }
    }
}

impl<K> Future for SendMsgFuture<'_, K>
where
    K: SendMsgKind,
{
    type Output = Result<K::Ok>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl<K> ChainableOps for SendMsgFuture<'_, K>
where
    K: SendMsgKind,
{
    type Ok = K::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl<K: SendMsgKind> FusedFuture for SendMsgFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

/// Stream returned by [`Socket::recvmsg_many`].
#[cfg(kernel_6_1)]
#[pin_project]
#[must_use = "streams do nothing unless polled"]
pub struct RecvMsgManyStream<'a, A: AsSocketAddr, S: ProvidedBufferSource + Debug + Unpin + 'static>
{
    #[pin]
    f: OpStream<RecvMsgMultishot<A, S>>,
    _lifetime: PhantomData<&'a ()>,
}

#[cfg(kernel_6_1)]
impl<A: AsSocketAddr, S: ProvidedBufferSource + Debug + Unpin + 'static>
    RecvMsgManyStream<'_, A, S>
{
    #[inline]
    pub fn new(
        executor: Executor,
        fd: Fd<'_>,
        group: UsingGroup<S>,
        control_len: usize,
        flags: RecvMsgFlags,
        modifier: RecvMsgMultishotModifier,
    ) -> Self {
        // SAFETY: The lifetime 'a binds this stream to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpStream::new(
                executor,
                RecvMsgMultishot::new(fd, group, control_len, flags, modifier),
            ),
            _lifetime: PhantomData,
        }
    }
}

#[cfg(kernel_6_1)]
impl<A: AsSocketAddr, S: ProvidedBufferSource + Debug + Unpin + 'static> Stream
    for RecvMsgManyStream<'_, A, S>
{
    type Item = Result<RecvMsgMultishotResult<A, S::Buffer>>;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().f.poll_next(cx)
    }
}

#[cfg(kernel_6_1)]
impl<A: AsSocketAddr, S: ProvidedBufferSource + Debug + Unpin + 'static> FusedStream
    for RecvMsgManyStream<'_, A, S>
{
    #[inline]
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

/// Future returned by [`Socket::read`].
// TODO: Unify with fs::file::ReadFuture
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct RecvViaReadFuture<'a, K>
where
    K: ReadKind,
{
    #[pin]
    f: OpFuture<Read<K>>,
    _lifetime: PhantomData<&'a ()>,
}

impl<K: ReadKind> RecvViaReadFuture<'_, K> {
    #[inline]
    pub fn new(executor: Executor, fd: Fd<'_>, kind: K) -> Self {
        // SAFETY: The lifetime 'a binds this future to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpFuture::new(executor, Read::new(fd, 0, kind)),
            _lifetime: PhantomData,
        }
    }
}

impl<K: ReadKind> Future for RecvViaReadFuture<'_, K> {
    type Output = Result<K::Ok>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl<K: ReadKind> ChainableOps for RecvViaReadFuture<'_, K> {
    type Ok = K::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl<K: ReadKind> FusedFuture for RecvViaReadFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

impl<'a, K: ReadKind> RecoverableFuture for RecvViaReadFuture<'a, K> {
    type Ok = K::Ok;
    type Recoverable = K;
    type WithRecovery = RecoverableRecvViaReadFuture<'a, K>;

    #[inline]
    fn recoverable(self) -> Self::WithRecovery {
        RecoverableRecvViaReadFuture {
            f: self.f.recoverable(),
            _lifetime: PhantomData,
        }
    }
}

/// A [`RecvViaReadFuture`] adapter that preserves the read kind on error.
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct RecoverableRecvViaReadFuture<'a, K: ReadKind> {
    #[pin]
    f: RecoverableOpFuture<Read<K>>,
    _lifetime: PhantomData<&'a ()>,
}

impl<K: ReadKind> Future for RecoverableRecvViaReadFuture<'_, K> {
    type Output = OpResult<K::Ok, K, Report<Error>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl<K: ReadKind> FusedFuture for RecoverableRecvViaReadFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

// SAFETY: Projects through `#[pin] f: RecoverableOpFuture<Read<K>>` which implements StoresOp.
unsafe impl<K: ReadKind> StoresOp for RecoverableRecvViaReadFuture<'_, K> {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        self.project().f.op_mut()
    }
}

impl<K: ReadKind> RecoverableRecvViaReadFuture<'_, K> {
    /// Collects the raw operation pointer for linked submission.
    ///
    /// # Safety
    ///
    /// The returned pointer is only valid while `self` is pinned.
    #[inline]
    pub unsafe fn collect_op_ptrs(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Delegates to the inner future which upholds the same contract.
        unsafe { self.project().f.collect_op_ptrs(out) };
    }

    /// Stores an operation key assigned by linked submission.
    #[inline]
    pub fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    /// Returns the executor this future is bound to.
    #[inline]
    pub fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl<K: ReadKind> ChainableOps for RecoverableRecvViaReadFuture<'_, K> {
    type Ok = K::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Delegates to the inner future which upholds the same contract.
        unsafe { self.project().f.collect_op_ptrs(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

/// Future returned by [`Socket::read`].
// TODO: Unify with fs::file::ReadFuture
#[cfg(kernel_6_1)]
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct RecvViaReadManyStream<'a, S: ProvidedBufferSource + Debug + Unpin + 'static> {
    #[pin]
    f: OpStream<ReadMultishot<S>>,
    _lifetime: PhantomData<&'a ()>,
}

#[cfg(kernel_6_1)]
impl<S: ProvidedBufferSource + Debug + Unpin + 'static> RecvViaReadManyStream<'_, S> {
    #[inline]
    pub fn new(executor: Executor, fd: Fd<'_>, group: UsingGroup<S>) -> Self {
        // SAFETY: The lifetime 'a binds this stream to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpStream::new(executor, ReadMultishot::new(fd, 0, group)),
            _lifetime: PhantomData,
        }
    }
}

#[cfg(kernel_6_1)]
impl<S: ProvidedBufferSource + Debug + Unpin + 'static> Stream for RecvViaReadManyStream<'_, S> {
    type Item = Result<S::Buffer>;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().f.poll_next(cx)
    }
}

#[cfg(kernel_6_1)]
impl<S: ProvidedBufferSource + Debug + Unpin + 'static> FusedStream
    for RecvViaReadManyStream<'_, S>
{
    #[inline]
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

/// Future returned by [`Socket::close`].
// TODO: Unify with fs::file::CloseFuture
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct CloseFuture {
    #[pin]
    f: OpFuture<Close>,
}

impl CloseFuture {
    #[inline]
    pub(crate) fn from_op_future(f: OpFuture<Close>) -> Self {
        Self { f }
    }

    /// Detaches the close, allowing it to complete in the background.
    ///
    /// See [`OpFuture::detach`](crate::op_future::OpFuture::detach) for full semantics.
    ///
    /// # Errors
    ///
    /// Returns an error if the submission queue is full.
    #[inline]
    pub fn detach(mut self: Pin<Box<Self>>) -> Result<()> {
        // SAFETY: self is Pin<Box<...>> — heap-stable address.
        let detach_info = unsafe { self.as_mut().project().f.prepare_detach()? };
        if let Some((index, executor)) = detach_info {
            let erased: Pin<Box<dyn StoresOp>> = self;
            executor.detach_slot(index, erased);
        }
        Ok(())
    }
}

// SAFETY: Projects through `#[pin] f: OpFuture<Close>` which implements StoresOp.
unsafe impl StoresOp for CloseFuture {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        StoresOp::op_mut(self.project().f)
    }
}

impl Future for CloseFuture {
    type Output = Result<()>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl ChainableOps for CloseFuture {
    type Ok = ();

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl FusedFuture for CloseFuture {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

/// Blanket implementation of [`SocketMethods`] for `Rc<T>`.
///
/// This enables the socket-split pattern: wrap a socket in `Rc`, then pass
/// clones to independent reader/writer components.
/// Closing an `Rc<T>` simply drops the reference — the actual fd is closed
/// when the last `Rc` is dropped (via [`FdSlot::drop`]).
impl<T: SocketMethods> SocketMethods for Rc<T> {
    type Addr = T::Addr;
    type AcceptResult = T::AcceptResult;

    type BindFuture<'s>
        = T::BindFuture<'s>
    where
        Self: 's;
    type ListenFuture<'s>
        = T::ListenFuture<'s>
    where
        Self: 's;
    type AcceptFuture<'s>
        = T::AcceptFuture<'s>
    where
        Self: 's;
    #[cfg(kernel_5_19)]
    type AcceptManyStream<'s>
        = T::AcceptManyStream<'s>
    where
        Self: 's;
    type ConnectFuture<'s>
        = T::ConnectFuture<'s>
    where
        Self: 's;
    type SendFuture<'s, K: SendKind>
        = T::SendFuture<'s, K>
    where
        Self: 's;
    #[cfg(kernel_6_0)]
    type SendZcFuture<'s, K: SendZcKind>
        = T::SendZcFuture<'s, K>
    where
        Self: 's;
    #[cfg(kernel_6_0)]
    type SendMsgZcFuture<'s, K: SendMsgKind>
        = T::SendMsgZcFuture<'s, K>
    where
        Self: 's;
    type RecvFuture<'s, K: RecvKind>
        = T::RecvFuture<'s, K>
    where
        Self: 's;
    #[cfg(kernel_6_1)]
    type RecvManyStream<'s, S: ProvidedBufferSource + Debug + Unpin + 'static>
        = T::RecvManyStream<'s, S>
    where
        Self: 's;
    type RecvMsgFuture<'s, K: RecvMsgKind>
        = T::RecvMsgFuture<'s, K>
    where
        Self: 's;
    type SendMsgFuture<'s, K: SendMsgKind>
        = T::SendMsgFuture<'s, K>
    where
        Self: 's;
    #[cfg(kernel_6_1)]
    type RecvMsgManyStream<'s, S: ProvidedBufferSource + Debug + Unpin + 'static>
        = T::RecvMsgManyStream<'s, S>
    where
        Self: 's;
    type CloseFuture = RcCloseFuture<T>;
    type SetSocketOptFuture<'s, V: SocketOptValue>
        = T::SetSocketOptFuture<'s, V>
    where
        Self: 's;

    #[inline]
    fn local_addr(&self) -> Option<Self::Addr> {
        (**self).local_addr()
    }
    #[inline]
    fn peer_addr(&self) -> Option<Self::Addr> {
        (**self).peer_addr()
    }
    #[inline]
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        (**self).as_raw_fd()
    }
    #[inline]
    fn bind(&self, addr: Self::Addr) -> Self::BindFuture<'_> {
        (**self).bind(addr)
    }
    #[inline]
    fn listen(&self, backlog: i32) -> Self::ListenFuture<'_> {
        (**self).listen(backlog)
    }
    #[inline]
    fn accept(&self, flags: AcceptFlags) -> Self::AcceptFuture<'_> {
        (**self).accept(flags)
    }
    #[inline]
    #[cfg(kernel_5_19)]
    fn accept_many(&self, flags: AcceptFlags) -> Self::AcceptManyStream<'_> {
        (**self).accept_many(flags)
    }
    #[inline]
    fn connect(&self, addr: Self::Addr) -> Self::ConnectFuture<'_> {
        (**self).connect(addr)
    }
    #[inline]
    fn send<K: IntoSendKind + 'static>(
        &self,
        kind: K,
        flags: SendFlags,
    ) -> Self::SendFuture<'_, K::Kind> {
        (**self).send(kind, flags)
    }
    #[cfg(kernel_6_0)]
    #[inline]
    fn send_zc<K: IntoSendZcKind + 'static>(
        &self,
        kind: K,
        flags: SendFlags,
    ) -> Self::SendZcFuture<'_, K::Kind> {
        (**self).send_zc(kind, flags)
    }
    #[cfg(kernel_6_0)]
    #[inline]
    fn sendmsg_zc<K: IntoSendMsgKind + 'static>(
        &self,
        kind: K,
        flags: SendMsgFlags,
    ) -> Self::SendMsgZcFuture<'_, K::Kind> {
        (**self).sendmsg_zc(kind, flags)
    }
    #[inline]
    fn recv<K: IntoRecvKind + 'static>(
        &self,
        kind: K,
        flags: RecvFlags,
    ) -> Self::RecvFuture<'_, K::Kind> {
        (**self).recv(kind, flags)
    }
    #[inline]
    #[cfg(kernel_6_1)]
    fn recv_many<S: ProvidedBufferSource + Debug + Unpin + 'static>(
        &self,
        group: UsingGroup<S>,
        flags: RecvFlags,
    ) -> Self::RecvManyStream<'_, S> {
        (**self).recv_many(group, flags)
    }
    #[inline]
    fn recvmsg<K: IntoRecvMsgKind + 'static>(
        &self,
        kind: K,
        flags: RecvMsgFlags,
    ) -> Self::RecvMsgFuture<'_, K::Kind> {
        (**self).recvmsg(kind, flags)
    }
    #[inline]
    fn sendmsg<K: IntoSendMsgKind + 'static>(
        &self,
        kind: K,
        flags: SendMsgFlags,
    ) -> Self::SendMsgFuture<'_, K::Kind> {
        (**self).sendmsg(kind, flags)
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
        (**self).recvmsg_many(group, control_len, flags, modifier)
    }
    #[inline]
    fn set_socket_opt<V: SocketOptValue>(
        &self,
        level: SocketOptLevel,
        optname: SocketOpt,
        value: V,
    ) -> Self::SetSocketOptFuture<'_, V> {
        (**self).set_socket_opt(level, optname, value)
    }
    #[inline]
    fn close(self) -> Self::CloseFuture {
        match Rc::try_unwrap(self) {
            Ok(inner) => RcCloseFuture(Some(inner.close())),
            Err(_) => RcCloseFuture(None),
        }
    }
}

/// Future returned by [`SocketMethods::close`] on `Rc<T>`.
///
/// If the `Rc` was the last reference, the inner socket's close future is
/// polled to completion. Otherwise the future resolves immediately with `Ok(())`.
#[must_use = "futures do nothing unless polled"]
#[pin_project::pin_project]
pub struct RcCloseFuture<T: SocketMethods>(#[pin] Option<T::CloseFuture>);

impl<T: SocketMethods> Future for RcCloseFuture<T> {
    type Output = Result<()>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        match self.project().0.as_pin_mut() {
            Some(fut) => fut.poll(cx),
            None => Poll::Ready(Ok(())),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::os::fd::AsRawFd;

    use bytes::{Buf as _, BufMut as _};
    #[cfg(kernel_6_1)]
    use futures_util::StreamExt as _;
    #[cfg(kernel_6_1)]
    use rivio_uring::op::using_group;
    use rivio_uring::{
        Cqe, NoSocketAddr,
        op::{
            RecvFlags, SendFlags, SendMsgFlags, SocketDomain, SocketType, using_buf, using_buf_mut,
        },
        probe::UringOperation,
    };

    use super::Socket;
    #[cfg(kernel_6_1)]
    use crate::executor::Executor;
    use crate::{
        io::{AsyncRead, AsyncWrite},
        net::socket::SocketMethods as _,
        prelude::Cursor,
        recoverable::RecoverableFuture,
        utils::tests::{copy_into_sqe_addr, cqe_with_result, make_executor, sqe_addr_as_slice},
    };

    async fn create_socket() -> Socket<rivio_uring::Ipv4SocketAddr> {
        Socket::create(SocketDomain::Inet, SocketType::STREAM, 0, 0)
            .await
            .expect("socket creation should succeed")
    }

    #[test_log::test]
    fn test_create_returns_socket() {
        let executor = make_executor();
        executor
            .block_on(async {
                let socket = create_socket().await;
                assert!(
                    socket.local_addr().is_none(),
                    "newly created socket should have no local_addr"
                );
                assert!(
                    socket.peer_addr().is_none(),
                    "newly created socket should have no peer_addr"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_as_raw_fd_is_nonnegative() {
        let executor = make_executor();
        executor
            .block_on(async {
                let socket = create_socket().await;
                assert!(
                    AsRawFd::as_raw_fd(&socket) >= 0,
                    "socket file descriptor should be non-negative"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_close_completes() {
        let executor = make_executor();
        executor
            .block_on(async {
                let socket = create_socket().await;
                socket.close().await.expect("socket close should succeed");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_recv_completes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Recv {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"Hello World"))
        });
        executor
            .block_on(async {
                let socket = create_socket().await;
                let result = socket
                    .recv(
                        using_buf_mut(Cursor::new(vec![0u8; 64])),
                        RecvFlags::default(),
                    )
                    .await
                    .expect("socket recv should succeed with mock executor");
                assert_eq!(
                    result.as_ref(),
                    b"Hello World",
                    "recv buffer should contain the data written by the mock kernel"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_send_completes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Send {
                return None;
            }
            assert_eq!(
                sqe_addr_as_slice(sqe),
                b"hello",
                "send buffer should contain the data passed to socket.send"
            );
            Some(cqe_with_result(5))
        });
        executor
            .block_on(async {
                let socket = create_socket().await;
                let result = socket
                    .send(using_buf(b"hello".as_slice()), SendFlags::default())
                    .await;
                assert!(
                    result.is_ok(),
                    "socket send should succeed with mock executor"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_read_completes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"Hello World"))
        });
        executor
            .block_on(async {
                let socket = create_socket().await;
                let result = socket
                    .read(0, using_buf_mut(Cursor::new(vec![0u8; 64])))
                    .await
                    .expect("socket read should succeed with mock executor");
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
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            assert_eq!(
                sqe_addr_as_slice(sqe),
                b"hello",
                "write buffer should contain the data passed to socket.write"
            );
            Some(cqe_with_result(5))
        });
        executor
            .block_on(async {
                let socket = create_socket().await;
                let result = socket.write(0, using_buf(b"hello".as_slice())).await;
                assert!(
                    result.is_ok(),
                    "socket write should succeed with mock executor"
                );
            })
            .expect("block_on should succeed");
    }

    #[cfg(kernel_6_1)]
    #[test_log::test]
    fn test_recv_many_terminates_on_empty_recv() {
        let executor = make_executor();
        executor
            .block_on(async {
                let socket = create_socket().await;
                let group = Executor::current()
                    .unwrap()
                    .provided_buffer_groups_mut()
                    .alloc_group(4096, 512);
                let mut stream =
                    std::pin::pin!(socket.recv_many(using_group(&group), RecvFlags::default()));
                // Mock completes with Cqe::ZEROED → 0 bytes, no MORE flag → stream yields one
                // empty buffer then ends
                let item = stream.as_mut().next().await;
                assert!(
                    item.is_some(),
                    "recv_many should yield one item from the mock CQE"
                );
                let buffer = item.unwrap().expect("recv_many item should be Ok");
                assert_eq!(
                    buffer.remaining(),
                    0,
                    "recv_many with empty CQE should yield a zero-byte buffer"
                );
                let item2 = stream.as_mut().next().await;
                assert!(
                    item2.is_none(),
                    "recv_many should be done after the empty completion"
                );
            })
            .expect("block_on should succeed");
    }

    #[cfg(kernel_6_1)]
    #[test_log::test]
    fn test_read_many_terminates_on_empty_read() {
        let executor = make_executor();
        executor
            .block_on(async {
                let socket = create_socket().await;
                let group = Executor::current()
                    .unwrap()
                    .provided_buffer_groups_mut()
                    .alloc_group(4096, 512);
                let mut stream = std::pin::pin!(socket.read_many(0, using_group(&group)));
                // Mock completes with Cqe::ZEROED → 0 bytes, no MORE flag → stream yields one
                // empty buffer then ends
                let item = stream.as_mut().next().await;
                assert!(
                    item.is_some(),
                    "read_many should yield one item from the mock CQE"
                );
                let buffer = item.unwrap().expect("read_many item should be Ok");
                assert_eq!(
                    buffer.remaining(),
                    0,
                    "read_many with empty CQE should yield a zero-byte buffer"
                );
                let item2 = stream.as_mut().next().await;
                assert!(
                    item2.is_none(),
                    "read_many should be done after the empty completion"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_sendmsg_completes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::SendMsg {
                return None;
            }
            Some(cqe_with_result(5))
        });
        executor
            .block_on(async {
                let socket = create_socket().await;
                let (remaining, written) = socket
                    .sendmsg(&b"hello"[..], SendMsgFlags::default())
                    .await
                    .expect("sendmsg should succeed");
                assert!(
                    remaining.is_empty(),
                    "all bytes should have been consumed by sendmsg"
                );
                assert_eq!(written, 5, "sendmsg should report 5 bytes written");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_sendmsg_partial_send() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::SendMsg {
                return None;
            }
            Some(cqe_with_result(3))
        });
        executor
            .block_on(async {
                let socket = create_socket().await;
                let (remaining, written) = socket
                    .sendmsg(&b"hello"[..], SendMsgFlags::default())
                    .await
                    .expect("sendmsg should succeed");
                assert_eq!(
                    remaining, b"lo",
                    "remaining buffer should contain unsent bytes"
                );
                assert_eq!(written, 3, "sendmsg should report 3 bytes written");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_sendmsg_error() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::SendMsg {
                return None;
            }
            Some(cqe_with_result(-libc::ECONNREFUSED))
        });
        executor
            .block_on(async {
                let socket = create_socket().await;
                let result = socket.sendmsg(&b"hello"[..], SendMsgFlags::default()).await;
                assert!(result.is_err(), "sendmsg should fail with ECONNREFUSED");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_sendmsg_with_no_socket_addr() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::SendMsg {
                return None;
            }
            Some(cqe_with_result(4))
        });
        executor
            .block_on(async {
                let socket: Socket<NoSocketAddr> =
                    Socket::create(SocketDomain::Unix, SocketType::DGRAM, 0, 0)
                        .await
                        .expect("socket creation should succeed");
                let (remaining, written) = socket
                    .sendmsg(&b"data"[..], SendMsgFlags::default())
                    .await
                    .expect("sendmsg should succeed");
                assert!(
                    remaining.is_empty(),
                    "all bytes should have been consumed by sendmsg"
                );
                assert_eq!(written, 4, "sendmsg should report 4 bytes written");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_send_recoverable_returns_buffer_on_error() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Send {
                return None;
            }
            Some(cqe_with_result(-libc::EIO))
        });
        executor
            .block_on(async {
                let socket = create_socket().await;
                let result = socket
                    .send(
                        using_buf(b"important payload".as_slice()),
                        SendFlags::default(),
                    )
                    .recoverable()
                    .await;
                let err = result.expect_err("send should fail with EIO");
                let recovered = err.into_recoverable();
                assert_eq!(
                    recovered.get_ref().unwrap().chunk(),
                    b"important payload",
                    "recovered buffer should contain the original data unchanged"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_send_recoverable_returns_buffer_on_success() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Send {
                return None;
            }
            Some(cqe_with_result(5))
        });
        executor
            .block_on(async {
                let socket = create_socket().await;
                let result = socket
                    .send(using_buf(b"hello".as_slice()), SendFlags::default())
                    .recoverable()
                    .await;
                let (buf, n) = result.expect("send should succeed");
                assert_eq!(n, 5);
                assert!(
                    buf.chunk().is_empty(),
                    "buffer should be fully advanced on success"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_recv_recoverable_returns_buffer_on_error() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Recv {
                return None;
            }
            Some(cqe_with_result(-libc::EIO))
        });
        executor
            .block_on(async {
                let socket = create_socket().await;
                let result = socket
                    .recv(
                        using_buf_mut(Cursor::new(vec![0u8; 64])),
                        RecvFlags::default(),
                    )
                    .recoverable()
                    .await;
                let err = result.expect_err("recv should fail with EIO");
                let mut recovered = err.into_recoverable();
                assert_eq!(
                    recovered.take().unwrap().remaining_mut(),
                    64,
                    "recovered buffer should retain its original capacity"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_recv_recoverable_returns_buffer_on_success() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Recv {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"hello"))
        });
        executor
            .block_on(async {
                let socket = create_socket().await;
                let result = socket
                    .recv(
                        using_buf_mut(Cursor::new(vec![0u8; 64])),
                        RecvFlags::default(),
                    )
                    .recoverable()
                    .await;
                let buf = result.expect("recv should succeed");
                assert_eq!(buf.as_ref(), b"hello");
            })
            .expect("block_on should succeed");
    }
}
