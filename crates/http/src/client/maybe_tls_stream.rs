//! Socket wrapper that conditionally applies TLS.
//!
//! [`MaybeTlsStream`] is an enum over plain TCP and kTLS-upgraded streams.
//! It implements [`SocketMethods`] by dispatching to the active variant.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::slice;
use std::task::{Context, Poll};

use futures_util::future::FusedFuture;
use pin_project::pin_project;
use rivio::close_guard::SilentClose;
use rivio::executor::Executor;
use rivio::net::TcpStream;
use rivio::net::socket::SocketMethods;
use rivio::op_chain::{ChainableOps, OpPtrs};
use rivio::recoverable::RecoverableFuture;
use rivio::uring::op::{
    AcceptFlags, IntoRecvKind, IntoRecvMsgKind, IntoSendKind, IntoSendMsgKind, RecvFlags, RecvKind,
    RecvMsgFlags, RecvMsgKind, SendFlags, SendKind, SendMsgFlags, SendMsgKind, SocketOpt,
    SocketOptLevel, SocketOptValue,
};
use rivio::uring::{AnySocketAddr, OpKey};
use rivio_ktls::TlsStream;
use rivio_ktls::rustls::client::ClientConnectionData;

#[cfg(kernel_6_1)]
use futures_util::Stream;
#[cfg(kernel_6_1)]
use futures_util::stream::FusedStream;
#[cfg(kernel_6_0)]
use rivio::uring::op::{IntoSendZcKind, SendZcKind};
#[cfg(kernel_6_1)]
use rivio::uring::op::{
    ProvidedBufferSource, RecvMsgMultishotModifier, RecvMsgMultishotResult, UsingGroup,
};

type Tcp = TcpStream<AnySocketAddr>;
type Tls = TlsStream<Tcp, ClientConnectionData>;

/// A socket that is either plain TCP or TLS-upgraded.
///
/// After the [`TlsPolicy`](super::tls_policy::TlsPolicy) decides whether TLS
/// is needed, the resulting stream is wrapped in this enum. All I/O methods
/// dispatch to the active variant.
#[derive(Debug)]
#[allow(clippy::large_enum_variant)] // Boxing would add indirection on every I/O call; the enum is not moved after construction
pub enum MaybeTlsStream {
    /// Plain TCP connection (no encryption).
    Plain(Tcp),
    /// kTLS-upgraded connection with control message handling.
    Tls(Tls),
}

impl MaybeTlsStream {
    /// Returns the negotiated ALPN protocol, if any.
    ///
    /// Returns `None` for plain TCP connections (no TLS, no ALPN).
    /// For TLS connections, returns the protocol selected by the server
    /// during the handshake (e.g. `b"h2"` or `b"http/1.1"`).
    pub fn alpn_protocol(&self) -> Option<&[u8]> {
        match self {
            Self::Plain(_) => None,
            Self::Tls(tls) => tls.alpn_protocol(),
        }
    }
}

impl rivio::uring::fd::AsFd for MaybeTlsStream {
    fn as_fd(&self) -> rivio::uring::fd::Fd<'_> {
        match self {
            Self::Plain(tcp) => tcp.as_fd(),
            Self::Tls(tls) => tls.as_fd(),
        }
    }
}

/// Future returned by [`MaybeTlsStream::recv`].
///
/// For the `Plain` variant this is the raw TCP recv future; for `Tls` it is
/// the TLS recv future which transparently handles kTLS control messages (EIO
/// retry).
#[must_use = "futures do nothing unless polled"]
#[pin_project(project = MaybeTlsRecvFutureProj)]
pub enum MaybeTlsRecvFuture<'a, K: RecvKind> {
    /// Plain recv — no control message handling.
    Plain(#[pin] <Tcp as SocketMethods>::RecvFuture<'a, K>),
    /// TLS recv — handles EIO/control messages from kTLS.
    Tls(#[pin] <Tls as SocketMethods>::RecvFuture<'a, K>),
}

impl<K: RecvKind> fmt::Debug for MaybeTlsRecvFuture<'_, K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plain(_) => f.debug_tuple("Plain").finish_non_exhaustive(),
            Self::Tls(_) => f.debug_tuple("Tls").finish_non_exhaustive(),
        }
    }
}

impl<K: RecvKind> Future for MaybeTlsRecvFuture<'_, K> {
    type Output = rivio::Result<K::Ok>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.project() {
            MaybeTlsRecvFutureProj::Plain(f) => f.poll(cx),
            MaybeTlsRecvFutureProj::Tls(f) => f.poll(cx),
        }
    }
}

impl<K: RecvKind> FusedFuture for MaybeTlsRecvFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        match self {
            Self::Plain(f) => f.is_terminated(),
            Self::Tls(f) => f.is_terminated(),
        }
    }
}

impl<K: RecvKind> ChainableOps for MaybeTlsRecvFuture<'_, K> {
    type Ok = K::Ok;

    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        match self.project() {
            // SAFETY: Delegates to the inner variant which upholds the same contract.
            MaybeTlsRecvFutureProj::Plain(f) => unsafe {
                f.collect_op_ptrs_and_mark_submitted(out);
            },
            // SAFETY: Same as above for the TLS variant.
            MaybeTlsRecvFutureProj::Tls(f) => unsafe { f.collect_op_ptrs_and_mark_submitted(out) },
        }
    }

    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        match self.project() {
            MaybeTlsRecvFutureProj::Plain(f) => f.store_op_keys(keys),
            MaybeTlsRecvFutureProj::Tls(f) => f.store_op_keys(keys),
        }
    }

    fn executor(&self) -> &Executor {
        match self {
            Self::Plain(f) => f.executor(),
            Self::Tls(f) => f.executor(),
        }
    }
}

impl<'a, K: RecvKind> RecoverableFuture for MaybeTlsRecvFuture<'a, K> {
    type Ok = K::Ok;
    type Recoverable = K;
    // Both variants produce the same WithRecovery type: TlsRecvFuture
    // delegates recoverable() to the inner TcpStream's RecvFuture.
    type WithRecovery =
        <<Tcp as SocketMethods>::RecvFuture<'a, K> as RecoverableFuture>::WithRecovery;

    fn recoverable(self) -> Self::WithRecovery {
        match self {
            Self::Plain(f) => f.recoverable(),
            Self::Tls(f) => f.recoverable(),
        }
    }
}

/// Stream enum dispatching multishot recvmsg between plain TCP and TLS variants.
#[cfg(kernel_6_1)]
#[pin_project(project = MaybeTlsRecvMsgManyStreamProj)]
pub enum MaybeTlsRecvMsgManyStream<'a, S: ProvidedBufferSource + fmt::Debug + Unpin + 'static> {
    Plain(#[pin] <Tcp as SocketMethods>::RecvMsgManyStream<'a, S>),
    Tls(#[pin] <Tls as SocketMethods>::RecvMsgManyStream<'a, S>),
}

#[cfg(kernel_6_1)]
impl<S: ProvidedBufferSource + fmt::Debug + Unpin + 'static> Stream
    for MaybeTlsRecvMsgManyStream<'_, S>
{
    type Item = rivio::Result<RecvMsgMultishotResult<AnySocketAddr, S::Buffer>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.project() {
            MaybeTlsRecvMsgManyStreamProj::Plain(s) => s.poll_next(cx),
            MaybeTlsRecvMsgManyStreamProj::Tls(s) => s.poll_next(cx),
        }
    }
}

#[cfg(kernel_6_1)]
impl<S: ProvidedBufferSource + fmt::Debug + Unpin + 'static> FusedStream
    for MaybeTlsRecvMsgManyStream<'_, S>
{
    fn is_terminated(&self) -> bool {
        match self {
            Self::Plain(s) => s.is_terminated(),
            Self::Tls(s) => s.is_terminated(),
        }
    }
}

impl SocketMethods for MaybeTlsStream {
    type Addr = AnySocketAddr;
    type AcceptResult = <Tcp as SocketMethods>::AcceptResult;

    type BindFuture<'s> = <Tcp as SocketMethods>::BindFuture<'s>;
    type ListenFuture<'s> = <Tcp as SocketMethods>::ListenFuture<'s>;
    type AcceptFuture<'s> = <Tcp as SocketMethods>::AcceptFuture<'s>;
    #[cfg(kernel_5_19)]
    type AcceptManyStream<'s> = <Tcp as SocketMethods>::AcceptManyStream<'s>;
    type ConnectFuture<'s> = <Tcp as SocketMethods>::ConnectFuture<'s>;
    type SendFuture<'s, K: SendKind> = <Tcp as SocketMethods>::SendFuture<'s, K>;
    #[cfg(kernel_6_0)]
    type SendZcFuture<'s, K: SendZcKind> = <Tcp as SocketMethods>::SendZcFuture<'s, K>;
    #[cfg(kernel_6_0)]
    type SendMsgZcFuture<'s, K: SendMsgKind> = <Tcp as SocketMethods>::SendMsgZcFuture<'s, K>;
    type RecvFuture<'s, K: RecvKind> = MaybeTlsRecvFuture<'s, K>;
    #[cfg(kernel_6_1)]
    type RecvManyStream<'s, S: ProvidedBufferSource + fmt::Debug + Unpin + 'static> =
        <Tcp as SocketMethods>::RecvManyStream<'s, S>;
    type RecvMsgFuture<'s, K: RecvMsgKind> = <Tcp as SocketMethods>::RecvMsgFuture<'s, K>;
    type SendMsgFuture<'s, K: SendMsgKind> = <Tcp as SocketMethods>::SendMsgFuture<'s, K>;
    #[cfg(kernel_6_1)]
    type RecvMsgManyStream<'s, S: ProvidedBufferSource + fmt::Debug + Unpin + 'static> =
        MaybeTlsRecvMsgManyStream<'s, S>;
    type CloseFuture = futures_util::future::LocalBoxFuture<'static, rivio::Result<()>>;
    type SetSocketOptFuture<'s, V: SocketOptValue> =
        <Tcp as SocketMethods>::SetSocketOptFuture<'s, V>;

    fn local_addr(&self) -> Option<Self::Addr> {
        match self {
            Self::Plain(tcp) => tcp.local_addr(),
            Self::Tls(tls) => tls.local_addr(),
        }
    }

    fn peer_addr(&self) -> Option<Self::Addr> {
        match self {
            Self::Plain(tcp) => <Tcp as SocketMethods>::peer_addr(tcp),
            Self::Tls(tls) => tls.peer_addr(),
        }
    }

    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        match self {
            Self::Plain(tcp) => tcp.as_raw_fd(),
            Self::Tls(tls) => tls.as_raw_fd(),
        }
    }

    fn bind(&self, addr: Self::Addr) -> Self::BindFuture<'_> {
        match self {
            Self::Plain(tcp) => tcp.bind(addr),
            Self::Tls(tls) => tls.bind(addr),
        }
    }

    fn listen(&self, backlog: i32) -> Self::ListenFuture<'_> {
        match self {
            Self::Plain(tcp) => tcp.listen(backlog),
            Self::Tls(tls) => tls.listen(backlog),
        }
    }

    fn accept(&self, flags: AcceptFlags) -> Self::AcceptFuture<'_> {
        match self {
            Self::Plain(tcp) => tcp.accept(flags),
            Self::Tls(tls) => tls.accept(flags),
        }
    }

    #[cfg(kernel_5_19)]
    fn accept_many(&self, flags: AcceptFlags) -> Self::AcceptManyStream<'_> {
        match self {
            Self::Plain(tcp) => tcp.accept_many(flags),
            Self::Tls(tls) => tls.accept_many(flags),
        }
    }

    fn connect(&self, addr: Self::Addr) -> Self::ConnectFuture<'_> {
        match self {
            Self::Plain(tcp) => tcp.connect(addr),
            Self::Tls(tls) => tls.connect(addr),
        }
    }

    fn send<K: IntoSendKind + 'static>(
        &self,
        kind: K,
        flags: SendFlags,
    ) -> Self::SendFuture<'_, K::Kind> {
        match self {
            Self::Plain(tcp) => tcp.send(kind, flags),
            Self::Tls(tls) => tls.send(kind, flags),
        }
    }

    #[cfg(kernel_6_0)]
    fn send_zc<K: IntoSendZcKind + 'static>(
        &self,
        kind: K,
        flags: SendFlags,
    ) -> Self::SendZcFuture<'_, K::Kind> {
        match self {
            Self::Plain(tcp) => tcp.send_zc(kind, flags),
            Self::Tls(tls) => tls.send_zc(kind, flags),
        }
    }

    #[cfg(kernel_6_0)]
    fn sendmsg_zc<K: IntoSendMsgKind + 'static>(
        &self,
        kind: K,
        flags: SendMsgFlags,
    ) -> Self::SendMsgZcFuture<'_, K::Kind> {
        match self {
            Self::Plain(tcp) => tcp.sendmsg_zc(kind, flags),
            Self::Tls(tls) => tls.sendmsg_zc(kind, flags),
        }
    }

    fn recv<K: IntoRecvKind + 'static>(
        &self,
        kind: K,
        flags: RecvFlags,
    ) -> Self::RecvFuture<'_, K::Kind> {
        match self {
            Self::Plain(tcp) => MaybeTlsRecvFuture::Plain(tcp.recv(kind, flags)),
            Self::Tls(tls) => MaybeTlsRecvFuture::Tls(tls.recv(kind, flags)),
        }
    }

    #[cfg(kernel_6_1)]
    fn recv_many<S: ProvidedBufferSource + fmt::Debug + Unpin + 'static>(
        &self,
        group: UsingGroup<S>,
        flags: RecvFlags,
    ) -> Self::RecvManyStream<'_, S> {
        match self {
            Self::Plain(tcp) => tcp.recv_many(group, flags),
            Self::Tls(tls) => tls.recv_many(group, flags),
        }
    }

    fn recvmsg<K: IntoRecvMsgKind + 'static>(
        &self,
        kind: K,
        flags: RecvMsgFlags,
    ) -> Self::RecvMsgFuture<'_, K::Kind> {
        match self {
            Self::Plain(tcp) => tcp.recvmsg(kind, flags),
            Self::Tls(tls) => tls.recvmsg(kind, flags),
        }
    }

    fn sendmsg<K: IntoSendMsgKind + 'static>(
        &self,
        kind: K,
        flags: SendMsgFlags,
    ) -> Self::SendMsgFuture<'_, K::Kind> {
        match self {
            Self::Plain(tcp) => tcp.sendmsg(kind, flags),
            Self::Tls(tls) => tls.sendmsg(kind, flags),
        }
    }

    #[cfg(kernel_6_1)]
    fn recvmsg_many<S: ProvidedBufferSource + fmt::Debug + Unpin + 'static>(
        &self,
        group: UsingGroup<S>,
        control_len: usize,
        flags: RecvMsgFlags,
        modifier: RecvMsgMultishotModifier,
    ) -> Self::RecvMsgManyStream<'_, S> {
        match self {
            Self::Plain(tcp) => MaybeTlsRecvMsgManyStream::Plain(tcp.recvmsg_many(
                group,
                control_len,
                flags,
                modifier,
            )),
            Self::Tls(tls) => MaybeTlsRecvMsgManyStream::Tls(tls.recvmsg_many(
                group,
                control_len,
                flags,
                modifier,
            )),
        }
    }

    fn set_socket_opt<V: SocketOptValue>(
        &self,
        level: SocketOptLevel,
        optname: SocketOpt,
        value: V,
    ) -> Self::SetSocketOptFuture<'_, V> {
        match self {
            Self::Plain(tcp) => tcp.set_socket_opt(level, optname, value),
            Self::Tls(tls) => tls.set_socket_opt(level, optname, value),
        }
    }

    fn close(self) -> Self::CloseFuture {
        match self {
            Self::Plain(tcp) => Box::pin(tcp.close()),
            Self::Tls(tls) => tls.close(),
        }
    }
}

impl SilentClose for MaybeTlsStream {
    fn close_silently(self) {
        match self {
            Self::Plain(tcp) => tcp.close_silently(),
            Self::Tls(tls) => tls.close_silently(),
        }
    }
}
