//! Multishot recvmsg stream with transparent kTLS control message filtering.
//!
//! [`TlsRecvMsgManyStream`] wraps the inner socket's multishot recvmsg stream
//! and filters out kTLS control messages (alerts, session tickets, etc.) by
//! processing them via [`TlsStream::process_control_record`](crate::TlsStream)
//! and only yielding application data to the caller.

use std::fmt::Debug;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::Stream;
use futures_util::stream::FusedStream;
use pin_project::pin_project;
use rivio::net::socket::SocketMethods;
use rivio::uring::op::{
    ControlMessageOwned, ProvidedBufferSource, RecvMsgMultishotResult, TlsGetRecordType,
};
use rustls::kernel::KernelConnection;

use crate::{HandlePostHandshake, TlsStream};

/// A filtering stream over multishot recvmsg that transparently handles kTLS
/// control messages.
///
/// When the kernel delivers a TLS control record (alert, handshake, etc.) via
/// ancillary data, this stream processes it internally and continues polling
/// for the next application-data message. Only messages containing actual
/// application data are yielded to the caller.
#[pin_project]
pub struct TlsRecvMsgManyStream<
    'a,
    S: SocketMethods + 'static,
    D: 'static,
    Src: ProvidedBufferSource + Debug + Unpin + 'static,
> {
    tls: &'a TlsStream<S, D>,
    #[pin]
    inner: S::RecvMsgManyStream<'a, Src>,
    terminated: bool,
}

impl<'a, S, D, Src> TlsRecvMsgManyStream<'a, S, D, Src>
where
    S: SocketMethods + Debug + 'static,
    D: 'static,
    Src: ProvidedBufferSource + Debug + Unpin + 'static,
    KernelConnection<D>: HandlePostHandshake,
{
    pub(crate) fn new(tls: &'a TlsStream<S, D>, inner: S::RecvMsgManyStream<'a, Src>) -> Self {
        Self {
            tls,
            inner,
            terminated: false,
        }
    }
}

impl<S, D, Src> Stream for TlsRecvMsgManyStream<'_, S, D, Src>
where
    S: SocketMethods + Debug + 'static,
    D: 'static,
    Src: ProvidedBufferSource + Debug + Unpin + 'static,
    KernelConnection<D>: HandlePostHandshake,
{
    type Item = rivio::Result<RecvMsgMultishotResult<S::Addr, Src::Buffer>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        loop {
            match this.inner.as_mut().poll_next(cx) {
                Poll::Ready(Some(Ok(msg))) => {
                    if msg.has_cmsgs() {
                        match msg.cmsgs() {
                            Ok(mut cmsgs) => {
                                if let Some(ControlMessageOwned::TlsGetRecordType(rt)) =
                                    cmsgs.next()
                                {
                                    if rt == TlsGetRecordType::ApplicationData {
                                        return Poll::Ready(Some(Ok(msg)));
                                    }
                                    if let Err(e) = this
                                        .tls
                                        .process_control_record(rt, msg.buffer_ref().as_ref())
                                    {
                                        *this.terminated = true;
                                        return Poll::Ready(Some(Err(
                                            e.change_context(rivio::Error::IO)
                                        )));
                                    }
                                    continue;
                                }
                            }
                            Err(e) => {
                                *this.terminated = true;
                                return Poll::Ready(Some(Err(e.change_context(rivio::Error::IO))));
                            }
                        }
                    }
                    // No cmsgs — pass through as application data
                    return Poll::Ready(Some(Ok(msg)));
                }
                Poll::Ready(Some(Err(e))) => {
                    *this.terminated = true;
                    return Poll::Ready(Some(Err(e)));
                }
                Poll::Ready(None) => {
                    *this.terminated = true;
                    return Poll::Ready(None);
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl<S, D, Src> FusedStream for TlsRecvMsgManyStream<'_, S, D, Src>
where
    S: SocketMethods + Debug + 'static,
    D: 'static,
    Src: ProvidedBufferSource + Debug + Unpin + 'static,
    KernelConnection<D>: HandlePostHandshake,
{
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}
