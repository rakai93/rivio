//! Queue-based mock socket for testing HTTP body types.
//!
//! [`TestSocket`] implements [`SocketMethods`] by recording all sent data and
//! replaying scripted recv results. Only `send` and `recv` are functional;
//! all other socket operations panic.

#![allow(dead_code)] // test utility — not all methods are used by every feature combination

use std::any::Any;
use std::cell::{Cell, Ref, RefCell};
use std::collections::VecDeque;
use std::fmt::{self, Debug};
use std::mem;
use std::rc::Rc;

use bytes::{Buf, BufMut};
use futures_util::future::LocalBoxFuture;
use futures_util::stream::LocalBoxStream;
use rivio::memory::io::IoBuffer;
use rivio::net::socket::SocketMethods;
use rivio::sync::Notify;
use rivio::uring::AnySocketAddr;
use rivio::uring::op::{
    self as uring_op, AcceptFlags, IntoRecvKind, IntoRecvMsgKind, IntoSendKind, IntoSendMsgKind,
    Limited, RecvFlags, RecvKind, RecvMsgFlags, RecvMsgKind, RecvMsgResult, SendFlags, SendKind,
    SendMsgFlags, SendMsgKind, SocketOpt, SocketOptLevel, SocketOptValue,
};
#[cfg(kernel_6_0)]
use rivio::uring::op::{IntoSendZcKind, SendZcKind};

#[cfg(kernel_6_1)]
use rivio::uring::op::{ProvidedBufferSource, RecvMsgMultishotModifier, UsingGroup};

type SentLog = Rc<RefCell<Vec<(Vec<u8>, SendFlags)>>>;
type RecvQueue = Rc<RefCell<VecDeque<Vec<u8>>>>;

/// A mock socket that records sends and replays scripted recv data.
///
/// Internally shares state via `Rc<RefCell<...>>` so tests can hold a
/// `Clone` of the socket for after-the-fact inspection of
/// [`sent_bytes`](Self::sent_bytes) once the original has been moved
/// into the API under test.
///
/// # Limitations
///
/// Only works with `IoBuffer` as the send/recv kind. Using other types
/// will cause undefined behavior (same transmute pattern as the
/// rivio-ktls `TestSocket`).
#[derive(Clone)]
pub(crate) struct TestSocket {
    recv_queue: RecvQueue,
    sent: SentLog,
    /// When `true`, `recv` awaits `recv_notify` instead of returning an
    /// empty buffer when the queue is empty.
    blocking: Rc<Cell<bool>>,
    recv_notify: Rc<Notify>,
    /// When set, non-Limited sends are capped at this many bytes per call,
    /// simulating kernel partial sends. The returned `Ok` carries the
    /// truncated byte count so `ResumableSendKind::resume` sees remaining data.
    send_limit: Rc<Cell<Option<u32>>>,
}

impl Debug for TestSocket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TestSocket").finish_non_exhaustive()
    }
}

impl rivio::uring::fd::AsFd for TestSocket {
    fn as_fd(&self) -> rivio::uring::fd::Fd<'_> {
        rivio::uring::fd::Fd::raw(-1)
    }
}

impl TestSocket {
    /// Creates an empty test socket with no scripted data.
    pub fn new() -> Self {
        Self {
            recv_queue: Rc::new(RefCell::new(VecDeque::new())),
            sent: Rc::new(RefCell::new(Vec::new())),
            blocking: Rc::new(Cell::new(false)),
            recv_notify: Rc::new(Notify::new()),
            send_limit: Rc::new(Cell::new(None)),
        }
    }

    /// Enqueues data that will be returned by subsequent `recv` calls.
    ///
    /// Each call to `recv` pops the front entry. Peek does not pop.
    pub fn enqueue_recv(&self, data: &[u8]) {
        self.recv_queue.borrow_mut().push_back(data.to_vec());
    }

    /// Returns a reference to all recorded `(bytes, flags)` send pairs.
    pub fn sent(&self) -> Ref<'_, Vec<(Vec<u8>, SendFlags)>> {
        self.sent.borrow()
    }

    /// Returns all sent bytes concatenated (ignoring flags).
    pub fn sent_bytes(&self) -> Vec<u8> {
        self.sent
            .borrow()
            .iter()
            .flat_map(|(bytes, _)| bytes.iter().copied())
            .collect()
    }

    /// Enable blocking mode: when the recv queue is empty, `recv` awaits
    /// a notification instead of returning a zero-length buffer.
    pub fn set_blocking(&self, blocking: bool) {
        self.blocking.set(blocking);
    }

    /// Set a per-send byte cap. When set, each non-Limited `send()` records
    /// and reports at most `limit` bytes as sent, leaving the remainder in
    /// the buffer's `Ok` for `ResumableSendKind::resume` to pick up.
    pub fn set_send_limit(&self, limit: Option<u32>) {
        self.send_limit.set(limit);
    }

    /// Enqueues data and wakes a pending blocking `recv`, if any.
    pub fn enqueue_recv_notify(&self, data: &[u8]) {
        self.recv_queue.borrow_mut().push_back(data.to_vec());
        self.recv_notify.notify_all();
    }

    /// Implements recv logic: fills `IoBuffer` from the queue.
    ///
    /// PEEK reads from the front without consuming. Non-PEEK consumes only
    /// the bytes that fit in the buffer, leaving the remainder in the queue.
    fn do_recv(&self, mut buf: IoBuffer, flags: RecvFlags) -> IoBuffer {
        let mut queue = self.recv_queue.borrow_mut();

        if flags.contains(RecvFlags::PEEK) {
            let data = queue.front().map_or_default(Vec::as_slice);
            let fill = data.len().min(buf.remaining_mut());
            buf.put_slice(&data[..fill]);
        } else {
            let Some(data) = queue.pop_front() else {
                return buf;
            };
            let fill = data.len().min(buf.remaining_mut());
            buf.put_slice(&data[..fill]);
            // Put unconsumed bytes back at the front.
            if fill < data.len() {
                queue.push_front(data[fill..].to_vec());
            }
        }

        buf
    }

    /// Implements send logic: records bytes from the `IoBuffer`.
    fn do_send(&self, mut buf: IoBuffer, flags: SendFlags) -> (IoBuffer, u64) {
        let chunk = buf.chunk();
        let len = match self.send_limit.get() {
            Some(limit) => chunk.len().min(limit as usize),
            None => chunk.len(),
        };
        let bytes = chunk[..len].to_vec();
        self.sent.borrow_mut().push((bytes, flags));
        buf.advance(len);
        (buf, len as u64)
    }

    /// `do_send` capped at `limit` bytes — used to mirror the
    /// kernel-side clamp that [`Limited`] applies via `sqe.len`. The
    /// returned `(IoBuffer, u64)` carries the truncated byte count and
    /// the buffer is advanced by exactly `min(chunk, limit)` so a
    /// follow-up `Limited::resume` sees the right `remaining()`.
    fn do_send_limited(&self, mut buf: IoBuffer, flags: SendFlags, limit: u32) -> (IoBuffer, u64) {
        let chunk = buf.chunk();
        let take = chunk.len().min(limit as usize);
        let bytes = chunk[..take].to_vec();
        let len = take as u64;
        self.sent.borrow_mut().push((bytes, flags));
        buf.advance(take);
        (buf, len)
    }
}

impl SocketMethods for TestSocket {
    type Addr = AnySocketAddr;
    type AcceptResult = Self;

    type BindFuture<'s> = LocalBoxFuture<'static, rivio::Result<()>>;
    type ListenFuture<'s> = LocalBoxFuture<'static, rivio::Result<()>>;
    type AcceptFuture<'s> = LocalBoxFuture<'static, rivio::Result<Self>>;
    #[cfg(kernel_5_19)]
    type AcceptManyStream<'s> = LocalBoxStream<'static, rivio::Result<Self>>;
    type ConnectFuture<'s> = LocalBoxFuture<'static, rivio::Result<()>>;
    type SendFuture<'s, K: SendKind> = rivio::recoverable::MockOpFuture<K::Ok, K>;
    #[cfg(kernel_6_0)]
    type SendZcFuture<'s, K: SendZcKind> = rivio::recoverable::MockOpFuture<K::Ok, K>;
    #[cfg(kernel_6_0)]
    type SendMsgZcFuture<'s, K: SendMsgKind> = rivio::recoverable::MockOpFuture<K::Ok, K>;
    type RecvFuture<'s, K: RecvKind> = rivio::recoverable::MockOpFuture<K::Ok, K>;
    #[cfg(kernel_6_1)]
    type RecvManyStream<'s, S: ProvidedBufferSource + Debug + Unpin + 'static> =
        LocalBoxStream<'static, rivio::Result<S::Buffer>>;
    type RecvMsgFuture<'s, K: RecvMsgKind> =
        LocalBoxFuture<'static, rivio::Result<RecvMsgResult<K::Addr, K::Ok, K::CmsgBuffer>>>;
    type SendMsgFuture<'s, K: SendMsgKind> = LocalBoxFuture<'static, rivio::Result<K::Ok>>;
    #[cfg(kernel_6_1)]
    type RecvMsgManyStream<'s, S: ProvidedBufferSource + Debug + Unpin + 'static> = LocalBoxStream<
        'static,
        rivio::Result<rivio::uring::op::RecvMsgMultishotResult<AnySocketAddr, S::Buffer>>,
    >;
    type CloseFuture = LocalBoxFuture<'static, rivio::Result<()>>;
    type SetSocketOptFuture<'s, V: SocketOptValue> = LocalBoxFuture<'static, rivio::Result<()>>;

    fn local_addr(&self) -> Option<Self::Addr> {
        None
    }

    fn peer_addr(&self) -> Option<Self::Addr> {
        None
    }

    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        -1
    }

    fn bind(&self, _: Self::Addr) -> Self::BindFuture<'_> {
        unimplemented!("TestSocket::bind")
    }

    fn listen(&self, _: i32) -> Self::ListenFuture<'_> {
        unimplemented!("TestSocket::listen")
    }

    fn accept(&self, _: AcceptFlags) -> Self::AcceptFuture<'_> {
        unimplemented!("TestSocket::accept")
    }

    #[cfg(kernel_5_19)]
    fn accept_many(&self, _: AcceptFlags) -> Self::AcceptManyStream<'_> {
        unimplemented!("TestSocket::accept_many")
    }

    fn connect(&self, _: Self::Addr) -> Self::ConnectFuture<'_> {
        unimplemented!("TestSocket::connect")
    }

    #[allow(clippy::too_many_lines)] // nested downcasts; one arm per supported kind
    fn send<K: IntoSendKind + 'static>(
        &self,
        kind: K,
        flags: SendFlags,
    ) -> Self::SendFuture<'_, K::Kind> {
        // Convert to SendKind first — BodyWriter may pass already-converted types.
        let kind = kind.into_send_kind();
        let any_kind: Box<dyn Any> = Box::new(kind);

        // Downcast to known SendKind types and extract bytes for recording.
        // `Limited<K>` wrappers are tried first; their inner kind shape
        // and `Ok` type match the underlying `K`, but bytes are
        // recorded only up to `Limited::limit()` to mirror the
        // kernel-side `sqe.len` clamp.
        let boxed = match any_kind.downcast::<Limited<rivio::memory::io::UsingIoBufferWrite>>() {
            Ok(limited) => {
                let limit = limited.limit();
                let inner = limited.into_inner();
                let buf = inner
                    .buffer()
                    .expect("UsingIoBufferWrite buffer already consumed");
                let io_buf = IoBuffer::copy_from_slice(buf.as_ref());
                let result = self.do_send_limited(io_buf, flags, limit);
                // SAFETY: K::Kind == Limited<UsingIoBufferWrite>,
                // <Limited<UsingIoBufferWrite> as SendKind>::Ok == (IoBuffer, u64).
                unsafe {
                    let transmuted =
                        mem::transmute_copy::<(IoBuffer, u64), <K::Kind as SendKind>::Ok>(&result);
                    mem::forget(result);
                    Box::pin(std::future::ready(Ok(transmuted)))
                }
            }
            Err(any_kind) => {
                match any_kind.downcast::<Limited<uring_op::UsingBuf<&'static [u8]>>>() {
                    Ok(limited) => {
                        let limit = limited.limit() as usize;
                        let inner = limited.into_inner();
                        let slice = inner.get_ref().expect("UsingBuf buffer already consumed");
                        let take = slice.len().min(limit);
                        let bytes = slice[..take].to_vec();
                        let len = take as u64;
                        self.sent.borrow_mut().push((bytes, flags));
                        // Advance the slice past the bytes "sent" so a
                        // subsequent `Limited::resume` -> `UsingBuf::resume`
                        // sees a shorter `remaining()` and either continues
                        // the loop with the tail or terminates when empty.
                        let advanced: &'static [u8] = &slice[take..];
                        // SAFETY: K::Kind == Limited<UsingBuf<&'static [u8]>>,
                        // <Limited<UsingBuf<&'static [u8]>> as SendKind>::Ok
                        // == <UsingBuf<&'static [u8]> as SendKind>::Ok
                        // == (&'static [u8], u64).
                        unsafe {
                            let result: (&'static [u8], u64) = (advanced, len);
                            let transmuted = mem::transmute_copy::<
                                (&'static [u8], u64),
                                <K::Kind as SendKind>::Ok,
                            >(&result);
                            Box::pin(std::future::ready(Ok(transmuted)))
                        }
                    }
                    Err(any_kind) => match any_kind
                        .downcast::<rivio::memory::io::UsingIoBufferWrite>()
                    {
                        Ok(send_kind) => {
                            let buf = send_kind
                                .buffer()
                                .expect("UsingIoBufferWrite buffer already consumed");
                            let io_buf = IoBuffer::copy_from_slice(buf.as_ref());
                            let result = self.do_send(io_buf, flags);
                            // SAFETY: K::Kind == UsingIoBufferWrite (after into_send_kind),
                            // <UsingIoBufferWrite as SendKind>::Ok == (IoBuffer, u64). Layouts match.
                            unsafe {
                                let transmuted = mem::transmute_copy::<
                                    (IoBuffer, u64),
                                    <K::Kind as SendKind>::Ok,
                                >(&result);
                                mem::forget(result);
                                Box::pin(std::future::ready(Ok(transmuted)))
                            }
                        }
                        Err(any_kind) => match any_kind
                            .downcast::<uring_op::UsingBuf<&'static [u8]>>()
                        {
                            Ok(send_kind) => {
                                let slice = send_kind
                                    .get_ref()
                                    .expect("UsingBuf buffer already consumed");
                                let chunk = *slice;
                                let take = match self.send_limit.get() {
                                    Some(limit) => chunk.len().min(limit as usize),
                                    None => chunk.len(),
                                };
                                let bytes = chunk[..take].to_vec();
                                let len = take as u64;
                                self.sent.borrow_mut().push((bytes, flags));
                                // Return the un-sent tail so `resume` sees the correct remainder.
                                let advanced: &'static [u8] = &chunk[take..];
                                // SAFETY: K::Kind == UsingBuf<&'static [u8]>, K::Ok == (&'static [u8], u64).
                                unsafe {
                                    let result: (&'static [u8], u64) = (advanced, len);
                                    let transmuted = mem::transmute_copy::<
                                        (&'static [u8], u64),
                                        <K::Kind as SendKind>::Ok,
                                    >(&result);
                                    Box::pin(std::future::ready(Ok(transmuted)))
                                }
                            }
                            Err(any_kind) => match any_kind.downcast::<IoBuffer>() {
                                Ok(buf) => {
                                    let result = self.do_send(*buf, flags);
                                    // SAFETY: When K == IoBuffer (passed without conversion),
                                    // K::Kind == UsingIoBufferWrite, K::Ok == (IoBuffer, u64).
                                    unsafe {
                                        let transmuted =
                                            mem::transmute_copy::<
                                                (IoBuffer, u64),
                                                <K::Kind as SendKind>::Ok,
                                            >(&result);
                                        mem::forget(result);
                                        Box::pin(std::future::ready(Ok(transmuted)))
                                    }
                                }
                                Err(any_kind) => match any_kind.downcast::<&'static [u8]>() {
                                    Ok(slice) => {
                                        let chunk = *slice;
                                        let take = match self.send_limit.get() {
                                            Some(limit) => chunk.len().min(limit as usize),
                                            None => chunk.len(),
                                        };
                                        let bytes = chunk[..take].to_vec();
                                        let len = take as u64;
                                        self.sent.borrow_mut().push((bytes, flags));
                                        // Return the un-sent tail so `resume` sees the correct remainder.
                                        let advanced: &'static [u8] = &chunk[take..];
                                        // SAFETY: K::Kind == UsingBuf<&'static [u8]> (after into_send_kind),
                                        // <UsingBuf<&'static [u8]> as SendKind>::Ok == (&'static [u8], u64).
                                        unsafe {
                                            let result: (&'static [u8], u64) = (advanced, len);
                                            let transmuted = mem::transmute_copy::<
                                                (&'static [u8], u64),
                                                <K::Kind as SendKind>::Ok,
                                            >(
                                                &result
                                            );
                                            Box::pin(std::future::ready(Ok(transmuted)))
                                        }
                                    }
                                    Err(any_kind) => {
                                        panic!(
                                            "TestSocket::send: unsupported send kind (TypeId: {:?})",
                                            (*any_kind).type_id()
                                        );
                                    }
                                },
                            },
                        },
                    },
                }
            }
        };
        rivio::recoverable::MockOpFuture(boxed, std::marker::PhantomData)
    }

    #[cfg(kernel_6_0)]
    fn send_zc<K: IntoSendZcKind + 'static>(
        &self,
        kind: K,
        flags: SendFlags,
    ) -> Self::SendZcFuture<'_, K::Kind> {
        let kind = kind.into_send_zc_kind();
        let any_kind: Box<dyn Any> = Box::new(kind);

        // Downcast to UsingBuf<IoBuffer> — the common case for FullZc tests.
        let boxed = match any_kind.downcast::<uring_op::UsingBuf<IoBuffer>>() {
            Ok(using_buf) => {
                let buf = using_buf.get_ref().expect("buffer already consumed");
                let bytes: Vec<u8> = buf.as_ref().to_vec();
                let len = bytes.len() as u64;
                self.sent.borrow_mut().push((bytes, flags));
                let result: (IoBuffer, u64) = (IoBuffer::copy_from_slice(&[]), len);
                // SAFETY: The successful downcast above proves `K::Kind` is
                // `UsingBuf<IoBuffer>`. Therefore `<K::Kind as SendZcKind>::Ok`
                // is `(IoBuffer, u64)`, which is the exact type of `result`.
                // `transmute_copy` reinterprets the bits without moving, and
                // `mem::forget` prevents the original from being dropped.
                unsafe {
                    let transmuted = mem::transmute_copy::<
                        (IoBuffer, u64),
                        <K::Kind as SendZcKind>::Ok,
                    >(&result);
                    mem::forget(result);
                    Box::pin(std::future::ready(Ok(transmuted)))
                }
            }
            Err(_) => Box::pin(std::future::ready(Err(error_stack::Report::new(
                rivio::Error::IO,
            )))),
        };
        rivio::recoverable::MockOpFuture(boxed, std::marker::PhantomData)
    }

    #[cfg(kernel_6_0)]
    fn sendmsg_zc<K: IntoSendMsgKind + 'static>(
        &self,
        _: K,
        _: SendMsgFlags,
    ) -> Self::SendMsgZcFuture<'_, K::Kind> {
        unimplemented!("TestSocket::sendmsg_zc")
    }

    fn recv<K: IntoRecvKind + 'static>(
        &self,
        kind: K,
        flags: RecvFlags,
    ) -> Self::RecvFuture<'_, K::Kind> {
        let kind = kind.into_recv_kind();
        // SAFETY: TestSocket is only used in tests where K::Kind is always
        // UsingIoBufferRead (IoBuffer's recv kind). Layout is identical.
        let buf = unsafe { std::mem::transmute_copy::<K::Kind, IoBuffer>(&kind) };
        std::mem::forget(kind);

        // Simulate EAGAIN for DONT_WAIT when queue is empty (no data pending).
        if flags.contains(RecvFlags::DONT_WAIT) && self.recv_queue.borrow().is_empty() {
            drop(buf);
            let io_err = std::io::Error::from_raw_os_error(libc::EAGAIN);
            let boxed = Box::pin(std::future::ready(Err(
                error_stack::Report::new(io_err).change_context(rivio::Error::IO)
            )));
            return rivio::recoverable::MockOpFuture(boxed, std::marker::PhantomData);
        }

        // Blocking mode: if the queue is empty, await notification before proceeding.
        if self.blocking.get() && self.recv_queue.borrow().is_empty() {
            let queue = Rc::clone(&self.recv_queue);
            let notify = Rc::clone(&self.recv_notify);
            #[allow(clippy::type_complexity)] // inherent to the MockOpFuture transmute pattern
            let boxed: std::pin::Pin<
                Box<dyn std::future::Future<Output = rivio::Result<<K::Kind as RecvKind>::Ok>>>,
            > = Box::pin(async move {
                notify.notified().await;
                let mut q = queue.borrow_mut();
                let data = q.pop_front().unwrap_or_default();
                let fill = data.len().min(buf.remaining_mut());
                let mut buf = buf;
                buf.put_slice(&data[..fill]);
                if fill < data.len() {
                    q.push_front(data[fill..].to_vec());
                }
                // SAFETY: K::Ok == IoBuffer for UsingIoBufferRead.
                Ok(unsafe {
                    let transmuted =
                        std::mem::transmute_copy::<IoBuffer, <K::Kind as RecvKind>::Ok>(&buf);
                    std::mem::forget(buf);
                    transmuted
                })
            });
            return rivio::recoverable::MockOpFuture(boxed, std::marker::PhantomData);
        }

        let buf = self.do_recv(buf, flags);
        // SAFETY: K::Ok == IoBuffer for UsingIoBufferRead.
        let boxed = unsafe {
            let transmuted = std::mem::transmute_copy::<IoBuffer, <K::Kind as RecvKind>::Ok>(&buf);
            std::mem::forget(buf);
            Box::pin(std::future::ready(Ok(transmuted)))
        };
        rivio::recoverable::MockOpFuture(boxed, std::marker::PhantomData)
    }

    #[cfg(kernel_6_1)]
    fn recv_many<S: ProvidedBufferSource + Debug + Unpin + 'static>(
        &self,
        _: UsingGroup<S>,
        _: RecvFlags,
    ) -> Self::RecvManyStream<'_, S> {
        unimplemented!("TestSocket::recv_many")
    }

    fn recvmsg<K: IntoRecvMsgKind + 'static>(
        &self,
        _: K,
        _: RecvMsgFlags,
    ) -> Self::RecvMsgFuture<'_, K::Kind> {
        unimplemented!("TestSocket::recvmsg")
    }

    fn sendmsg<K: IntoSendMsgKind + 'static>(
        &self,
        _: K,
        _: SendMsgFlags,
    ) -> Self::SendMsgFuture<'_, K::Kind> {
        unimplemented!("TestSocket::sendmsg")
    }

    #[cfg(kernel_6_1)]
    fn recvmsg_many<S: ProvidedBufferSource + Debug + Unpin + 'static>(
        &self,
        _: UsingGroup<S>,
        _: usize,
        _: RecvMsgFlags,
        _: RecvMsgMultishotModifier,
    ) -> Self::RecvMsgManyStream<'_, S> {
        unimplemented!("TestSocket::recvmsg_many")
    }

    fn set_socket_opt<V: SocketOptValue>(
        &self,
        _: SocketOptLevel,
        _: SocketOpt,
        _: V,
    ) -> Self::SetSocketOptFuture<'_, V> {
        unimplemented!("TestSocket::set_socket_opt")
    }

    fn close(self) -> Self::CloseFuture {
        Box::pin(std::future::ready(Ok(())))
    }
}
