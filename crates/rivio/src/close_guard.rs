//! Cancellation-safe close-on-drop helper for fd-owning types.
//!
//! When async functions holding sockets or files are cancelled (via `select!`, timeouts,
//! or shutdown), the fd-owning type is dropped without an explicit `.close().await` call.
//! Normally this triggers a warning from [`FdSlot::drop`](crate::fd_table::FdSlot). Wrapping
//! the type in [`CloseGuard`] suppresses the warning by performing a fire-and-forget close
//! via [`detach()`](crate::op_future::OpFuture::detach), making the cancellation intent
//! explicit.

use std::mem::ManuallyDrop;
use std::ops::{Deref, DerefMut};

#[cfg(kernel_6_1)]
use std::fmt;

use rivio_uring::op::{
    AcceptFlags, IntoRecvKind, IntoRecvMsgKind, IntoSendKind, IntoSendMsgKind, RecvFlags, RecvKind,
    RecvMsgFlags, RecvMsgKind, SendFlags, SendKind, SendMsgFlags, SendMsgKind,
};
#[cfg(kernel_6_0)]
use rivio_uring::op::{IntoSendZcKind, SendZcKind};
#[cfg(kernel_6_1)]
use rivio_uring::op::{ProvidedBufferSource, RecvMsgMultishotModifier, UsingGroup};
use rivio_uring::{SocketOpt, SocketOptLevel, SocketOptValue};

use crate::net::socket::SocketMethods;

/// Trait for fd-owning types that support fire-and-forget close.
///
/// Types implementing this trait can be wrapped in [`CloseGuard`] for
/// cancellation-safe patterns where `.close().await` cannot be guaranteed.
///
/// # Example
///
/// ```
/// use rivio::{prelude::*, fs::File};
///
/// #[rivio::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     let file = File::open("/dev/null").await?;
///     file.close_silently();
///     // No warning emitted — the close runs in the background.
///     Ok(())
/// }
/// ```
pub trait SilentClose: Sized {
    /// Closes this resource without awaiting completion.
    ///
    /// The underlying close operation is submitted to `io_uring` and runs to
    /// completion in the background. No warning is emitted.
    fn close_silently(self);
}

/// A guard that closes the inner type on drop without warning.
///
/// Useful for cancellation-safe patterns where `.close().await` cannot be
/// guaranteed on every exit path (e.g., inside `select!`, timeouts, or
/// connection handler loops).
///
/// The guard provides transparent access to the inner type via [`Deref`] and
/// [`DerefMut`]. To recover the inner type for an explicit `.close().await`,
/// use [`into_inner`](Self::into_inner).
///
/// # Example
///
/// ```
/// use rivio::{prelude::*, fs::File};
///
/// #[rivio::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     let file = File::open("/dev/null").await?;
///     let file = CloseGuard::new(file);
///     // Use `file` normally via Deref...
///     // When `file` is dropped, the fd is closed silently — no warning.
///     Ok(())
/// }
/// ```
pub struct CloseGuard<T: SilentClose> {
    inner: ManuallyDrop<T>,
}

impl<T: SilentClose> CloseGuard<T> {
    /// Wraps the value, opting into silent close-on-drop.
    #[inline]
    pub fn new(value: T) -> Self {
        Self {
            inner: ManuallyDrop::new(value),
        }
    }

    /// Unwraps the guard, returning the inner value for explicit closing.
    ///
    /// After calling this, the caller is responsible for closing the resource
    /// (via `.close().await` or by letting the normal drop warning fire).
    #[inline]
    pub fn into_inner(mut self) -> T {
        // SAFETY: We immediately forget `self` after taking, preventing the
        // Drop impl from running (which would use the now-invalid inner).
        let inner = unsafe { ManuallyDrop::take(&mut self.inner) };
        std::mem::forget(self);
        inner
    }
}

impl<T: SilentClose> Deref for CloseGuard<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        &self.inner
    }
}

impl<T: SilentClose> DerefMut for CloseGuard<T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut T {
        &mut self.inner
    }
}

impl<T: SilentClose> Drop for CloseGuard<T> {
    fn drop(&mut self) {
        // SAFETY: This is the Drop impl — `inner` will not be accessed again.
        let value = unsafe { ManuallyDrop::take(&mut self.inner) };
        value.close_silently();
    }
}

impl<T: SilentClose + std::fmt::Debug> std::fmt::Debug for CloseGuard<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("CloseGuard").field(&*self.inner).finish()
    }
}

impl<T: rivio_uring::fd::AsFd + SilentClose> rivio_uring::fd::AsFd for CloseGuard<T> {
    #[inline]
    fn as_fd(&self) -> rivio_uring::fd::Fd<'_> {
        self.inner.as_fd()
    }
}

impl<T: crate::fs::IoDescriptor + SilentClose> crate::fs::IoDescriptor for CloseGuard<T> {
    #[inline]
    fn io_requirements(&self) -> Option<crate::memory::io::IoRequirements> {
        self.inner.io_requirements()
    }
}

impl<T: SocketMethods + SilentClose> SocketMethods for CloseGuard<T> {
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
    type RecvManyStream<'s, S: ProvidedBufferSource + fmt::Debug + Unpin + 'static>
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
    type RecvMsgManyStream<'s, S: ProvidedBufferSource + fmt::Debug + Unpin + 'static>
        = T::RecvMsgManyStream<'s, S>
    where
        Self: 's;
    type CloseFuture = T::CloseFuture;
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
    fn recv_many<S: ProvidedBufferSource + fmt::Debug + Unpin + 'static>(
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
    fn recvmsg_many<S: ProvidedBufferSource + fmt::Debug + Unpin + 'static>(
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
        self.into_inner().close()
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::rc::Rc;

    use super::*;

    #[derive(Debug)]
    struct MockResource {
        closed: Rc<Cell<bool>>,
        value: i32,
    }

    impl MockResource {
        fn new(closed: Rc<Cell<bool>>) -> Self {
            Self { closed, value: 42 }
        }
    }

    impl SilentClose for MockResource {
        fn close_silently(self) {
            self.closed.set(true);
        }
    }

    #[test]
    fn test_drop_calls_close_silently() {
        let closed = Rc::new(Cell::new(false));
        let resource = MockResource::new(closed.clone());
        let guard = CloseGuard::new(resource);
        drop(guard);
        assert!(closed.get());
    }

    #[test]
    fn test_into_inner_does_not_close() {
        let closed = Rc::new(Cell::new(false));
        let resource = MockResource::new(closed.clone());
        let guard = CloseGuard::new(resource);
        let recovered = guard.into_inner();
        assert!(!closed.get());
        // Manually close to avoid leak in test
        recovered.close_silently();
        assert!(closed.get());
    }

    #[test]
    fn test_deref_provides_access() {
        let closed = Rc::new(Cell::new(false));
        let resource = MockResource::new(closed.clone());
        let guard = CloseGuard::new(resource);
        assert_eq!(guard.value, 42);
    }

    #[test]
    fn test_deref_mut_provides_access() {
        let closed = Rc::new(Cell::new(false));
        let resource = MockResource::new(closed.clone());
        let mut guard = CloseGuard::new(resource);
        guard.value = 99;
        assert_eq!(guard.value, 99);
    }

    #[test]
    fn test_debug_delegates_to_inner() {
        let closed = Rc::new(Cell::new(false));
        let resource = MockResource::new(closed.clone());
        let guard = CloseGuard::new(resource);
        let debug_str = format!("{guard:?}");
        assert!(debug_str.starts_with("CloseGuard("));
    }
}
