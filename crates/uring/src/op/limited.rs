use std::{fmt, pin::Pin};

use pin_project::pin_project;

use crate::{Cqe, Sqe, fd::Fd, probe::UringOperation};

use super::{
    KernelResidual,
    read::{ReadKind, ResumableReadKind},
    recv::{RecvFlags, RecvKind, ResumableRecvKind},
    send::{ResumableSendKind, SendFlags, SendKind},
    write::{ResumableWriteKind, WriteKind},
};

#[cfg(kernel_6_0)]
use super::send_zc::{ResumableSendZcKind, SendZcFlags, SendZcKind};

/// Wrapper that caps a single submission of any `*Kind` at `limit` bytes.
///
/// The clamp is applied to [`Sqe::len`] *after* the inner kind has prepared the SQE.
/// As a consequence, [`Limited`] only correctly limits operations whose byte budget is
/// encoded in `sqe.len`. That covers `read`, `write`, `recv`, `send`, and their
/// `_fixed` variants.
///
/// # Compatibility
///
/// **`Limited` does NOT compose with operations that do not honor `sqe.len`.** In
/// particular this excludes:
///
/// - Vectored operations (`readv` / `writev`): the byte budget is carried in the
///   iovec entries; the kernel ignores `sqe.len` for these opcodes.
/// - Operations using provided buffer groups (`UsingGroup`): the kernel chooses a
///   buffer of fixed size from the registered group.
///
/// Wrapping such a kind in `Limited` produces a limit that the kernel does not
/// observe; the operation will still transfer up to the full buffer/iovec capacity.
///
/// # Alignment constraints
///
/// Some inner kinds carry their own alignment requirements that the kernel enforces
/// (for example, file descriptors opened with `O_DIRECT` require every write/read to
/// transfer a multiple of the device's logical block size). `Limited` is unaware of
/// such constraints and will clamp `sqe.len` to whatever value the caller sets;
/// submitting an unaligned chunk against such a file descriptor results in `EINVAL`.
/// When chunking a transfer whose inner kind has an alignment requirement, the caller
/// must ensure that every intermediate `limit` is a multiple of that alignment.
///
/// # Resuming
///
/// When the wrapped kind also implements the matching `Resumable*Kind` trait,
/// `Limited` forwards the resume semantics through and is itself resumable. This
/// makes chunked transfer loops straightforward: after each completion, call
/// `resume` on the returned `Ok` value, reset the limit on the resulting kind, and
/// submit the next round. See [`Limited::set_limit`].
///
/// # Examples
///
/// Wrap a real `SendKind` so a single submission is clamped to a chunk size:
///
/// ```
/// use rivio_uring::op::{Limited, SendKind, using_buf};
///
/// let data: &'static [u8] = b"abcdefghij";
/// let limited = Limited::new(using_buf(data), 4);
/// assert_eq!(SendKind::remaining(&limited), 4);
/// ```
///
/// After the kernel completes a partial transfer, drive the next chunk through
/// [`ResumableSendKind::resume`] — note the reset to [`u32::MAX`]:
///
/// ```
/// use rivio_uring::op::{Limited, ResumableSendKind, SendKind, UsingBuf, using_buf};
///
/// let data: &'static [u8] = b"hello";
/// let limited = Limited::new(using_buf(data), 2);
///
/// // Pretend the kernel reported 2 bytes transferred for the first round.
/// let ok: (&'static [u8], u64) = (data, 2);
/// let mut next = <Limited<UsingBuf<&'static [u8]>> as ResumableSendKind>::resume(ok)
///     .expect("more bytes to send");
/// assert_eq!(next.limit(), u32::MAX);
/// next.set_limit(2);
/// assert_eq!(SendKind::remaining(&next), 2);
/// # let _ = limited;
/// ```
#[pin_project]
pub struct Limited<K> {
    #[pin]
    inner: K,
    limit: u32,
}

impl<K> Limited<K> {
    /// Creates a new `Limited` wrapper around `inner` with the given `limit` (in bytes).
    #[inline]
    #[must_use]
    pub fn new(inner: K, limit: u32) -> Self {
        Self { inner, limit }
    }

    /// Returns the current byte limit.
    #[inline]
    #[must_use]
    pub fn limit(&self) -> u32 {
        self.limit
    }

    /// Updates the byte limit. Useful in a loop where each round reapplies the same
    /// chunk size after `resume` resets the limit to [`u32::MAX`].
    #[inline]
    pub fn set_limit(&mut self, limit: u32) {
        self.limit = limit;
    }

    /// Returns a shared reference to the inner kind.
    #[inline]
    #[must_use]
    pub fn get_ref(&self) -> &K {
        &self.inner
    }

    /// Returns a mutable reference to the inner kind.
    #[inline]
    pub fn get_mut(&mut self) -> &mut K {
        &mut self.inner
    }

    /// Consumes the wrapper and returns the inner kind.
    #[inline]
    #[must_use]
    pub fn into_inner(self) -> K {
        self.inner
    }
}

impl<K: fmt::Debug> fmt::Debug for Limited<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Limited")
            .field("limit", &self.limit)
            .field("inner", &self.inner)
            .finish()
    }
}

impl<K: SendKind> SendKind for Limited<K> {
    type Ok = K::Ok;

    fn remaining(&self) -> usize {
        // u32 always fits in usize on the targets rivio supports (32-/64-bit).
        self.inner.remaining().min(self.limit as usize)
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.description(f)?;
        write!(f, " (limited to {} bytes)", self.limit)
    }

    fn op_code(&self) -> UringOperation {
        self.inner.op_code()
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, flags: SendFlags) {
        let this = self.project();
        let limit = *this.limit;
        this.inner.prepare(sqe, fd, flags);
        if sqe.len > limit {
            sqe.len = limit;
        }
    }

    fn complete(self: Pin<&mut Self>, cqe: &Cqe, fd: &Fd<'static>) -> Self::Ok {
        self.project().inner.complete(cqe, fd)
    }

    fn recover(self: Pin<&mut Self>) -> Self {
        let this = self.project();
        Limited::new(this.inner.recover(), *this.limit)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        self.project().inner.take_kernel_residual()
    }
}

impl<K: ResumableSendKind> ResumableSendKind for Limited<K> {
    /// Resumes the wrapped kind, **resetting the limit to [`u32::MAX`]**.
    ///
    /// The caller must call [`Limited::set_limit`] on the returned value before
    /// re-submitting if a chunk size still needs to be enforced for the next round.
    fn resume(ok: Self::Ok) -> Option<Self> {
        K::resume(ok).map(|inner| Limited::new(inner, u32::MAX))
    }
}

impl<K: WriteKind> WriteKind for Limited<K> {
    type Ok = K::Ok;

    fn remaining(&self) -> usize {
        // u32 always fits in usize on the targets rivio supports (32-/64-bit).
        self.inner.remaining().min(self.limit as usize)
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.description(f)?;
        write!(f, " (limited to {} bytes)", self.limit)
    }

    fn op_code(&self) -> UringOperation {
        self.inner.op_code()
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, offset: u64) {
        let this = self.project();
        let limit = *this.limit;
        this.inner.prepare(sqe, fd, offset);
        if sqe.len > limit {
            sqe.len = limit;
        }
    }

    fn complete(self: Pin<&mut Self>, cqe: &Cqe, fd: &Fd<'static>) -> Self::Ok {
        self.project().inner.complete(cqe, fd)
    }

    fn recover(self: Pin<&mut Self>) -> Self {
        let this = self.project();
        Limited::new(this.inner.recover(), *this.limit)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        self.project().inner.take_kernel_residual()
    }
}

impl<K: ResumableWriteKind> ResumableWriteKind for Limited<K> {
    /// Resumes the wrapped kind, **resetting the limit to [`u32::MAX`]**.
    ///
    /// The caller must call [`Limited::set_limit`] on the returned value before
    /// re-submitting if a chunk size still needs to be enforced for the next round.
    fn resume(ok: Self::Ok) -> Option<Self> {
        K::resume(ok).map(|inner| Limited::new(inner, u32::MAX))
    }
}

impl<K: ReadKind> ReadKind for Limited<K> {
    type Ok = K::Ok;

    fn remaining_mut(&self) -> usize {
        // u32 always fits in usize on the targets rivio supports (32-/64-bit).
        self.inner.remaining_mut().min(self.limit as usize)
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.description(f)?;
        write!(f, " (limited to {} bytes)", self.limit)
    }

    fn op_code(&self) -> UringOperation {
        self.inner.op_code()
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, offset: u64) {
        let this = self.project();
        let limit = *this.limit;
        this.inner.prepare(sqe, fd, offset);
        if sqe.len > limit {
            sqe.len = limit;
        }
    }

    fn complete(self: Pin<&mut Self>, cqe: &Cqe, fd: &Fd<'static>) -> Self::Ok {
        self.project().inner.complete(cqe, fd)
    }

    fn recover(self: Pin<&mut Self>) -> Self {
        let this = self.project();
        Limited::new(this.inner.recover(), *this.limit)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        self.project().inner.take_kernel_residual()
    }
}

impl<K: ResumableReadKind> ResumableReadKind for Limited<K> {
    /// Resumes the wrapped kind, **resetting the limit to [`u32::MAX`]**.
    ///
    /// The caller must call [`Limited::set_limit`] on the returned value before
    /// re-submitting if a chunk size still needs to be enforced for the next round.
    fn resume(ok: Self::Ok) -> Option<Self> {
        K::resume(ok).map(|inner| Limited::new(inner, u32::MAX))
    }
}

impl<K: RecvKind> RecvKind for Limited<K> {
    type Ok = K::Ok;

    fn remaining_mut(&self) -> usize {
        // u32 always fits in usize on the targets rivio supports (32-/64-bit).
        self.inner.remaining_mut().min(self.limit as usize)
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.description(f)?;
        write!(f, " (limited to {} bytes)", self.limit)
    }

    fn op_code(&self) -> UringOperation {
        self.inner.op_code()
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, flags: RecvFlags) {
        let this = self.project();
        let limit = *this.limit;
        this.inner.prepare(sqe, fd, flags);
        if sqe.len > limit {
            sqe.len = limit;
        }
    }

    fn complete(self: Pin<&mut Self>, cqe: &Cqe, fd: &Fd<'static>) -> Self::Ok {
        self.project().inner.complete(cqe, fd)
    }

    fn recover(self: Pin<&mut Self>) -> Self {
        let this = self.project();
        Limited::new(this.inner.recover(), *this.limit)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        self.project().inner.take_kernel_residual()
    }
}

impl<K: ResumableRecvKind> ResumableRecvKind for Limited<K> {
    /// Resumes the wrapped kind, **resetting the limit to [`u32::MAX`]**.
    ///
    /// The caller must call [`Limited::set_limit`] on the returned value before
    /// re-submitting if a chunk size still needs to be enforced for the next round.
    fn resume(ok: Self::Ok) -> Option<Self> {
        K::resume(ok).map(|inner| Limited::new(inner, u32::MAX))
    }
}

#[cfg(kernel_6_0)]
impl<K: SendZcKind> SendZcKind for Limited<K> {
    type Ok = K::Ok;

    fn remaining(&self) -> usize {
        self.inner.remaining().min(self.limit as usize)
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.description(f)?;
        write!(f, " (limited to {} bytes)", self.limit)
    }

    fn prepare(
        self: Pin<&mut Self>,
        sqe: &mut Sqe,
        fd: &Fd<'static>,
        flags: SendFlags,
        zc_flags: SendZcFlags,
    ) {
        let this = self.project();
        let limit = *this.limit;
        this.inner.prepare(sqe, fd, flags, zc_flags);
        if sqe.len > limit {
            sqe.len = limit;
        }
    }

    fn complete(self: Pin<&mut Self>, bytes_sent: u64) -> Self::Ok {
        self.project().inner.complete(bytes_sent)
    }

    fn recover(self: Pin<&mut Self>) -> Self {
        let this = self.project();
        Limited::new(this.inner.recover(), *this.limit)
    }
}

#[cfg(kernel_6_0)]
impl<K: ResumableSendZcKind> ResumableSendZcKind for Limited<K> {
    /// Resumes the wrapped kind, **resetting the limit to [`u32::MAX`]**.
    ///
    /// The caller must call [`Limited::set_limit`] on the returned value before
    /// re-submitting if a chunk size still needs to be enforced for the next round.
    fn resume(ok: Self::Ok) -> Option<Self> {
        K::resume(ok).map(|inner| Limited::new(inner, u32::MAX))
    }
}

#[cfg(test)]
mod tests {
    use std::fmt;

    use crate::op::using_buf;

    use super::*;

    #[derive(Debug)]
    struct FakeSend {
        remaining: usize,
        prepared_len: u32,
    }

    impl FakeSend {
        fn new(remaining: usize, prepared_len: u32) -> Self {
            Self {
                remaining,
                prepared_len,
            }
        }
    }

    impl SendKind for FakeSend {
        type Ok = u64;

        fn remaining(&self) -> usize {
            self.remaining
        }

        fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "fake send")
        }

        fn op_code(&self) -> UringOperation {
            UringOperation::Send
        }

        fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe, _fd: &Fd<'static>, _flags: SendFlags) {
            sqe.len = self.prepared_len;
        }

        fn complete(self: Pin<&mut Self>, cqe: &Cqe, _fd: &Fd<'static>) -> Self::Ok {
            u64::try_from(cqe.result).expect("test cqe results are non-negative")
        }

        fn recover(self: Pin<&mut Self>) -> Self {
            FakeSend::new(self.remaining, self.prepared_len)
        }

        fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
            None
        }
    }

    struct FormatSendDescription<'a, K: SendKind>(&'a K);

    impl<K: SendKind> fmt::Display for FormatSendDescription<'_, K> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            self.0.description(f)
        }
    }

    #[test_log::test]
    fn test_remaining_takes_minimum_of_limit_and_inner() {
        let lim = Limited::new(FakeSend::new(1000, 0), 256);
        assert_eq!(SendKind::remaining(&lim), 256);

        let lim = Limited::new(FakeSend::new(100, 0), 256);
        assert_eq!(SendKind::remaining(&lim), 100);
    }

    #[test_log::test]
    fn test_prepare_clamps_sqe_len_to_limit() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let mut lim = Limited::new(FakeSend::new(1000, 1000), 256);
        SendKind::prepare(Pin::new(&mut lim), &mut sqe, &fd, SendFlags::default());
        assert_eq!(sqe.len, 256);
    }

    #[test_log::test]
    fn test_prepare_leaves_sqe_len_when_inner_smaller() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let mut lim = Limited::new(FakeSend::new(100, 100), 256);
        SendKind::prepare(Pin::new(&mut lim), &mut sqe, &fd, SendFlags::default());
        assert_eq!(sqe.len, 100);
    }

    #[test_log::test]
    fn test_description_appends_limit_after_inner() {
        let lim = Limited::new(FakeSend::new(0, 0), 42);
        assert_eq!(
            FormatSendDescription(&lim).to_string(),
            "fake send (limited to 42 bytes)"
        );
    }

    #[test_log::test]
    fn test_set_limit_updates_value() {
        let mut lim = Limited::new(FakeSend::new(100, 0), 10);
        assert_eq!(lim.limit(), 10);
        lim.set_limit(20);
        assert_eq!(lim.limit(), 20);
    }

    #[test_log::test]
    fn test_get_ref_returns_inner_reference() {
        let lim = Limited::new(FakeSend::new(100, 0), 10);
        assert_eq!(lim.get_ref().remaining, 100);
    }

    #[test_log::test]
    fn test_get_mut_allows_mutating_inner() {
        let mut lim = Limited::new(FakeSend::new(100, 0), 10);
        lim.get_mut().remaining = 50;
        assert_eq!(lim.get_ref().remaining, 50);
    }

    #[test_log::test]
    fn test_into_inner_yields_inner_kind() {
        let lim = Limited::new(FakeSend::new(100, 0), 10);
        assert_eq!(lim.into_inner().remaining, 100);
    }

    #[test_log::test]
    fn test_recover_preserves_limit() {
        let mut lim = Limited::new(FakeSend::new(100, 0), 42);
        let recovered = SendKind::recover(Pin::new(&mut lim));
        assert_eq!(recovered.limit(), 42);
    }

    #[test_log::test]
    fn test_op_code_forwards_to_inner() {
        let lim = Limited::new(FakeSend::new(0, 0), 10);
        assert_eq!(SendKind::op_code(&lim), UringOperation::Send);
    }

    #[test_log::test]
    fn test_resume_resets_limit_to_u32_max() {
        let data: &'static [u8] = b"world";
        let resumed =
            <Limited<crate::op::UsingBuf<&'static [u8]>> as ResumableSendKind>::resume((data, 0))
                .expect("Some when buffer non-empty");
        assert_eq!(
            resumed.limit(),
            u32::MAX,
            "resume must reset the limit to u32::MAX so the caller re-applies it",
        );
        assert_eq!(SendKind::remaining(&resumed), data.len());
    }

    #[test_log::test]
    fn test_resume_returns_none_when_inner_drained() {
        let empty: &'static [u8] = b"";
        let resumed =
            <Limited<crate::op::UsingBuf<&'static [u8]>> as ResumableSendKind>::resume((empty, 5));
        assert!(resumed.is_none());
    }

    #[test_log::test]
    fn test_limited_send_kind_via_using_buf_clamps() {
        // End-to-end sanity check: a real SendKind chained through Limited.
        let data: &'static [u8] = b"abcdefghij";
        let lim = Limited::new(using_buf(data), 4);
        assert_eq!(SendKind::remaining(&lim), 4);
    }

    // ReadKind direction: verify the asymmetric remaining_mut path is wired up.
    #[derive(Debug)]
    struct FakeRead {
        remaining_mut: usize,
    }

    impl ReadKind for FakeRead {
        type Ok = ();

        fn remaining_mut(&self) -> usize {
            self.remaining_mut
        }

        fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "fake read")
        }

        fn op_code(&self) -> UringOperation {
            UringOperation::Read
        }

        fn prepare(self: Pin<&mut Self>, _sqe: &mut Sqe, _fd: &Fd<'static>, _offset: u64) {}

        fn complete(self: Pin<&mut Self>, _cqe: &Cqe, _fd: &Fd<'static>) -> Self::Ok {}

        fn recover(self: Pin<&mut Self>) -> Self {
            FakeRead {
                remaining_mut: self.remaining_mut,
            }
        }

        fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
            None
        }
    }

    #[test_log::test]
    fn test_read_kind_remaining_mut_takes_minimum() {
        let lim = Limited::new(
            FakeRead {
                remaining_mut: 1000,
            },
            64,
        );
        assert_eq!(ReadKind::remaining_mut(&lim), 64);

        let lim = Limited::new(FakeRead { remaining_mut: 32 }, 64);
        assert_eq!(ReadKind::remaining_mut(&lim), 32);
    }

    #[cfg(kernel_6_0)]
    mod since_kernel_6_0 {
        use std::fmt;
        use std::pin::Pin;

        use crate::Sqe;
        use crate::fd::Fd;
        use crate::op::send::SendFlags;
        use crate::op::send_zc::{ResumableSendZcKind, SendZcFlags, SendZcKind};
        use crate::op::{Limited, using_buf};

        #[derive(Debug)]
        struct FakeSendZc {
            remaining: usize,
            prepared_len: u32,
        }

        impl FakeSendZc {
            fn new(remaining: usize, prepared_len: u32) -> Self {
                Self {
                    remaining,
                    prepared_len,
                }
            }
        }

        impl SendZcKind for FakeSendZc {
            type Ok = u64;

            fn remaining(&self) -> usize {
                self.remaining
            }

            fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "fake send_zc")
            }

            fn prepare(
                self: Pin<&mut Self>,
                sqe: &mut Sqe,
                _fd: &Fd<'static>,
                _flags: SendFlags,
                _zc_flags: SendZcFlags,
            ) {
                sqe.len = self.prepared_len;
            }

            fn complete(self: Pin<&mut Self>, bytes_sent: u64) -> Self::Ok {
                bytes_sent
            }

            fn recover(self: Pin<&mut Self>) -> Self {
                FakeSendZc::new(self.remaining, self.prepared_len)
            }
        }

        struct FormatSendZcDescription<'a, K: SendZcKind>(&'a K);

        impl<K: SendZcKind> fmt::Display for FormatSendZcDescription<'_, K> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.description(f)
            }
        }

        #[test_log::test]
        fn test_remaining_takes_minimum_of_limit_and_inner() {
            let lim = Limited::new(FakeSendZc::new(1000, 0), 256);
            assert_eq!(SendZcKind::remaining(&lim), 256);

            let lim = Limited::new(FakeSendZc::new(100, 0), 256);
            assert_eq!(SendZcKind::remaining(&lim), 100);
        }

        #[test_log::test]
        fn test_prepare_clamps_sqe_len_to_limit() {
            let mut sqe = Sqe::ZEROED;
            let fd = Fd::from_into_raw_fd(5);
            let mut lim = Limited::new(FakeSendZc::new(1000, 1000), 256);
            SendZcKind::prepare(
                Pin::new(&mut lim),
                &mut sqe,
                &fd,
                SendFlags::default(),
                SendZcFlags::default(),
            );
            assert_eq!(sqe.len, 256);
        }

        #[test_log::test]
        fn test_prepare_leaves_sqe_len_when_inner_smaller() {
            let mut sqe = Sqe::ZEROED;
            let fd = Fd::from_into_raw_fd(5);
            let mut lim = Limited::new(FakeSendZc::new(100, 100), 256);
            SendZcKind::prepare(
                Pin::new(&mut lim),
                &mut sqe,
                &fd,
                SendFlags::default(),
                SendZcFlags::default(),
            );
            assert_eq!(sqe.len, 100);
        }

        #[test_log::test]
        fn test_description_appends_limit() {
            let lim = Limited::new(FakeSendZc::new(0, 0), 42);
            assert_eq!(
                FormatSendZcDescription(&lim).to_string(),
                "fake send_zc (limited to 42 bytes)"
            );
        }

        #[test_log::test]
        fn test_recover_preserves_limit() {
            let mut lim = Limited::new(FakeSendZc::new(100, 0), 42);
            let recovered = SendZcKind::recover(Pin::new(&mut lim));
            assert_eq!(recovered.limit(), 42);
        }

        #[test_log::test]
        fn test_resume_resets_limit_to_u32_max() {
            let data: &'static [u8] = b"world";
            let resumed =
                <Limited<crate::op::UsingBuf<&'static [u8]>> as ResumableSendZcKind>::resume((
                    data, 5,
                ))
                .expect("Some when buffer non-empty");
            assert_eq!(
                resumed.limit(),
                u32::MAX,
                "resume must reset the limit to u32::MAX so the caller re-applies it",
            );
            assert_eq!(SendZcKind::remaining(&resumed), data.len());
        }

        #[test_log::test]
        fn test_resume_returns_none_when_inner_drained() {
            let empty: &'static [u8] = b"";
            let resumed =
                <Limited<crate::op::UsingBuf<&'static [u8]>> as ResumableSendZcKind>::resume((
                    empty, 5,
                ));
            assert!(resumed.is_none());
        }

        #[test_log::test]
        fn test_limited_send_zc_kind_via_using_buf_clamps() {
            let data: &'static [u8] = b"abcdefghij";
            let lim = Limited::new(using_buf(data), 4);
            assert_eq!(SendZcKind::remaining(&lim), 4);
        }
    }
}
