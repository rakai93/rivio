//! File descriptor tokens for `io_uring` operations.
//!
//! This module provides [`Fd`], a lightweight non-owning reference to a file descriptor that
//! can represent either a raw fd number or a fixed file descriptor index registered with the
//! kernel's file table.
//!
//! Fixed file descriptors avoid per-operation `fget`/`fput` overhead in the kernel, improving
//! performance for frequently-used fds.

use std::{
    fmt,
    marker::PhantomData,
    os::fd::{AsRawFd, FromRawFd, IntoRawFd, RawFd},
};

/// Internal representation distinguishing raw and fixed file descriptors.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
enum FdInner {
    /// A regular file descriptor (raw fd number passed to kernel).
    Raw(RawFd),
    /// A fixed file descriptor (index into kernel's registered file table).
    Fixed(u32),
}

/// A lightweight file descriptor reference for use in `io_uring` operations.
///
/// This type does **not** own the file descriptor. Ownership and lifecycle management
/// is handled at a higher level (e.g. via an fd table in the executor).
///
/// An `Fd` can represent either a regular (raw) file descriptor or a fixed file
/// descriptor registered with the kernel's fixed file table. Operations automatically
/// set `IOSQE_FIXED_FILE` when they receive a fixed fd.
///
/// The lifetime parameter `'a` ties this token to the owner of the underlying
/// file descriptor, preventing use-after-close at compile time in most cases.
/// When an `Fd<'static>` is needed (e.g. for `Op: 'static` bounds), the holder
/// of the owning handle may erase the lifetime, provided it guarantees the fd
/// remains valid for the duration of the operation.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub struct Fd<'a> {
    inner: FdInner,
    _lifetime: PhantomData<&'a ()>,
}

impl Fd<'_> {
    /// Creates a raw file descriptor token from a numeric fd value.
    ///
    /// The fd is not validated — it is the caller's responsibility to ensure the fd is valid
    /// and remains open for the lifetime of any operation using this token.
    #[inline]
    pub const fn raw(fd: RawFd) -> Self {
        Self {
            inner: FdInner::Raw(fd),
            _lifetime: PhantomData,
        }
    }

    /// Creates a fixed file descriptor token from a kernel table index.
    ///
    /// The index refers to a slot in the kernel's registered file table (see
    /// [`Uring::register_files`](crate::uring::Uring::register_files)). Operations using fixed
    /// fds automatically set the [`SqeFlags::FIXED_FILE`](crate::SqeFlags::FIXED_FILE) flag.
    #[inline]
    pub const fn fixed(index: u32) -> Self {
        Self {
            inner: FdInner::Fixed(index),
            _lifetime: PhantomData,
        }
    }

    /// Creates a raw file descriptor token by consuming another fd-like type.
    ///
    /// This extracts the raw fd number via [`IntoRawFd`] and stores it.
    /// The caller is responsible for ensuring the fd remains open for the
    /// lifetime `'a`.
    #[inline]
    pub fn from_into_raw_fd(fd: impl IntoRawFd) -> Self {
        Self::raw(fd.into_raw_fd())
    }

    /// Returns the value to place in the SQE's `fd` field.
    ///
    /// For raw fds, this is the file descriptor number.
    /// For fixed fds, this is the index into the kernel's registered file table.
    #[inline]
    pub fn sqe_fd(self) -> i32 {
        match self.inner {
            FdInner::Raw(fd) => fd,
            FdInner::Fixed(index) => index.cast_signed(),
        }
    }

    /// Returns whether this is a fixed file descriptor.
    #[inline]
    pub fn is_fixed(self) -> bool {
        matches!(self.inner, FdInner::Fixed(_))
    }

    /// Erases the lifetime, producing an `Fd<'static>`.
    ///
    /// # Safety
    ///
    /// The caller must guarantee that the underlying file descriptor remains
    /// open for the duration of any operation that uses the returned token.
    #[inline]
    pub unsafe fn erase_lifetime(self) -> Fd<'static> {
        Fd {
            inner: self.inner,
            _lifetime: PhantomData,
        }
    }
}

impl fmt::Display for Fd<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.inner {
            FdInner::Raw(fd) => write!(f, "{fd}"),
            FdInner::Fixed(index) => write!(f, "fixed({index})"),
        }
    }
}

impl FromRawFd for Fd<'_> {
    /// Creates a raw `Fd` from a raw file descriptor number.
    ///
    /// # Safety
    ///
    /// The caller must ensure the fd is valid and will remain open
    /// for the lifetime of this token.
    #[inline]
    unsafe fn from_raw_fd(fd: RawFd) -> Self {
        Self::raw(fd)
    }
}

impl AsRawFd for Fd<'_> {
    /// Returns the raw file descriptor number.
    ///
    /// # Panics
    ///
    /// Panics if this is a fixed file descriptor. Use [`Fd::sqe_fd`] to get
    /// the value suitable for SQE submission regardless of fd type.
    #[inline]
    fn as_raw_fd(&self) -> RawFd {
        match self.inner {
            FdInner::Raw(fd) => fd,
            FdInner::Fixed(_) => {
                panic!("`AsRawFd::as_raw_fd` called on a fixed file descriptor")
            }
        }
    }
}

impl IntoRawFd for Fd<'_> {
    /// Returns the raw file descriptor number, consuming this token.
    ///
    /// # Panics
    ///
    /// Panics if this is a fixed file descriptor.
    #[inline]
    fn into_raw_fd(self) -> RawFd {
        AsRawFd::as_raw_fd(&self)
    }
}

/// Trait for types that can produce an [`Fd`] token.
///
/// This is the `io_uring`-aware counterpart to [`std::os::fd::AsFd`]. Unlike
/// the standard library's `AsFd` which returns a `BorrowedFd`, this trait
/// returns an [`Fd`] token that may represent either a raw fd or a fixed
/// (kernel-registered) file descriptor.
///
/// Implementors include [`Fd`], rivio's `File`, `Socket`, `TcpStream`,
/// `UdpSocket`, `TlsStream`, and any other type that owns or borrows a file
/// descriptor usable with `io_uring` operations.
pub trait AsFd {
    /// Returns an [`Fd`] token referencing the underlying file descriptor.
    ///
    /// The returned token's lifetime is tied to `&self`, preventing
    /// use-after-close.
    fn as_fd(&self) -> Fd<'_>;
}

impl AsFd for Fd<'_> {
    #[inline]
    fn as_fd(&self) -> Fd<'_> {
        *self
    }
}

impl<T: AsFd> AsFd for std::rc::Rc<T> {
    #[inline]
    fn as_fd(&self) -> Fd<'_> {
        (**self).as_fd()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test_log::test]
    fn test_raw_and_as_raw_fd() {
        let fd = Fd::raw(7);
        assert_eq!(
            fd.as_raw_fd(),
            7,
            "as_raw_fd should return the wrapped fd number"
        );
    }

    #[test_log::test]
    fn test_fixed_and_sqe_fd() {
        let fd = Fd::fixed(3);
        assert_eq!(fd.sqe_fd(), 3, "sqe_fd should return the fixed index");
        assert!(fd.is_fixed(), "is_fixed should return true for fixed fd");
    }

    #[test_log::test]
    fn test_raw_sqe_fd() {
        let fd = Fd::raw(42);
        assert_eq!(fd.sqe_fd(), 42, "sqe_fd should return the raw fd number");
        assert!(!fd.is_fixed(), "is_fixed should return false for raw fd");
    }

    #[test_log::test]
    fn test_from_into_raw_fd_preserves_number() {
        let fd = Fd::from_into_raw_fd(12_i32);
        assert_eq!(
            fd.as_raw_fd(),
            12,
            "fd number should be preserved through from_into_raw_fd"
        );
    }

    #[test_log::test]
    fn test_from_raw_fd_preserves_number() {
        // SAFETY: we're just storing a number, no actual fd operations
        let fd = unsafe { Fd::from_raw_fd(99) };
        assert_eq!(
            fd.as_raw_fd(),
            99,
            "fd number should be preserved through from_raw_fd"
        );
    }

    #[test_log::test]
    fn test_copy_produces_same_fd() {
        let fd = Fd::raw(5);
        let fd2 = fd;
        assert_eq!(fd, fd2, "copy should produce an equal fd");
    }

    #[test_log::test]
    fn test_display_raw() {
        let fd = Fd::raw(5);
        assert_eq!(fd.to_string(), "5", "Display should show the raw fd number");
    }

    #[test_log::test]
    fn test_display_fixed() {
        let fd = Fd::fixed(3);
        assert_eq!(
            fd.to_string(),
            "fixed(3)",
            "Display should show fixed(index)"
        );
    }

    #[test_log::test]
    fn test_debug_raw() {
        let fd = Fd::raw(3);
        let debug = format!("{fd:?}");
        assert!(
            debug.contains("Raw(3)"),
            "Debug output should contain Raw(3), got: {debug}"
        );
    }

    #[test_log::test]
    fn test_debug_fixed() {
        let fd = Fd::fixed(7);
        let debug = format!("{fd:?}");
        assert!(
            debug.contains("Fixed(7)"),
            "Debug output should contain Fixed(7), got: {debug}"
        );
    }

    #[test_log::test]
    fn test_into_raw_fd() {
        let fd = Fd::raw(42);
        assert_eq!(
            fd.into_raw_fd(),
            42,
            "into_raw_fd should return the fd number"
        );
    }

    #[test_log::test]
    #[should_panic(expected = "`AsRawFd::as_raw_fd` called on a fixed file descriptor")]
    fn test_as_raw_fd_panics_on_fixed() {
        let fd = Fd::fixed(5);
        fd.as_raw_fd();
    }

    #[test_log::test]
    fn test_eq_raw() {
        assert_eq!(Fd::raw(10), Fd::raw(10), "same raw fd should be equal");
        assert_ne!(
            Fd::raw(10),
            Fd::raw(11),
            "different raw fds should not be equal"
        );
    }

    #[test_log::test]
    fn test_eq_fixed() {
        assert_eq!(
            Fd::fixed(3),
            Fd::fixed(3),
            "same fixed index should be equal"
        );
        assert_ne!(
            Fd::fixed(3),
            Fd::fixed(4),
            "different fixed indices should not be equal"
        );
    }

    #[test_log::test]
    fn test_raw_and_fixed_not_equal() {
        // raw fd 5 and fixed index 5 are different
        assert_ne!(
            Fd::raw(5),
            Fd::fixed(5),
            "raw and fixed with same number should not be equal"
        );
    }

    #[test_log::test]
    fn test_hash() {
        let mut set = HashSet::new();
        set.insert(Fd::raw(10));
        set.insert(Fd::fixed(10));
        assert_eq!(set.len(), 2, "raw and fixed with same number are distinct");
        assert!(set.contains(&Fd::raw(10)));
        assert!(set.contains(&Fd::fixed(10)));
    }

    #[test_log::test]
    fn test_erase_lifetime_preserves_raw() {
        let fd = Fd::raw(7);
        // SAFETY: test only — no real fd operations performed
        let static_fd = unsafe { fd.erase_lifetime() };
        assert_eq!(
            static_fd.as_raw_fd(),
            7,
            "erase_lifetime should preserve the raw fd number"
        );
    }

    #[test_log::test]
    fn test_erase_lifetime_preserves_fixed() {
        let fd = Fd::fixed(3);
        // SAFETY: test only — no real fd operations performed
        let static_fd = unsafe { fd.erase_lifetime() };
        assert_eq!(
            static_fd.sqe_fd(),
            3,
            "erase_lifetime should preserve the fixed index"
        );
        assert!(static_fd.is_fixed());
    }
}
