//! Utilities for this crate.
//!
//! This is a public module, but it is not a public API in the sense
//! that APIs might change or break without notice.

use std::cell::{Cell, UnsafeCell};
use std::ffi::CStr;
use std::fmt::{Debug, Display, Pointer};
use std::ops::{Deref, DerefMut};

#[cfg(debug_assertions)]
use std::panic::Location;

use bytes::{Buf, BufMut};

/// Helper that adds a nice [`Debug`] and [`Display`] implementation to a [`CStr`].
#[repr(transparent)]
pub struct CStrDebug<'a>(pub &'a CStr);

impl Debug for CStrDebug<'_> {
    #[inline]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0.to_string_lossy())
    }
}

impl Display for CStrDebug<'_> {
    #[inline]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0.to_string_lossy())
    }
}

/// Wrapper around a buffer type that implements [`Buf`] and [`BufMut`] transparently
/// and also implements [`Pointer`] and [`Debug`].
pub struct BufferDebug<B> {
    buffer: B,
    ptr: *const u8,
}

impl<B> BufferDebug<B> {
    /// Unpacks the inner buffer.
    pub fn into_buffer(self) -> B {
        self.buffer
    }
}

impl<B: Buf> BufferDebug<B> {
    /// Creates a [`BufferDebug`] wrapping a [`Buf`].
    ///
    /// Captures the current read pointer (start of the remaining data) so that
    /// [`Pointer`] and [`Debug`] reflect where unread data begins.
    pub fn buf(buffer: B) -> Self {
        let ptr = buffer.chunk().as_ptr();
        Self { buffer, ptr }
    }
}

impl<B: BufMut> BufferDebug<B> {
    /// Creates a [`BufferDebug`] wrapping a [`BufMut`].
    ///
    /// Captures the current write pointer (start of the uninitialised capacity)
    /// so that [`Pointer`] and [`Debug`] reflect where the next write will land.
    pub fn buf_mut(mut buffer: B) -> Self {
        let ptr = buffer.chunk_mut().as_mut_ptr().cast_const();
        Self { buffer, ptr }
    }
}

impl<B: Buf + Clone> Clone for BufferDebug<B> {
    fn clone(&self) -> Self {
        Self::buf(self.buffer.clone())
    }
}

impl<B> Pointer for BufferDebug<B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:p}", self.ptr)
    }
}

impl<B> Debug for BufferDebug<B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:p}", self.ptr)
    }
}

impl<B> Deref for BufferDebug<B> {
    type Target = B;

    fn deref(&self) -> &Self::Target {
        &self.buffer
    }
}

impl<B> DerefMut for BufferDebug<B> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.buffer
    }
}

impl<B: Buf> Buf for BufferDebug<B> {
    #[inline]
    fn remaining(&self) -> usize {
        self.buffer.remaining()
    }

    #[inline]
    fn chunk(&self) -> &[u8] {
        self.buffer.chunk()
    }

    #[inline]
    fn chunks_vectored<'a>(&'a self, dst: &mut [std::io::IoSlice<'a>]) -> usize {
        self.buffer.chunks_vectored(dst)
    }

    #[inline]
    fn advance(&mut self, cnt: usize) {
        self.buffer.advance(cnt);
        self.ptr = self.buffer.chunk().as_ptr();
    }
}

// SAFETY: We rely on the correct implementation of `B: BufMut`
unsafe impl<B: BufMut> BufMut for BufferDebug<B> {
    #[inline]
    fn remaining_mut(&self) -> usize {
        self.buffer.remaining_mut()
    }

    #[inline]
    unsafe fn advance_mut(&mut self, cnt: usize) {
        // SAFETY: Safety requirements are propagated to the caller
        unsafe {
            self.buffer.advance_mut(cnt);
        }
        self.ptr = self.buffer.chunk_mut().as_mut_ptr().cast_const();
    }

    #[inline]
    fn chunk_mut(&mut self) -> &mut bytes::buf::UninitSlice {
        self.buffer.chunk_mut()
    }
}

/// Container for a value that allows only mutable borrows via interior mutability.
///
/// This struct is a specialization of [`std::cell::RefCell`] in that it only allows
/// and tracks mutable borrows.
pub struct MutCell<T> {
    value: UnsafeCell<T>,
    borrowed: Cell<bool>,
    #[cfg(debug_assertions)]
    borrowed_at: Cell<Option<&'static Location<'static>>>,
}

#[allow(clippy::missing_fields_in_debug)] // `borrowed_at` is a debug-only diagnostic field
impl<T: Debug> Debug for MutCell<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug = f.debug_struct("MutCell");
        if self.borrowed.get() {
            debug.field("value", &"<borrowed>");
        } else {
            // SAFETY: We just checked that the value is not borrowed elsewhere
            debug.field("value", unsafe { &*self.value.get() });
        }
        debug.finish()
    }
}

impl<T> MutCell<T> {
    /// Creates a new cell.
    pub const fn new(value: T) -> Self {
        Self {
            value: UnsafeCell::new(value),
            borrowed: Cell::new(false),
            #[cfg(debug_assertions)]
            borrowed_at: Cell::new(None),
        }
    }

    /// Returns a mutable reference to the inner value.
    ///
    /// Because this method takes a mutable reference to self, unique access is guaranteed by the compiler.
    #[inline]
    pub fn get_mut(&mut self) -> &mut T {
        self.value.get_mut()
    }

    /// Borrows the inner value mutably.
    ///
    /// # Panics
    ///
    /// This method panics if the value is already borrowed.
    #[track_caller]
    pub fn borrow_mut(&self) -> Mut<'_, T> {
        if self.borrowed.get() {
            #[cfg(debug_assertions)]
            {
                let first = match self.borrowed_at.get() {
                    Some(loc) => loc.to_string(),
                    None => "unknown".to_string(),
                };
                panic!(
                    "`MutCell<{}>` is already borrowed (first borrow at {first}, second at {})",
                    std::any::type_name::<T>(),
                    Location::caller(),
                );
            }
            #[cfg(not(debug_assertions))]
            panic!("`MutCell` is already borrowed");
        }
        self.borrowed.set(true);
        #[cfg(debug_assertions)]
        self.borrowed_at.set(Some(Location::caller()));
        // SAFETY: `borrowed` was false before, so we can safely create a reference
        let value = unsafe { &mut *self.value.get() };
        Mut {
            value,
            borrowed: Borrow {
                cell: &self.borrowed,
            },
        }
    }

    /// Tries to borrows the inner value mutably.
    ///
    /// If the value is already borrowed, [`None`] is returned.
    #[track_caller]
    pub fn try_borrow_mut(&self) -> Option<Mut<'_, T>> {
        if self.borrowed.get() {
            None
        } else {
            self.borrowed.set(true);
            #[cfg(debug_assertions)]
            self.borrowed_at.set(Some(Location::caller()));
            // SAFETY: `borrowed` was false before, so we can safely create a reference
            let value = unsafe { &mut *self.value.get() };
            Some(Mut {
                value,
                borrowed: Borrow {
                    cell: &self.borrowed,
                },
            })
        }
    }
}

/// Helper that unsets the borrow flag once dropped.
struct Borrow<'a> {
    cell: &'a Cell<bool>,
}

impl Drop for Borrow<'_> {
    fn drop(&mut self) {
        self.cell.set(false);
    }
}

/// Wrapper around a mutable borrow from a [`MutCell`].
pub struct Mut<'a, T> {
    value: &'a mut T,
    borrowed: Borrow<'a>,
}

impl<'a, T> Mut<'a, T> {
    /// Maps a mutable reference to another mutable reference within the same object.
    pub fn map<U, F>(this: Mut<'a, T>, f: F) -> Mut<'a, U>
    where
        F: FnOnce(&'a mut T) -> &'a mut U,
    {
        let Mut { value, borrowed } = this;
        let value = f(value);
        Mut { value, borrowed }
    }
}

impl<T> Deref for Mut<'_, T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        self.value
    }
}

impl<T> DerefMut for Mut<'_, T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.value
    }
}

#[cfg(test)]
mod tests {
    use crate::memory::cursor::Cursor;

    use super::*;

    // CStrDebug

    #[test_log::test]
    fn test_cstr_debug_formats_path() {
        let cstr = CStrDebug(c"foo/bar");
        assert_eq!(
            format!("{cstr:?}"),
            "foo/bar",
            "Debug output should contain the path"
        );
        assert_eq!(
            format!("{cstr}"),
            "foo/bar",
            "Display output should contain the path"
        );
    }

    #[test_log::test]
    fn test_cstr_debug_empty() {
        let cstr = CStrDebug(c"");
        assert_eq!(format!("{cstr:?}"), "", "Empty CStr should format as empty");
        assert_eq!(format!("{cstr}"), "");
    }

    // BufferDebug — Buf side

    #[test_log::test]
    fn test_buffer_debug_buf_debug_matches_pointer_format() {
        let foo = b"hello";
        let buf = BufferDebug::buf(&foo[..]);
        assert_eq!(
            format!("{buf:?}"),
            format!("{buf:p}"),
            "Debug and Pointer format should show the same address"
        );
    }

    #[test_log::test]
    fn test_buffer_debug_buf_pointer_tracks_unread_start() {
        let foo = b"foobar";
        let mut buf = BufferDebug::buf(&foo[..]);

        // Initial pointer points to start of data
        assert_eq!(
            format!("{buf:p}"),
            format!("{:p}", foo.as_ptr()),
            "Pointer should point to start of data"
        );

        // After advancing, pointer moves to the new start
        buf.advance(3);
        assert_eq!(
            format!("{buf:p}"),
            // SAFETY: Still within static data
            format!("{:p}", unsafe { foo.as_ptr().add(3) }),
            "Pointer should advance with consumed bytes"
        );
        assert_eq!(buf.chunk(), b"bar", "Remaining data should be correct");
        assert_eq!(buf.remaining(), 3, "Remaining count should be correct");
    }

    #[test_log::test]
    fn test_buffer_debug_buf_deref_gives_inner() {
        let foo = b"hello";
        let buf = BufferDebug::buf(&foo[..]);
        assert_eq!(
            (*buf).chunk(),
            b"hello",
            "Deref should give access to inner"
        );
    }

    #[test_log::test]
    fn test_buffer_debug_buf_into_buffer() {
        let inner: &[u8] = b"data";
        let buf = BufferDebug::buf(inner);
        let recovered = buf.into_buffer();
        assert_eq!(recovered, b"data");
    }

    // BufferDebug — BufMut side

    #[test_log::test]
    fn test_buffer_debug_buf_mut_pointer_tracks_write_head() {
        let vec = vec![0u8; 12];
        let addr = vec.as_ptr();
        let mut buf = BufferDebug::buf_mut(Cursor::new(vec));

        // Initial pointer is at start of capacity
        assert_eq!(
            format!("{buf:p}"),
            format!("{addr:p}"),
            "Pointer should start at capacity start"
        );

        buf.chunk_mut()[0..3].copy_from_slice(b"foo");
        // SAFETY: We just wrote 3 bytes
        unsafe {
            buf.advance_mut(3);
        }

        // Pointer advances to next writable position
        assert_eq!(
            format!("{buf:p}"),
            // SAFETY: Still within allocation
            format!("{:p}", unsafe { addr.add(3) }),
            "Pointer should advance past written bytes"
        );
        assert_eq!(buf.remaining_mut(), 9, "9 bytes should remain writable");
    }

    #[test_log::test]
    fn test_buffer_debug_buf_mut_deref_mut_gives_inner() {
        let vec = vec![0u8; 8];
        let buf = BufferDebug::buf_mut(Cursor::new(vec));
        assert_eq!(
            (*buf).remaining_mut(),
            8,
            "Deref should give access to inner buffer's remaining capacity"
        );
    }

    // MutCell

    #[test_log::test]
    fn test_mut_cell_direct_access_via_get_mut() {
        let mut cell = MutCell::new(10i32);
        *cell.get_mut() = 42;
        assert_eq!(
            *cell.borrow_mut(),
            42,
            "get_mut should allow direct mutation"
        );
    }

    #[test_log::test]
    fn test_mut_cell_borrow_mut_modifies_value() {
        let cell = MutCell::new(0i32);
        *cell.borrow_mut() = 99;
        assert_eq!(
            *cell.borrow_mut(),
            99,
            "mutation through borrow_mut should persist"
        );
    }

    #[test_log::test]
    fn test_mut_cell_borrow_is_released_on_drop() {
        let cell = MutCell::new(0i32);
        {
            let _borrow = cell.borrow_mut();
            // borrow_mut while held → returns None
            assert!(
                cell.try_borrow_mut().is_none(),
                "should not be able to borrow while already borrowed"
            );
        }
        // After drop, borrows succeed again
        assert!(
            cell.try_borrow_mut().is_some(),
            "should be borrowable again after prior borrow dropped"
        );
    }

    #[test_log::test]
    #[should_panic(expected = "is already borrowed")]
    fn test_mut_cell_double_borrow_panics() {
        let cell = MutCell::new(0i32);
        let _first = cell.borrow_mut();
        cell.borrow_mut(); // should panic
    }

    #[test_log::test]
    fn test_mut_cell_debug_shows_value_when_not_borrowed() {
        let cell = MutCell::new(42i32);
        assert!(
            format!("{cell:?}").contains("42"),
            "Debug should show value when not borrowed"
        );
    }

    #[test_log::test]
    fn test_mut_cell_debug_shows_borrowed_when_held() {
        let cell = MutCell::new(42i32);
        let _borrow = cell.borrow_mut();
        assert!(
            format!("{cell:?}").contains("<borrowed>"),
            "Debug should show <borrowed> while borrow is active"
        );
    }

    struct Config {
        timeout: u32,
        retries: u32,
    }

    #[test_log::test]
    fn test_mut_map_narrows_borrow_to_field() {
        let cell = MutCell::new(Config {
            timeout: 30,
            retries: 3,
        });
        let borrow = cell.borrow_mut();
        let mut timeout = Mut::map(borrow, |c| &mut c.timeout);
        *timeout = 60;
        drop(timeout);

        assert_eq!(
            cell.borrow_mut().timeout,
            60,
            "Mut::map should allow narrowed mutation"
        );
        assert_eq!(
            cell.borrow_mut().retries,
            3,
            "Other fields should be unchanged"
        );
    }
}
