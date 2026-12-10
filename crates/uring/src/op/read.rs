use std::{fmt, mem::MaybeUninit, pin::Pin};

use bytes::BufMut;
use pin_project::pin_project;

use crate::{
    Cqe, Sqe, SqeFlags,
    fd::Fd,
    liburing::{io_uring_prep_read, io_uring_prep_read_fixed, io_uring_prep_readv, iovec},
    memory::StableBufMut,
    op::{
        BufMutList, ProvidedBufferSource, Registered, UsingBufMut, UsingBufMutRegistered,
        UsingBufMutVectored, UsingGroup, using_buf_mut, using_buf_mut_registered,
    },
    probe::UringOperation,
};

use super::{CheckedOp, KernelResidual};

/// Trait implemented by helpers that define which mechanism is used to read into a buffer.
pub trait ReadKind: fmt::Debug + 'static {
    /// The successful result that is returned once the operation completes.
    type Ok;

    /// Returns the number of bytes of capacity available for reading into.
    #[must_use]
    fn remaining_mut(&self) -> usize;

    /// Formats a description of this operation into the given formatter.
    ///
    /// The passed format should complete a sentence, e.g. "read from file <description>".
    ///
    /// This method has the same signature as [`fmt::Debug`] and [`fmt::Display`].
    ///
    /// # Errors
    ///
    /// Returns an error if the formatter fails to write.
    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result;

    /// Operation code used by this kind.
    fn op_code(&self) -> UringOperation;

    /// Prepares a SQE for reading into the underlying buffer.
    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, offset: u64);

    /// Completes the operation and returns the final result.
    fn complete(self: Pin<&mut Self>, cqe: &Cqe, fd: &Fd<'static>) -> Self::Ok;

    /// Recovers the read kind from a failed operation.
    ///
    /// Called on the error path to reconstruct the kind before the operation is dropped.
    /// The recovered kind can be passed back for retry.
    fn recover(self: Pin<&mut Self>) -> Self;

    /// Extracts data that the kernel may still reference after cancellation.
    ///
    /// The default returns `None`. Override when the kind owns memory the kernel
    /// may still be reading from or writing to.
    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual;
}

/// Extension trait for [`ReadKind`] implementations that can be re-driven across
/// multiple submissions.
///
/// This trait enables looped, chunked transfers where a single application-level
/// payload is filled across several kernel submissions. After each completion the
/// caller passes the previous [`ReadKind::Ok`] into [`ResumableReadKind::resume`]
/// to obtain the kind for the next submission; the loop terminates when `resume`
/// returns `None`.
pub trait ResumableReadKind: ReadKind + Sized {
    /// Reconstructs the kind from the previous operation's completion result.
    ///
    /// Returns `Some(kind)` when the buffer still has capacity for more bytes and
    /// `None` when it is full.
    #[must_use]
    fn resume(ok: Self::Ok) -> Option<Self>;
}

impl<B: StableBufMut + fmt::Debug + 'static> ReadKind for UsingBufMut<B> {
    type Ok = B;

    fn remaining_mut(&self) -> usize {
        self.0.as_ref().map_or(0, BufMut::remaining_mut)
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(buffer) = self.0.as_ref() {
            write!(f, "into buffer {:p}", *buffer)
        } else {
            write!(f, "into buffer <undefined>")
        }
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Read
    }

    fn prepare(mut self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, offset: u64) {
        let fd_val = fd.sqe_fd();
        let chunk = self
            .0
            .as_mut()
            .expect("trying to prepare completed operation")
            .chunk_mut();
        let buf = chunk.as_mut_ptr().cast();
        #[allow(clippy::cast_possible_truncation)]
        let capacity = chunk.len() as u32;

        tracing::debug!(fd = fd_val, ?buf, capacity, "Reading into buffer");
        // SAFETY: ffi, and as long as we don't call `BufMut::advance_mut` on `self.0`,
        // the pointer in `buf` will remain valid.
        unsafe {
            io_uring_prep_read(sqe.as_sqe_ptr(), fd_val, buf, capacity, offset);
        }
        if fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete(mut self: Pin<&mut Self>, cqe: &Cqe, fd: &Fd<'static>) -> Self::Ok {
        let fd_val = fd.sqe_fd();
        let mut buffer = self
            .0
            .take()
            .expect("trying to prepare completed operation");

        // The result has been verified and thus is non-negative
        #[allow(clippy::cast_sign_loss)]
        let len = cqe.result as usize;
        if tracing::enabled!(tracing::Level::DEBUG) {
            let chunk = buffer.chunk_mut();
            let buf = chunk.as_mut_ptr().cast::<std::ffi::c_void>();
            tracing::debug!(fd = fd_val, ?buf, "Read {len} bytes");
        }

        // SAFETY: Advancing the buffer (and therefore potentially invalidating
        // the slice returned by `chunk_mut`) here is fine because:
        // * The operation is complete, so the kernel has no pointers
        //   to the data in the buffer anymore.
        // * The kernel just filled the buffer with `len` bytes.
        unsafe {
            buffer.advance_mut(len);
        }

        buffer.into_buffer()
    }

    fn recover(mut self: Pin<&mut Self>) -> Self {
        let buffer = self
            .0
            .take()
            .expect("recover called but buffer already taken");
        Self(Some(buffer))
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let buf = self.get_mut().take()?;
        Some(Box::new(buf))
    }
}

impl<B: StableBufMut + fmt::Debug + 'static> ResumableReadKind for UsingBufMut<B> {
    fn resume(buffer: Self::Ok) -> Option<Self> {
        if buffer.has_remaining_mut() {
            Some(using_buf_mut(buffer))
        } else {
            None
        }
    }
}

impl<B: Registered + StableBufMut + fmt::Debug + 'static> ReadKind for UsingBufMutRegistered<B> {
    type Ok = B;

    fn remaining_mut(&self) -> usize {
        ReadKind::remaining_mut(&self.0)
    }

    fn recover(mut self: Pin<&mut Self>) -> Self {
        let buffer = self
            .0
            .0
            .take()
            .expect("recover called but buffer already taken");
        Self(UsingBufMut(Some(buffer)))
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(buffer) = self.0.0.as_ref() {
            write!(f, "into buffer {:p}", *buffer)?;
            if let Some(index) = buffer.index() {
                write!(f, " with index {index}")?;
            }
            Ok(())
        } else {
            write!(f, "into buffer <undefined>")
        }
    }

    fn op_code(&self) -> UringOperation {
        if self
            .0
            .0
            .as_ref()
            .is_some_and(|buffer| buffer.index().is_some())
        {
            UringOperation::ReadFixed
        } else {
            UringOperation::Read
        }
    }

    fn prepare(mut self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, offset: u64) {
        let fd_val = fd.sqe_fd();
        let buffer = self
            .0
            .0
            .as_mut()
            .expect("trying to prepare completed operation");
        let index = buffer.index();
        let chunk = buffer.chunk_mut();
        let buf = chunk.as_mut_ptr().cast();
        #[allow(clippy::cast_possible_truncation)]
        let capacity = chunk.len() as u32;

        if let Some(index) = index {
            tracing::debug!(
                fd = fd_val,
                ?buf,
                capacity,
                index,
                "Reading into registered buffer"
            );
            // SAFETY: ffi, and as long as we don't call `BufMut::advance_mut` on `self.0`,
            // the pointer in `buf` will remain valid.
            unsafe {
                io_uring_prep_read_fixed(sqe.as_sqe_ptr(), fd_val, buf, capacity, offset, index);
            }
        } else {
            tracing::debug!(fd = fd_val, ?buf, capacity, "Reading into buffer");
            // SAFETY: ffi, and as long as we don't call `BufMut::advance_mut` on `self.0`,
            // the pointer in `buf` will remain valid.
            unsafe {
                io_uring_prep_read(sqe.as_sqe_ptr(), fd_val, buf, capacity, offset);
            }
        }
        if fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete(mut self: Pin<&mut Self>, cqe: &Cqe, fd: &Fd<'static>) -> Self::Ok {
        Pin::new(&mut self.0).complete(cqe, fd)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let buf = self.get_mut().take()?;
        Some(Box::new(buf))
    }
}

impl<B: Registered + StableBufMut + fmt::Debug + 'static> ResumableReadKind
    for UsingBufMutRegistered<B>
{
    fn resume(buffer: Self::Ok) -> Option<Self> {
        if buffer.has_remaining_mut() {
            Some(using_buf_mut_registered(buffer))
        } else {
            None
        }
    }
}

impl<S: ProvidedBufferSource + fmt::Debug + Unpin + 'static> ReadKind for UsingGroup<S> {
    type Ok = S::Buffer;

    fn remaining_mut(&self) -> usize {
        0
    }

    fn recover(self: Pin<&mut Self>) -> Self {
        Self(self.get_mut().0.clone())
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "into group {}", self.0.group_id())
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Read
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, offset: u64) {
        let fd_val = fd.sqe_fd();
        let group_id = self.0.group_id();
        tracing::debug!(fd = fd_val, group_id, "Reading into provided buffer");
        // SAFETY: ffi
        unsafe {
            io_uring_prep_read(sqe.as_sqe_ptr(), fd_val, std::ptr::null_mut(), 0, offset);
        }
        if fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
        sqe.flags.insert(SqeFlags::BUFFER_SELECT);
        sqe.buffer_index.0 = group_id;
    }

    fn complete(self: Pin<&mut Self>, cqe: &Cqe, fd: &Fd<'static>) -> Self::Ok {
        let buffer = self.pop_from_cqe(cqe);

        if !buffer.as_ref().is_empty() && tracing::enabled!(tracing::Level::DEBUG) {
            let fd_val = fd.sqe_fd();
            let chunk = buffer.as_ref();
            let len = chunk.len();
            let buf = chunk.as_ptr().cast::<std::ffi::c_void>();
            tracing::debug!(fd = fd_val, ?buf, "Read {len} bytes");
        }
        buffer
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }
}

impl<L: BufMutList, const N: usize> ReadKind for UsingBufMutVectored<L, N> {
    type Ok = L;

    fn remaining_mut(&self) -> usize {
        self.list.as_ref().map_or(0, BufMutList::remaining_mut)
    }

    fn recover(mut self: Pin<&mut Self>) -> Self {
        let list = self
            .list
            .take()
            .expect("recover called but buffer list already taken");
        Self {
            list: Some(list),
            iovecs: [MaybeUninit::uninit(); N],
            nr_vecs: 0,
        }
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.list.is_some() {
            write!(f, "into vectored buffers (N={N})")
        } else {
            write!(f, "into vectored buffers <undefined>")
        }
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Readv
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, offset: u64) {
        let fd_val = fd.sqe_fd();
        let this = self.get_mut();

        let list = this
            .list
            .as_mut()
            .expect("trying to prepare completed operation");

        let nr_vecs = list.fill_iovecs(&mut this.iovecs);
        assert!(nr_vecs > 0, "fill_iovecs returned 0 vectors");

        #[allow(clippy::cast_possible_truncation)]
        let nr_vecs = nr_vecs as u32;
        this.nr_vecs = nr_vecs;
        let iovecs_ptr = this.iovecs.as_ptr().cast::<iovec>();

        tracing::debug!(fd = fd_val, nr_vecs, "Reading into vectored buffers");
        // SAFETY: sqe is valid, fd is valid, iovecs_ptr points to nr_vecs initialized
        // iovec structs referencing writable memory owned by the list. The list is
        // not advanced until complete(), so all pointers remain valid.
        unsafe {
            io_uring_prep_readv(sqe.as_sqe_ptr(), fd_val, iovecs_ptr, nr_vecs, offset);
        }
        if fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete(mut self: Pin<&mut Self>, cqe: &Cqe, fd: &Fd<'static>) -> Self::Ok {
        let fd_val = fd.sqe_fd();
        let mut list = self
            .list
            .take()
            .expect("operation completed but list already taken");

        // The result has been verified and thus is non-negative
        #[allow(clippy::cast_sign_loss)]
        let len = cqe.result as usize;
        tracing::debug!(fd = fd_val, "Read {len} bytes (vectored)");

        // SAFETY: The kernel wrote `len` bytes into the regions described
        // by the iovec array. The operation is complete so no kernel references remain.
        unsafe {
            list.advance_mut(len);
        }

        list
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let list = self.get_mut().list.take()?;
        Some(Box::new(list))
    }
}

/// Operation that reads data into a buffer.
///
/// Wraps the `read(2)` or `read_fixed(2)` syscall via `io_uring`, depending on
/// the buffer kind used. This call attempts to completely fill the provided
/// buffer starting at the given file offset.
///
/// The `Ok` result type depends on the [`ReadKind`] in use:
/// - [`UsingBufMut`]: the buffer is returned after being filled.
/// - [`UsingBufMutRegistered`]: the registered buffer is returned after being filled.
/// - [`UsingGroup`]: a chunk from the provided-buffer group is returned.
#[pin_project]
#[derive(Debug)]
pub struct Read<K: ReadKind> {
    fd: Fd<'static>,
    offset: u64,
    #[pin]
    kind: K,
}

impl<K: ReadKind> Read<K> {
    /// Creates a new read operation.
    ///
    /// - `fd`: the file descriptor to read from.
    /// - `offset`: byte offset within the file at which to start reading.
    ///   For sockets and pipes this value is ignored by the kernel.
    /// - `kind`: the buffer strategy to use (see [`ReadKind`] implementations).
    pub fn new(fd: Fd<'static>, offset: u64, kind: K) -> Self {
        Self { fd, offset, kind }
    }

    /// Unwraps the inner read kind object.
    #[inline]
    pub fn into_kind(self) -> K {
        self.kind
    }
}

impl<K: ReadKind> CheckedOp for Read<K> {
    type Ok = K::Ok;
    type Recoverable = K;

    fn recover(self: Pin<&mut Self>) -> Self::Recoverable {
        self.project().kind.recover()
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "read from fd {} ", self.fd)?;
        self.kind.description(f)
    }

    fn op_code(&self) -> UringOperation {
        self.kind.op_code()
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let this = self.project();
        this.kind.prepare(sqe, this.fd, *this.offset);
    }

    fn complete_ok(self: Pin<&mut Self>, cqe: &mut Cqe) -> Self::Ok {
        let this = self.project();
        this.kind.complete(cqe, this.fd)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        self.project().kind.take_kernel_residual()
    }
}

#[cfg(test)]
mod tests {
    use std::{mem::MaybeUninit, ptr::addr_of};

    use bytes::{Buf, BufMut};
    use mockall::predicate::eq;

    use crate::{
        liburing::{
            io_uring_prep_read_context, io_uring_prep_read_fixed_context,
            io_uring_prep_readv_context,
        },
        memory::{
            boxed_slice::BoxedRawSlice,
            provided_buffer::Group,
            registered_slice::{Registered, RegisteredSlice},
        },
        op::{
            FormatDescription, using_buf_mut, using_buf_mut_registered, using_buf_mut_vectored,
            using_group,
        },
        prelude::Cursor,
        tests::utils::{iovecs_eq, ptr_eq},
    };

    use super::*;

    type TestCursor = Cursor<BoxedRawSlice>;

    #[derive(Debug)]
    struct UnregisteredBuf {
        data: Vec<MaybeUninit<u8>>,
        written: usize,
    }

    impl UnregisteredBuf {
        fn with_capacity(n: usize) -> Self {
            Self {
                data: vec![MaybeUninit::uninit(); n],
                written: 0,
            }
        }

        fn as_written(&self) -> &[u8] {
            // SAFETY: The first `written` bytes are initialized (written by the test)
            unsafe { std::slice::from_raw_parts(self.data.as_ptr().cast(), self.written) }
        }
    }

    impl Registered for UnregisteredBuf {
        fn index(&self) -> Option<i32> {
            None
        }
    }

    // SAFETY: All methods correctly track the written boundary without creating invalid states
    unsafe impl BufMut for UnregisteredBuf {
        fn remaining_mut(&self) -> usize {
            self.data.len() - self.written
        }

        unsafe fn advance_mut(&mut self, cnt: usize) {
            self.written += cnt;
        }

        fn chunk_mut(&mut self) -> &mut bytes::buf::UninitSlice {
            bytes::buf::UninitSlice::uninit(&mut self.data[self.written..])
        }
    }

    // SAFETY: The backing Vec is never reallocated after construction (capacity is fixed).
    // chunk_mut() always returns a pointer into the same Vec allocation.
    unsafe impl crate::memory::StableBufMut for UnregisteredBuf {}

    #[test_log::test]
    fn test_using_buf_mut() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let vec = vec![0u8; 32];
        let mut read = Read::new(fd, 0, using_buf_mut(Cursor::new(vec)));
        // Get the buffer pointer from inside the op (correct provenance)
        let addr = read.kind.0.as_mut().unwrap().chunk_mut().as_mut_ptr();
        assert_eq!(read.op_code(), UringOperation::Read);
        assert_eq!(
            FormatDescription(&read).to_string(),
            format!("read from fd 5 into buffer {addr:p}")
        );

        let mut read = Pin::new(&mut read);

        let context = io_uring_prep_read_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                ptr_eq(addr.cast()),
                eq(32),
                eq(0),
            )
            .return_const(());

        read.as_mut().prepare(&mut sqe);
        context.checkpoint();

        // SAFETY: addr points into the op's owned buffer with correct provenance
        unsafe {
            std::ptr::write_bytes(addr, b'f', 4);
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = 4;

        let cursor = read.as_mut().complete_ok(&mut cqe);
        assert_eq!(cursor.as_ref(), b"ffff");
        assert_eq!(
            FormatDescription(read.as_ref().get_ref()).to_string(),
            "read from fd 5 into buffer <undefined>",
            "description should show <undefined> after buffer was taken by complete_ok"
        );
    }

    #[test_log::test]
    fn test_using_buf_mut_registered() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let vec = vec![0u8; 32];
        let mut read = Read::new(
            fd,
            0,
            using_buf_mut_registered(Cursor::new(RegisteredSlice::new_raw(vec, 3))),
        );
        // Get the buffer pointer from inside the op (correct provenance)
        let addr = read.kind.0.0.as_mut().unwrap().chunk_mut().as_mut_ptr();
        assert_eq!(read.op_code(), UringOperation::ReadFixed);
        assert_eq!(
            FormatDescription(&read).to_string(),
            format!("read from fd 5 into buffer {addr:p} with index 3")
        );

        let mut read = Pin::new(&mut read);

        let context = io_uring_prep_read_fixed_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                ptr_eq(addr.cast()),
                eq(32),
                eq(0),
                eq(3),
            )
            .return_const(());

        read.as_mut().prepare(&mut sqe);
        context.checkpoint();

        // SAFETY: Writing into the pointer is valid
        unsafe {
            std::ptr::write_bytes(addr, b'f', 4);
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = 4;

        let cursor = read.as_mut().complete_ok(&mut cqe);
        assert_eq!(cursor.as_ref(), b"ffff");
        assert_eq!(cursor.index(), Some(3));
        assert_eq!(
            FormatDescription(read.as_ref().get_ref()).to_string(),
            "read from fd 5 into buffer <undefined>",
            "description should show <undefined> after buffer was taken by complete_ok"
        );
    }

    #[test_log::test]
    fn test_using_group() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let vec = vec![0u8; 32];
        let group = Group::new(vec, 16, 4);
        // Get the buffer pointer from the group's stable start address (correct provenance)
        let addr = group.start().as_ptr().cast::<u8>();
        group.mark_all_as_provided();
        let mut read = Read::new(fd, 0, using_group(group));
        assert_eq!(read.op_code(), UringOperation::Read);
        assert_eq!(
            FormatDescription(&read).to_string(),
            "read from fd 5 into group 4"
        );

        let mut read = Pin::new(&mut read);

        let context = io_uring_prep_read_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                ptr_eq(std::ptr::null_mut()),
                eq(0),
                eq(0),
            )
            .return_const(());

        read.as_mut().prepare(&mut sqe);
        context.checkpoint();
        assert!(sqe.flags.contains(SqeFlags::BUFFER_SELECT));
        assert_eq!(
            // SAFETY: The pointer is valid for unaligned reads
            unsafe { std::ptr::read_unaligned(addr_of!(sqe.buffer_index.0)) },
            4,
        );

        // SAFETY:
        // * With chunk size 16, the new pointer is still within the allocation
        //   and now pointing to the second chunk
        // * Writing into the pointer is valid
        unsafe {
            std::ptr::write_bytes(addr.add(16), b'f', 4);
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = 4;
        cqe.flags.set_buffer_index(1);

        let cursor = read.complete_ok(&mut cqe);
        assert_eq!(cursor.as_ref(), b"ffff");
    }

    #[test_log::test]
    fn test_using_buf_mut_registered_without_index() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let buf = UnregisteredBuf::with_capacity(32);
        let mut read = Read::new(fd, 0, using_buf_mut_registered(buf));
        // Get the buffer pointer from inside the op (correct provenance)
        let addr: *mut u8 = read.kind.0.0.as_mut().unwrap().chunk_mut().as_mut_ptr();
        assert_eq!(
            read.op_code(),
            UringOperation::Read,
            "op_code should be Read (not ReadFixed) when buffer has no registered index"
        );
        assert_eq!(
            FormatDescription(&read).to_string(),
            format!("read from fd 5 into buffer {addr:p}"),
            "description should omit index when buffer is not registered"
        );

        let mut read = Pin::new(&mut read);

        let context = io_uring_prep_read_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                ptr_eq(addr.cast()),
                eq(32u32),
                eq(0u64),
            )
            .return_const(());

        read.as_mut().prepare(&mut sqe);
        context.checkpoint();

        // SAFETY: Writing into the pointer is valid
        unsafe {
            std::ptr::write_bytes(addr, b'f', 4);
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = 4;

        let buf = read.complete_ok(&mut cqe);
        assert_eq!(buf.as_written(), b"ffff");
    }

    #[test_log::test]
    fn test_into_kind_returns_inner_kind() {
        let fd = Fd::from_into_raw_fd(5);
        let vec = vec![0u8; 16];
        let read = Read::new(fd, 0, using_buf_mut(Cursor::new(vec)));
        let kind = read.into_kind();
        assert!(
            kind.0.is_some(),
            "into_kind should return the ReadKind with its buffer intact"
        );
    }

    #[test_log::test]
    fn test_using_buf_mut_vectored() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let mut buffers: [TestCursor; 2] = [
            Cursor::new(vec![MaybeUninit::uninit(); 16]),
            Cursor::new(vec![MaybeUninit::uninit(); 32]),
        ];

        let buf0_ptr = buffers[0].chunk_mut().as_mut_ptr();
        let buf1_ptr = buffers[1].chunk_mut().as_mut_ptr();

        let mut read = Read::new(fd, 100, using_buf_mut_vectored::<2, _>(buffers));
        assert_eq!(read.op_code(), UringOperation::Readv);
        assert!(
            FormatDescription(&read)
                .to_string()
                .contains("vectored buffers"),
        );

        let mut read = Pin::new(&mut read);

        let context = io_uring_prep_readv_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                iovecs_eq(vec![(buf0_ptr.cast(), 16), (buf1_ptr.cast(), 32)]),
                eq(2u32),
                eq(100u64),
            )
            .return_const(());

        read.as_mut().prepare(&mut sqe);
        context.checkpoint();

        // Simulate kernel writing 24 bytes (fills first buffer + 8 into second)
        let mut cqe = Cqe::ZEROED;
        cqe.result = 24;

        let result = read.as_mut().complete_ok(&mut cqe);
        // First buffer: all 16 bytes written
        assert_eq!(result[0].remaining(), 16);
        // Second buffer: 8 bytes written
        assert_eq!(result[1].remaining(), 8);
    }

    #[test_log::test]
    fn test_using_buf_mut_vectored_partial_read() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(3);
        let buffers: [TestCursor; 2] = [
            Cursor::new(vec![MaybeUninit::uninit(); 10]),
            Cursor::new(vec![MaybeUninit::uninit(); 10]),
        ];

        let mut read = Read::new(fd, 0, using_buf_mut_vectored::<2, _>(buffers));
        let mut read = Pin::new(&mut read);

        let context = io_uring_prep_readv_context();
        context.expect().once().return_const(());
        read.as_mut().prepare(&mut sqe);
        context.checkpoint();

        // Only 5 bytes — doesn't even fill first buffer
        let mut cqe = Cqe::ZEROED;
        cqe.result = 5;

        let result = read.complete_ok(&mut cqe);
        assert_eq!(result[0].remaining(), 5); // 5 bytes written
        assert_eq!(result[1].remaining(), 0); // untouched
    }

    #[test_log::test]
    fn test_using_buf_mut_vectored_description_after_complete() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(1);
        let buffers: [TestCursor; 1] = [Cursor::new(vec![MaybeUninit::uninit(); 8])];
        let mut read = Read::new(fd, 0, using_buf_mut_vectored::<1, _>(buffers));

        let mut read = Pin::new(&mut read);

        let context = io_uring_prep_readv_context();
        context.expect().once().return_const(());
        read.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 4;
        read.as_mut().complete_ok(&mut cqe);

        assert!(
            FormatDescription(read.as_ref().get_ref())
                .to_string()
                .contains("<undefined>"),
        );
    }

    #[test_log::test]
    fn test_resumable_read_kind_using_buf_mut_some_when_capacity_remains() {
        let buf = Cursor::new(vec![0u8; 16]);
        let resumed = <UsingBufMut<_> as ResumableReadKind>::resume(buf).expect("Some");
        assert_eq!(ReadKind::remaining_mut(&resumed), 16);
    }

    #[test_log::test]
    fn test_resumable_read_kind_using_buf_mut_none_when_full() {
        let mut buf = Cursor::new(vec![0u8; 4]);
        buf.put(&b"abcd"[..]);
        assert_eq!(buf.remaining_mut(), 0);
        let resumed = <UsingBufMut<_> as ResumableReadKind>::resume(buf);
        assert!(resumed.is_none());
    }

    #[test_log::test]
    fn test_resumable_read_kind_using_buf_mut_registered_some_when_capacity_remains() {
        let vec = vec![0u8; 16];
        let cursor = Cursor::new(RegisteredSlice::new_raw(vec, 2));
        let resumed =
            <UsingBufMutRegistered<_> as ResumableReadKind>::resume(cursor).expect("Some");
        assert_eq!(ReadKind::remaining_mut(&resumed), 16);
    }

    #[test_log::test]
    fn test_read_take_kernel_residual() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let buf = UnregisteredBuf::with_capacity(32);
        let mut read = Read::new(fd, 0, using_buf_mut(buf));

        let mut read = Pin::new(&mut read);

        let context = io_uring_prep_read_context();
        context.expect().once().return_const(());
        read.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let residual = read.as_mut().take_kernel_residual();
        assert!(residual.is_some(), "Read should extract buffer as residual");
    }

    #[test_log::test]
    fn test_read_using_group_take_kernel_residual_returns_none() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let group = Group::new(vec![0u8; 32], 4, 0);
        group.mark_all_as_provided();
        let mut read = Read::new(fd, 0, using_group(group));

        let mut read = Pin::new(&mut read);

        let context = io_uring_prep_read_context();
        context.expect().once().return_const(());
        read.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let residual = read.as_mut().take_kernel_residual();
        assert!(
            residual.is_none(),
            "Read<UsingGroup> should have no residual"
        );
    }
}
