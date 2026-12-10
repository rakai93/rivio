use std::{fmt::Debug, pin::Pin};

use pin_project::pin_project;

use crate::{
    Cqe, Sqe, SqeFlags,
    fd::Fd,
    liburing::io_uring_prep_read_multishot,
    op::{CheckedMultishotOp, ProvidedBufferSource, ReadKind, UsingGroup},
    probe::UringOperation,
};

use super::{CheckedOp, KernelResidual};

/// Operation that reads data into provided buffers in multishot mode.
///
/// Wraps `IORING_OP_READ_MULTISHOT`. This operation remains active and
/// produces one completion event per filled buffer, drawing from the given
/// buffer group until EOF is reached or no more buffers are available.
///
/// Each completion returns a [`ProvidedBufferSource::Buffer`] containing the
/// data that was read.
#[pin_project]
#[derive(Debug)]
pub struct ReadMultishot<S: ProvidedBufferSource> {
    fd: Fd<'static>,
    offset: u64,
    // Re-use `UsingGroup` wrapper for `ReadKind::complete`
    #[pin]
    group: UsingGroup<S>,
}

impl<S: ProvidedBufferSource> ReadMultishot<S> {
    /// Creates a new multishot read operation.
    ///
    /// - `fd`: the file descriptor to read from.
    /// - `offset`: byte offset within the file at which to start reading.
    ///   For pipes and sockets this value is ignored by the kernel.
    /// - `group`: the provided-buffer group from which read buffers are drawn.
    pub fn new(fd: Fd<'static>, offset: u64, group: UsingGroup<S>) -> Self {
        Self { fd, offset, group }
    }
}

impl<S: ProvidedBufferSource + Debug + Unpin + 'static> CheckedOp for ReadMultishot<S> {
    type Ok = S::Buffer;
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "read multiple times from fd {} at {} using group {}",
            self.fd,
            self.offset,
            self.group.group_id()
        )
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::ReadMultishot
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let this = self.project();
        let fd_val = this.fd.sqe_fd();
        let offset = *this.offset;
        let group_id = this.group.group_id().into();

        tracing::debug!(fd = fd_val, group_id, "Reading into provided buffer");
        // SAFETY: ffi
        unsafe {
            io_uring_prep_read_multishot(sqe.as_sqe_ptr(), fd_val, 0, offset, group_id);
        }
        if this.fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete_ok(self: Pin<&mut Self>, cqe: &mut Cqe) -> Self::Ok {
        let this = self.project();
        this.group.complete(cqe, this.fd)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }
}

impl<S: ProvidedBufferSource + Debug + Unpin + 'static> CheckedMultishotOp for ReadMultishot<S> {}

#[cfg(test)]
mod tests {
    use mockall::predicate::eq;

    use crate::{
        liburing::io_uring_prep_read_multishot_context,
        memory::provided_buffer::Group,
        op::{FormatDescription, using_group},
        tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let vec = vec![0u8; 32];
        let group = Group::new(vec, 16, 4);
        // Get the buffer pointer from the group's stable start address (correct provenance)
        let addr = group.start().as_ptr().cast::<u8>();
        group.mark_all_as_provided();
        let mut read = ReadMultishot::new(fd, 0, using_group(group));
        assert_eq!(read.op_code(), UringOperation::ReadMultishot);
        assert_eq!(
            FormatDescription(&read).to_string(),
            "read multiple times from fd 5 at 0 using group 4"
        );

        let mut read = Pin::new(&mut read);

        let context = io_uring_prep_read_multishot_context();
        context
            .expect()
            .once()
            .with(ptr_eq(sqe.as_sqe_ptr()), eq(5), eq(0), eq(0), eq(4))
            .return_const(());

        read.as_mut().prepare(&mut sqe);
        context.checkpoint();

        // SAFETY: Writing into the pointer is valid
        unsafe {
            std::ptr::write_bytes(addr, b'f', 4);
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = 4;
        cqe.flags.set_buffer_index(0);

        let cursor = read.as_mut().complete_ok(&mut cqe);
        assert_eq!(cursor.as_ref(), b"ffff");

        // SAFETY:
        // * With chunk size 16, the new pointer is still within the allocation
        //   and now pointing to the second chunk
        // * Writing into the pointer is valid
        unsafe {
            std::ptr::write_bytes(addr.add(16), b'g', 4);
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = 4;
        cqe.flags.set_buffer_index(1);

        let cursor = read.complete_ok(&mut cqe);
        assert_eq!(cursor.as_ref(), b"gggg");
    }
}
