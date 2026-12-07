use std::{fmt::Debug, pin::Pin};

use pin_project::pin_project;

use crate::{
    Cqe, Sqe, SqeFlags,
    fd::Fd,
    liburing::io_uring_prep_recv_multishot,
    op::{CheckedMultishotOp, ProvidedBufferSource, ReadKind, RecvFlags, UsingGroup},
    probe::UringOperation,
};

use super::{CheckedOp, KernelResidual};

/// Operation that receives data from a socket into provided buffers in multishot mode.
///
/// Wraps the multishot variant of `recv(2)` via `io_uring`. This operation
/// remains active and produces one completion event per received chunk, drawing
/// buffers from the given group until the socket is closed or no buffers remain.
///
/// Each completion returns a [`ProvidedBufferSource::Buffer`] containing the
/// received data.
#[pin_project]
#[derive(Debug)]
pub struct RecvMultishot<S: ProvidedBufferSource> {
    fd: Fd<'static>,
    // Re-use `UsingGroup` wrapper for `ReadKind::complete`
    #[pin]
    group: UsingGroup<S>,
    flags: RecvFlags,
}

impl<S: ProvidedBufferSource> RecvMultishot<S> {
    /// Creates a new multishot receive operation.
    ///
    /// - `fd`: the socket file descriptor to receive from.
    /// - `group`: the provided-buffer group from which receive buffers are drawn.
    /// - `flags`: flags passed to `recv(2)` (e.g. [`RecvFlags::PEEK`]).
    pub fn new(fd: Fd<'static>, group: UsingGroup<S>, flags: RecvFlags) -> Self {
        Self { fd, group, flags }
    }
}

impl<S: ProvidedBufferSource + Debug + Unpin + 'static> CheckedOp for RecvMultishot<S> {
    type Ok = S::Buffer;
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "receive multiple times from socket {} into group {}",
            self.fd,
            self.group.group_id()
        )
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Recv
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let this = self.project();
        let fd_val = this.fd.sqe_fd();
        let group_id = this.group.group_id();
        let flags = this.flags.bits();

        tracing::debug!(fd = fd_val, group_id, "Receiving into provided buffer");
        // SAFETY: ffi
        unsafe {
            io_uring_prep_recv_multishot(sqe.as_sqe_ptr(), fd_val, std::ptr::null_mut(), 0, flags);
        }
        if this.fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
        sqe.flags.insert(SqeFlags::BUFFER_SELECT);
        sqe.buffer_index.0 = group_id;
    }

    fn complete_ok(self: Pin<&mut Self>, cqe: &mut Cqe) -> Self::Ok {
        let this = self.project();
        this.group.complete(cqe, this.fd)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }
}

impl<S: ProvidedBufferSource + Debug + Unpin + 'static> CheckedMultishotOp for RecvMultishot<S> {}

#[cfg(test)]
mod tests {
    use std::ptr::addr_of;

    use mockall::predicate::eq;

    use crate::{
        liburing::io_uring_prep_recv_multishot_context,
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
        let mut recv = RecvMultishot::new(fd, using_group(group), RecvFlags::default());
        assert_eq!(recv.op_code(), UringOperation::Recv);
        assert_eq!(
            FormatDescription(&recv).to_string(),
            "receive multiple times from socket 5 into group 4"
        );

        let mut recv = Pin::new(&mut recv);

        let context = io_uring_prep_recv_multishot_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                ptr_eq(std::ptr::null_mut()),
                eq(0),
                eq(RecvFlags::default().bits()),
            )
            .return_const(());

        recv.as_mut().prepare(&mut sqe);
        context.checkpoint();
        assert!(sqe.flags.contains(SqeFlags::BUFFER_SELECT));
        assert_eq!(
            // SAFETY: The pointer is valid for unaligned reads
            unsafe { std::ptr::read_unaligned(addr_of!(sqe.buffer_index.0)) },
            4,
        );

        // SAFETY: Writing into the pointer is valid
        unsafe {
            std::ptr::write_bytes(addr, b'f', 4);
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = 4;
        cqe.flags.set_buffer_index(0);

        let cursor = recv.as_mut().complete_ok(&mut cqe);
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

        let cursor = recv.complete_ok(&mut cqe);
        assert_eq!(cursor.as_ref(), b"gggg");
    }
}
