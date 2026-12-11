use std::{borrow::Cow, fmt::Debug, ops::Range, pin::Pin};

use crate::{
    Cqe, Sqe, liburing::io_uring_prep_provide_buffers, memory::provided_buffer::Group,
    op::ProvidedBufferSource, probe::UringOperation,
};

use super::{CheckedOp, KernelResidual};

/// Operation that provides one or more buffers from a group to the kernel.
///
/// Wraps `IORING_OP_PROVIDE_BUFFERS`. The kernel uses these buffers to satisfy
/// future multishot operations that use [`crate::SqeFlags::BUFFER_SELECT`]. On success,
/// returns `()`.
///
/// Buffers are identified by their group ID and a per-buffer index within the
/// group. Typically submitted before multishot I/O operations so that buffers
/// are available for the kernel to select from.
#[derive(Debug)]
pub struct ProvideBuffers<B: ProvidedBufferSource> {
    group: Group<B>,
    range: Range<usize>,
}

impl<B: ProvidedBufferSource> ProvideBuffers<B> {
    /// Creates a new operation to provide a subset of buffers from a group.
    ///
    /// - `group`: the buffer group whose buffers should be provided. Accepts
    ///   both owned `Group<B>` values and shared references (via `Cow`).
    /// - `range`: the index range of buffers within the group to provide to
    ///   the kernel.
    // `Into<Cow<Group<B>>>` accepts both references to groups as well as groups.
    // This is convenient for the caller so an explicit clone can be omitted.
    pub fn new<'b>(group: impl Into<Cow<'b, Group<B>>>, range: Range<usize>) -> Self
    where
        B: 'b,
    {
        Self {
            group: group.into().into_owned(),
            range,
        }
    }
}

impl<B: ProvidedBufferSource + Debug + 'static> CheckedOp for ProvideBuffers<B> {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "provide buffers of group {}", self.group.group_id())
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::ProvideBuffers
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let range = self.range.clone();
        self.group.provide_buffers(range.clone());

        let group_id = self.group.group_id();
        let size = self
            .group
            .chunk_size()
            .try_into()
            .expect("invalid buffer size");
        let addr = self.group.start().cast().as_ptr();
        let start = self.range.start.try_into().expect("invalid start index");
        let num = range.count().try_into().expect("invalid range");
        tracing::trace!(num, ?addr, "Providing buffers to the kernel");

        // SAFETY: ffi
        #[allow(clippy::cast_possible_wrap)]
        unsafe {
            io_uring_prep_provide_buffers(
                sqe.as_sqe_ptr(),
                addr,
                size,
                num,
                group_id.into(),
                start,
            );
        }
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {}

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }
}

#[cfg(test)]
mod tests {
    use mockall::predicate::eq;

    use crate::{
        liburing::io_uring_prep_provide_buffers_context, op::FormatDescription,
        tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test() {
        let mut vec = vec![0u8; 16];
        let addr = vec.as_mut_ptr().cast();
        let group = Group::new(vec, 4, 0);
        let mut sqe = Sqe::ZEROED;
        let mut provide = ProvideBuffers::new(group, 1..3);
        assert_eq!(provide.op_code(), UringOperation::ProvideBuffers);
        assert_eq!(
            FormatDescription(&provide).to_string(),
            "provide buffers of group 0"
        );

        let mut provide = Pin::new(&mut provide);

        let context = io_uring_prep_provide_buffers_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                ptr_eq(addr),
                eq(4),
                eq(2),
                eq(0),
                eq(1),
            )
            .return_const(());

        provide.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        provide.complete_ok(&mut cqe);
    }
}
