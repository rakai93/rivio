//! Zero-copy pipe duplication via `tee(2)`.
//!
//! # Overview
//!
//! The [`tee`] function duplicates data from one pipe into another without
//! consuming the source pipe's data. This enables fan-out patterns where a
//! single data stream is sent to multiple destinations.
//!
//! Unlike [`splice`](super::splice), both file descriptors **must** be pipes.
//! The source pipe retains its data after the operation, so it can still be
//! spliced or teed to additional destinations.
//!
//! [`tee_all`] retries on short tees until `nbytes` total bytes have been
//! duplicated or the source pipe is empty.

use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::Future;
use futures_util::future::FusedFuture;
use pin_project::pin_project;
use rivio_uring::fd::{AsFd, Fd};
use rivio_uring::op::{SpliceFlags, Tee};

use crate::Result;
use crate::executor::Executor;
use crate::op_future::OpFuture;

/// Future for a single [`Tee`] operation.
///
/// Returned by the free function [`tee`]. Resolves to the number of bytes
/// actually duplicated.
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct TeeFuture<'a> {
    #[pin]
    f: OpFuture<Tee>,
    _lifetime: PhantomData<&'a ()>,
}

impl<'a> TeeFuture<'a> {
    fn new(
        executor: Executor,
        fd_in: Fd<'a>,
        fd_out: Fd<'a>,
        nbytes: u32,
        flags: SpliceFlags,
    ) -> Self {
        // SAFETY: The lifetime 'a ties this future to the fd owners, guaranteeing
        // both fds outlive the operation.
        let fd_in = unsafe { fd_in.erase_lifetime() };
        // SAFETY: Same as above — 'a guarantees fd_out's owner outlives this future.
        let fd_out = unsafe { fd_out.erase_lifetime() };
        Self {
            f: OpFuture::new(executor, Tee::new(fd_in, fd_out, nbytes, flags)),
            _lifetime: PhantomData,
        }
    }
}

impl Future for TeeFuture<'_> {
    type Output = Result<u32>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl FusedFuture for TeeFuture<'_> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

/// Submits a single tee operation duplicating up to `nbytes` from one pipe into
/// another.
///
/// Both `src` and `dest` must be pipes. The source pipe retains its data — this
/// operation is non-destructive. See the
/// [`tee(2)` man page](https://www.man7.org/linux/man-pages/man2/tee.2.html)
/// for details.
///
/// # Panics
///
/// Panics if called outside of an executor.
pub fn tee<'a>(
    src: &'a impl AsFd,
    dest: &'a impl AsFd,
    nbytes: u32,
    flags: SpliceFlags,
) -> TeeFuture<'a> {
    let executor = Executor::current().expect("`tee` called outside of an executor");
    TeeFuture::new(executor, src.as_fd(), dest.as_fd(), nbytes, flags)
}

/// Duplicates exactly `nbytes` from one pipe into another, retrying on short
/// tees.
///
/// Loops [`tee`] until `nbytes` total bytes have been duplicated or the source
/// pipe is empty (tee returns 0). Returns the total number of bytes duplicated.
/// A return value less than `nbytes` indicates the source pipe had fewer bytes
/// available.
///
/// # Errors
///
/// Returns an error if any individual tee operation fails (e.g. invalid file
/// descriptor, not a pipe).
///
/// # Panics
///
/// Panics if called outside of an executor.
pub async fn tee_all(
    src: &impl AsFd,
    dest: &impl AsFd,
    nbytes: u32,
    flags: SpliceFlags,
) -> Result<u32> {
    let mut transferred: u32 = 0;

    while transferred < nbytes {
        let remaining = nbytes - transferred;
        let n = tee(src, dest, remaining, flags).await?;
        if n == 0 {
            break;
        }
        transferred += n;
    }

    Ok(transferred)
}
