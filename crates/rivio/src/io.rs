use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

#[cfg(kernel_6_1)]
use std::fmt::Debug;

use bytes::Buf;
use rivio_uring::op::{IntoReadKind, IntoWriteKind, ReadKind, WriteKind};

#[cfg(kernel_6_1)]
use futures_util::Stream;
#[cfg(kernel_6_1)]
use rivio_uring::op::{ProvidedBufferSource, UsingGroup};

use crate::{Error, Result, op_chain::Chainable, recoverable::RecoverableFuture};

/// Trait implemented by all I/O entities that can read data.
/// This includes for example a file or a socket.
pub trait AsyncRead {
    /// The future that is used by the type to model the read operation.
    type ReadFuture<'s, K: ReadKind>: RecoverableFuture<Ok = K::Ok, Recoverable = K>
        + Chainable<Ok = K::Ok>
        + 's
    where
        Self: 's;

    /// The stream that is used by the type to model the read many operation.
    #[cfg(kernel_6_1)]
    type ReadManyStream<'s, S: ProvidedBufferSource + Debug + Unpin + 'static>: Stream<Item = Result<S::Buffer>>
        + 's
    where
        Self: 's;

    /// Reads data from the given offset into the buffer.
    ///
    /// Ownership of the buffer is passed into this method because it is transferred to the kernel
    /// for a read operation. It will be returned by the future.
    fn read<K: IntoReadKind>(&self, offset: u64, kind: K) -> Self::ReadFuture<'_, K::Kind>;

    /// Reads multiple chunks of data starting by the given offset into provided buffers.
    ///
    /// This operation will repeatedly read data into buffers taken from the buffer group
    /// until either the group is out of buffers or the end of the file is reached.
    ///
    /// If the group is created via [`crate::executor::Executor::provided_buffer_groups_mut`],
    /// buffers returned by this operation will automatically be re-provided once dropped.
    /// If there are enough buffers in the group, they can be re-cycled efficiently and
    /// the resulting stream will never run out of buffer space.
    #[cfg(kernel_6_1)]
    fn read_many<S: ProvidedBufferSource + Debug + Unpin + 'static>(
        &self,
        offset: u64,
        group: UsingGroup<S>,
    ) -> Self::ReadManyStream<'_, S>;
}

/// Trait implemented by all I/O entities that can write data.
/// This includes for example a file or a socket.
pub trait AsyncWrite {
    /// The future that is used by the type to model the write operation.
    type WriteFuture<'s, K: WriteKind>: RecoverableFuture<Ok = K::Ok, Recoverable = K>
        + Chainable<Ok = K::Ok>
        + 's
    where
        Self: 's;

    /// Writes data from the given buffer into the file at the given offset.
    ///
    /// Ownership of the buffer is passed into this method because it is transferred to the kernel
    /// for a write operation. It will be returned by the future.
    fn write<K: IntoWriteKind>(&self, offset: u64, kind: K) -> Self::WriteFuture<'_, K::Kind>;

    /// Writes all remaining data from the buffer, retrying on partial writes.
    ///
    /// Calls [`write`](AsyncWrite::write) in a loop until the buffer has no remaining data.
    /// The offset is advanced by the number of bytes written on each iteration.
    ///
    /// # Errors
    ///
    /// Returns an error if any individual write call fails or if a write returns zero bytes
    /// while data remains (reported as [`Error::WriteZero`]).
    fn write_all<K>(&self, offset: u64, kind: K) -> WriteAll<'_, K>
    where
        K: IntoWriteKind + Buf + 'static,
        K::Kind: WriteKind<Ok = (K, u64)>,
        Self: Sized,
    {
        WriteAll(Box::pin(async move {
            let mut buf = kind;
            let mut current_offset = offset;
            while buf.has_remaining() {
                let (returned_buf, bytes_written) = self.write(current_offset, buf).await?;
                if bytes_written == 0 {
                    return Err(error_stack::Report::new(Error::WriteZero));
                }
                current_offset += bytes_written;
                buf = returned_buf;
            }
            Ok(buf)
        }))
    }
}

/// Future returned by [`AsyncWrite::write_all`].
///
/// Retries [`write`](AsyncWrite::write) until the buffer has no remaining data,
/// or returns [`Error::WriteZero`] if a write returns zero bytes while data remains.
#[must_use = "futures do nothing unless polled"]
pub struct WriteAll<'a, K>(Pin<Box<dyn Future<Output = Result<K>> + 'a>>);

impl<K> Future for WriteAll<'_, K> {
    type Output = Result<K>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.as_mut().poll(cx)
    }
}

impl<T: AsyncRead> AsyncRead for Rc<T> {
    type ReadFuture<'s, K: ReadKind>
        = T::ReadFuture<'s, K>
    where
        Self: 's;
    #[cfg(kernel_6_1)]
    type ReadManyStream<'s, S: ProvidedBufferSource + Debug + Unpin + 'static>
        = T::ReadManyStream<'s, S>
    where
        Self: 's;

    #[inline]
    fn read<K: IntoReadKind>(&self, offset: u64, kind: K) -> Self::ReadFuture<'_, K::Kind> {
        (**self).read(offset, kind)
    }

    #[cfg(kernel_6_1)]
    #[inline]
    fn read_many<S: ProvidedBufferSource + Debug + Unpin + 'static>(
        &self,
        offset: u64,
        group: UsingGroup<S>,
    ) -> Self::ReadManyStream<'_, S> {
        (**self).read_many(offset, group)
    }
}

impl<T: AsyncWrite> AsyncWrite for Rc<T> {
    type WriteFuture<'s, K: WriteKind>
        = T::WriteFuture<'s, K>
    where
        Self: 's;

    #[inline]
    fn write<K: IntoWriteKind>(&self, offset: u64, kind: K) -> Self::WriteFuture<'_, K::Kind> {
        (**self).write(offset, kind)
    }
}
