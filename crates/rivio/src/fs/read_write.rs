//! Convenience functions for reading and writing entire files.
//!
//! These helpers provide ergonomic one-shot file I/O without requiring manual buffer management:
//!
//! - [`read()`] — reads a file's entire content into a chosen target type
//! - [`write()`] — creates or truncates a file and writes content into it
//!
//! Both functions leverage `io_uring` for fully asynchronous operation and prefer registered
//! I/O memory where available.
//!
//! # Examples
//!
//! ```no_run
//! use rivio::memory::io::IoBuffer;
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     rivio::fs::write("/tmp/example.txt", b"hello world").await?;
//!     let content: Vec<u8> = rivio::fs::read("/tmp/example.txt").await?;
//!     assert_eq!(content, b"hello world");
//!     Ok(())
//! }
//! ```

use std::path::Path;

use bytes::BufMut;
use error_stack::ResultExt;
use rivio_uring::{memory::cursor::Cursor, op::using_buf_mut};

use crate::{
    Result,
    fs::file::File,
    io::{AsyncRead, AsyncWrite},
    memory::io::{IoBuffer, using_io_buffer_read},
};

use super::file::{StatxFlags, StatxMask};

/// Trait for types that can be the target of a whole-file read.
///
/// Implement this trait for custom data structures that should be directly
/// populated from file contents via `io_uring`.
///
/// Two implementations are provided out of the box:
///
/// - [`IoBuffer`] — reads into registered I/O memory for optimal `io_uring` performance
/// - [`Vec<u8>`](Vec) — reads directly into a heap-allocated vector for convenience
///
/// In both cases the kernel writes directly into the target buffer — no intermediate
/// allocation or memcpy.
///
/// # Examples
///
/// ```no_run
/// use rivio::memory::io::IoBuffer;
///
/// #[rivio::main]
/// async fn main() -> rivio::Result<()> {
///     let buffer: IoBuffer = rivio::fs::read("/tmp/file.txt").await?;
///     let vec: Vec<u8> = rivio::fs::read("/tmp/file.txt").await?;
///     Ok(())
/// }
/// ```
#[allow(async_fn_in_trait)]
pub trait ReadTarget: Sized {
    /// Reads the entire content of an opened `file` (whose size is `size` bytes) into `Self`.
    ///
    /// Implementations must handle short reads by looping until EOF.
    ///
    /// # Errors
    ///
    /// Returns an error if any read operation fails.
    async fn read_from_file(file: &File, size: u64) -> Result<Self>;
}

impl ReadTarget for IoBuffer {
    async fn read_from_file(file: &File, size: u64) -> Result<Self> {
        let len = usize::try_from(size).unwrap_or(usize::MAX);
        let mut buffer = file.alloc_io_buffer(len);
        let mut offset = 0u64;

        while buffer.has_remaining_mut() {
            let before = buffer.as_ref().len();
            buffer = file.read(offset, using_io_buffer_read(buffer)).await?;
            let after = buffer.as_ref().len();
            let n = after - before;
            if n == 0 {
                break;
            }
            offset += n as u64;
        }

        Ok(buffer)
    }
}

impl ReadTarget for Vec<u8> {
    async fn read_from_file(file: &File, size: u64) -> Result<Self> {
        let len = usize::try_from(size).unwrap_or(usize::MAX);
        let mut cursor = Cursor::new(vec![0u8; len]);
        let mut offset = 0u64;

        while cursor.has_remaining_mut() {
            let before = cursor.initialized();
            cursor = file.read(offset, using_buf_mut(cursor)).await?;
            let n = cursor.initialized() - before;
            if n == 0 {
                break;
            }
            offset += n as u64;
        }

        let initialized = cursor.initialized();
        let boxed = cursor.into_inner();
        // SAFETY: The kernel initialized exactly `initialized` bytes during the read loop.
        Ok(unsafe { boxed.into_vec(initialized) })
    }
}

/// Reads the entire contents of a file.
///
/// The return type is flexible: annotate with [`IoBuffer`] for registered-memory
/// performance, or [`Vec<u8>`] for convenience. In both cases the kernel writes
/// directly into the target — no intermediate allocation or copy.
///
/// # Errors
///
/// Returns an error if the file cannot be opened, read, or closed.
///
/// # Panics
///
/// Panics if called outside of an executor.
///
/// # Examples
///
/// ```no_run
/// use rivio::memory::io::IoBuffer;
///
/// #[rivio::main]
/// async fn main() -> rivio::Result<()> {
///     // Read into registered I/O memory
///     let buffer: IoBuffer = rivio::fs::read("/tmp/file.txt").await?;
///
///     // Read into a plain Vec
///     let vec: Vec<u8> = rivio::fs::read("/tmp/file.txt").await?;
///     Ok(())
/// }
/// ```
pub async fn read<T: ReadTarget>(path: impl AsRef<Path>) -> Result<T> {
    let file = File::open(path).await?;
    let statx = file
        .statx(StatxFlags::default(), StatxMask::SIZE)
        .await
        .attach("failed to query file size")?;
    let size = statx.size();
    let result = T::read_from_file(&file, size).await?;
    file.close().await?;
    Ok(result)
}

/// Trait for types that can be written to a file as a whole.
///
/// Implement this trait for custom data structures that should be directly
/// submitted to `io_uring` for file writes.
///
/// Provided implementations:
///
/// - [`IoBuffer`] — zero-copy submission via registered memory
/// - [`Vec<u8>`](Vec) — zero-copy via [`Cursor`] wrapping
/// - [`String`] — delegates to `Vec<u8>` via [`String::into_bytes`]
/// - `&'static [u8]` — submits static memory directly (covers byte string literals)
/// - `&'static str` — delegates to `&'static [u8]`
///
/// # Examples
///
/// ```no_run
/// #[rivio::main]
/// async fn main() -> rivio::Result<()> {
///     rivio::fs::write("/tmp/file.txt", b"hello world").await?;
///     rivio::fs::write("/tmp/file.txt", vec![1, 2, 3]).await?;
///     Ok(())
/// }
/// ```
#[allow(async_fn_in_trait)]
pub trait WriteSource {
    /// Writes `self` into `file` starting at offset 0.
    ///
    /// Implementations must handle partial writes by retrying until all data is written.
    ///
    /// # Errors
    ///
    /// Returns an error if any write operation fails.
    async fn write_to_file(self, file: &File) -> Result<()>;
}

impl WriteSource for IoBuffer {
    async fn write_to_file(self, file: &File) -> Result<()> {
        file.write_all(0, self).await?;
        Ok(())
    }
}

impl WriteSource for &'static [u8] {
    async fn write_to_file(self, file: &File) -> Result<()> {
        file.write_all(0, self).await?;
        Ok(())
    }
}

impl<const N: usize> WriteSource for &'static [u8; N] {
    async fn write_to_file(self, file: &File) -> Result<()> {
        file.write_all(0, self.as_slice()).await?;
        Ok(())
    }
}

impl WriteSource for &'static str {
    async fn write_to_file(self, file: &File) -> Result<()> {
        file.write_all(0, self.as_bytes()).await?;
        Ok(())
    }
}

impl WriteSource for Vec<u8> {
    async fn write_to_file(self, file: &File) -> Result<()> {
        let len = self.len();
        let mut cursor = Cursor::new(self);
        // SAFETY: The Vec was fully initialized before conversion to Cursor.
        unsafe { cursor.set_initialized(len) };
        file.write_all(0, cursor).await?;
        Ok(())
    }
}

impl WriteSource for String {
    async fn write_to_file(self, file: &File) -> Result<()> {
        self.into_bytes().write_to_file(file).await
    }
}

/// Creates a file (or truncates if it exists) and writes the provided content.
///
/// Accepts byte string literals, vectors, and [`IoBuffer`].
/// When the source is an [`IoBuffer`] or `&'static [u8]`, data is submitted to the
/// kernel without any intermediate copy.
///
/// # Errors
///
/// Returns an error if the file cannot be created, written, or closed.
///
/// # Panics
///
/// Panics if called outside of an executor.
///
/// # Examples
///
/// ```no_run
/// #[rivio::main]
/// async fn main() -> rivio::Result<()> {
///     // Write a byte string literal
///     rivio::fs::write("/tmp/example.txt", b"hello world").await?;
///
///     // Write a Vec<u8>
///     let data = vec![1, 2, 3, 4, 5];
///     rivio::fs::write("/tmp/binary.dat", data).await?;
///     Ok(())
/// }
/// ```
pub async fn write(path: impl AsRef<Path>, content: impl WriteSource) -> Result<()> {
    let file = File::create(path).await?;
    content.write_to_file(&file).await?;
    file.close().await
}
