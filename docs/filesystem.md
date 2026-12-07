# File System

Asynchronous file operations with buffered and direct I/O support.

## What Are Async File Operations?

Traditional file I/O blocks the calling thread while waiting for the kernel to
complete the operation. Most async runtimes work around this by moving file
operations to a thread pool, but that introduces thread-switching overhead and
limits scalability.

rivio takes a different approach: it submits file operations directly to the
Linux kernel via `io_uring`. The kernel processes reads, writes, and metadata
queries asynchronously, and notifies the executor when results are ready. This
means no thread pools, no context switches, and no wasted CPU cycles while
waiting for disk.

## Opening Files

The simplest way to open a file is with `File::open` (for reading) or
`File::create` (for writing with truncation):

```rust
use rivio::{prelude::*, fs::File};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    // Create a temp file with known content
    let tmp = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(tmp.path(), b"hello").unwrap();

    let file = File::open(tmp.path()).await?;
    let buf = Cursor::new(vec![0u8; 64]);
    let buf = file.read(0, buf).await?;
    assert_eq!(buf.as_ref(), b"hello");
    file.close().await
}
```

For more control, use the builder pattern with `File::options()`:

```rust
use rivio::{prelude::*, fs::File};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("example.txt");

    let file = File::options()
        .read(true)
        .write(true)
        .create(true)
        .open(&path).await?;

    // Write some data
    file.write(0, &b"world"[..]).await?;

    // Read it back at the same offset
    let buf = Cursor::new(vec![0u8; 64]);
    let buf = file.read(0, buf).await?;
    assert_eq!(buf.as_ref(), b"world");

    file.close().await
}
```

The builder supports these options:

| Method | Effect |
|--------|--------|
| `.read(true)` | Open for reading |
| `.write(true)` | Open for writing |
| `.create(true)` | Create the file if it does not exist |
| `.truncate(true)` | Truncate to zero length on open |
| `.append(true)` | Writes go to the end of the file |
| `.mode(m)` | Set Unix permissions (e.g., `0o644`) |

## Reading and Writing

File operations in rivio use **buffer ownership semantics**. You pass a buffer
into the operation, the kernel fills or reads from it, and you get the buffer
back. This design avoids copies and ensures the buffer stays valid for the
entire duration of the kernel operation.

For **reads**, you pass a writable buffer and receive it back with the read data:

```rust
use rivio::{prelude::*, fs::File};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let tmp = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(tmp.path(), b"abcdefgh").unwrap();

    let file = File::open(tmp.path()).await?;

    // Read 8 bytes starting at offset 0
    let buf = Cursor::new(vec![0u8; 8]);
    let buf = file.read(0, buf).await?;
    assert_eq!(buf.as_ref(), b"abcdefgh");

    // Read 4 bytes starting at offset 4
    let buf = Cursor::new(vec![0u8; 4]);
    let buf = file.read(4, buf).await?;
    assert_eq!(buf.as_ref(), b"efgh");

    file.close().await
}
```

For **writes**, the most common approach is `write_all`, which handles partial
writes automatically and only returns once the entire buffer has been written:

```rust
use rivio::{prelude::*, fs::File};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("output.txt");

    let file = File::options()
        .write(true).create(true)
        .open(&path).await?;

    // Write all data at offset 0
    file.write_all(0, &b"hello"[..]).await?;

    file.close().await?;

    assert_eq!(std::fs::read(&path).unwrap(), b"hello");
    Ok(())
}
```

For cases where you need control over partial writes (e.g., progress tracking or
custom retry logic), use the lower-level `write` method. It returns the remaining
(unconsumed) portion along with the number of bytes written:

```rust
use rivio::{prelude::*, fs::File};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("output.txt");

    let file = File::options()
        .write(true).create(true)
        .open(&path).await?;

    // Write at offset 0 — may be partial
    let (_remaining, bytes_written) = file.write(0, &b"hello"[..]).await?;
    assert_eq!(bytes_written, 5);

    file.close().await?;

    assert_eq!(std::fs::read(&path).unwrap(), b"hello");
    Ok(())
}
```

### Buffer Recovery on Error

By default, when a read or write fails, the `?` operator propagates the error
and the buffer is lost. In scenarios where you want to **retry** an operation
with the same buffer (e.g. transient I/O errors, full disk retries after
cleanup), you can use the `.recoverable()` adapter to get the write kind back
unchanged on failure:

```rust
use rivio::{prelude::*, fs::File};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("output.txt");

    let file = File::options()
        .write(true).create(true)
        .open(&path).await?;

    let data: &[u8] = b"important payload";
    match file.write(0, using_buf(data)).recoverable().await {
        Ok((_buf, bytes_written)) => {
            println!("wrote {bytes_written} bytes");
        }
        Err(e) => {
            // Write kind is returned unchanged — ready for retry
            let (error, kind) = e.into_parts();
            println!("write failed: {error}, retrying with same buffer");
            let _result = file.write(0, kind).await?;
        }
    }

    file.close().await
}
```

Without `.recoverable()`, the same code uses the familiar `?` pattern and the
buffer is simply discarded on error:

```rust
# use rivio::{prelude::*, fs::File};
#
# #[rivio::main]
# async fn main() -> rivio::Result<()> {
#    let dir = tempfile::tempdir().unwrap();
#    let path = dir.path().join("output.txt");
#    let file = File::options()
#        .write(true).create(true)
#        .open(&path).await?;
let (_buf, bytes_written) = file.write(0, &b"hello"[..]).await?;
#    file.close().await
# }
```

## Convenience Helpers

For simple use cases where you want to read or write an entire file in one call,
`rivio::fs::read` and `rivio::fs::write` handle opening, I/O, and closing
automatically:

```rust
use rivio::memory::io::IoBuffer;

#[rivio::main]
async fn main() -> rivio::Result<()> {
    // Write content to a file (creates or truncates)
    rivio::fs::write("/tmp/example.txt", b"hello world").await?;

    // Read into a Vec<u8>
    let _vec: Vec<u8> = rivio::fs::read("/tmp/example.txt").await?;

    // Read into registered I/O memory for optimal io_uring performance
    let _buffer: IoBuffer = rivio::fs::read("/tmp/example.txt").await?;
    Ok(())
}
```

`write` accepts byte string literals (`b"..."`), `Vec<u8>`, `String`, and
`IoBuffer`. `read` returns any type implementing `ReadTarget` — annotate the
variable to select `Vec<u8>` or `IoBuffer`.

For anything beyond whole-file I/O (partial reads, offsets, append mode, direct
I/O), use `File` or `DioFile` directly as shown in the sections below.

## File Metadata with Statx

The `statx` method retrieves file metadata (size, timestamps, device info)
without blocking the executor:

```rust
use rivio::{prelude::*, fs::File};
use rivio::fs::file::{StatxFlags, StatxMask};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let tmp = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(tmp.path(), b"twelve bytes").unwrap();

    let file = File::open(tmp.path()).await?;
    let stat = file.statx(StatxFlags::empty(), StatxMask::SIZE).await?;
    assert_eq!(stat.size(), 12);
    file.close().await
}
```

## Syncing to Disk

After writing data, `fsync` ensures it reaches persistent storage. This is
important for crash safety:

```rust
use rivio::{prelude::*, fs::File};
use rivio::fs::file::FsyncFlags;

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("durable.txt");

    let file = File::options()
        .write(true).create(true)
        .open(&path).await?;

    file.write_all(0, &b"important data"[..]).await?;

    // Sync all data and metadata to disk
    file.fsync(FsyncFlags::empty(), ..).await?;

    file.close().await
}
```

Use `FsyncFlags::DATASYNC` if you only need data durability (not metadata like
timestamps), which can be faster on some filesystems.

## Direct I/O with DioFile

`DioFile` opens files with `O_DIRECT`, completely bypassing the kernel page
cache. This is essential for:

- Databases that manage their own caching
- Large sequential reads/writes where page cache pollution is harmful
- Workloads requiring predictable I/O latency

Direct I/O requires buffers aligned to the device's logical block size (usually
512 or 4096 bytes). `DioFile::alloc_dio_buffer()` handles this automatically:

```rust
use rivio::{prelude::*, fs::DioFile};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let tmp = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(tmp.path(), b"direct io test data").unwrap();

    let file = DioFile::open(tmp.path()).await?;

    // alloc_dio_buffer ensures proper alignment
    let buf = file.alloc_dio_buffer(4096);
    let buf = file.read(0, buf).await?;
    assert!(buf.as_ref().starts_with(b"direct io test data"));

    file.close().await
}
```

For writing with direct I/O, use `DioFile::create` or the options builder with
`.open_dio()`:

```rust
use rivio::{prelude::*, fs::DioFile};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dio_output.dat");

    let file = DioFile::options()
        .write(true).create(true)
        .open_dio(&path).await?;

    // Allocate a properly aligned buffer
    let mut buf = file.alloc_dio_buffer(4096);
    // Write data into the buffer (it will be zero-padded to block size)
    bytes::BufMut::put_slice(&mut buf, b"hello from direct io");

    file.write_all(0, buf).await?;
    file.close().await?;

    let content = std::fs::read(&path).unwrap();
    assert!(content.starts_with(b"hello from direct io"));
    Ok(())
}
```

## DioFileStream (Sequential Read with Read-Ahead)

`DioFileStream` reads a file sequentially with concurrent read-ahead, maximizing
throughput by keeping multiple read operations in flight simultaneously:

```rust
use std::num::NonZeroUsize;
use rivio::{prelude::*, fs::{DioFile, DioFileStream}};
use futures_util::StreamExt;

#[rivio::main(io_memory = 1048576)]
async fn main() -> rivio::Result<()> {
    let tmp = tempfile::NamedTempFile::new().unwrap();
    // Write enough data to fill multiple 4096-byte DIO chunks
    let data = vec![0xABu8; 8192];
    std::fs::write(tmp.path(), &data).unwrap();

    let file = DioFile::open(tmp.path()).await?;
    let mut stream = DioFileStream::new(
        file,
        4096,                          // chunk size
        NonZeroUsize::new(4).unwrap(), // up to 4 concurrent read-aheads
    ).await?;

    let mut total_bytes = 0usize;
    while let Some(chunk) = stream.next().await {
        let buf = chunk?;
        total_bytes += buf.as_ref().len();
    }
    assert_eq!(total_bytes, 8192);

    stream.into_file().close().await
}
```

The stream issues up to `max_read_aheads` reads ahead of the consumer, ensuring
that by the time you process one chunk, the next is already available.

## DioFileSink (Sequential Write with Write-Behind)

`DioFileSink` accepts buffers and writes them concurrently, automatically
issuing `fsync` and `ftruncate` when closed:

```rust
use std::num::NonZeroUsize;
use rivio::{prelude::*, fs::{DioFile, file_sink::DioFileSink}};
use futures_util::SinkExt;

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sink_output.dat");

    let file = DioFile::options()
        .write(true).create(true)
        .open_dio(&path).await?;

    let mut sink = DioFileSink::new(
        file,
        NonZeroUsize::new(4).unwrap(), // up to 4 concurrent writes
    );

    // Allocate a buffer and fill it with data
    let mut buf = sink.file_ref().alloc_dio_buffer(4096);
    bytes::BufMut::put_slice(&mut buf, b"sequential write data");

    sink.send(buf).await?;
    sink.close().await?;

    let content = std::fs::read(&path).unwrap();
    assert!(content.starts_with(b"sequential write data"));
    Ok(())
}
```

## Stream + Sink Pipeline for File Copying

The most powerful pattern combines `DioFileStream` and `DioFileSink` to copy
files at near-hardware speed. The stream produces buffers with read-ahead while
the sink writes them with write-behind, keeping the I/O pipeline full:

```rust
use std::num::NonZeroUsize;
use rivio::{prelude::*, fs::{DioFile, DioFileStream, file_sink::DioFileSink}};
use futures_util::{StreamExt, SinkExt};

#[rivio::main(io_memory = 1048576)]
async fn main() -> rivio::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let src_path = dir.path().join("source.dat");
    let dst_path = dir.path().join("dest.dat");

    // Create source file with enough data for multiple DIO chunks
    let data = vec![0xCDu8; 8192];
    std::fs::write(&src_path, &data).unwrap();

    let src = DioFile::open(&src_path).await?;
    let dst = DioFile::options()
        .write(true).create(true)
        .open_dio(&dst_path).await?;

    let read_aheads = NonZeroUsize::new(4).unwrap();
    let write_behinds = NonZeroUsize::new(4).unwrap();

    let mut stream = DioFileStream::new(src, 4096, read_aheads).await?;
    let mut sink = DioFileSink::new(dst, write_behinds);

    // Pipe stream into sink
    while let Some(chunk) = stream.next().await {
        let buf = chunk?;
        sink.send(buf).await?;
    }
    sink.close().await?;

    stream.into_file().close().await?;

    let copied = std::fs::read(&dst_path).unwrap();
    assert_eq!(copied, data);
    Ok(())
}
```

With 4 read-aheads and 4 write-behinds, this keeps up to 8 I/O operations in
flight simultaneously, fully saturating modern NVMe drives.

## Related Topics

- [Memory Management](memory.md) -- IoBuffer, aligned buffers, and registered memory
- [Executor & Tasks](executor.md) -- configuring I/O memory for file operations
- [io_uring Operations](io-uring-operations.md) -- how operations are submitted to the kernel

## External References

- [O_DIRECT documentation](https://man7.org/linux/man-pages/man2/open.2.html)
- [io_uring file operations](https://man.archlinux.org/man/io_uring_prep_read.3)
- [statx(2) man page](https://man7.org/linux/man-pages/man2/statx.2.html)
- [fallocate(2) man page](https://man7.org/linux/man-pages/man2/fallocate.2.html)
- [fsync(2) man page](https://man7.org/linux/man-pages/man2/fsync.2.html)
