use std::io::Write;

use bytes::BufMut;
use error_stack::ResultExt;

use rivio::{Error, Result, fs, memory::io::IoBuffer};

#[rivio::test(test = test_log::test)]
async fn test_read_io_buffer() -> Result<()> {
    let mut file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    file.write_all(b"hello world").change_context(Error::IO)?;
    let path = file.path();

    let buffer: IoBuffer = fs::read(path).await?;
    assert_eq!(buffer.as_ref(), b"hello world", "content mismatch");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_read_vec() -> Result<()> {
    let mut file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    file.write_all(b"hello world").change_context(Error::IO)?;
    let path = file.path();

    let vec: Vec<u8> = fs::read(path).await?;
    assert_eq!(vec, b"hello world", "content mismatch");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_read_empty_file() -> Result<()> {
    let file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    let path = file.path();

    let buffer: IoBuffer = fs::read(path).await?;
    assert!(buffer.as_ref().is_empty(), "expected empty buffer");

    let vec: Vec<u8> = fs::read(path).await?;
    assert!(vec.is_empty(), "expected empty vec");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_read_nonexistent() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("does_not_exist.txt");

    let result: Result<Vec<u8>> = fs::read(&path).await;
    assert!(result.is_err(), "expected an error for nonexistent file");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_write_bytes() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("output.txt");

    fs::write(&path, b"hello world").await?;

    let content = std::fs::read(&path).change_context(Error::IO)?;
    assert_eq!(content, b"hello world", "content mismatch");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_write_vec() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("output.txt");

    let data = vec![1u8, 2, 3, 4, 5];
    fs::write(&path, data).await?;

    let content = std::fs::read(&path).change_context(Error::IO)?;
    assert_eq!(content, &[1, 2, 3, 4, 5], "content mismatch");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_write_str() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("output.txt");

    fs::write(&path, "hello from str").await?;

    let content = std::fs::read(&path).change_context(Error::IO)?;
    assert_eq!(content, b"hello from str", "content mismatch");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_write_io_buffer() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("output.txt");

    let mut buffer = rivio::alloc_io_buffer(11);
    buffer.put_slice(b"from buffer");
    fs::write(&path, buffer).await?;

    let content = std::fs::read(&path).change_context(Error::IO)?;
    assert_eq!(content, b"from buffer", "content mismatch");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_write_creates_file() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("new_file.txt");

    assert!(!path.exists(), "file should not exist yet");
    fs::write(&path, b"created").await?;
    assert!(path.exists(), "file should exist after write");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_write_truncates() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("output.txt");

    fs::write(&path, b"long content here").await?;
    fs::write(&path, b"short").await?;

    let content = std::fs::read(&path).change_context(Error::IO)?;
    assert_eq!(content, b"short", "file should be truncated to new content");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_write_empty() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("empty.txt");

    fs::write(&path, b"").await?;

    let content = std::fs::read(&path).change_context(Error::IO)?;
    assert!(content.is_empty(), "file should be empty");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_roundtrip() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("roundtrip.txt");

    let original = b"roundtrip test data";
    fs::write(&path, original).await?;
    let read_back: Vec<u8> = fs::read(&path).await?;
    assert_eq!(read_back, original, "roundtrip content mismatch");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_roundtrip_large() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("large.bin");

    // 2 MB of patterned data to exercise short-read handling
    let original: Vec<u8> = (0..2 * 1024 * 1024).map(|i| (i % 256) as u8).collect();
    std::fs::write(&path, &original).change_context(Error::IO)?;

    let read_back: IoBuffer = fs::read(&path).await?;
    assert_eq!(read_back.as_ref().len(), original.len(), "size mismatch");
    assert_eq!(read_back.as_ref(), &original[..], "content mismatch");
    Ok(())
}
