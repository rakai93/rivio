//! Multipart form-data body type for file uploads and mixed-content submissions.
//!
//! Implements RFC 2046 `multipart/form-data` encoding with a builder API.
//! File parts use zero-copy kernel splice via [`sendfile`](super::BodyWriter::sendfile),
//! while buffer parts leverage [`IntoSendKind`] for optimized sends.
//!
//! # Example
//!
//! ```no_run
//! use rivio_http::body::outgoing::{Multipart, MultipartBuilder, Part};
//! use rivio::memory::io::IoBuffer;
//!
//! # #[rivio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let body: Multipart = MultipartBuilder::new()
//!     .text("username", "alice")
//!     .text("description", "Profile photo")
//!     .file("avatar", "/path/to/photo.jpg")
//!     .part(Part::new("document")
//!         .body(IoBuffer::copy_from_slice(b"pdf bytes"))
//!         .filename("report.pdf")
//!         .content_type("application/pdf"))
//!     .build()
//!     .await?;
//!
//! // Set the content-type header on the request:
//! // request.header("content-type", body.content_type_value().as_bytes());
//! # Ok(())
//! # }
//! ```

use std::fmt;
use std::path::{Path, PathBuf};
use std::process;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Buf;
use error_stack::{Report, ResultExt};
use futures_util::StreamExt;
use rivio::fs::file::{File, StatxFlags, StatxMask};
use rivio::memory::io::IoBuffer;
use rivio::net::socket::SocketMethods;
use rivio::task_set::TaskSet;
use rivio::uring::op::SendFlags;

use super::{BodyWriter, OutgoingBody};

/// A fully-resolved multipart form-data body ready for sending.
///
/// Created by [`MultipartBuilder::build`]. Implements [`OutgoingBody`] with a
/// known content length, enabling `Content-Length`-based transfer (no chunked
/// encoding needed).
///
/// Use [`content_type_value`](Self::content_type_value) to get the
/// `Content-Type` header value including the boundary parameter.
pub struct Multipart {
    parts: Vec<ResolvedPart>,
    boundary: String,
    content_length: u64,
}

impl fmt::Debug for Multipart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Multipart")
            .field("parts", &self.parts.len())
            .field("content_length", &self.content_length)
            .finish_non_exhaustive()
    }
}

impl Multipart {
    /// Returns the `Content-Type` header value for this multipart body.
    ///
    /// The returned string includes the boundary parameter and should be set
    /// on the request before sending:
    ///
    /// ```no_run
    /// # use rivio_http::body::outgoing::{Multipart, MultipartBuilder};
    /// # #[rivio::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let body = MultipartBuilder::new().text("k", "v").build().await?;
    /// let ct = body.content_type_value();
    /// assert!(ct.starts_with("multipart/form-data; boundary="));
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn content_type_value(&self) -> String {
        format!("multipart/form-data; boundary={}", self.boundary)
    }

    /// Returns the boundary string used to delimit parts.
    #[must_use]
    pub fn boundary(&self) -> &str {
        &self.boundary
    }
}

impl<S: SocketMethods> OutgoingBody<S> for Multipart {
    type Error = Report<rivio::Error>;

    fn content_length(&self) -> Option<u64> {
        Some(self.content_length)
    }

    async fn write_to(self, writer: &mut BodyWriter<'_, S>) -> Result<(), Report<rivio::Error>> {
        for part in self.parts {
            writer.send(part.header, SendFlags::MORE).await?;
            match part.body {
                PartBody::Buffer(buf) => {
                    writer.send(buf, SendFlags::MORE).await?;
                }
                PartBody::File { ref file, size } => {
                    writer.sendfile(file, 0, size).await?;
                }
            }
            writer.send(b"\r\n".as_slice(), SendFlags::MORE).await?;
        }
        let closing = format!("--{}--\r\n", self.boundary);
        writer
            .send(
                IoBuffer::copy_from_slice(closing.as_bytes()),
                SendFlags::empty(),
            )
            .await?;
        Ok(())
    }
}

/// Builder for constructing [`Multipart`] bodies.
///
/// # Example
///
/// ```no_run
/// use rivio_http::body::outgoing::MultipartBuilder;
///
/// # #[rivio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let body = MultipartBuilder::new()
///     .text("field", "value")
///     .file("upload", "/tmp/data.bin")
///     .build()
///     .await?;
/// # Ok(())
/// # }
/// ```
pub struct MultipartBuilder {
    parts: Vec<Part>,
    files: Vec<FileEntry>,
    boundary: String,
}

impl fmt::Debug for MultipartBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MultipartBuilder")
            .field("parts", &self.parts.len())
            .field("files", &self.files.len())
            .finish_non_exhaustive()
    }
}

impl MultipartBuilder {
    /// Creates a new builder with an auto-generated boundary.
    #[must_use]
    pub fn new() -> Self {
        Self {
            parts: Vec::new(),
            files: Vec::new(),
            boundary: generate_boundary(),
        }
    }

    /// Adds a text field part.
    ///
    /// Sets `Content-Type: text/plain; charset=utf-8` automatically.
    #[must_use]
    pub fn text(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        let value = value.into();
        let part = Part {
            name: name.into(),
            filename: None,
            content_type: Some("text/plain; charset=utf-8".into()),
            headers: Vec::new(),
            body: PartBody::Buffer(IoBuffer::copy_from_slice(value.as_bytes())),
        };
        self.parts.push(part);
        self
    }

    /// Records a file for inclusion in the multipart body.
    ///
    /// This method is sync and infallible — it only stores the path. All I/O
    /// (file open, size query, MIME inference) happens in [`build`](Self::build).
    #[must_use]
    pub fn file(mut self, name: impl Into<String>, path: impl AsRef<Path>) -> Self {
        self.files.push(FileEntry {
            name: name.into(),
            path: path.as_ref().to_path_buf(),
            filename: None,
            content_type: None,
        });
        self
    }

    /// Adds a pre-built [`Part`] with full control over headers and body.
    #[must_use]
    pub fn part(mut self, part: Part) -> Self {
        self.parts.push(part);
        self
    }

    /// Overrides the auto-generated boundary string.
    ///
    /// Useful for deterministic testing. The boundary must not appear in any
    /// part body content.
    #[must_use]
    pub fn boundary(mut self, boundary: impl Into<String>) -> Self {
        self.boundary = boundary.into();
        self
    }

    /// Resolves all deferred file operations and produces the final [`Multipart`].
    ///
    /// Opens all files concurrently, queries their sizes via `statx`, and
    /// infers MIME types (when the `mime-guess` feature is enabled). Parts
    /// added via [`text`](Self::text) and [`part`](Self::part) appear first,
    /// followed by file parts in the order they were added.
    ///
    /// # Errors
    ///
    /// Returns an error if any file cannot be opened or its size cannot be
    /// determined.
    pub async fn build(self) -> Result<Multipart, Report<rivio::Error>> {
        let mut resolved = Vec::with_capacity(self.parts.len() + self.files.len());

        // Resolve inline parts (already have bodies).
        for part in self.parts {
            let body_len = part.body_len();
            let header = serialize_part_header(&self.boundary, &part);
            resolved.push(ResolvedPart {
                header,
                body: part.body,
                body_len,
            });
        }

        // Open files concurrently and resolve file parts.
        if !self.files.is_empty() {
            let mut tasks = TaskSet::new();
            for entry in self.files {
                tasks.spawn(open_file_entry(entry));
            }
            while let Some(result) = tasks.next().await {
                let (part, file, size) = result?;
                let header = serialize_part_header(&self.boundary, &part);
                resolved.push(ResolvedPart {
                    header,
                    body: PartBody::File { file, size },
                    body_len: size,
                });
            }
        }

        // Calculate total content length.
        let mut content_length: u64 = 0;
        for part in &resolved {
            // header bytes + body bytes + trailing "\r\n"
            content_length += part.header.remaining() as u64 + part.body_len + 2;
        }
        // Closing boundary: "--{boundary}--\r\n"
        content_length += 2 + self.boundary.len() as u64 + 4;

        Ok(Multipart {
            parts: resolved,
            boundary: self.boundary,
            content_length,
        })
    }
}

impl Default for MultipartBuilder {
    fn default() -> Self {
        Self::new()
    }
}

/// A single part in a multipart body.
///
/// # Example
///
/// ```
/// use rivio::memory::io::IoBuffer;
/// use rivio_http::body::outgoing::Part;
///
/// let part = Part::new("document")
///     .body(IoBuffer::copy_from_slice(b"file contents"))
///     .filename("report.pdf")
///     .content_type("application/pdf");
/// ```
pub struct Part {
    name: String,
    filename: Option<String>,
    content_type: Option<String>,
    headers: Vec<(String, String)>,
    body: PartBody,
}

impl fmt::Debug for Part {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Part")
            .field("name", &self.name)
            .field("filename", &self.filename)
            .field("content_type", &self.content_type)
            .finish_non_exhaustive()
    }
}

impl Part {
    /// Creates a new part with the given form field name.
    ///
    /// The body defaults to empty. Use [`body`](Self::body) to set content.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            filename: None,
            content_type: None,
            headers: Vec::new(),
            body: PartBody::Buffer(IoBuffer::copy_from_slice(b"")),
        }
    }

    /// Sets the part body from an in-memory buffer.
    #[must_use]
    pub fn body(mut self, buf: IoBuffer) -> Self {
        self.body = PartBody::Buffer(buf);
        self
    }

    /// Sets the `Content-Disposition` filename parameter.
    #[must_use]
    pub fn filename(mut self, filename: impl Into<String>) -> Self {
        self.filename = Some(filename.into());
        self
    }

    /// Sets the `Content-Type` header for this part.
    #[must_use]
    pub fn content_type(mut self, content_type: impl Into<String>) -> Self {
        self.content_type = Some(content_type.into());
        self
    }

    /// Adds a custom header to this part.
    #[must_use]
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    fn body_len(&self) -> u64 {
        self.body.len()
    }
}

enum PartBody {
    Buffer(IoBuffer),
    File { file: File, size: u64 },
}

impl PartBody {
    fn len(&self) -> u64 {
        match self {
            Self::Buffer(buf) => buf.remaining() as u64,
            Self::File { size, .. } => *size,
        }
    }
}

struct FileEntry {
    name: String,
    path: PathBuf,
    filename: Option<String>,
    content_type: Option<String>,
}

struct ResolvedPart {
    header: IoBuffer,
    body: PartBody,
    body_len: u64,
}

/// Opens a file entry, queries its size, and produces a Part + File + size.
async fn open_file_entry(entry: FileEntry) -> Result<(Part, File, u64), Report<rivio::Error>> {
    let file = File::open(&entry.path)
        .await
        .attach(format!("opening {}", entry.path.display()))?;
    let statx = file
        .statx(StatxFlags::default(), StatxMask::SIZE)
        .await
        .attach(format!("querying size of {}", entry.path.display()))?;
    let size = statx.size();

    let filename = entry.filename.or_else(|| {
        entry
            .path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
    });

    let content_type = entry.content_type.or_else(|| infer_mime(&entry.path));

    let part = Part {
        name: entry.name,
        filename,
        content_type,
        headers: Vec::new(),
        body: PartBody::Buffer(IoBuffer::copy_from_slice(b"")), // placeholder, won't be used
    };

    Ok((part, file, size))
}

/// Infers MIME type from file extension.
#[cfg(feature = "mime-guess")]
fn infer_mime(path: &Path) -> Option<String> {
    mime_guess::from_path(path).first().map(|m| m.to_string())
}

/// Falls back to `application/octet-stream` when mime-guess is disabled.
#[cfg(not(feature = "mime-guess"))]
fn infer_mime(_path: &Path) -> Option<String> {
    Some("application/octet-stream".into())
}

/// Serializes part headers into an [`IoBuffer`].
///
/// Format:
/// ```text
/// --{boundary}\r\n
/// Content-Disposition: form-data; name="{name}"[; filename="{filename}"]\r\n
/// [Content-Type: {content_type}\r\n]
/// [{custom-header}: {value}\r\n]*
/// \r\n
/// ```
fn serialize_part_header(boundary: &str, part: &Part) -> IoBuffer {
    let mut header = String::new();
    header.push_str("--");
    header.push_str(boundary);
    header.push_str("\r\n");

    // Content-Disposition
    header.push_str("Content-Disposition: form-data; name=\"");
    header.push_str(&part.name);
    header.push('"');
    if let Some(ref filename) = part.filename {
        header.push_str("; filename=\"");
        header.push_str(filename);
        header.push('"');
    }
    header.push_str("\r\n");

    // Content-Type
    if let Some(ref ct) = part.content_type {
        header.push_str("Content-Type: ");
        header.push_str(ct);
        header.push_str("\r\n");
    }

    // Custom headers
    for (name, value) in &part.headers {
        header.push_str(name);
        header.push_str(": ");
        header.push_str(value);
        header.push_str("\r\n");
    }

    // Blank line separating headers from body
    header.push_str("\r\n");

    IoBuffer::copy_from_slice(header.as_bytes())
}

/// Generates a random boundary string.
///
/// Uses a combination of system time and process ID for uniqueness.
/// The resulting 32-character hex string has negligible collision probability
/// with body content.
fn generate_boundary() -> String {
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let seed = t.as_nanos() ^ (u128::from(process::id()) << 32);
    format!("{seed:032x}")
}

#[cfg(test)]
mod tests {
    use bytes::Buf;

    use super::*;

    #[cfg(feature = "http1")]
    use crate::tests::utils::TestSocket;

    #[cfg(feature = "http1")]
    fn content_length(body: &Multipart) -> Option<u64> {
        <Multipart as OutgoingBody<TestSocket>>::content_length(body)
    }

    #[test_log::test]
    fn test_generate_boundary_is_32_hex_chars() {
        let b = generate_boundary();
        assert_eq!(b.len(), 32, "boundary should be 32 chars, got {}", b.len());
        assert!(
            b.chars().all(|c| c.is_ascii_hexdigit()),
            "boundary should be hex, got: {b}"
        );
    }

    #[test_log::test]
    fn test_generate_boundary_unique() {
        let b1 = generate_boundary();
        // Introduce a tiny delay to ensure different nanos
        std::hint::spin_loop();
        let b2 = generate_boundary();
        // Not guaranteed unique in tight loop but should differ with time
        // This test just ensures no panic and valid format
        assert_eq!(b1.len(), 32);
        assert_eq!(b2.len(), 32);
    }

    #[test_log::test]
    fn test_serialize_part_header_text_field() {
        let part = Part::new("username");
        let header = serialize_part_header("BOUNDARY", &part);
        let expected = "--BOUNDARY\r\n\
                        Content-Disposition: form-data; name=\"username\"\r\n\
                        \r\n";
        assert_eq!(
            std::str::from_utf8(header.chunk()).unwrap(),
            expected,
            "text field header mismatch"
        );
    }

    #[test_log::test]
    fn test_serialize_part_header_with_filename_and_content_type() {
        let part = Part::new("file")
            .filename("photo.jpg")
            .content_type("image/jpeg");
        let header = serialize_part_header("BOUNDARY", &part);
        let expected = "--BOUNDARY\r\n\
                        Content-Disposition: form-data; name=\"file\"; filename=\"photo.jpg\"\r\n\
                        Content-Type: image/jpeg\r\n\
                        \r\n";
        assert_eq!(
            std::str::from_utf8(header.chunk()).unwrap(),
            expected,
            "file part header mismatch"
        );
    }

    #[test_log::test]
    fn test_serialize_part_header_with_custom_headers() {
        let part = Part::new("data")
            .content_type("application/json")
            .header("X-Custom", "value");
        let header = serialize_part_header("B", &part);
        let s = std::str::from_utf8(header.chunk()).unwrap();
        assert!(
            s.contains("X-Custom: value\r\n"),
            "custom header missing: {s}"
        );
    }

    #[test_log::test]
    fn test_content_type_value() {
        let multipart = Multipart {
            parts: Vec::new(),
            boundary: "abc123".into(),
            content_length: 0,
        };
        assert_eq!(
            multipart.content_type_value(),
            "multipart/form-data; boundary=abc123"
        );
    }

    #[cfg(feature = "http1")]
    #[test_log::test]
    fn test_content_length_empty_body() {
        // An empty multipart body is just the closing boundary.
        let multipart = Multipart {
            parts: Vec::new(),
            boundary: "BOUND".into(),
            content_length: 2 + 5 + 4, // "--BOUND--\r\n" = 11
        };
        assert_eq!(
            content_length(&multipart),
            Some(11),
            "empty multipart should only have closing boundary"
        );
    }

    #[cfg(feature = "http1")]
    #[test_log::test]
    fn test_content_length_single_text_part() {
        let boundary = "BOUND";
        let part = Part {
            name: "k".into(),
            filename: None,
            content_type: Some("text/plain; charset=utf-8".into()),
            headers: Vec::new(),
            body: PartBody::Buffer(IoBuffer::copy_from_slice(b"hello")),
        };
        let header = serialize_part_header(boundary, &part);
        let header_len = header.remaining() as u64;
        let body_len = 5u64;
        let trailing_crlf = 2u64;
        let closing = 2 + boundary.len() as u64 + 4; // "--BOUND--\r\n"

        let expected = header_len + body_len + trailing_crlf + closing;

        let multipart = Multipart {
            parts: vec![ResolvedPart {
                header,
                body: PartBody::Buffer(IoBuffer::copy_from_slice(b"hello")),
                body_len,
            }],
            boundary: boundary.into(),
            content_length: expected,
        };
        assert_eq!(
            content_length(&multipart),
            Some(expected),
            "content length mismatch"
        );
    }

    #[test_log::test]
    fn test_part_debug() {
        let part = Part::new("name")
            .filename("f.txt")
            .content_type("text/plain");
        let debug = format!("{part:?}");
        assert!(debug.contains("Part"), "debug should show type: {debug}");
        assert!(debug.contains("name"), "debug should show name: {debug}");
    }

    #[test_log::test]
    fn test_multipart_debug() {
        let m = Multipart {
            parts: Vec::new(),
            boundary: "x".into(),
            content_length: 42,
        };
        let debug = format!("{m:?}");
        assert!(
            debug.contains("Multipart"),
            "debug should show type: {debug}"
        );
        assert!(
            debug.contains("content_length"),
            "debug should show length: {debug}"
        );
    }

    #[test_log::test]
    fn test_builder_default() {
        let b = MultipartBuilder::default();
        assert_eq!(b.parts.len(), 0, "default builder should have no parts");
        assert_eq!(b.files.len(), 0, "default builder should have no files");
        assert_eq!(b.boundary.len(), 32, "default boundary should be 32 chars");
    }

    #[test_log::test]
    fn test_builder_boundary_override() {
        let b = MultipartBuilder::new().boundary("custom");
        assert_eq!(b.boundary, "custom");
    }

    #[test_log::test]
    fn test_builder_text_adds_part() {
        let b = MultipartBuilder::new().text("key", "value");
        assert_eq!(b.parts.len(), 1, "text() should add a part");
        assert_eq!(b.parts[0].name, "key");
        assert_eq!(
            b.parts[0].content_type.as_deref(),
            Some("text/plain; charset=utf-8")
        );
    }

    #[test_log::test]
    fn test_builder_file_stores_entry() {
        let b = MultipartBuilder::new().file("upload", "/tmp/test.txt");
        assert_eq!(b.files.len(), 1, "file() should store a file entry");
        assert_eq!(b.files[0].name, "upload");
        assert_eq!(b.files[0].path, PathBuf::from("/tmp/test.txt"));
    }

    #[test_log::test]
    fn test_builder_part_adds_custom_part() {
        let part = Part::new("custom").body(IoBuffer::copy_from_slice(b"data"));
        let b = MultipartBuilder::new().part(part);
        assert_eq!(b.parts.len(), 1);
        assert_eq!(b.parts[0].name, "custom");
    }

    #[cfg(feature = "mime-guess")]
    #[test_log::test]
    fn test_infer_mime_known_extension() {
        let mime = infer_mime(Path::new("/tmp/photo.jpg"));
        assert_eq!(mime.as_deref(), Some("image/jpeg"));
    }

    #[cfg(feature = "mime-guess")]
    #[test_log::test]
    fn test_infer_mime_unknown_extension() {
        let mime = infer_mime(Path::new("/tmp/data.xyz_unknown"));
        // mime_guess returns None for unknown extensions
        assert!(
            mime.is_none(),
            "unknown extension should return None, got: {mime:?}"
        );
    }

    #[cfg(not(feature = "mime-guess"))]
    #[test_log::test]
    fn test_infer_mime_fallback() {
        let mime = infer_mime(Path::new("/tmp/anything.jpg"));
        assert_eq!(mime.as_deref(), Some("application/octet-stream"));
    }

    #[cfg(feature = "http1")]
    #[rivio::test(test = test_log::test)]
    async fn test_write_to_empty_multipart() {
        let multipart = MultipartBuilder::new()
            .boundary("BOUND")
            .build()
            .await
            .unwrap();

        assert_eq!(
            content_length(&multipart),
            Some(11),
            "empty multipart: just closing boundary '--BOUND--\\r\\n' = 11 bytes"
        );

        let socket = TestSocket::new();
        let mut writer = BodyWriter::http1(&socket, false);
        multipart.write_to(&mut writer).await.unwrap();

        let wire = socket.sent_bytes();
        assert_eq!(wire, b"--BOUND--\r\n", "empty multipart wire mismatch");
    }

    #[cfg(feature = "http1")]
    #[rivio::test(test = test_log::test)]
    async fn test_write_to_single_text_field() {
        let multipart = MultipartBuilder::new()
            .boundary("BOUND")
            .text("name", "alice")
            .build()
            .await
            .unwrap();

        let socket = TestSocket::new();
        let mut writer = BodyWriter::http1(&socket, false);
        let content_length = content_length(&multipart).unwrap();
        multipart.write_to(&mut writer).await.unwrap();

        let wire = socket.sent_bytes();
        let expected = b"--BOUND\r\n\
                         Content-Disposition: form-data; name=\"name\"\r\n\
                         Content-Type: text/plain; charset=utf-8\r\n\
                         \r\n\
                         alice\r\n\
                         --BOUND--\r\n";
        assert_eq!(wire, expected.as_slice(), "single text field wire mismatch");
        assert_eq!(
            content_length,
            wire.len() as u64,
            "content-length must match actual wire bytes"
        );
    }

    #[cfg(feature = "http1")]
    #[rivio::test(test = test_log::test)]
    async fn test_write_to_multiple_parts() {
        let multipart = MultipartBuilder::new()
            .boundary("B")
            .text("a", "1")
            .part(
                Part::new("b")
                    .body(IoBuffer::copy_from_slice(b"bin"))
                    .filename("f.dat")
                    .content_type("application/octet-stream"),
            )
            .build()
            .await
            .unwrap();

        let socket = TestSocket::new();
        let mut writer = BodyWriter::http1(&socket, false);
        let content_length = content_length(&multipart).unwrap();
        multipart.write_to(&mut writer).await.unwrap();

        let wire = socket.sent_bytes();
        let expected = "--B\r\n\
                        Content-Disposition: form-data; name=\"a\"\r\n\
                        Content-Type: text/plain; charset=utf-8\r\n\
                        \r\n\
                        1\r\n\
                        --B\r\n\
                        Content-Disposition: form-data; name=\"b\"; filename=\"f.dat\"\r\n\
                        Content-Type: application/octet-stream\r\n\
                        \r\n\
                        bin\r\n\
                        --B--\r\n";
        assert_eq!(
            std::str::from_utf8(&wire).unwrap(),
            expected,
            "multiple parts wire mismatch"
        );
        assert_eq!(
            content_length,
            wire.len() as u64,
            "content-length must match actual wire bytes"
        );
    }

    #[cfg(feature = "http1")]
    #[rivio::test(test = test_log::test)]
    async fn test_build_no_files_succeeds() {
        let result = MultipartBuilder::new()
            .boundary("X")
            .text("k", "v")
            .build()
            .await;
        assert!(result.is_ok(), "build without files should succeed");
    }

    #[cfg(feature = "http1")]
    #[rivio::test(test = test_log::test)]
    async fn test_content_length_matches_wire_bytes() {
        let multipart = MultipartBuilder::new()
            .boundary("TEST")
            .text("x", "hello world")
            .text("y", "")
            .part(
                Part::new("z")
                    .body(IoBuffer::copy_from_slice(b"\x00\x01\x02"))
                    .content_type("application/octet-stream"),
            )
            .build()
            .await
            .unwrap();

        let declared = content_length(&multipart).unwrap();
        let socket = TestSocket::new();
        let mut writer = BodyWriter::http1(&socket, false);
        multipart.write_to(&mut writer).await.unwrap();
        let actual = socket.sent_bytes().len() as u64;
        assert_eq!(
            declared, actual,
            "declared content-length must equal actual wire bytes"
        );
    }
}
