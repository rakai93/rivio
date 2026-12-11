//! Minimal S3-compatible object storage server.
//!
//! Stores objects as local files and is interoperable with standard S3 clients
//! (AWS CLI, s3cmd, MinIO mc). Demonstrates rivio's key features: direct I/O,
//! splice-based zero-copy serving, registered memory, fallocate, Range reads,
//! and thread-per-core architecture.
//!
//! # Usage
//!
//! ```bash
//! cargo run --features full --example s3_server -- --data-dir /tmp/s3data
//! ```
//!
//! # Routes
//!
//! - `GET /` → ListBuckets XML
//! - `PUT /<bucket>` → create bucket
//! - `GET /<bucket>` → ListObjects XML
//! - `PUT /<bucket>/<key..>` → upload object
//! - `GET /<bucket>/<key..>` → download object
//! - `HEAD /<bucket>/<key..>` → object metadata
//! - `DELETE /<bucket>/<key..>` → delete object

use std::convert::Infallible;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Parser;
use error_stack::{Report, ResultExt};
use futures_util::StreamExt;
use hmac::{Hmac, KeyInit, Mac};
use httpdate::fmt_http_date;
use mimalloc::MiMalloc;
use percent_encoding::percent_decode_str;
use rivio::fs::DioFile;
use rivio::fs::file::{FallocateMode, File};
use rivio::fs::read_dir::FileType;
use rivio::prelude::*;
use rivio::sync::Latch;
use rivio::uring::op::{StatxFlags, StatxMask, UsingBuf};
use rivio_http::body::outgoing::BoxBody;
use rivio_http::prelude::*;
use rivio_http::server::router::Router;
use rivio_http::server::{AcceptContext, CatchErrorsLayer, CatchErrorsService, ServerConfig};
use rivio_service::layer::{ConcurrencyLimitLayer, ConcurrencyLimitService, Layer};
use rivio_service::{Service, service_fn};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[cfg(kernel_6_1)]
use rivio_http::server::serve_http1_multishot;
#[cfg(kernel_6_1)]
use rivio_http::server::serve_http2_multishot;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

/// S3-compatible object storage server built on rivio.
#[derive(Clone, Parser)]
#[command(version, about)]
struct Args {
    /// IP address to bind to
    #[arg(long, default_value = "0.0.0.0")]
    listen: IpAddr,

    /// Port to listen on
    #[arg(long, default_value_t = 9000)]
    port: u16,

    /// Data directory for stored objects
    #[arg(long, default_value = "/tmp/s3data")]
    data_dir: PathBuf,

    /// S3 access key (auth disabled if omitted)
    #[arg(long)]
    access_key: Option<String>,

    /// S3 secret key (auth disabled if omitted)
    #[arg(long)]
    secret_key: Option<String>,

    /// Number of worker threads
    #[arg(long, default_value_t = 4)]
    threads: usize,

    /// Pre-registered I/O memory per thread (bytes)
    #[arg(long)]
    io_memory: Option<usize>,

    /// Enable SQPOLL mode for io_uring kernel-side submission polling
    #[arg(long, default_value_t = false)]
    sqpoll: bool,

    /// SQPOLL idle timeout in milliseconds
    #[arg(long, default_value_t = 1000)]
    sqpoll_idle: u64,

    /// Maximum concurrent connections per thread
    #[arg(long)]
    max_connections: Option<usize>,

    /// Use multishot recvmsg for the HTTP/1.1 server loop (kernel 6.1+)
    #[cfg(kernel_6_1)]
    #[arg(long, default_value_t = false)]
    multishot: bool,

    /// Serve GET responses using direct I/O (bypasses page cache)
    #[arg(long, default_value_t = false)]
    serve_dio: bool,

    /// Receive uploads using direct I/O via DioFileSink (default: splice to regular file)
    #[arg(long, default_value_t = false)]
    receive_dio: bool,

    /// Path to TLS certificate file (PEM format)
    #[arg(long)]
    cert: Option<String>,

    /// Path to TLS private key file (PEM format)
    #[arg(long)]
    key: Option<String>,
}

type TlsConfig = Option<Arc<rivio_ktls::rustls::ServerConfig>>;

fn before(builder: &mut ExecutorPoolBuilder) -> (Args, TlsConfig) {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    builder.num_threads(args.threads);

    let io_memory = args.io_memory;
    let max_connections = args.max_connections;
    builder.before(move |executor_builder| {
        // Cooperative preemption: after 128 I/O ops a task yields, giving the
        // executor a chance to re-provide consumed multishot buffers before the
        // group is exhausted.  The provided buffer group (512 chunks) is sized
        // to exceed this budget so the kernel always has headroom.
        executor_builder.preemption_budget(128);

        if let Some(io_memory) = io_memory {
            executor_builder.io_memory(io_memory);
        }
        if let Some(max_conn) = max_connections {
            let entries =
                u32::try_from(max_conn * 4 + 64).expect("max_connections too large for ring size");
            executor_builder.with_uring_builder(|uring| {
                uring.entries(entries);
            });
        }
    });

    if args.sqpoll {
        builder.shared_sqpoll(rivio::uring::Sqpoll::new(Duration::from_millis(
            args.sqpoll_idle,
        )));
    }

    let tls_config = load_tls_config(&args);

    let scheme = if tls_config.is_some() {
        "https"
    } else {
        "http"
    };
    println!(
        "S3 server listening on {scheme}://{listen}:{port} (data: {data_dir}, threads: {threads})",
        listen = args.listen,
        port = args.port,
        data_dir = args.data_dir.display(),
        threads = args.threads,
    );

    (args, tls_config)
}

/// Errors returned by request handlers, mapped to HTTP responses by [`CatchErrorsLayer`].
#[derive(Debug, thiserror::Error)]
enum HandlerError {
    #[error("bad request")]
    BadRequest,
    #[error("not found")]
    NotFound,
    #[error("internal error")]
    Internal,
}

fn map_handler_error<S: SocketMethods>(err: Report<HandlerError>) -> OutgoingResponse<BoxBody<S>> {
    let (status, error_body) = match err.current_context() {
        HandlerError::BadRequest => (
            StatusCode::BAD_REQUEST,
            S3Error {
                code: "InvalidRequest",
                message: "The request is not valid.",
            },
        ),
        HandlerError::NotFound => (
            StatusCode::NOT_FOUND,
            S3Error {
                code: "NoSuchKey",
                message: "The specified key does not exist.",
            },
        ),
        HandlerError::Internal => {
            tracing::warn!("Request failed: {err:?}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                S3Error {
                    code: "InternalError",
                    message: "We encountered an internal error. Please try again.",
                },
            )
        }
    };
    match ResponseBuilder::new(status).xml_body(&error_body) {
        Ok(resp) => resp.map_body(BoxBody::new),
        Err(_) => ResponseBuilder::new(status).body(BoxBody::new(Empty)),
    }
}

/// Object metadata stored in the `.s3meta` binary sidecar (postcard format).
///
/// Borrows string fields from the serialization buffer for zero-copy access.
#[derive(Serialize, Deserialize)]
struct ObjectMeta<'a> {
    #[serde(borrow)]
    content_type: &'a str,
    size: u64,
    #[serde(borrow)]
    etag: &'a str,
}

/// Result of looking up an object: opened file handle, size, and raw sidecar data.
struct ObjectInfo {
    file: File,
    size: u64,
    mtime: SystemTime,
    sidecar: Option<IoBuffer>,
}

impl ObjectInfo {
    /// Deserializes metadata zero-copy from the sidecar buffer.
    fn meta(&self) -> Option<ObjectMeta<'_>> {
        let buf = self.sidecar.as_ref()?;
        postcard::from_bytes(buf.as_ref()).ok()
    }
}

/// Filesystem-backed object store. Encapsulates all path computation, metadata
/// I/O, and object lifecycle operations.
struct ObjectStore {
    root: PathBuf,
    serve_dio: bool,
    receive_dio: bool,
}

impl ObjectStore {
    fn new(root: PathBuf, serve_dio: bool, receive_dio: bool) -> Self {
        Self {
            root,
            serve_dio,
            receive_dio,
        }
    }

    fn object_path(&self, bucket: &str, key: &str) -> PathBuf {
        let decoded_key = percent_decode_str(key).decode_utf8_lossy();
        self.root.join(bucket).join(decoded_key.as_ref())
    }

    fn sidecar_path(&self, bucket: &str, key: &str) -> PathBuf {
        let mut path = self.object_path(bucket, key);
        let mut name = path.file_name().unwrap_or_default().to_os_string();
        name.push(".s3meta");
        path.set_file_name(name);
        path
    }

    async fn create_bucket(&self, bucket: &str) -> Result<(), Report<HandlerError>> {
        rivio::fs::create_dir_all(self.root.join(bucket))
            .await
            .change_context(HandlerError::Internal)
    }

    async fn put_object<S: SocketMethods>(
        &self,
        bucket: &str,
        key: &str,
        content_length: Option<u64>,
        content_type: Option<&[u8]>,
        mut body: IncomingBody<S>,
    ) -> Result<String, Report<HandlerError>> {
        let obj_path = self.object_path(bucket, key);

        if let Some(parent) = obj_path.parent() {
            rivio::fs::create_dir_all(parent)
                .await
                .change_context(HandlerError::Internal)?;
        }

        let bytes_written = if self.receive_dio {
            let file = DioFile::create(&obj_path)
                .await
                .change_context(HandlerError::Internal)?;
            if let Some(len) = content_length
                && len > 0
            {
                file.fallocate(FallocateMode::default(), 0, len)
                    .await
                    .change_context(HandlerError::Internal)?;
            }
            body.recv_to_dio_file(file)
                .await
                .change_context(HandlerError::Internal)?
        } else {
            let file = File::create(&obj_path)
                .await
                .change_context(HandlerError::Internal)?;
            if let Some(len) = content_length
                && len > 0
            {
                file.fallocate(FallocateMode::default(), 0, len)
                    .await
                    .change_context(HandlerError::Internal)?;
            }
            body.recv_to_fd(&file)
                .await
                .change_context(HandlerError::Internal)?
        };

        let etag = synthetic_etag(bytes_written);
        let content_type = content_type
            .and_then(|v| std::str::from_utf8(v).ok())
            .unwrap_or("application/octet-stream");
        let meta = ObjectMeta {
            content_type,
            size: bytes_written,
            etag: &etag,
        };
        let encoded = postcard::to_allocvec(&meta)
            .map_err(Report::new)
            .change_context(HandlerError::Internal)?;
        rivio::fs::write(self.sidecar_path(bucket, key), encoded)
            .await
            .change_context(HandlerError::Internal)?;

        Ok(etag)
    }

    async fn lookup_object(&self, path: &str) -> Result<ObjectInfo, Report<HandlerError>> {
        let (bucket, key) =
            parse_bucket_key(path).ok_or_else(|| Report::new(HandlerError::BadRequest))?;
        let obj_path = self.object_path(bucket, key);

        let file = if self.serve_dio {
            DioFile::open(&obj_path)
                .await
                .change_context(HandlerError::NotFound)?
                .into_file()
        } else {
            File::open(&obj_path)
                .await
                .change_context(HandlerError::NotFound)?
        };

        // Statx and sidecar read are independent — run concurrently.
        let sidecar_path = self.sidecar_path(bucket, key);
        let (stat_result, sidecar) = rivio::join!(
            file.statx(StatxFlags::empty(), StatxMask::SIZE | StatxMask::MTIME),
            self.read_sidecar(&sidecar_path),
        );
        let stat = stat_result.change_context(HandlerError::Internal)?;

        Ok(ObjectInfo {
            file,
            size: stat.size(),
            mtime: stat.mtime(),
            sidecar,
        })
    }

    async fn delete_object(&self, bucket: &str, key: &str) -> Result<(), Report<HandlerError>> {
        let result = rivio::try_join! {
            rivio::fs::remove_file(self.object_path(bucket, key)),
            rivio::fs::remove_file(self.sidecar_path(bucket, key)),
        };
        result
            .map(|((), ())| ())
            .change_context(HandlerError::Internal)
    }

    async fn list_buckets(&self) -> Result<Vec<S3Bucket>, Report<HandlerError>> {
        let mut buckets = Vec::new();
        let mut entries = rivio::fs::read_dir(&self.root)
            .await
            .change_context(HandlerError::Internal)?;
        while let Some(Ok(entry)) = entries.next().await {
            if entry.file_type() == FileType::Directory
                && let Some(name) = entry.file_name().to_str()
            {
                buckets.push(S3Bucket {
                    name: name.to_owned(),
                });
            }
        }
        let _ = Box::pin(entries.close()).detach();
        Ok(buckets)
    }

    async fn list_objects(
        &self,
        bucket: &str,
        prefix: &str,
        max_keys: usize,
    ) -> Result<Vec<S3Object>, Report<HandlerError>> {
        let bucket_path = self.root.join(bucket);
        let mut objects = Vec::new();
        self.collect_objects(&bucket_path, &bucket_path, prefix, &mut objects, max_keys)
            .await?;
        Ok(objects)
    }

    async fn collect_objects(
        &self,
        base: &Path,
        dir: &Path,
        prefix: &str,
        out: &mut Vec<S3Object>,
        max_keys: usize,
    ) -> Result<(), Report<HandlerError>> {
        let mut entries = rivio::fs::read_dir(dir).await.map_err(|e| {
            if let Some(err) = rivio::Error::downcast_io(&e)
                && err.kind() == std::io::ErrorKind::NotFound
            {
                e.change_context(HandlerError::NotFound)
            } else {
                e.change_context(HandlerError::Internal)
            }
        })?;
        while let Some(Ok(entry)) = entries.next().await {
            if out.len() >= max_keys {
                break;
            }
            if entry
                .file_name()
                .to_str()
                .is_some_and(|n| n.ends_with(".s3meta"))
            {
                continue;
            }
            match entry.file_type() {
                FileType::Regular => {
                    let full = entry.path();
                    let rel = full
                        .strip_prefix(base)
                        .unwrap_or(&full)
                        .to_string_lossy()
                        .into_owned();
                    if rel.starts_with(prefix) {
                        let size = self.read_sidecar_size(&full).await;
                        out.push(S3Object { key: rel, size });
                    }
                }
                FileType::Directory => {
                    let child = entry.path();
                    Box::pin(self.collect_objects(base, &child, prefix, out, max_keys)).await?;
                }
                _ => {}
            }
        }
        let _ = Box::pin(entries.close()).detach();
        Ok(())
    }

    /// Reads a sidecar file into an IoBuffer for zero-copy deserialization.
    async fn read_sidecar(&self, path: &Path) -> Option<IoBuffer> {
        rivio::fs::read::<IoBuffer>(path).await.ok()
    }

    async fn read_sidecar_size(&self, obj_path: &Path) -> u64 {
        let mut name = obj_path.file_name().unwrap_or_default().to_os_string();
        name.push(".s3meta");
        let sidecar = obj_path.with_file_name(name);
        let Some(buf) = self.read_sidecar(&sidecar).await else {
            return 0;
        };
        postcard::from_bytes::<ObjectMeta<'_>>(buf.as_ref())
            .map(|m| m.size)
            .unwrap_or(0)
    }
}

#[derive(Serialize)]
#[serde(rename = "Error")]
struct S3Error {
    #[serde(rename = "Code")]
    code: &'static str,
    #[serde(rename = "Message")]
    message: &'static str,
}

#[derive(Serialize)]
#[serde(rename = "ListAllMyBucketsResult")]
struct ListAllMyBucketsResult {
    #[serde(rename = "Buckets")]
    buckets: Vec<S3Bucket>,
}

#[derive(Serialize)]
#[serde(rename = "Bucket")]
struct S3Bucket {
    #[serde(rename = "Name")]
    name: String,
}

#[derive(Serialize)]
#[serde(rename = "ListBucketResult")]
struct ListBucketResult {
    #[serde(rename = "Name")]
    name: String,
    #[serde(rename = "Prefix")]
    prefix: String,
    #[serde(rename = "MaxKeys")]
    max_keys: usize,
    #[serde(rename = "KeyCount")]
    key_count: usize,
    #[serde(rename = "IsTruncated")]
    is_truncated: bool,
    #[serde(rename = "Contents")]
    contents: Vec<S3Object>,
}

#[derive(Serialize)]
#[serde(rename = "Contents")]
struct S3Object {
    #[serde(rename = "Key")]
    key: String,
    #[serde(rename = "Size")]
    size: u64,
}

async fn handle_list_buckets<S: SocketMethods>(
    _req: IncomingRequest<IncomingBody<S>>,
    store: &ObjectStore,
) -> Result<OutgoingResponse<BoxBody<S>>, Report<HandlerError>> {
    let result = ListAllMyBucketsResult {
        buckets: store.list_buckets().await?,
    };
    let resp = ResponseBuilder::new(StatusCode::OK)
        .xml_body(&result)
        .change_context(HandlerError::Internal)?;
    Ok(resp.map_body(BoxBody::new))
}

async fn handle_create_bucket<S: SocketMethods>(
    req: IncomingRequest<IncomingBody<S>>,
    store: &ObjectStore,
) -> Result<OutgoingResponse<BoxBody<S>>, Report<HandlerError>> {
    let path = req.uri().path();
    let bucket = path.trim_matches('/');
    if bucket.is_empty() || bucket.contains('/') {
        return Err(Report::new(HandlerError::BadRequest));
    }
    store.create_bucket(bucket).await?;
    Ok(Response::ok(BoxBody::new(Empty)))
}

async fn handle_head_bucket<S: SocketMethods>(
    req: IncomingRequest<IncomingBody<S>>,
    store: &ObjectStore,
) -> Result<OutgoingResponse<BoxBody<S>>, Report<HandlerError>> {
    let path = req.uri().path();
    let bucket = path.trim_matches('/');
    if bucket.is_empty() || bucket.contains('/') {
        return Err(Report::new(HandlerError::BadRequest));
    }
    let bucket_path = store.root.join(bucket);
    if bucket_path.is_dir() {
        Ok(Response::ok(BoxBody::new(Empty)))
    } else {
        Err(Report::new(HandlerError::NotFound))
    }
}

async fn handle_list_objects<S: SocketMethods>(
    req: IncomingRequest<IncomingBody<S>>,
    store: &ObjectStore,
) -> Result<OutgoingResponse<BoxBody<S>>, Report<HandlerError>> {
    let uri = req.uri();
    let bucket = uri.path().trim_matches('/');
    let query = (*uri).split_once('?').map(|(_, q)| q).unwrap_or("");

    // GetBucketLocation: GET /bucket/?location
    if query == "location" || query == "location=" {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?><LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">us-east-1</LocationConstraint>"#;
        let mut builder = ResponseBuilder::new(StatusCode::OK);
        builder.header("content-type", b"application/xml");
        return Ok(builder.body(BoxBody::new(Full::from(
            rivio::memory::io::IoBuffer::copy_from_slice(xml.as_bytes()),
        ))));
    }

    let prefix = extract_query_param(query, "prefix").unwrap_or_default();
    let max_keys: usize = extract_query_param(query, "max-keys")
        .and_then(|s| s.parse().ok())
        .unwrap_or(1000);

    let objects = store.list_objects(bucket, prefix, max_keys).await?;
    let key_count = objects.len();
    let result = ListBucketResult {
        name: bucket.to_owned(),
        prefix: prefix.to_owned(),
        max_keys,
        key_count,
        is_truncated: false,
        contents: objects,
    };
    let resp = ResponseBuilder::new(StatusCode::OK)
        .xml_body(&result)
        .change_context(HandlerError::Internal)?;
    Ok(resp.map_body(BoxBody::new))
}

async fn handle_put_object<S: SocketMethods>(
    req: IncomingRequest<IncomingBody<S>>,
    store: &ObjectStore,
) -> Result<OutgoingResponse<BoxBody<S>>, Report<HandlerError>> {
    let path = req.uri().path().to_owned();
    let content_length: Option<u64> = req
        .headers()
        .get("content-length")
        .and_then(|v| std::str::from_utf8(v).ok())
        .and_then(|s| s.parse().ok());
    let content_type: Option<Vec<u8>> = req.headers().get("content-type").map(|v| v.to_vec());

    let (bucket, key) =
        parse_bucket_key(&path).ok_or_else(|| Report::new(HandlerError::BadRequest))?;
    let body = req.into_body();
    let etag = store
        .put_object(bucket, key, content_length, content_type.as_deref(), body)
        .await?;

    let etag_header = format!("\"{etag}\"");
    let mut builder = ResponseBuilder::new(StatusCode::OK);
    builder.header("etag", etag_header.as_bytes());
    Ok(builder.body(BoxBody::new(Empty)))
}

async fn handle_get_object<S: SocketMethods>(
    req: IncomingRequest<IncomingBody<S>>,
    store: &ObjectStore,
) -> Result<OutgoingResponse<BoxBody<S>>, Report<HandlerError>> {
    let path = req.uri().path().to_owned();
    let info = store.lookup_object(&path).await?;

    let meta = info.meta();
    let content_type = meta
        .as_ref()
        .map(|m| m.content_type)
        .unwrap_or("application/octet-stream");
    let etag = meta.as_ref().map(|m| m.etag);

    let range = req
        .headers()
        .get("range")
        .and_then(|v| std::str::from_utf8(v).ok())
        .and_then(|s| parse_range(s, info.size));

    let mut builder;
    let (offset, len) = if let Some((start, length)) = range {
        builder = ResponseBuilder::new(StatusCode::PARTIAL_CONTENT);
        let end = start + length - 1;
        let range_val = format!("bytes {start}-{end}/{}", info.size);
        builder.header("content-range", range_val.as_bytes());
        (start, length)
    } else {
        builder = ResponseBuilder::new(StatusCode::OK);
        (0, info.size)
    };

    builder.header("content-type", content_type.as_bytes());
    builder.header("last-modified", fmt_http_date(info.mtime).as_bytes());
    if let Some(etag) = etag {
        let val = format!("\"{etag}\"");
        builder.header("etag", val.as_bytes());
    }

    let body = FileSend::new(CloseGuard::new(info.file), offset, len);
    Ok(builder.body(BoxBody::new(body)))
}

async fn handle_head_object<S: SocketMethods>(
    req: IncomingRequest<IncomingBody<S>>,
    store: &ObjectStore,
) -> Result<OutgoingResponse<BoxBody<S>>, Report<HandlerError>> {
    let path = req.uri().path().to_owned();
    let info = store.lookup_object(&path).await?;
    let ObjectInfo {
        file,
        size,
        mtime,
        sidecar,
    } = info;
    let _ = Box::pin(file.close()).detach();

    let meta = sidecar
        .as_ref()
        .and_then(|buf| postcard::from_bytes::<ObjectMeta<'_>>(buf.as_ref()).ok());
    let content_type = meta
        .as_ref()
        .map(|m| m.content_type)
        .unwrap_or("application/octet-stream");
    let etag = meta.as_ref().map(|m| m.etag);

    let mut builder = ResponseBuilder::new(StatusCode::OK);
    builder.header("content-type", content_type.as_bytes());
    builder.header("content-length", size.to_string().as_bytes());
    builder.header("last-modified", fmt_http_date(mtime).as_bytes());
    if let Some(etag) = etag {
        let val = format!("\"{etag}\"");
        builder.header("etag", val.as_bytes());
    }
    Ok(builder.body(BoxBody::new(Empty)))
}

async fn handle_delete_object<S: SocketMethods>(
    req: IncomingRequest<IncomingBody<S>>,
    store: &ObjectStore,
) -> Result<OutgoingResponse<BoxBody<S>>, Report<HandlerError>> {
    let path = req.uri().path().to_owned();
    let (bucket, key) =
        parse_bucket_key(&path).ok_or_else(|| Report::new(HandlerError::BadRequest))?;
    store.delete_object(bucket, key).await?;
    Ok(ResponseBuilder::new(StatusCode::NO_CONTENT).body(BoxBody::new(Empty)))
}

/// Handles `POST /bucket?delete` — multi-object delete (DeleteObjects API).
async fn handle_delete_objects<S: SocketMethods>(
    req: IncomingRequest<IncomingBody<S>>,
    store: &ObjectStore,
) -> Result<OutgoingResponse<BoxBody<S>>, Report<HandlerError>> {
    let uri: String = (*req.uri()).to_owned();
    let path_part = uri.split('?').next().unwrap_or(&uri);
    let bucket = path_part.trim_matches('/');

    #[derive(Deserialize)]
    #[serde(rename = "Delete")]
    struct DeleteRequest {
        #[serde(rename = "Object", default)]
        objects: Vec<DeleteObjectEntry>,
    }
    #[derive(Deserialize)]
    struct DeleteObjectEntry {
        #[serde(rename = "Key")]
        key: String,
    }

    let parsed: DeleteRequest = req.xml().await.change_context(HandlerError::BadRequest)?;

    // Delete each object
    let mut deleted = Vec::new();
    for obj in &parsed.objects {
        store.delete_object(bucket, &obj.key).await?;
        deleted.push(DeletedObject {
            key: obj.key.clone(),
        });
    }

    #[derive(Serialize)]
    #[serde(rename = "DeleteResult")]
    struct DeleteResult {
        #[serde(rename = "Deleted")]
        deleted: Vec<DeletedObject>,
    }
    #[derive(Serialize)]
    struct DeletedObject {
        #[serde(rename = "Key")]
        key: String,
    }

    let result = DeleteResult { deleted };
    let resp = ResponseBuilder::new(StatusCode::OK)
        .xml_body(&result)
        .change_context(HandlerError::Internal)?;
    Ok(resp.map_body(BoxBody::new))
}

async fn not_found(
    _req: IncomingRequest<()>,
) -> Result<OutgoingResponse<Full<UsingBuf<&'static [u8]>>>, Infallible> {
    Ok(ResponseBuilder::new(StatusCode::NOT_FOUND).body(Full::from(b"Not Found".as_slice())))
}

/// Extracts (bucket, key) from a path like `/bucket/path/to/key`.
fn parse_bucket_key(path: &str) -> Option<(&str, &str)> {
    let trimmed = path.strip_prefix('/')?;
    let slash = trimmed.find('/')?;
    let bucket = &trimmed[..slash];
    let key = &trimmed[slash + 1..];
    if bucket.is_empty() || key.is_empty() {
        return None;
    }
    Some((bucket, key))
}

/// Parses an HTTP Range header value, returning `(offset, length)`.
///
/// Supports: `bytes=start-end`, `bytes=start-`, `bytes=-suffix`.
fn parse_range(header: &str, file_size: u64) -> Option<(u64, u64)> {
    let spec = header.strip_prefix("bytes=")?;
    if let Some(suffix) = spec.strip_prefix('-') {
        let n: u64 = suffix.parse().ok()?;
        if n == 0 || n > file_size {
            return None;
        }
        Some((file_size - n, n))
    } else if let Some(start_str) = spec.strip_suffix('-') {
        let start: u64 = start_str.parse().ok()?;
        if start >= file_size {
            return None;
        }
        Some((start, file_size - start))
    } else {
        let (start_str, end_str) = spec.split_once('-')?;
        let start: u64 = start_str.parse().ok()?;
        let end: u64 = end_str.parse().ok()?;
        if start > end || start >= file_size {
            return None;
        }
        let end = end.min(file_size - 1);
        Some((start, end - start + 1))
    }
}

/// Extracts a query parameter value from a query string.
fn extract_query_param<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    query.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=')?;
        (k == key).then_some(v)
    })
}

/// Sorts query parameters by name for SigV4 canonical query string.
fn canonicalize_query(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }
    let mut pairs: Vec<&str> = raw.split('&').collect();
    pairs.sort_unstable();
    pairs.join("&")
}

/// Generates a synthetic 32-character hex ETag without re-reading the file.
///
/// Encodes the file size (upper 64 bits) and a nanosecond timestamp (lower 64
/// bits) to produce a globally unique, fixed-width string that matches the
/// 32-hex-char format clients expect from S3 (same length as an MD5 digest).
fn synthetic_etag(size: u64) -> String {
    #[allow(clippy::cast_possible_truncation)]
    // Truncation after ~584 years is acceptable for a synthetic etag timestamp.
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    format!("{size:016x}{nanos:016x}")
}

type HmacSha256 = Hmac<Sha256>;

/// S3 credentials for signature verification.
#[derive(Clone)]
struct AuthConfig {
    access_key: String,
    secret_key: String,
}

/// Verifies an AWS Signature V4 Authorization header.
///
/// Returns `Ok(())` if auth is valid, or `Err(response)` with a 403 status.
fn verify_signature<S: SocketMethods>(
    req: &IncomingRequest<IncomingBody<S>>,
    auth: &AuthConfig,
) -> Result<(), OutgoingResponse<BoxBody<S>>> {
    let auth_header = req
        .headers()
        .get("authorization")
        .and_then(|v| std::str::from_utf8(v).ok())
        .ok_or_else(|| forbidden("missing Authorization header"))?;

    let auth_header = auth_header
        .strip_prefix("AWS4-HMAC-SHA256 ")
        .ok_or_else(|| forbidden("unsupported auth scheme"))?;

    let mut credential = "";
    let mut signed_headers_str = "";
    let mut provided_signature = "";
    for part in auth_header.split(',') {
        let part = part.trim();
        if let Some(val) = part.strip_prefix("Credential=") {
            credential = val;
        } else if let Some(val) = part.strip_prefix("SignedHeaders=") {
            signed_headers_str = val;
        } else if let Some(val) = part.strip_prefix("Signature=") {
            provided_signature = val;
        }
    }

    let cred_parts: Vec<&str> = credential.split('/').collect();
    if cred_parts.len() < 5 || cred_parts[0] != auth.access_key {
        return Err(forbidden("invalid access key"));
    }
    let date_stamp = cred_parts[1];
    let region = cred_parts[2];
    let service = cred_parts[3];

    let amz_date = req
        .headers()
        .get("x-amz-date")
        .and_then(|v| std::str::from_utf8(v).ok())
        .ok_or_else(|| forbidden("missing x-amz-date"))?;

    let payload_hash = req
        .headers()
        .get("x-amz-content-sha256")
        .and_then(|v| std::str::from_utf8(v).ok())
        .unwrap_or("UNSIGNED-PAYLOAD");

    let method = req.method().as_str();
    let uri = req.uri();
    let path = uri.path();
    let canonical_uri = if path.is_empty() { "/" } else { path };

    // Canonical query string: parameters sorted by name, URI-encoded.
    let raw_query = (*uri).split_once('?').map(|(_, q)| q).unwrap_or("");
    let canonical_query = canonicalize_query(raw_query);

    let signed_headers: Vec<&str> = signed_headers_str.split(';').collect();
    let mut canonical_headers = String::new();
    for name in &signed_headers {
        if let Some(val) = req.headers().get(name) {
            canonical_headers.push_str(name);
            canonical_headers.push(':');
            canonical_headers.push_str(std::str::from_utf8(val).unwrap_or("").trim());
            canonical_headers.push('\n');
        }
    }

    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers_str}\n{payload_hash}"
    );

    let scope = format!("{date_stamp}/{region}/{service}/aws4_request");
    let canonical_hash = hex_sha256(canonical_request.as_bytes());
    let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{canonical_hash}");

    let date_key = hmac_sha256(
        format!("AWS4{}", auth.secret_key).as_bytes(),
        date_stamp.as_bytes(),
    );
    let region_key = hmac_sha256(&date_key, region.as_bytes());
    let service_key = hmac_sha256(&region_key, service.as_bytes());
    let signing_key = hmac_sha256(&service_key, b"aws4_request");

    let expected = hex::encode(hmac_sha256(&signing_key, string_to_sign.as_bytes()));

    if expected != provided_signature {
        return Err(forbidden("signature mismatch"));
    }
    Ok(())
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn hex_sha256(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

fn forbidden<S: SocketMethods>(message: &'static str) -> OutgoingResponse<BoxBody<S>> {
    let error_body = S3Error {
        code: "SignatureDoesNotMatch",
        message,
    };
    match ResponseBuilder::new(StatusCode::FORBIDDEN).xml_body(&error_body) {
        Ok(resp) => resp.map_body(BoxBody::new),
        Err(_) => ResponseBuilder::new(StatusCode::FORBIDDEN).body(BoxBody::new(Empty)),
    }
}

/// Wraps a router with optional SigV4 authentication.
fn auth_service<S, F>(
    router: Rc<Router<S, F>>,
    auth: Rc<Option<AuthConfig>>,
) -> impl Service<
    IncomingRequest<IncomingBody<S>>,
    Response = OutgoingResponse<BoxBody<S>>,
    Error = Infallible,
>
where
    S: SocketMethods + 'static,
    F: Service<
            IncomingRequest<()>,
            Response = OutgoingResponse<Full<UsingBuf<&'static [u8]>>>,
            Error = Infallible,
        > + 'static,
{
    service_fn(move |req: IncomingRequest<IncomingBody<S>>| {
        let router = router.clone();
        let auth = auth.clone();
        async move {
            if let Some(ref config) = *auth
                && let Err(resp) = verify_signature(&req, config)
            {
                return Ok(resp);
            }
            let fut = Service::call(&*router, req).await?;
            fut.await
        }
    })
}

/// Wraps a fallible handler service with error-to-response mapping.
fn catch_errors<S: SocketMethods + 'static, Svc>(
    svc: Svc,
) -> CatchErrorsService<Svc, impl Fn(Report<HandlerError>) -> OutgoingResponse<BoxBody<S>>> {
    CatchErrorsLayer::new(map_handler_error).layer(svc)
}

/// Builds the S3 API router.
#[allow(clippy::type_complexity)]
fn build_router<S: SocketMethods + 'static>(
    store: Rc<ObjectStore>,
) -> Rc<
    Router<
        S,
        impl Service<
            IncomingRequest<()>,
            Response = OutgoingResponse<Full<UsingBuf<&'static [u8]>>>,
            Error = Infallible,
        >,
    >,
> {
    let (s1, s2, s3, s4, s5, s6, s7, s8, s9) = (
        Rc::clone(&store),
        Rc::clone(&store),
        Rc::clone(&store),
        Rc::clone(&store),
        Rc::clone(&store),
        Rc::clone(&store),
        Rc::clone(&store),
        Rc::clone(&store),
        store,
    );
    Rc::new(
        Router::default()
            .route(
                Method::Get,
                "/",
                catch_errors(service_fn(move |req| {
                    let s = Rc::clone(&s1);
                    async move { handle_list_buckets(req, &s).await }
                })),
            )
            .route(
                Method::Put,
                "/([^/]+)/?",
                catch_errors(service_fn(move |req| {
                    let s = Rc::clone(&s2);
                    async move { handle_create_bucket(req, &s).await }
                })),
            )
            .route(
                Method::Post,
                "/([^/]+)/?",
                catch_errors(service_fn(move |req| {
                    let s = Rc::clone(&s3);
                    async move { handle_delete_objects(req, &s).await }
                })),
            )
            .route(
                Method::Head,
                "/([^/]+)/?",
                catch_errors(service_fn(move |req| {
                    let s = Rc::clone(&s4);
                    async move { handle_head_bucket(req, &s).await }
                })),
            )
            .route(
                Method::Get,
                "/([^/]+)/?",
                catch_errors(service_fn(move |req| {
                    let s = Rc::clone(&s5);
                    async move { handle_list_objects(req, &s).await }
                })),
            )
            .route(
                Method::Put,
                "/([^/]+)/(.+)",
                catch_errors(service_fn(move |req| {
                    let s = Rc::clone(&s6);
                    async move { handle_put_object(req, &s).await }
                })),
            )
            .route(
                Method::Get,
                "/([^/]+)/(.+)",
                catch_errors(service_fn(move |req| {
                    let s = Rc::clone(&s7);
                    async move { handle_get_object(req, &s).await }
                })),
            )
            .route(
                Method::Head,
                "/([^/]+)/(.+)",
                catch_errors(service_fn(move |req| {
                    let s = Rc::clone(&s8);
                    async move { handle_head_object(req, &s).await }
                })),
            )
            .route(
                Method::Delete,
                "/([^/]+)/(.+)",
                catch_errors(service_fn(move |req| {
                    let s = Rc::clone(&s9);
                    async move { handle_delete_object(req, &s).await }
                })),
            )
            .fallback(service_fn(not_found)),
    )
}

#[rivio::pool(before_pool = before)]
async fn main(_thread_id: usize, (args, tls_config): (Args, TlsConfig)) {
    let drain_timeout = Duration::from_secs(30);
    #[cfg(kernel_6_1)]
    let multishot = args.multishot;
    let store = Rc::new(ObjectStore::new(
        args.data_dir,
        args.serve_dio,
        args.receive_dio,
    ));
    let auth_config: Rc<Option<AuthConfig>> = Rc::new(args.access_key.zip(args.secret_key).map(
        |(access_key, secret_key)| AuthConfig {
            access_key,
            secret_key,
        },
    ));
    let listener = rivio::net::TcpListenerBuilder::new()
        .reuseport(true)
        .bind((args.listen, args.port))
        .await
        .expect("failed to bind listener");

    let h1_config = Http1Config::default();
    let h2_config = Http2Config::default();

    let shutdown = Rc::new(Latch::new());
    let trigger = Rc::clone(&shutdown);
    rivio::spawn(async move {
        let _ = rivio::signal::shutdown().await;
        trigger.trigger();
    })
    .detach();

    if let Some(tls_config) = tls_config {
        let shutdown_for_serve = Rc::clone(&shutdown);
        let router = build_router(Rc::clone(&store));
        let auth = Rc::clone(&auth_config);
        let accept_service = service_fn(move |ctx: AcceptContext<_>| {
            let h1_config = h1_config.clone();
            let h2_config = h2_config.clone();
            let tls_config = tls_config.clone();
            let router = router.clone();
            let auth = auth.clone();
            let shutdown_fut = shutdown.clone().triggered_owned();
            async move {
                let tls_stream = match rivio_ktls::TlsStream::accept(
                    ctx.socket,
                    tls_config,
                    rivio::memory::io::IoRequirements::default(),
                )
                .await
                {
                    Ok(s) => s,
                    Err(e) => {
                        tracing::error!("TLS handshake failed: {e}");
                        return Ok(());
                    }
                };
                let socket = CloseGuard::new(tls_stream);
                let alpn = socket.alpn_protocol().map(<[u8]>::to_vec);
                let svc = auth_service(router, auth);
                match alpn.as_deref() {
                    Some(b"h2") => {
                        #[cfg(kernel_6_1)]
                        if multishot {
                            let group = rivio::executor::Executor::current()
                                .expect("executor must be running")
                                .provided_buffer_groups_mut()
                                .alloc_group(512 * 16 * 1024, 16 * 1024);
                            serve_http2_multishot(
                                socket,
                                h2_config,
                                svc,
                                shutdown_fut,
                                Some(Duration::from_secs(30)),
                                group,
                            )
                            .await;
                            return Ok(());
                        }
                        serve_http2(
                            socket,
                            h2_config,
                            svc,
                            shutdown_fut,
                            Some(Duration::from_secs(30)),
                        )
                        .await;
                    }
                    Some(b"http/1.1") | None => {
                        #[cfg(kernel_6_1)]
                        if multishot {
                            let group = rivio::executor::Executor::current()
                                .expect("executor must be running")
                                .provided_buffer_groups_mut()
                                .alloc_group(512 * 16 * 1024, 16 * 1024);
                            serve_http1_multishot(socket, h1_config, svc, group).await;
                            return Ok(());
                        }
                        serve_http1(socket, h1_config, svc).await;
                    }
                    Some(other) => {
                        tracing::warn!(
                            alpn = %String::from_utf8_lossy(other),
                            "No enabled protocol matched negotiated ALPN, closing"
                        );
                    }
                }
                Ok::<(), Infallible>(())
            }
        });

        serve(
            listener,
            limit_concurrency(accept_service, args.max_connections),
            shutdown_for_serve.triggered(),
            ServerConfig {
                drain_timeout: Some(drain_timeout),
            },
        )
        .await;
        return;
    }

    // Plaintext path
    let shutdown_for_serve = Rc::clone(&shutdown);
    let router = build_router(store);
    let auth = auth_config;
    let accept_service = service_fn(move |ctx: AcceptContext<_>| {
        let h1_config = h1_config.clone();
        let router = router.clone();
        let auth = auth.clone();
        async move {
            let socket = CloseGuard::new(ctx.socket);
            let svc = auth_service(router, auth);
            #[cfg(kernel_6_1)]
            if multishot {
                let group = rivio::executor::Executor::current()
                    .expect("executor must be running")
                    .provided_buffer_groups_mut()
                    .alloc_group(512 * 16 * 1024, 16 * 1024);
                serve_http1_multishot(socket, h1_config, svc, group).await;
                return Ok(());
            }
            serve_http1(socket, h1_config, svc).await;
            Ok::<(), Infallible>(())
        }
    });

    serve(
        listener,
        limit_concurrency(accept_service, args.max_connections),
        shutdown_for_serve.triggered(),
        ServerConfig {
            drain_timeout: Some(drain_timeout),
        },
    )
    .await;
}

fn limit_concurrency<S>(service: S, max_connections: Option<usize>) -> ConcurrencyLimitService<S> {
    let limit = max_connections.unwrap_or(usize::MAX);
    ConcurrencyLimitLayer::new(limit).layer(service)
}

fn load_tls_config(args: &Args) -> Option<Arc<rivio_ktls::rustls::ServerConfig>> {
    let (cert_path, key_path) = match (&args.cert, &args.key) {
        (Some(c), Some(k)) => (c, k),
        (None, None) => return None,
        _ => {
            eprintln!("error: both --cert and --key are required for TLS");
            std::process::exit(1);
        }
    };

    let cert_pem = std::fs::read(cert_path).expect("failed to read certificate file");
    let key_pem = std::fs::read(key_path).expect("failed to read key file");

    let certs: Vec<_> = rustls_pemfile::certs(&mut &cert_pem[..])
        .map(|r| r.expect("invalid certificate PEM"))
        .collect();
    let key = rustls_pemfile::private_key(&mut &key_pem[..])
        .expect("failed to parse key PEM")
        .expect("no private key found in PEM file");

    let mut config = rivio_ktls::rustls::ServerConfig::builder_with_provider(
        rivio_ktls::global_crypto_provider(),
    )
    .with_safe_default_protocol_versions()
    .expect("no safe default protocol versions available")
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .expect("invalid certificate/key");
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    config.enable_secret_extraction = true;

    Some(Arc::new(config))
}
