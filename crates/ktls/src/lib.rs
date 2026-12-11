//! Asynchronous TLS library based on [`rustls`] and [`rivio`].
//!
//! This crate provides a [`TlsStream`] that wraps any [`rivio`] socket,
//! performs a TLS handshake, and then offloads all symmetric-cipher work to the
//! Linux kernel via **kTLS** (`TCP_ULP` + `setsockopt(SOL_TLS, TLS_TX/TLS_RX)`).
//! After the handshake the kernel transparently encrypts and decrypts every
//! byte written to or read from the socket, so the application never touches
//! raw ciphertext.
//!
//! # Usage
//!
//! ```no_run
//! use std::sync::Arc;
//!
//! use rivio::memory::io::IoRequirements;
//! use rivio::net::TcpStream;
//! use rivio_ktls::prelude::*;
//!
//! # async fn example(socket: TcpStream) -> Result<(), Box<dyn std::error::Error>> {
//! let mut client_config = ClientConfig::builder()
//!     .with_root_certificates(RootCertStore::empty())
//!     .with_no_client_auth();
//! client_config.enable_secret_extraction = true;
//! let config = Arc::new(client_config);
//!
//! let domain = ServerName::try_from("example.com")?.to_owned();
//! let alpn = vec![b"h2".to_vec()];
//!
//! let tls = TlsStream::handshake(
//!     socket,
//!     domain,
//!     config,
//!     alpn,
//!     IoRequirements::default(),
//! )
//! .await?;
//!
//! println!("ALPN: {:?}", tls.alpn_protocol());
//! # Ok(())
//! # }
//! ```
//!
//! # kTLS requirements
//!
//! kTLS support requires a Linux kernel built with `CONFIG_TLS=y` or
//! `CONFIG_TLS=m` and a TLS cipher suite that the kernel understands.
//! The currently supported cipher suites are:
//!
//! - `TLS_AES_256_GCM_SHA384` (TLS 1.3)
//! - `TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384` (TLS 1.2)
//! - `TLS_AES_128_GCM_SHA256` / `TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256`
//!   (mapped to the 256-bit kernel cipher; see [`crypto`] module)
//! - `TLS_CHACHA20_POLY1305_SHA256` / `TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256`
//!
//! # Feature flags
//!
//! The feature flags mirror those of the `rustls` crate:
//!
//! | Feature | Default | Description |
//! |---------|---------|-------------|
//! | `aws_lc_rs` | yes | Use `aws-lc-rs` as the cryptographic backend |
//! | `ring` | no | Use `ring` as the cryptographic backend instead |

#![warn(clippy::pedantic, clippy::undocumented_unsafe_blocks)]
#![allow(clippy::must_use_candidate, clippy::missing_transmute_annotations)]

use std::{
    cell::Cell,
    fmt::{self, Debug},
    future::Future,
    os::fd::{AsRawFd, RawFd},
    pin::Pin,
    slice,
    sync::Arc,
    task::{Context, Poll},
};

use error_stack::{Report, ResultExt};
use futures_util::future::FusedFuture;
use pin_project::pin_project;
use rivio::{
    close_guard::SilentClose,
    executor::Executor,
    memory::io::{IoBuffer, IoRequirements},
    net::socket::SocketMethods,
    op_chain::{ChainableOps, OpPtrs},
    recoverable::RecoverableFuture,
    uring::{
        AsSocketAddr, NoSocketAddr, OpKey,
        op::{
            AcceptFlags, ControlMessageOwned, IntoRecvKind, IntoRecvMsgKind, IntoSendKind,
            IntoSendMsgKind, RecvFlags, RecvKind, RecvMsgFlags, RecvMsgKind, RecvMsgResult,
            RecvMsgSpec, SendFlags, SendKind, SendMsgFlags, SendMsgKind, SocketOpt, SocketOptLevel,
            SocketOptValue, TlsGetRecordType, UsingBufMutIovec, using_buf_mut,
        },
        prelude::Cursor,
        utils::MutCell,
    },
};
use rustls::{
    ClientConfig, ServerConfig, client::ClientConnectionData, crypto::CryptoProvider,
    kernel::KernelConnection, pki_types::ServerName, server::ServerConnectionData,
};

#[cfg(kernel_6_0)]
use rivio::uring::op::{IntoSendZcKind, SendZcKind};
#[cfg(kernel_6_1)]
use rivio::uring::op::{ProvidedBufferSource, RecvMsgMultishotModifier, UsingGroup};

pub use rustls;

/// Commonly used types and functions for easy importing.
pub mod prelude {
    pub use crate::rustls::{ClientConfig, RootCertStore, pki_types::ServerName};
    pub use crate::{Error, TlsStream};
}

pub mod crypto;
mod handshake;
#[cfg(kernel_6_1)]
pub(crate) mod recv_many;

#[cfg(all(feature = "aws_lc_rs", feature = "ring"))]
compile_error!("either `aws_lc_rc` or `ring` should be enabled, not both");

/// Install or get a default process-wide crypto provider.
///
/// The implementation depends on the crate features.
pub fn global_crypto_provider() -> Arc<CryptoProvider> {
    static PROVIDER: std::sync::LazyLock<Arc<CryptoProvider>> = std::sync::LazyLock::new(|| {
        #[cfg(feature = "aws_lc_rs")]
        {
            Arc::new(rustls::crypto::aws_lc_rs::default_provider())
        }
        #[cfg(feature = "ring")]
        #[allow(deprecated)]
        {
            Arc::new(rustls::crypto::ring::default_provider())
        }
        #[cfg(not(any(feature = "aws_lc_rs", feature = "ring")))]
        panic!("`global_crypto_provider` cannot determine default provider")
    });
    PROVIDER.clone()
}

/// Minimum control message buffer size for receiving `TLS_GET_RECORD_TYPE`
/// ancillary data from kTLS.
///
/// kTLS delivers exactly one cmsg per record: `SOL_TLS` / `TLS_GET_RECORD_TYPE`
/// with a 1-byte payload (the record type). The required space is
/// `CMSG_SPACE(1)` = `CMSG_ALIGN(sizeof(cmsghdr)) + CMSG_ALIGN(1)` = 24 bytes
/// on `x86_64`.
///
/// This constant is also used as the minimum `control_len` enforced by
/// [`TlsStream::recvmsg_many`] to guarantee control messages are always
/// deliverable in multishot mode.
#[allow(clippy::cast_possible_truncation)] // CMSG_SPACE(1) is always tiny
pub const CMSG_BUFFER_SIZE: u32 = {
    // CMSG_ALIGN rounds up to the alignment of size_t (std::mem::align_of::<usize>()).
    const ALIGN: usize = std::mem::align_of::<usize>();
    const fn cmsg_align(len: usize) -> usize {
        (len + ALIGN - 1) & !(ALIGN - 1)
    }
    // cmsghdr on Linux: { size_t cmsg_len; int cmsg_level; int cmsg_type; }
    // = size_of::<usize>() + size_of::<i32>() + size_of::<i32>()
    const CMSGHDR_SIZE: usize =
        std::mem::size_of::<usize>() + std::mem::size_of::<i32>() + std::mem::size_of::<i32>();
    // CMSG_SPACE(data_len) = CMSG_ALIGN(CMSGHDR_SIZE) + CMSG_ALIGN(data_len)
    (cmsg_align(CMSGHDR_SIZE) + cmsg_align(1)) as u32
};

/// Buffer size for draining kTLS control messages via `recvmsg`.
///
/// Control messages (alerts, session tickets) are small; 16 KiB is more than
/// enough for any single TLS record delivered as a control message.
const DRAIN_BUFFER_SIZE: usize = 16 * 1024;

/// Errors that can occur within this crate.
///
/// All fallible public functions return an [`error_stack::Report`] parameterised
/// on this type.  Callers can inspect the current context with
/// [`error_stack::Report::current_context`].
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The provided [`rustls::ClientConfig`] was rejected by rustls (e.g.
    /// `max_fragment_size` is too large, or ALPN negotiation is impossible).
    #[error("invalid configuration")]
    InvalidConfiguration,
    /// A rustls error occurred during the handshake or post-handshake record
    /// processing.
    #[error("a TLS error occurred")]
    Tls,
    /// The handshake completed but rustls did not report a negotiated cipher
    /// suite.  This should not happen with a compliant TLS implementation.
    #[error("no cipher suite was negotiated during the TLS handshake")]
    NoNegotiatedCipherSuite,
    /// The negotiated cipher suite is not supported by the Linux kTLS
    /// implementation.  Only AES-GCM-256 and ChaCha20-Poly1305 are currently
    /// supported.
    #[error("cipher suite is not supported for kTLS")]
    UnsupportedCipherSuite(rustls::SupportedCipherSuite),
    /// rustls could not export the session keys.
    ///
    /// This typically means [`rustls::ClientConfig::enable_secret_extraction`]
    /// was not set to `true` before the handshake.
    #[error(
        "failed to extract secrets - forgot to set `ClientConfig.enable_secret_extraction` to true?"
    )]
    SecretsNotAvailable,
    /// An OS-level I/O error occurred (e.g. `setsockopt` failed or the
    /// underlying socket returned an error).
    #[error("an I/O error occurred")]
    IO,
}

type Result<T> = std::result::Result<T, Report<Error>>;

/// TLS wrapper around a [`rivio::net::socket::Socket`] or socket-like object.
///
/// `TlsStream` performs a full TLS 1.2 or 1.3 handshake via
/// [`TlsStream::handshake`], then enables kTLS on the underlying socket file
/// descriptor so that all subsequent reads and writes are encrypted and
/// decrypted by the Linux kernel.
///
/// After the handshake, `TlsStream` implements [`SocketMethods`] itself so it
/// can be used directly with higher-level protocols (e.g. HTTP/1.1 framing)
/// without any additional adapters.
///
/// # kTLS control messages
///
/// After kTLS is enabled the kernel may deliver TLS control messages alongside
/// application data.  `TlsStream` handles the following record types
/// transparently in its [`recv`](SocketMethods::recv) implementation:
///
/// - **Alert** — a `close_notify` or fatal alert closes the stream.
/// - **Handshake/`NewSessionTicket`** — forwarded to the rustls connection so
///   that session resumption works correctly.
/// - **`ApplicationData`** — passed through to the caller as normal data.
///
/// When kTLS delivers a control message, the kernel fails a plain `recv` with
/// `EIO`.  The `recv` implementation detects this, drains the control message
/// via `recvmsg`, processes it, and retries the recv transparently.
pub struct TlsStream<S: SocketMethods, D> {
    socket: S,
    connection: MutCell<KernelConnection<D>>,
    alpn_protocol: Option<Box<[u8]>>,
    closed: Cell<bool>,
}

impl<S: SocketMethods + Debug> TlsStream<S, ClientConnectionData> {
    /// Performs the TLS handshake and returns a ready-to-use [`TlsStream`].
    ///
    /// The steps are:
    /// 1. Run the TLS handshake over `socket` using the unbuffered rustls API.
    /// 2. Extract the session traffic secrets.
    /// 3. Call `setsockopt(SOL_TCP, TCP_ULP, "tls")` to enable the kTLS ULP.
    /// 4. Call `setsockopt(SOL_TLS, TLS_TX, …)` and `setsockopt(SOL_TLS,
    ///    TLS_RX, …)` to install the TX and RX cipher keys.
    ///
    /// After this method returns, all data sent through the write half is
    /// encrypted by the kernel before being put on the wire, and all data
    /// received through the read half has already been decrypted by the kernel.
    ///
    /// # Arguments
    ///
    /// - `socket` — the connected TCP socket to wrap.  It must not have any
    ///   pending reads or writes.
    /// - `domain` — the server name used for SNI and certificate verification.
    /// - `client_config` — rustls client configuration.
    ///   [`rustls::ClientConfig::enable_secret_extraction`] **must** be set to
    ///   `true`, otherwise [`Error::SecretsNotAvailable`] is returned.
    /// - `alpn_protocols` — ALPN protocol identifiers offered to the server,
    ///   in preference order (e.g. `[b"h2", b"http/1.1"]`).  Pass an empty
    ///   `Vec` to omit ALPN.
    /// - `recv_requirements` — memory requirements for the receive buffers
    ///   allocated during and after the handshake.
    ///
    /// # Errors
    ///
    /// Returns an [`error_stack::Report<Error>`] whose context is:
    ///
    /// - [`Error::InvalidConfiguration`] — the `client_config` was rejected by
    ///   rustls.
    /// - [`Error::Tls`] — a TLS protocol error occurred during the handshake.
    /// - [`Error::NoNegotiatedCipherSuite`] — the handshake completed but
    ///   rustls did not report a cipher suite.
    /// - [`Error::UnsupportedCipherSuite`] — the negotiated cipher suite is not
    ///   supported by kTLS.
    /// - [`Error::SecretsNotAvailable`] — secret extraction failed (most likely
    ///   because `enable_secret_extraction` is `false`).
    /// - [`Error::IO`] — `setsockopt` failed (e.g. kTLS kernel module not
    ///   loaded).
    #[inline]
    pub async fn handshake(
        socket: S,
        domain: ServerName<'static>,
        client_config: Arc<ClientConfig>,
        alpn_protocols: Vec<Vec<u8>>,
        recv_requirements: IoRequirements,
    ) -> Result<Self> {
        let connection = handshake::handshake(
            &socket,
            domain,
            client_config,
            alpn_protocols,
            recv_requirements,
        )?
        .await?;

        let alpn_protocol = connection
            .alpn_protocol()
            .map(|slice| slice.to_owned().into_boxed_slice());

        let cipher_suite = connection
            .negotiated_cipher_suite()
            .ok_or(Error::NoNegotiatedCipherSuite)?;
        let (secrets, connection) = connection
            .dangerous_into_kernel_connection()
            .change_context(Error::SecretsNotAvailable)?;

        let tx_crypto = crypto::CryptoInfo::try_from((cipher_suite, secrets.tx))?;
        let rx_crypto = crypto::CryptoInfo::try_from((cipher_suite, secrets.rx))?;

        socket
            .set_socket_opt(SocketOptLevel::Tcp, SocketOpt::TcpUlp, b"tls")
            .await
            .change_context(Error::IO)
            .attach("failed to enable kTLS ULP")?;
        socket
            .set_socket_opt(SocketOptLevel::Tls, SocketOpt::TlsTx, tx_crypto)
            .await
            .change_context(Error::IO)
            .attach("failed to install TX crypto keys")?;
        socket
            .set_socket_opt(SocketOptLevel::Tls, SocketOpt::TlsRx, rx_crypto)
            .await
            .change_context(Error::IO)
            .attach("failed to install RX crypto keys")?;

        tracing::debug!(socket = ?socket, alpn = ?alpn_protocol.as_deref(), "Activated kTLS on client connection");
        tracing::debug!(socket = ?socket, cipher_suite = ?cipher_suite, "Client cipher suite for kTLS");

        Ok(Self {
            socket,
            connection: MutCell::new(connection),
            alpn_protocol,
            closed: Cell::new(false),
        })
    }
}

impl<S: SocketMethods + Debug> TlsStream<S, ServerConnectionData> {
    /// Performs the server-side TLS handshake and returns a ready-to-use
    /// [`TlsStream`].
    ///
    /// This is the server-side counterpart of [`TlsStream::handshake`].  ALPN
    /// protocols are configured in the [`ServerConfig`] itself (via
    /// [`ServerConfig::alpn_protocols`]).
    ///
    /// # Arguments
    ///
    /// - `socket` — the connected TCP socket to wrap.
    /// - `server_config` — rustls server configuration.
    ///   [`ServerConfig::enable_secret_extraction`] **must** be set to `true`.
    /// - `recv_requirements` — memory requirements for the receive buffers.
    ///
    /// # Errors
    ///
    /// Returns an [`error_stack::Report<Error>`] on failure.  See
    /// [`TlsStream::handshake`] for the full list of possible error contexts.
    #[inline]
    pub async fn accept(
        socket: S,
        server_config: Arc<ServerConfig>,
        recv_requirements: IoRequirements,
    ) -> Result<Self> {
        let connection =
            handshake::accept_handshake(&socket, server_config, recv_requirements)?.await?;

        let alpn_protocol = connection
            .alpn_protocol()
            .map(|slice| slice.to_owned().into_boxed_slice());

        let cipher_suite = connection
            .negotiated_cipher_suite()
            .ok_or(Error::NoNegotiatedCipherSuite)?;
        let (secrets, connection) = connection
            .dangerous_into_kernel_connection()
            .change_context(Error::SecretsNotAvailable)?;

        let tx_crypto = crypto::CryptoInfo::try_from((cipher_suite, secrets.tx))?;
        let rx_crypto = crypto::CryptoInfo::try_from((cipher_suite, secrets.rx))?;

        socket
            .set_socket_opt(SocketOptLevel::Tcp, SocketOpt::TcpUlp, b"tls")
            .await
            .change_context(Error::IO)
            .attach("failed to enable kTLS ULP")?;
        socket
            .set_socket_opt(SocketOptLevel::Tls, SocketOpt::TlsTx, tx_crypto)
            .await
            .change_context(Error::IO)
            .attach("failed to install TX crypto keys")?;
        socket
            .set_socket_opt(SocketOptLevel::Tls, SocketOpt::TlsRx, rx_crypto)
            .await
            .change_context(Error::IO)
            .attach("failed to install RX crypto keys")?;

        tracing::debug!(socket = ?socket, alpn = ?alpn_protocol.as_deref(), "Activated kTLS on server connection");
        tracing::debug!(socket = ?socket, cipher_suite = ?cipher_suite, "Server cipher suite for kTLS");

        Ok(Self {
            socket,
            connection: MutCell::new(connection),
            alpn_protocol,
            closed: Cell::new(false),
        })
    }
}

impl<S: SocketMethods + Debug, D> Debug for TlsStream<S, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsStream")
            .field("socket", &self.socket)
            .field("alpn_protocol", &self.alpn_protocol)
            .field("closed", &self.closed.get())
            .finish_non_exhaustive()
    }
}

impl<S: SocketMethods + Debug, D> TlsStream<S, D> {
    /// Returns the ALPN protocol that was agreed during the TLS handshake, if
    /// any.
    ///
    /// The returned slice contains the raw bytes of the protocol identifier
    /// (e.g. `b"h2"` for HTTP/2 or `b"http/1.1"` for HTTP/1.1).  Returns
    /// `None` when no ALPN extension was sent or when the server did not
    /// select a protocol.
    #[inline]
    pub fn alpn_protocol(&self) -> Option<&[u8]> {
        self.alpn_protocol.as_deref()
    }

    /// Returns a reference to the underlying socket.
    ///
    /// After the TLS handshake, kTLS is installed on this socket. Direct
    /// operations like [`SocketMethods::send`], [`SocketMethods::recv`],
    /// and splice are transparently encrypted/decrypted by the kernel.
    #[inline]
    pub fn socket(&self) -> &S {
        &self.socket
    }

    /// Returns whether this stream has been closed (due to a TLS alert or
    /// explicit close).
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.closed.get()
    }
}

impl<S: SocketMethods + Debug, D> AsRawFd for TlsStream<S, D> {
    #[inline]
    fn as_raw_fd(&self) -> RawFd {
        self.socket.as_raw_fd()
    }
}

impl<S: SocketMethods + Debug, D> rivio::uring::fd::AsFd for TlsStream<S, D> {
    #[inline]
    fn as_fd(&self) -> rivio::uring::fd::Fd<'_> {
        self.socket.as_fd()
    }
}

/// Trait for handling post-handshake TLS handshake messages delivered via kTLS.
///
/// Client connections must handle `NewSessionTicket` messages to support session
/// resumption.  Server connections do not receive such messages.
///
/// This trait is sealed and cannot be implemented outside this crate.
pub trait HandlePostHandshake: sealed::Sealed {
    #[doc(hidden)]
    fn handle_handshake_message(
        &mut self,
        typ: rustls::HandshakeType,
        payload: &[u8],
    ) -> Result<()>;
}

mod sealed {
    use rustls::{
        client::ClientConnectionData, kernel::KernelConnection, server::ServerConnectionData,
    };

    pub trait Sealed {}
    impl Sealed for KernelConnection<ClientConnectionData> {}
    impl Sealed for KernelConnection<ServerConnectionData> {}
}

impl HandlePostHandshake for KernelConnection<ClientConnectionData> {
    fn handle_handshake_message(
        &mut self,
        typ: rustls::HandshakeType,
        payload: &[u8],
    ) -> Result<()> {
        match typ {
            rustls::HandshakeType::NewSessionTicket => {
                tracing::debug!("Handling post-handshake NewSessionTicket for session resumption");
                self.handle_new_session_ticket(payload)
                    .change_context(Error::Tls)?;
            }
            _ => {
                return Err(Report::new(Error::Tls)
                    .attach(format!("unexpected handshake message type: {typ:?}")));
            }
        }
        Ok(())
    }
}

impl HandlePostHandshake for KernelConnection<ServerConnectionData> {
    fn handle_handshake_message(
        &mut self,
        typ: rustls::HandshakeType,
        _payload: &[u8],
    ) -> Result<()> {
        // Servers do not receive post-handshake messages like NewSessionTicket.
        Err(Report::new(Error::Tls).attach(format!(
            "unexpected handshake message type on server: {typ:?}"
        )))
    }
}

impl<S: SocketMethods + Debug, D> TlsStream<S, D>
where
    KernelConnection<D>: HandlePostHandshake,
{
    /// Processes a single kTLS control message received via `recvmsg`.
    ///
    /// Extracts the record type from the control message and delegates to
    /// [`process_control_record`](Self::process_control_record).
    ///
    /// Sets `self.closed` when a fatal alert or `close_notify` is received.
    /// The caller should retry the recv regardless — the kernel will return 0
    /// bytes (EOF) once the stream is truly closed.
    fn handle_control_message<A: AsSocketAddr, C>(
        &self,
        msg: RecvMsgResult<A, IoBuffer, C>,
    ) -> Result<()> {
        let mut cmsgs = msg.cmsgs().change_context(Error::IO)?;
        let Some(cmsg) = cmsgs.next() else {
            tracing::warn!("Recvmsg returned no control messages");
            return Ok(());
        };
        debug_assert_eq!(cmsgs.next(), None, "unexpected extra control messages");

        let ControlMessageOwned::TlsGetRecordType(record_type) = cmsg else {
            tracing::warn!("Received unknown control message");
            return Ok(());
        };

        let payload = msg.into_buffer();
        self.process_control_record(record_type, payload.as_ref())
    }

    /// Processes a single kTLS control record given its record type and payload.
    ///
    /// Called from both the single-shot [`TlsRecvFuture`] (EIO → recvmsg drain
    /// path) and the multishot [`TlsRecvMsgManyStream`](recv_many::TlsRecvMsgManyStream)
    /// filter.
    ///
    /// Sets `self.closed` when a fatal alert or `close_notify` is received.
    pub(crate) fn process_control_record(
        &self,
        record_type: TlsGetRecordType,
        payload: &[u8],
    ) -> Result<()> {
        match record_type {
            TlsGetRecordType::ChangeCipherSpec => todo!("TlsGetRecordType::ChangeCipherSpec"),
            TlsGetRecordType::Alert => {
                let (level, description) = match *payload {
                    [level] => {
                        // Assume close notify if description is missing
                        (TlsAlertLevel::from(level), TlsAlertDescription::CloseNotify)
                    }
                    [level, description] => (
                        TlsAlertLevel::from(level),
                        TlsAlertDescription::from(description),
                    ),
                    _ => {
                        tracing::warn!(len = payload.len(), "Unexpected TLS alert length");
                        return Ok(());
                    }
                };
                match (level, description) {
                    (_, TlsAlertDescription::CloseNotify) | (TlsAlertLevel::Fatal, _) => {
                        tracing::debug!(
                            ?level,
                            ?description,
                            "TLS alert received, marking connection closed"
                        );
                        self.closed.set(true);
                    }
                    _ => {
                        tracing::debug!(?level, ?description, "Non-fatal TLS alert received");
                    }
                }
            }
            TlsGetRecordType::Handshake => {
                if payload.len() < 4 {
                    return Err(Report::new(Error::Tls)
                        .attach("handshake message too short (expected at least 4 bytes)"));
                }
                let typ = rustls::HandshakeType::from(payload[0]);
                let len = {
                    let mut len = [0; 4];
                    len[1..].copy_from_slice(&payload[1..4]);
                    u32::from_be_bytes(len)
                };
                let payload_len = usize::try_from(len).expect("u32 always fits in usize");
                if payload.len() < 4 + payload_len {
                    return Err(Report::new(Error::Tls).attach(format!(
                        "handshake message truncated: header says {payload_len} bytes but only {} available",
                        payload.len() - 4
                    )));
                }
                let handshake_payload = &payload[4..4 + payload_len];

                self.connection
                    .borrow_mut()
                    .handle_handshake_message(typ, handshake_payload)?;
            }
            TlsGetRecordType::ApplicationData => {
                tracing::warn!(
                    bytes_lost = payload.len(),
                    "Received ApplicationData as control message — data is lost"
                );
            }
            _ => tracing::warn!("Received unknown TLS get record type"),
        }

        Ok(())
    }
}

/// Future returned by [`SocketMethods::recv`] on [`TlsStream`].
///
/// This state machine handles kTLS control messages transparently: when the
/// kernel returns `EIO` because a control message is pending, the future
/// reclaims the original buffer via [`RecoverableFuture`], drains the control
/// message via `recvmsg`, processes it, and retries the recv with the same
/// buffer.
///
/// # Panics
///
/// Polling after the future has completed (returned `Poll::Ready`) will panic.
/// Use [`FusedFuture::is_terminated`] to check.
#[must_use = "futures do nothing unless polled"]
#[pin_project]
pub struct TlsRecvFuture<'a, S: SocketMethods + Debug + 'static, K: RecvKind, D: 'static>
where
    KernelConnection<D>: HandlePostHandshake,
{
    tls: &'a TlsStream<S, D>,
    #[pin]
    state: TlsRecvState<'a, S, K>,
}

#[pin_project(project = TlsRecvStateProj, project_replace = TlsRecvStateProjOwn)]
enum TlsRecvState<'a, S: SocketMethods + Debug + 'static, K: RecvKind> {
    /// Recv in progress (recoverable so we can reclaim the buffer on EIO).
    Receiving {
        #[pin]
        recv: <S::RecvFuture<'a, K> as RecoverableFuture>::WithRecovery,
        flags: RecvFlags,
    },
    /// Draining a control message after EIO.
    Draining {
        #[pin]
        drain:
            S::RecvMsgFuture<'a, RecvMsgSpec<NoSocketAddr, UsingBufMutIovec<IoBuffer>, IoBuffer>>,
        buffer: K,
        flags: RecvFlags,
    },
    /// Completed (taken).
    Done,
}

impl<S, K, D> Future for TlsRecvFuture<'_, S, K, D>
where
    S: SocketMethods + Debug + 'static,
    K: RecvKind,
    KernelConnection<D>: HandlePostHandshake,
{
    type Output = rivio::Result<K::Ok>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        loop {
            match this.state.as_mut().project() {
                TlsRecvStateProj::Receiving { recv, flags } => {
                    let flags_val = *flags;
                    match recv.poll(cx) {
                        Poll::Ready(Ok(result)) => return Poll::Ready(Ok(result)),
                        Poll::Ready(Err(err)) if is_pending_cmsg(err.error()) => {
                            tracing::trace!("Recv got EIO, draining kTLS control message");
                            let buffer = err.into_recoverable();
                            let drain_buf = rivio::alloc_io_buffer(DRAIN_BUFFER_SIZE);
                            let drain = this.tls.socket.recvmsg(
                                using_buf_mut(drain_buf)
                                    .with_cmsg(rivio::alloc_io_buffer(CMSG_BUFFER_SIZE as usize)),
                                RecvMsgFlags::default(),
                            );
                            this.state.set(TlsRecvState::Draining {
                                drain,
                                buffer,
                                flags: flags_val,
                            });
                        }
                        Poll::Ready(Err(err)) => return Poll::Ready(Err(err.into_error())),
                        Poll::Pending => return Poll::Pending,
                    }
                }
                TlsRecvStateProj::Draining { drain, flags, .. } => {
                    let flags_val = *flags;
                    match drain.poll(cx) {
                        Poll::Ready(Ok(msg)) => {
                            this.tls
                                .handle_control_message(msg)
                                .map_err(|e| e.change_context(rivio::Error::IO))?;
                            // Retry the recv with the reclaimed buffer. If the stream
                            // was closed (close_notify / fatal alert), the kernel will
                            // return 0 bytes on the next recv, signalling EOF to the caller.
                            let TlsRecvStateProjOwn::Draining { buffer, .. } =
                                this.state.as_mut().project_replace(TlsRecvState::Done)
                            else {
                                unreachable!()
                            };
                            let recv = this.tls.socket.recv(buffer, flags_val).recoverable();
                            this.state.set(TlsRecvState::Receiving {
                                recv,
                                flags: flags_val,
                            });
                        }
                        Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                        Poll::Pending => return Poll::Pending,
                    }
                }
                TlsRecvStateProj::Done => panic!("TlsRecvFuture polled after completion"),
            }
        }
    }
}

impl<S, K, D> FusedFuture for TlsRecvFuture<'_, S, K, D>
where
    S: SocketMethods + Debug + 'static,
    K: RecvKind,
    KernelConnection<D>: HandlePostHandshake,
{
    fn is_terminated(&self) -> bool {
        matches!(self.state, TlsRecvState::Done)
    }
}

impl<'a, S, K, D> RecoverableFuture for TlsRecvFuture<'a, S, K, D>
where
    S: SocketMethods + Debug + 'static,
    K: RecvKind,
    KernelConnection<D>: HandlePostHandshake,
{
    type Ok = K::Ok;
    type Recoverable = K;
    type WithRecovery = <S::RecvFuture<'a, K> as RecoverableFuture>::WithRecovery;

    fn recoverable(self) -> Self::WithRecovery {
        match self.state {
            TlsRecvState::Receiving { recv, .. } => recv,
            _ => panic!("TlsRecvFuture::recoverable() called after recv was already consumed"),
        }
    }
}

impl<S, K, D> ChainableOps for TlsRecvFuture<'_, S, K, D>
where
    S: SocketMethods + Debug + 'static,
    K: RecvKind,
    KernelConnection<D>: HandlePostHandshake,
{
    type Ok = K::Ok;

    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        let this = self.project();
        match this.state.project() {
            TlsRecvStateProj::Receiving { recv, .. } => {
                // SAFETY: caller guarantees self remains pinned.
                unsafe { recv.collect_op_ptrs_and_mark_submitted(out) };
            }
            _ => unreachable!("collect_op_ptrs called after initial state"),
        }
    }

    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        let this = self.project();
        match this.state.project() {
            TlsRecvStateProj::Receiving { recv, .. } => {
                recv.store_op_keys(keys);
            }
            _ => unreachable!("store_op_keys called after initial state"),
        }
    }

    fn executor(&self) -> &Executor {
        match &self.state {
            TlsRecvState::Receiving { recv, .. } => recv.executor(),
            _ => unreachable!("executor() called after initial state"),
        }
    }
}

/// The `SocketMethods` implementation for `TlsStream`.
///
/// Most methods forward directly to the inner socket. The `recv` method
/// includes EIO retry logic to handle kTLS control messages transparently.
impl<S: SocketMethods + Debug + 'static, D: 'static> SocketMethods for TlsStream<S, D>
where
    KernelConnection<D>: HandlePostHandshake,
{
    type Addr = S::Addr;
    type AcceptResult = S::AcceptResult;

    type BindFuture<'s>
        = S::BindFuture<'s>
    where
        Self: 's;
    type ListenFuture<'s>
        = S::ListenFuture<'s>
    where
        Self: 's;
    type AcceptFuture<'s>
        = S::AcceptFuture<'s>
    where
        Self: 's;
    #[cfg(kernel_5_19)]
    type AcceptManyStream<'s>
        = S::AcceptManyStream<'s>
    where
        Self: 's;
    type ConnectFuture<'s>
        = S::ConnectFuture<'s>
    where
        Self: 's;
    type SendFuture<'s, K: SendKind>
        = S::SendFuture<'s, K>
    where
        Self: 's;
    #[cfg(kernel_6_0)]
    type SendZcFuture<'s, K: SendZcKind>
        = S::SendZcFuture<'s, K>
    where
        Self: 's;
    #[cfg(kernel_6_0)]
    type SendMsgZcFuture<'s, K: SendMsgKind>
        = S::SendMsgZcFuture<'s, K>
    where
        Self: 's;
    type RecvFuture<'s, K: RecvKind>
        = TlsRecvFuture<'s, S, K, D>
    where
        Self: 's;
    #[cfg(kernel_6_1)]
    type RecvManyStream<'s, Src: ProvidedBufferSource + Debug + Unpin + 'static>
        = S::RecvManyStream<'s, Src>
    where
        Self: 's;
    type RecvMsgFuture<'s, K: RecvMsgKind>
        = S::RecvMsgFuture<'s, K>
    where
        Self: 's;
    type SendMsgFuture<'s, K: SendMsgKind>
        = S::SendMsgFuture<'s, K>
    where
        Self: 's;
    #[cfg(kernel_6_1)]
    type RecvMsgManyStream<'s, Src: ProvidedBufferSource + Debug + Unpin + 'static>
        = recv_many::TlsRecvMsgManyStream<'s, S, D, Src>
    where
        Self: 's;
    type CloseFuture = futures_util::future::LocalBoxFuture<'static, rivio::Result<()>>;
    type SetSocketOptFuture<'s, V: SocketOptValue>
        = S::SetSocketOptFuture<'s, V>
    where
        Self: 's;

    #[inline]
    fn local_addr(&self) -> Option<Self::Addr> {
        self.socket.local_addr()
    }

    #[inline]
    fn peer_addr(&self) -> Option<Self::Addr> {
        self.socket.peer_addr()
    }

    #[inline]
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        self.socket.as_raw_fd()
    }

    #[inline]
    fn bind(&self, addr: Self::Addr) -> Self::BindFuture<'_> {
        self.socket.bind(addr)
    }

    #[inline]
    fn listen(&self, backlog: i32) -> Self::ListenFuture<'_> {
        self.socket.listen(backlog)
    }

    #[inline]
    fn accept(&self, flags: AcceptFlags) -> Self::AcceptFuture<'_> {
        self.socket.accept(flags)
    }

    #[cfg(kernel_5_19)]
    #[inline]
    fn accept_many(&self, flags: AcceptFlags) -> Self::AcceptManyStream<'_> {
        self.socket.accept_many(flags)
    }

    #[inline]
    fn connect(&self, addr: Self::Addr) -> Self::ConnectFuture<'_> {
        self.socket.connect(addr)
    }

    #[inline]
    fn send<K: IntoSendKind + 'static>(
        &self,
        kind: K,
        flags: SendFlags,
    ) -> Self::SendFuture<'_, K::Kind> {
        self.socket.send(kind, flags)
    }

    #[cfg(kernel_6_0)]
    #[inline]
    fn send_zc<K: IntoSendZcKind + 'static>(
        &self,
        kind: K,
        flags: SendFlags,
    ) -> Self::SendZcFuture<'_, K::Kind> {
        self.socket.send_zc(kind, flags)
    }

    #[cfg(kernel_6_0)]
    #[inline]
    fn sendmsg_zc<K: IntoSendMsgKind + 'static>(
        &self,
        kind: K,
        flags: SendMsgFlags,
    ) -> Self::SendMsgZcFuture<'_, K::Kind> {
        self.socket.sendmsg_zc(kind, flags)
    }

    fn recv<K: IntoRecvKind + 'static>(
        &self,
        kind: K,
        flags: RecvFlags,
    ) -> Self::RecvFuture<'_, K::Kind> {
        let recv = self.socket.recv(kind, flags).recoverable();
        TlsRecvFuture {
            tls: self,
            state: TlsRecvState::Receiving { recv, flags },
        }
    }

    #[cfg(kernel_6_1)]
    #[inline]
    fn recv_many<Src: ProvidedBufferSource + Debug + Unpin + 'static>(
        &self,
        group: UsingGroup<Src>,
        flags: RecvFlags,
    ) -> Self::RecvManyStream<'_, Src> {
        self.socket.recv_many(group, flags)
    }

    #[inline]
    fn recvmsg<K: IntoRecvMsgKind + 'static>(
        &self,
        kind: K,
        flags: RecvMsgFlags,
    ) -> Self::RecvMsgFuture<'_, K::Kind> {
        self.socket.recvmsg(kind, flags)
    }

    #[inline]
    fn sendmsg<K: IntoSendMsgKind + 'static>(
        &self,
        kind: K,
        flags: SendMsgFlags,
    ) -> Self::SendMsgFuture<'_, K::Kind> {
        self.socket.sendmsg(kind, flags)
    }

    /// Receives messages continuously via multishot recvmsg with transparent
    /// kTLS control message filtering.
    ///
    /// Control messages (alerts, session tickets, etc.) are processed internally
    /// and never yielded to the caller. Only application-data messages are
    /// returned.
    ///
    /// The `control_len` is clamped to at least [`CMSG_BUFFER_SIZE`] to
    /// guarantee kTLS `TLS_GET_RECORD_TYPE` ancillary data can always be
    /// delivered.
    #[cfg(kernel_6_1)]
    #[inline]
    fn recvmsg_many<Src: ProvidedBufferSource + Debug + Unpin + 'static>(
        &self,
        group: UsingGroup<Src>,
        control_len: usize,
        flags: RecvMsgFlags,
        modifier: RecvMsgMultishotModifier,
    ) -> Self::RecvMsgManyStream<'_, Src> {
        #[allow(clippy::cast_lossless)] // u32 → usize is always lossless on Linux targets
        let effective_control_len = control_len.max(CMSG_BUFFER_SIZE as usize);
        recv_many::TlsRecvMsgManyStream::new(
            self,
            self.socket
                .recvmsg_many(group, effective_control_len, flags, modifier),
        )
    }

    #[inline]
    fn set_socket_opt<V: SocketOptValue>(
        &self,
        level: SocketOptLevel,
        optname: SocketOpt,
        value: V,
    ) -> Self::SetSocketOptFuture<'_, V> {
        self.socket.set_socket_opt(level, optname, value)
    }

    #[inline]
    fn close(self) -> Self::CloseFuture {
        Box::pin(async move {
            tracing::debug!(socket = ?self.socket, "Closing TLS stream, sending close_notify");
            // close_notify is best-effort: a failure here must not prevent the
            // socket from being closed, so the result is intentionally discarded.
            let _ = send_close_notify(&self.socket).await;
            self.socket.close().await
        })
    }
}

impl<S: SocketMethods + SilentClose + Debug + 'static, D: 'static> SilentClose for TlsStream<S, D>
where
    KernelConnection<D>: HandlePostHandshake,
{
    fn close_silently(self) {
        rivio::spawn_background(async move {
            tracing::debug!(socket = ?self.socket, "Closing TLS stream silently, sending close_notify");
            // Same best-effort rationale as `close`; the socket must always be
            // closed even when the alert send fails.
            let _ = send_close_notify(&self.socket).await;
            self.socket.close_silently();
        })
        .detach();
    }
}

/// TLS record type for alert records (RFC 5246 §6.2.1, A.1).
const TLS_RECORD_TYPE_ALERT: u8 = 21;

/// Two-byte alert payload sent in a `close_notify`: warning level (1) followed
/// by the `close_notify` description (0). See RFC 5246 §7.2.1.
const CLOSE_NOTIFY_ALERT: [u8; 2] = [1, 0];

/// Sends a TLS `close_notify` alert via kTLS.
///
/// With kTLS active, sending a non-application-data record requires `sendmsg`
/// with a control message specifying the TLS record type. The alert payload
/// is `[1, 0]` (warning level + `close_notify` description).
async fn send_close_notify<S: SocketMethods>(socket: &S) -> rivio::Result<()> {
    tracing::trace!("Sending TLS close_notify alert");
    let cmsg = build_tls_record_type_cmsg(TLS_RECORD_TYPE_ALERT);
    let alert_body: &'static [u8] = &CLOSE_NOTIFY_ALERT;
    socket
        .sendmsg(
            alert_body.with_cmsg(Cursor::from(cmsg)),
            SendMsgFlags::NO_SIGNAL,
        )
        .await?;
    Ok(())
}

/// Builds a raw cmsg buffer for `SOL_TLS` / `TLS_SET_RECORD_TYPE`.
fn build_tls_record_type_cmsg(record_type: u8) -> Vec<u8> {
    #[repr(C)]
    struct CmsgBuf {
        hdr: libc::cmsghdr,
        data: u8,
    }

    let total = std::mem::size_of::<CmsgBuf>();
    let cmsg = CmsgBuf {
        hdr: libc::cmsghdr {
            cmsg_len: total,
            cmsg_level: libc::SOL_TLS,
            cmsg_type: libc::TLS_SET_RECORD_TYPE,
        },
        data: record_type,
    };

    // SAFETY: `cmsg` is a fully-initialized `#[repr(C)]` value, so reinterpreting
    // its memory as a byte slice yields valid bytes with no padding-init issue
    // (the only padding `u8`s are after `data` within the C struct, which is
    // covered by `size_of::<CmsgBuf>()`). The pointer is non-null and aligned,
    // and `total` matches the allocation. The slice is consumed by `to_vec()`
    // in the same expression, so it never outlives `cmsg`.
    unsafe { std::slice::from_raw_parts(std::ptr::from_ref(&cmsg).cast::<u8>(), total) }.to_vec()
}

/// Returns `true` when `err` indicates that a kTLS control message is pending
/// but no application data has arrived yet.
///
/// When kTLS delivers a control message to user-space, the `recvmsg` call
/// fails with `EIO` until the control message has been consumed.  The receive
/// loop must detect this condition and retry rather than surfacing the error.
#[inline]
fn is_pending_cmsg(err: &Report<rivio::Error>) -> bool {
    rivio::Error::downcast_io(err).is_some_and(|err| err.raw_os_error() == Some(libc::EIO))
}

/// TLS alert level as defined in RFC 5246 §7.2.
///
/// kTLS delivers alerts as a 2-byte payload where the first byte is the level.
#[derive(Debug, PartialEq, Clone, Copy)]
enum TlsAlertLevel {
    /// Non-fatal warning; the connection may continue.
    Warning,
    /// Fatal error; both sides must close the connection immediately.
    Fatal,
    /// Any level value not covered by the variants above.
    Other(u8),
}

impl From<u8> for TlsAlertLevel {
    fn from(value: u8) -> Self {
        match value {
            1 => Self::Warning,
            2 => Self::Fatal,
            _ => Self::Other(value),
        }
    }
}

/// TLS alert description as defined in RFC 5246 §7.2.
///
/// kTLS delivers alerts as a 2-byte payload where the second byte is the
/// description.  Only the descriptions that affect connection teardown are
/// handled explicitly; all others are captured by `Other`.
#[derive(Debug, PartialEq, Clone, Copy)]
enum TlsAlertDescription {
    /// Orderly closure of the TLS connection (RFC 5246 §7.2.1).
    CloseNotify,
    /// Any description value not explicitly handled.
    Other(u8),
}

impl From<u8> for TlsAlertDescription {
    fn from(value: u8) -> Self {
        match value {
            0 => Self::CloseNotify,
            _ => Self::Other(value),
        }
    }
}

#[cfg(test)]
mod tests {
    use error_stack::Report;

    use super::{
        CLOSE_NOTIFY_ALERT, TLS_RECORD_TYPE_ALERT, TlsAlertDescription, TlsAlertLevel,
        build_tls_record_type_cmsg, is_pending_cmsg,
    };

    // Scenario: kTLS sends a warning-level alert; the code must distinguish it from a fatal one
    // so that non-fatal warnings don't prematurely close the connection.

    #[test_log::test]
    fn test_alert_level_from_1_is_warning() {
        assert_eq!(
            TlsAlertLevel::from(1u8),
            TlsAlertLevel::Warning,
            "1 should map to Warning"
        );
    }

    #[test_log::test]
    fn test_alert_level_from_2_is_fatal() {
        assert_eq!(
            TlsAlertLevel::from(2u8),
            TlsAlertLevel::Fatal,
            "2 should map to Fatal"
        );
    }

    #[test_log::test]
    fn test_alert_level_from_unknown_value() {
        assert_eq!(
            TlsAlertLevel::from(0u8),
            TlsAlertLevel::Other(0),
            "0 should be Other(0)"
        );
        assert_eq!(
            TlsAlertLevel::from(255u8),
            TlsAlertLevel::Other(255),
            "255 should be Other(255)"
        );
    }

    // Scenario: kTLS delivers a close_notify alert; the code must recognise it and stop reading.

    #[test_log::test]
    fn test_alert_description_from_0_is_close_notify() {
        assert_eq!(
            TlsAlertDescription::from(0u8),
            TlsAlertDescription::CloseNotify,
            "0 should map to CloseNotify"
        );
    }

    #[test_log::test]
    fn test_alert_description_from_unknown_value() {
        assert_eq!(
            TlsAlertDescription::from(1u8),
            TlsAlertDescription::Other(1),
            "1 should be Other(1)"
        );
        assert_eq!(
            TlsAlertDescription::from(255u8),
            TlsAlertDescription::Other(255),
            "255 should be Other(255)"
        );
    }

    // Scenario: kTLS returns EIO when a control message is pending but no data has arrived yet.
    // The receive loop must treat EIO specially instead of propagating it as a hard error.

    #[test_log::test]
    fn test_is_pending_cmsg_with_eio_returns_true() {
        let io_err = std::io::Error::from_raw_os_error(libc::EIO);
        let report: Report<rivio::Error> = Report::new(io_err).change_context(rivio::Error::IO);
        assert!(
            is_pending_cmsg(&report),
            "EIO should be recognised as a pending control-message indicator"
        );
    }

    #[test_log::test]
    fn test_is_pending_cmsg_with_non_eio_io_error_returns_false() {
        let io_err = std::io::Error::from_raw_os_error(libc::ENOENT);
        let report: Report<rivio::Error> = Report::new(io_err).change_context(rivio::Error::IO);
        assert!(
            !is_pending_cmsg(&report),
            "non-EIO I/O error must not be treated as pending cmsg"
        );
    }

    #[test_log::test]
    fn test_is_pending_cmsg_with_non_io_error_returns_false() {
        let report: Report<rivio::Error> = Report::new(rivio::Error::Enter);
        assert!(
            !is_pending_cmsg(&report),
            "non-I/O error must not be treated as pending cmsg"
        );
    }

    // Scenario: kTLS expects the cmsg buffer to start with a `cmsghdr` whose
    // level is `SOL_TLS`, type is `TLS_SET_RECORD_TYPE`, and length covers the
    // header plus a single record-type byte. Any deviation rejects the alert.

    #[test_log::test]
    fn test_build_tls_record_type_cmsg_layout() {
        let buf = build_tls_record_type_cmsg(TLS_RECORD_TYPE_ALERT);

        // The kernel requires `cmsg_len >= CMSG_LEN(sizeof(u8))`, i.e. at least
        // header + one payload byte. We always emit a buffer large enough.
        let min_len = std::mem::size_of::<libc::cmsghdr>() + std::mem::size_of::<u8>();
        assert!(
            buf.len() >= min_len,
            "cmsg buffer must hold the header plus the one-byte payload (got {})",
            buf.len()
        );

        // SAFETY: `buf` was produced by `build_tls_record_type_cmsg`, which
        // writes a `#[repr(C)]` value beginning with a `cmsghdr`; reading the
        // header back from the start of the buffer is therefore valid. The
        // unaligned read avoids any reliance on Vec's alignment.
        let hdr = unsafe { std::ptr::read_unaligned(buf.as_ptr().cast::<libc::cmsghdr>()) };
        assert_eq!(
            hdr.cmsg_len,
            buf.len(),
            "cmsg_len must equal the emitted buffer length"
        );
        assert_eq!(hdr.cmsg_level, libc::SOL_TLS, "cmsg_level must be SOL_TLS");
        assert_eq!(
            hdr.cmsg_type,
            libc::TLS_SET_RECORD_TYPE,
            "cmsg_type must be TLS_SET_RECORD_TYPE"
        );
        assert_eq!(
            buf[std::mem::size_of::<libc::cmsghdr>()],
            TLS_RECORD_TYPE_ALERT,
            "payload byte must hold the requested record type"
        );
    }

    #[test_log::test]
    fn test_close_notify_alert_payload() {
        assert_eq!(
            CLOSE_NOTIFY_ALERT,
            [1, 0],
            "close_notify payload must be warning level (1) followed by close_notify description (0)"
        );
    }

    #[test_log::test]
    fn test_cmsg_buffer_size_matches_cmsg_space_1() {
        // CMSG_BUFFER_SIZE must equal CMSG_SPACE(1) — the minimum space for a
        // single TLS_GET_RECORD_TYPE cmsg carrying 1 byte of payload.
        // SAFETY: CMSG_SPACE is a const-evaluable macro with no preconditions;
        // it merely computes an alignment-padded size from the given payload length.
        let expected = unsafe { libc::CMSG_SPACE(1) };
        assert_eq!(
            super::CMSG_BUFFER_SIZE,
            expected,
            "CMSG_BUFFER_SIZE must equal libc::CMSG_SPACE(1)"
        );
    }

    #[test_log::test]
    fn test_cmsg_buffer_size_is_24_on_x86_64() {
        // Regression guard: on x86_64 Linux, CMSG_SPACE(1) = 24.
        #[cfg(target_arch = "x86_64")]
        assert_eq!(super::CMSG_BUFFER_SIZE, 24);
    }
}
