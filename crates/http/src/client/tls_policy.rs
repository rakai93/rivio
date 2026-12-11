//! TLS policy type-states for the HTTP client.
//!
//! The [`TlsPolicy`] trait controls whether and when TLS is applied to a
//! TCP connection. Three concrete policies are provided:
//!
//! * [`NoTls`] — plain TCP always.
//! * [`MaybeTls`] — TLS for `https://` URIs, plain TCP for `http://`
//!   (available with the `tls` feature).
//! * [`ForceTls`] — TLS unconditionally, regardless of the URI scheme
//!   (available with the `tls` feature).
//!
//! The [`DefaultTlsPolicy`] type alias resolves to [`MaybeTls`] when the `tls`
//! feature is enabled and to [`NoTls`] otherwise.

#[cfg(feature = "tls")]
use std::sync::Arc;

use error_stack::Report;
use rivio::close_guard::CloseGuard;
use rivio::net::TcpStream;
use rivio::net::socket::SocketMethods;
use rivio::uring::AnySocketAddr;

#[cfg(feature = "tls")]
use error_stack::ResultExt;
#[cfg(feature = "tls")]
use rivio::memory::io::IoRequirements;
#[cfg(feature = "tls")]
use rivio_ktls::rustls::pki_types::ServerName;

use super::error::ClientError;

#[cfg(feature = "tls")]
use super::maybe_tls_stream::MaybeTlsStream;

/// Sealed supertrait preventing external implementations.
mod sealed {
    pub trait Sealed {}
}

/// Controls whether and when TLS is applied to a connection.
///
/// After the TCP connection is established, the client calls
/// [`maybe_enable_tls`](TlsPolicy::maybe_enable_tls) to let the policy
/// perform a TLS handshake if required.
///
/// This trait is sealed — it cannot be implemented outside this crate.
#[allow(private_bounds)]
pub trait TlsPolicy: sealed::Sealed + std::fmt::Debug {
    /// The socket type produced after the policy has been applied.
    type Socket: SocketMethods;

    /// Enables TLS on the stream if required by this policy and the URI scheme.
    ///
    /// Returns the (possibly upgraded) socket, or an error if the TLS
    /// handshake fails.
    #[allow(async_fn_in_trait)] // sealed trait — auto trait bounds are not a concern
    async fn maybe_enable_tls(
        &self,
        scheme: Option<&str>,
        host: Option<&str>,
        stream: TcpStream<AnySocketAddr>,
    ) -> Result<Self::Socket, Report<ClientError>>;

    /// Returns the ALPN protocol negotiated during the TLS handshake.
    ///
    /// Returns `None` if no TLS was used or ALPN was not negotiated.
    fn alpn_protocol(socket: &Self::Socket) -> Option<&[u8]>;
}

/// Marker trait for TLS policies that carry a configurable
/// [`rustls::ClientConfig`](rivio_ktls::rustls::ClientConfig).
#[cfg(feature = "tls")]
pub trait HasTlsConfig: TlsPolicy {
    /// Sets the TLS client configuration.
    fn set_tls_config(&mut self, config: Arc<rivio_ktls::rustls::ClientConfig>);

    /// Returns the current TLS client configuration.
    fn tls_config(&self) -> &Arc<rivio_ktls::rustls::ClientConfig>;
}

/// Never use TLS — always plain TCP.
#[derive(Debug, Default)]
pub struct NoTls;

impl sealed::Sealed for NoTls {}
impl TlsPolicy for NoTls {
    type Socket = CloseGuard<TcpStream<AnySocketAddr>>;

    #[allow(clippy::unused_async_trait_impl)]
    async fn maybe_enable_tls(
        &self,
        _scheme: Option<&str>,
        _host: Option<&str>,
        stream: TcpStream<AnySocketAddr>,
    ) -> Result<Self::Socket, Report<ClientError>> {
        Ok(CloseGuard::new(stream))
    }

    fn alpn_protocol(_socket: &Self::Socket) -> Option<&[u8]> {
        None
    }
}

/// Use TLS for `https://` URIs, plain TCP for `http://` URIs.
#[cfg(feature = "tls")]
#[derive(Debug)]
pub struct MaybeTls {
    config: Arc<rivio_ktls::rustls::ClientConfig>,
}

#[cfg(feature = "tls")]
impl MaybeTls {
    /// Creates a new `MaybeTls` policy with default root certificates.
    pub fn new() -> Self {
        Self {
            config: default_tls_config(),
        }
    }
}

#[cfg(feature = "tls")]
impl Default for MaybeTls {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(feature = "tls")]
impl sealed::Sealed for MaybeTls {}
#[cfg(feature = "tls")]
impl TlsPolicy for MaybeTls {
    type Socket = CloseGuard<MaybeTlsStream>;

    async fn maybe_enable_tls(
        &self,
        scheme: Option<&str>,
        host: Option<&str>,
        stream: TcpStream<AnySocketAddr>,
    ) -> Result<Self::Socket, Report<ClientError>> {
        if scheme == Some("https") {
            let tls = do_handshake(stream, host, &self.config).await?;
            Ok(CloseGuard::new(MaybeTlsStream::Tls(tls)))
        } else {
            Ok(CloseGuard::new(MaybeTlsStream::Plain(stream)))
        }
    }

    fn alpn_protocol(socket: &Self::Socket) -> Option<&[u8]> {
        socket.alpn_protocol()
    }
}

#[cfg(feature = "tls")]
impl HasTlsConfig for MaybeTls {
    fn set_tls_config(&mut self, config: Arc<rivio_ktls::rustls::ClientConfig>) {
        self.config = config;
    }

    fn tls_config(&self) -> &Arc<rivio_ktls::rustls::ClientConfig> {
        &self.config
    }
}

/// Always use TLS, regardless of URI scheme.
#[cfg(feature = "tls")]
#[derive(Debug)]
pub struct ForceTls {
    config: Arc<rivio_ktls::rustls::ClientConfig>,
}

#[cfg(feature = "tls")]
impl ForceTls {
    /// Creates a new `ForceTls` policy with default root certificates.
    pub fn new() -> Self {
        Self {
            config: default_tls_config(),
        }
    }

    /// Creates a `ForceTls` policy with an existing TLS configuration.
    pub fn from_config(config: Arc<rivio_ktls::rustls::ClientConfig>) -> Self {
        Self { config }
    }
}

#[cfg(feature = "tls")]
impl Default for ForceTls {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(feature = "tls")]
impl sealed::Sealed for ForceTls {}
#[cfg(feature = "tls")]
impl TlsPolicy for ForceTls {
    type Socket = CloseGuard<
        rivio_ktls::TlsStream<
            TcpStream<AnySocketAddr>,
            rivio_ktls::rustls::client::ClientConnectionData,
        >,
    >;

    async fn maybe_enable_tls(
        &self,
        _scheme: Option<&str>,
        host: Option<&str>,
        stream: TcpStream<AnySocketAddr>,
    ) -> Result<Self::Socket, Report<ClientError>> {
        let tls = do_handshake(stream, host, &self.config).await?;
        Ok(CloseGuard::new(tls))
    }

    fn alpn_protocol(socket: &Self::Socket) -> Option<&[u8]> {
        socket.alpn_protocol()
    }
}

#[cfg(feature = "tls")]
impl HasTlsConfig for ForceTls {
    fn set_tls_config(&mut self, config: Arc<rivio_ktls::rustls::ClientConfig>) {
        self.config = config;
    }

    fn tls_config(&self) -> &Arc<rivio_ktls::rustls::ClientConfig> {
        &self.config
    }
}

/// The default TLS policy: [`MaybeTls`] when `tls` is enabled, [`NoTls`] otherwise.
#[cfg(feature = "tls")]
pub type DefaultTlsPolicy = MaybeTls;

/// The default TLS policy: [`NoTls`] when `tls` is not enabled.
#[cfg(not(feature = "tls"))]
pub type DefaultTlsPolicy = NoTls;

/// Performs a TLS handshake on the given TCP stream.
#[cfg(feature = "tls")]
async fn do_handshake(
    stream: TcpStream<AnySocketAddr>,
    host: Option<&str>,
    config: &Arc<rivio_ktls::rustls::ClientConfig>,
) -> Result<
    rivio_ktls::TlsStream<
        TcpStream<AnySocketAddr>,
        rivio_ktls::rustls::client::ClientConnectionData,
    >,
    Report<ClientError>,
> {
    let host = host.ok_or_else(|| Report::new(ClientError::InvalidUri))?;
    let domain = ServerName::try_from(host.to_owned())
        .map_err(|e| Report::new(e).change_context(ClientError::InvalidUri))?;

    rivio_ktls::TlsStream::handshake(
        stream,
        domain,
        Arc::clone(config),
        alpn_protocols(),
        IoRequirements::default(),
    )
    .await
    .change_context(ClientError::TlsHandshake)
}

/// Returns the ALPN protocol list based on enabled features.
#[cfg(feature = "tls")]
fn alpn_protocols() -> Vec<Vec<u8>> {
    #[cfg(all(feature = "http2", feature = "http1"))]
    {
        vec![b"h2".to_vec(), b"http/1.1".to_vec()]
    }
    #[cfg(all(feature = "http2", not(feature = "http1")))]
    {
        vec![b"h2".to_vec()]
    }
    #[cfg(all(feature = "http1", not(feature = "http2")))]
    {
        vec![b"http/1.1".to_vec()]
    }
}

/// Builds a default rustls `ClientConfig` with Mozilla root certificates.
#[cfg(feature = "tls")]
fn default_tls_config() -> Arc<rivio_ktls::rustls::ClientConfig> {
    let root_store: rivio_ktls::rustls::RootCertStore =
        webpki_roots::TLS_SERVER_ROOTS.iter().cloned().collect();
    let mut config = rivio_ktls::rustls::ClientConfig::builder_with_provider(
        rivio_ktls::global_crypto_provider(),
    )
    .with_safe_default_protocol_versions()
    .expect("no safe default protocol versions available")
    .with_root_certificates(root_store)
    .with_no_client_auth();
    // Enable secret extraction for kTLS key installation.
    config.enable_secret_extraction = true;
    Arc::new(config)
}

#[cfg(test)]
#[cfg(feature = "tls")]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_default_tls_config_enables_secret_extraction() {
        let config = default_tls_config();
        assert!(
            config.enable_secret_extraction,
            "secret extraction must be enabled for kTLS key installation"
        );
    }

    #[test_log::test]
    fn test_maybe_tls_default_uses_default_config() {
        let policy = MaybeTls::new();
        assert!(policy.tls_config().enable_secret_extraction);
    }

    #[test_log::test]
    fn test_force_tls_default_uses_default_config() {
        let policy = ForceTls::new();
        assert!(policy.tls_config().enable_secret_extraction);
    }
}
