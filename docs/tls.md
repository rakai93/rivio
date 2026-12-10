# TLS & kTLS Offload

Userspace TLS handshake with kernel-level symmetric encryption.

## What Is TLS?

Transport Layer Security (TLS) encrypts data flowing over a TCP connection. It
prevents eavesdropping, tampering, and impersonation. A TLS connection goes
through two phases:

1. **Handshake** — client and server authenticate each other, negotiate a cipher
   suite, and derive shared session keys. This involves asymmetric cryptography
   (expensive, but done once per connection).

2. **Data transfer** — both sides use the negotiated symmetric keys to encrypt
   and decrypt every byte. This is the hot path — it runs for the entire
   lifetime of the connection.

## What Is kTLS?

Normally, TLS encryption and decryption happen in userspace: the application
encrypts a buffer, then passes ciphertext to `write()`. This means every byte
crosses the user/kernel boundary twice (once as plaintext, once as ciphertext)
and cannot use kernel-level zero-copy optimizations like `sendfile()`.

**kTLS** (kernel TLS) moves the symmetric encryption into the Linux kernel.
After the handshake completes in userspace, the application installs the session
keys into the kernel via `setsockopt()`. From that point on:

- The application writes **plaintext** to the socket
- The kernel transparently encrypts it before sending
- On receive, the kernel decrypts incoming data before delivering it
- Zero-copy operations like `sendfile()` work over encrypted connections

This gives you the security of a modern TLS library (rustls) with kernel-level
encryption performance.

## kTLS Requirements

kTLS requires:
- Linux kernel compiled with `CONFIG_TLS=y` or `CONFIG_TLS=m`
- The `tls` kernel module loaded (`modprobe tls`)
- A cipher suite the kernel supports

## The TlsStream Lifecycle

rivio-ktls combines rustls (for the handshake) with kTLS (for data transfer):

```text
+--------------+    +--------------------+    +------------------+    +-----------------+
|  TCP Connect | -> |  rustls Handshake  | -> |  Install kTLS    | -> |  Kernel Crypto  |
|              |    |  (userspace)       |    |  (setsockopt)    |    |  (transparent)  |
+--------------+    +--------------------+    +------------------+    +-----------------+
```

**Step 1: TCP Connection** — A standard `TcpStream` is established.

**Step 2: Handshake** — rustls performs the TLS handshake asynchronously over
the socket, negotiating protocol version, cipher suite, and ALPN. Session keys
are extracted from rustls.

**Step 3: Install kTLS** — The negotiated secrets are translated into kernel
`tls_crypto_info` structures and installed via:

```text
setsockopt(fd, SOL_TCP, TCP_ULP, "tls")           // Enable TLS ULP
setsockopt(fd, SOL_TLS, TLS_TX, &crypto_info_tx)  // Install TX key
setsockopt(fd, SOL_TLS, TLS_RX, &crypto_info_rx)  // Install RX key
```

**Step 4: Transparent Encryption** — All subsequent `read`/`write`/`send`/`recv`
on the socket are transparently encrypted/decrypted by the kernel.

## Supported Cipher Suites

| Cipher Suite | TLS Version |
|-------------|-------------|
| `TLS_AES_256_GCM_SHA384` | 1.3 |
| `TLS_AES_128_GCM_SHA256` | 1.3 |
| `TLS_CHACHA20_POLY1305_SHA256` | 1.3 |
| `TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384` | 1.2 |
| `TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256` | 1.2 |
| `TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256` | 1.2 |

## Using TlsStream

`TlsStream::handshake()` performs a client-side TLS handshake:

```rust,no_run
use std::net::Ipv4Addr;
use std::sync::Arc;

use rivio::memory::io::IoRequirements;
use rivio::net::TcpStream;
use rivio::prelude::*;
use rivio_ktls::prelude::*;
use rivio::uring::Ipv4SocketAddr;

#[rivio::main]
async fn main() {
    // Connect to a remote server
    let addr = Ipv4SocketAddr::new(Ipv4Addr::new(93, 184, 215, 14), 443);
    let socket = TcpStream::connect(addr).await.unwrap();

    // Build a rustls ClientConfig with system root certificates
    let mut root_store = RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let mut client_config = ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth();
    // Required: enable secret extraction so kTLS can install session keys.
    client_config.enable_secret_extraction = true;
    let config = Arc::new(client_config);

    let domain = ServerName::try_from("example.com")
        .expect("valid DNS name")
        .to_owned();
    let alpn = vec![b"http/1.1".to_vec()];

    let tls = TlsStream::handshake(
        socket,
        domain,
        config,
        alpn,
        IoRequirements::default(),
    ).await.unwrap();

    // After handshake, all I/O is transparently encrypted by the kernel
    println!("Negotiated ALPN: {:?}", tls.alpn_protocol());
}
```

For server-side TLS, use `TlsStream::accept()`:

```rust,no_run
use std::net::Ipv4Addr;
use std::sync::Arc;

use rivio::memory::io::IoRequirements;
use rivio::net::{TcpListener, TcpStream};
use rivio::prelude::*;
use rivio_ktls::prelude::*;
use rivio_ktls::rustls;
use rivio::uring::Ipv4SocketAddr;

#[rivio::main]
async fn main() {
    let addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 8443);
    let listener = TcpListener::bind(addr).await.unwrap();
    let socket = listener.accept(Default::default()).await.unwrap();

    let server_config: Arc<rustls::ServerConfig> = todo!("load cert and key");

    let tls = TlsStream::accept(
        socket,
        server_config,
        IoRequirements::default(),
    ).await.unwrap();
}
```

## ALPN Negotiation

Application-Layer Protocol Negotiation (ALPN) selects the application protocol
during the handshake. Common values:

- `b"h2"` — HTTP/2
- `b"http/1.1"` — HTTP/1.1

After the handshake, check what was negotiated:

```rust,no_run
use rivio_ktls::TlsStream;
use rivio_ktls::rustls::client::ClientConnectionData;
use rivio::net::TcpStream;
use rivio::uring::Ipv4SocketAddr;

fn main() {
    let tls: TlsStream<TcpStream<Ipv4SocketAddr>, ClientConnectionData> = todo!("perform handshake first");
    match tls.alpn_protocol() {
        Some(b"h2") => { /* use HTTP/2 */ },
        _ => { /* fall back to HTTP/1.1 */ },
    }
}
```

## Control Messages and Alerts

After kTLS is installed, TLS control messages (alerts, post-handshake messages
like `NewSessionTicket`) are delivered as out-of-band data via `recvmsg` with a
`TLS_GET_RECORD_TYPE` control message. `TlsStream` handles these transparently:

- **Fatal alerts** — cause connection closure
- **Warning alerts** — logged and ignored
- **Post-handshake messages** — forwarded to rustls for processing

## Feature Flags

| Feature | Default | Description |
|---------|---------|-------------|
| `aws_lc_rs` | yes | AWS-LC cryptographic backend |
| `ring` | no | ring cryptographic backend |

## Example Binaries

- [`crates/http/examples/client.rs`](../crates/http/examples/client.rs) — HTTPS client (TLS for `https://` URIs)
- [`crates/http/examples/server.rs`](../crates/http/examples/server.rs) — HTTPS server with certificate/key arguments

## Related Topics

- [Networking](networking.md) — TCP connections that TLS wraps
- [HTTP](http.md) — HTTPS client/server using TlsStream
- [Memory Management](memory.md) — IoRequirements for TLS buffer alignment

## External References

- [kTLS kernel documentation](https://www.kernel.org/doc/html/latest/networking/tls.html)
- [kTLS offload (kernel docs)](https://www.kernel.org/doc/html/latest/networking/tls-offload.html)
- [RFC 8446 — TLS 1.3](https://www.rfc-editor.org/rfc/rfc8446)
- [rustls documentation](https://docs.rs/rustls/)
- [ktls-sys crate](https://docs.rs/ktls-sys/)
