//! Socket domain and type definitions shared across the crate.
//!
//! These types are used both by socket operations ([`crate::op::Socket`], when available)
//! and by the socket address system ([`crate::socket_addr`]) which is always present.

use bitflags::bitflags;

/// A socket's domain, see the related [man page].
///
/// [man page]: https://www.man7.org/linux/man-pages/man2/socket.2.html
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum SocketDomain {
    Unspec = libc::AF_UNSPEC,
    Unix = libc::AF_UNIX,
    Inet = libc::AF_INET,
    Ax25 = libc::AF_AX25,
    Ipx = libc::AF_IPX,
    AppleTalk = libc::AF_APPLETALK,
    X25 = libc::AF_X25,
    Inet6 = libc::AF_INET6,
    DECNet = libc::AF_DECnet,
    Key = libc::AF_KEY,
    Netlink = libc::AF_NETLINK,
    Packet = libc::AF_PACKET,
    RDS = libc::AF_RDS,
    PPPox = libc::AF_PPPOX,
    LLC = libc::AF_LLC,
    IB = libc::AF_IB,
    MPLS = libc::AF_MPLS,
    CAN = libc::AF_CAN,
    TIPC = libc::AF_TIPC,
    Bluetooth = libc::AF_BLUETOOTH,
    Alg = libc::AF_ALG,
    VSock = libc::AF_VSOCK,
    XDP = libc::AF_XDP,
}

impl SocketDomain {
    /// Returns the raw `libc` value for this domain.
    #[inline]
    pub fn as_raw(self) -> i32 {
        self as i32
    }
}

bitflags! {
    /// A socket's type, see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man2/socket.2.html
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    #[allow(deprecated)]
    pub struct SocketType: i32 {
        const STREAM = libc::SOCK_STREAM;
        const DGRAM = libc::SOCK_DGRAM;
        const SEQPACKET = libc::SOCK_SEQPACKET;
        const RAW = libc::SOCK_RAW;
        const RDM = libc::SOCK_RDM;
        const PACKET = libc::SOCK_PACKET;

        const NONBLOCK = libc::SOCK_NONBLOCK;
        const CLOEXEC = libc::SOCK_CLOEXEC;
    }
}

impl SocketType {
    /// Returns the raw `libc` value for this socket type.
    #[inline]
    pub fn as_raw(self) -> i32 {
        self.bits()
    }
}

/// Protocol level for socket options, see the related [man page].
///
/// [man page]: https://www.man7.org/linux/man-pages/man2/setsockopt.2.html
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum SocketOptLevel {
    /// Socket-level options (`SOL_SOCKET`).
    Socket = libc::SOL_SOCKET,
    /// TCP-level options (`SOL_TCP` / `IPPROTO_TCP`).
    Tcp = libc::IPPROTO_TCP,
    /// IP-level options (`SOL_IP` / `IPPROTO_IP`).
    Ip = libc::IPPROTO_IP,
    /// IPv6-level options (`IPPROTO_IPV6`).
    Ipv6 = libc::IPPROTO_IPV6,
    /// TLS-level options (`SOL_TLS`).
    Tls = libc::SOL_TLS,
}

impl SocketOptLevel {
    /// Returns the raw `libc` value for this level.
    #[inline]
    pub fn as_raw(self) -> i32 {
        self as i32
    }
}

/// Socket option names, see the related [man page].
///
/// Option names are only unique within their protocol level — different levels
/// may reuse the same numeric value (e.g. `TCP_NODELAY` and `TLS_TX` are both 1).
///
/// [man page]: https://www.man7.org/linux/man-pages/man7/socket.7.html
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SocketOpt {
    /// Allow multiple sockets to bind to the same port (`SO_REUSEPORT`).
    ReusePort,
    /// Allow binding to an address in `TIME_WAIT` state (`SO_REUSEADDR`).
    ReuseAddr,
    /// Disable Nagle's algorithm for TCP (`TCP_NODELAY`).
    TcpNoDelay,
    /// Keep connections alive (`SO_KEEPALIVE`).
    KeepAlive,
    /// Enable the TLS Upper Layer Protocol on a TCP socket (`TCP_ULP`).
    TcpUlp,
    /// Install the transmit cipher key for kTLS (`TLS_TX`).
    TlsTx,
    /// Install the receive cipher key for kTLS (`TLS_RX`).
    TlsRx,
}

impl SocketOpt {
    /// Returns the raw `libc` value for this option.
    #[inline]
    pub fn as_raw(self) -> i32 {
        match self {
            Self::ReusePort => libc::SO_REUSEPORT,
            Self::ReuseAddr => libc::SO_REUSEADDR,
            Self::TcpNoDelay => libc::TCP_NODELAY,
            Self::KeepAlive => libc::SO_KEEPALIVE,
            Self::TcpUlp => libc::TCP_ULP,
            Self::TlsTx => libc::TLS_TX,
            Self::TlsRx => libc::TLS_RX,
        }
    }
}

/// Trait for types that can serve as a socket option value passed to `setsockopt(2)`.
///
/// # Safety
///
/// The pointer returned by [`as_opt_ptr`](SocketOptValue::as_opt_ptr) must remain
/// valid for [`opt_len()`](SocketOptValue::opt_len) bytes for the entire lifetime
/// of `&self`. Since the operation struct is pinned, this means the data must
/// either be embedded in `self` (moved into the operation) or reference `'static`
/// memory.
pub unsafe trait SocketOptValue: std::fmt::Debug + 'static {
    /// Returns a pointer to the option value data.
    fn as_opt_ptr(&self) -> *const std::os::raw::c_void;

    /// Returns the byte length of the option value.
    fn opt_len(&self) -> i32;
}

// SAFETY: `&self` points to the i32 stored inline in the pinned struct.
// The pointer remains valid as long as `self` exists.
unsafe impl SocketOptValue for i32 {
    #[inline]
    fn as_opt_ptr(&self) -> *const std::os::raw::c_void {
        std::ptr::from_ref(self).cast()
    }

    #[inline]
    fn opt_len(&self) -> i32 {
        4
    }
}

// SAFETY: The slice references `'static` memory which outlives any operation.
unsafe impl SocketOptValue for &'static [u8] {
    #[inline]
    fn as_opt_ptr(&self) -> *const std::os::raw::c_void {
        self.as_ptr().cast()
    }

    #[inline]
    #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
    fn opt_len(&self) -> i32 {
        // Socket option values are always small (< 1 KiB); truncation is not a concern.
        self.len() as i32
    }
}

// SAFETY: The array reference points to `'static` memory which outlives any operation.
unsafe impl<const N: usize> SocketOptValue for &'static [u8; N] {
    #[inline]
    fn as_opt_ptr(&self) -> *const std::os::raw::c_void {
        self.as_ptr().cast()
    }

    #[inline]
    #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
    fn opt_len(&self) -> i32 {
        // Socket option values are always small (< 1 KiB); truncation is not a concern.
        N as i32
    }
}
