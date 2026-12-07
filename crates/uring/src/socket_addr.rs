//! Socket address types for `io_uring` network operations.
//!
//! This module provides concrete socket address types ([`Ipv4SocketAddr`],
//! [`Ipv6SocketAddr`], [`UnixSocketAddr`], [`AnySocketAddr`]) and the
//! [`AsSocketAddr`] trait that all address types implement. The
//! [`IntoSocketAddr`] helper trait enables ergonomic address conversion.

use std::{
    ffi::CStr,
    fmt::{Debug, Display},
    mem::MaybeUninit,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6},
    os::unix::ffi::OsStrExt,
    path::Path,
};

use error_stack::IntoReport;
use libc::{c_char, in_addr, in_port_t, in6_addr};
use rivio_liburing_sys::{sockaddr, socklen_t};

use crate::{Result, socket_types::SocketDomain};

/// Trait implemented by types that can be used as socket addresses.
///
/// # Safety
///
/// This trait is unsafe because implementations must ensure that
/// `MaybeUninit<impl AsSocketAddr>` is a valid slot for operations to write socket
/// addresses into. This means that size and alignment of an implementation
/// must be equal to those of [`sockaddr`].
///
/// As a side effect, it is always valid to cast between pointers or references
/// of any [`AsSocketAddr`] implementation and [`sockaddr`].
pub unsafe trait AsSocketAddr:
    Copy + Default + Debug + Display + Sized + Unpin + 'static
{
    #[doc(hidden)]
    const __ASSERT_SIZE: () = {
        assert!(
            std::mem::size_of::<Self>() == std::mem::size_of::<sockaddr>(),
            "Invalid size"
        );
        assert!(
            std::mem::align_of::<Self>() == std::mem::align_of::<sockaddr>(),
            "Invalid alignment"
        );
    };

    /// Returns the name length to pass to the kernel.
    fn name_len() -> u32 {
        std::mem::size_of::<Self>()
            .try_into()
            .expect("struct too large")
    }

    /// Returns the domain of this socket.
    fn socket_domain(&self) -> SocketDomain;

    /// Assumes that a maybe uninitialized slot of this type is initialized
    /// using the length that was returned by an operation.
    ///
    /// # Safety
    ///
    /// The caller must ensure that the maybe uninitialized memory actually contains
    /// a valid instance, at least in the first `len` bytes.
    ///
    /// # Panics
    ///
    /// Implementations are allowed to panic if any precondition is not met.
    unsafe fn assume_init_mut(this: &mut MaybeUninit<Self>, len: socklen_t) -> &mut Self;

    /// Returns the port stored in this socket address, if this address family supports ports.
    fn port(&self) -> Option<u16>;
}

/// Helper trait that allows to uniquely determine which [`AsSocketAddr`] type to use based on a passed argument.
///
/// This trait can be used over [`Into`] to aid the compiler when inferring a socket address type.
pub trait IntoSocketAddr: Sized {
    type SocketAddr: AsSocketAddr + From<Self>;

    #[inline]
    fn into_socket_addr(self) -> Self::SocketAddr {
        Self::SocketAddr::from(self)
    }
}

impl<A: AsSocketAddr> IntoSocketAddr for A {
    type SocketAddr = A;
}

impl IntoSocketAddr for &Path {
    type SocketAddr = UnixSocketAddr;
}

impl IntoSocketAddr for std::path::PathBuf {
    type SocketAddr = UnixSocketAddr;
}

impl IntoSocketAddr for &std::path::PathBuf {
    type SocketAddr = UnixSocketAddr;
}

impl IntoSocketAddr for std::net::SocketAddrV4 {
    type SocketAddr = Ipv4SocketAddr;
}

impl IntoSocketAddr for (Ipv4Addr, u16) {
    type SocketAddr = Ipv4SocketAddr;
}

impl IntoSocketAddr for std::net::SocketAddrV6 {
    type SocketAddr = Ipv6SocketAddr;
}

impl IntoSocketAddr for (Ipv6Addr, u16) {
    type SocketAddr = Ipv6SocketAddr;
}

impl IntoSocketAddr for std::net::SocketAddr {
    type SocketAddr = AnySocketAddr;
}

impl IntoSocketAddr for (IpAddr, u16) {
    type SocketAddr = AnySocketAddr;
}

/// Marker type to signal that no socket address is given or requested.
///
/// Use this type as the address parameter `A` for operations where no address
/// is needed. Since it is a zero-sized type, the kernel will not attempt to
/// write any address data.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, derive_more::Display)]
#[display("none")]
pub struct NoSocketAddr;

// SAFETY: `NoSocketAddr` is a zero-sized type which is properly handled
unsafe impl AsSocketAddr for NoSocketAddr {
    // Override the size/alignment assertion since ZSTs don't match sockaddr layout
    const __ASSERT_SIZE: () = ();

    fn name_len() -> u32 {
        0
    }

    fn socket_domain(&self) -> SocketDomain {
        SocketDomain::Unspec
    }

    unsafe fn assume_init_mut(this: &mut MaybeUninit<Self>, len: socklen_t) -> &mut Self {
        assert_eq!(
            len, 0,
            "`NoSocketAddr::assume_init_mut` called with a length other than 0"
        );
        // SAFETY: NoSocketAddr is a ZST, so MaybeUninit<NoSocketAddr> is always valid to assume initialized
        unsafe { MaybeUninit::assume_init_mut(this) }
    }

    fn port(&self) -> Option<u16> {
        None
    }
}

/// A unix socket address (a filesystem path) to connect to.
// Same layout as `sockaddr_un` but with a non-zero family value
#[derive(Clone, Copy)]
#[repr(C)]
pub struct UnixSocketAddr {
    sun_family: u16, // sa_family_t,
    sun_path: [c_char; Self::MAX_PATH_LEN],
}

impl Default for UnixSocketAddr {
    fn default() -> Self {
        Self::ANON
    }
}

impl UnixSocketAddr {
    /// Maximum path length including the terminating null character.
    const MAX_PATH_LEN: usize = 108;

    /// The family identifier for this socket address type.
    #[allow(clippy::cast_possible_truncation)] // AF_UNIX is a small constant (1) that fits in u16
    const FAMILY: u16 = libc::AF_UNIX as u16;

    /// The anonymous unix socket address without a path.
    pub const ANON: Self = Self {
        sun_family: Self::FAMILY,
        sun_path: [0; Self::MAX_PATH_LEN],
    };

    /// Creates a new unix socket address using the given path.
    ///
    /// # Errors
    ///
    /// This method fails if the path exceeds the maximum path length.
    #[inline]
    pub fn new(path: impl AsRef<Path>) -> Result<Self> {
        let str = path.as_ref().as_os_str();
        if str.len() < Self::MAX_PATH_LEN {
            // SAFETY: u8 and i8 (c_char) have identical size and alignment; reinterpreting
            // the byte slice as a signed char slice is always valid.
            let bytes = unsafe { &*(std::ptr::from_ref(str.as_bytes()) as *const [i8]) };
            let mut result = Self {
                sun_family: Self::FAMILY,
                sun_path: [0; Self::MAX_PATH_LEN],
            };
            result.sun_path[..bytes.len()].copy_from_slice(bytes);
            Ok(result)
        } else {
            Err(std::io::Error::from(std::io::ErrorKind::InvalidInput).into_report())
        }
    }

    #[inline]
    fn as_cstr(&self) -> &CStr {
        // SAFETY: The path is a valid C str.
        unsafe { CStr::from_ptr(&raw const self.sun_path[0]) }
    }
}

impl<P: AsRef<Path>> From<P> for UnixSocketAddr {
    #[inline]
    fn from(value: P) -> Self {
        Self::new(value).expect("path too long")
    }
}

impl Debug for UnixSocketAddr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnixSocketAddr")
            .field("addr", &self.as_cstr())
            .finish()
    }
}

impl Display for UnixSocketAddr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // SAFETY: The path is a valid C str.
        let addr = unsafe { CStr::from_ptr(&raw const self.sun_path[0]) };
        write!(f, "{}", addr.to_string_lossy())
    }
}

impl PartialEq for UnixSocketAddr {
    fn eq(&self, other: &Self) -> bool {
        self.as_cstr() == other.as_cstr()
    }
}

// SAFETY: This struct is `#[repr(transparent)]`
unsafe impl AsSocketAddr for UnixSocketAddr {
    fn socket_domain(&self) -> SocketDomain {
        SocketDomain::Unix
    }

    unsafe fn assume_init_mut(this: &mut MaybeUninit<Self>, len: socklen_t) -> &mut Self {
        if (len as usize) < std::mem::size_of_val(&Self::FAMILY) {
            // No address was provided (e.g. anonymous peer) — write the anonymous address
            this.write(Self::ANON)
        } else {
            // SAFETY: The first member of this struct is a (non-zero) u16 which should be filled
            let family = unsafe { this.as_mut_ptr().cast::<u16>().read() };
            assert_eq!(
                family,
                Self::FAMILY,
                "address family mismatch for UnixSocketAddr"
            );
            // SAFETY: The length and family type have been checked
            let result = unsafe { MaybeUninit::assume_init_mut(this) };
            // Terminating null is sometimes not set
            let path_len = len as usize - std::mem::size_of_val(&Self::FAMILY);
            result.sun_path[path_len] = 0;
            result
        }
    }

    fn port(&self) -> Option<u16> {
        None
    }
}

/// An IPv4 socket address to connect to.
// Same layout as `sockaddr_in` but with a non-zero family value
#[derive(Clone, Copy)]
#[repr(C)]
#[allow(clippy::struct_field_names)]
pub struct Ipv4SocketAddr {
    sin_family: u16, // sa_family_t,
    sin_port: in_port_t,
    sin_addr: in_addr,
    sin_zero: [u8; 8],
}

impl Default for Ipv4SocketAddr {
    fn default() -> Self {
        Self::new(Ipv4Addr::from_bits(0), 0)
    }
}

impl Ipv4SocketAddr {
    /// The family identifier for this socket address type.
    #[allow(clippy::cast_possible_truncation)] // AF_INET is a small constant (2) that fits in u16
    const FAMILY: u16 = libc::AF_INET as u16;

    /// Creates a new IPv4 socket address.
    #[inline]
    pub fn new(addr: Ipv4Addr, port: u16) -> Self {
        Self {
            sin_family: Self::FAMILY,
            sin_port: port.to_be(),
            sin_addr: in_addr {
                s_addr: addr.to_bits().to_be(),
            },
            sin_zero: [0; 8],
        }
    }

    /// Sets the port on this socket address.
    #[inline]
    pub fn set_port(&mut self, port: u16) {
        self.sin_port = port.to_be();
    }

    #[inline]
    fn to_addr_and_port(self) -> (Ipv4Addr, u16) {
        (
            Ipv4Addr::from_bits(u32::from_ne_bytes(self.sin_addr.s_addr.to_be_bytes())),
            self.port().unwrap(),
        )
    }
}

impl From<std::net::SocketAddrV4> for Ipv4SocketAddr {
    #[inline]
    fn from(value: std::net::SocketAddrV4) -> Self {
        Self::new(*value.ip(), value.port())
    }
}

impl From<(Ipv4Addr, u16)> for Ipv4SocketAddr {
    #[inline]
    fn from((addr, port): (Ipv4Addr, u16)) -> Self {
        Self::new(addr, port)
    }
}

impl Debug for Ipv4SocketAddr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (ip_addr, port) = self.to_addr_and_port();
        let addr = format!("{ip_addr}:{port}");
        f.debug_struct("Ipv4SocketAddr")
            .field("addr", &addr)
            .finish()
    }
}

impl Display for Ipv4SocketAddr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (ip_addr, port) = self.to_addr_and_port();
        write!(f, "{ip_addr}:{port}")
    }
}

impl PartialEq for Ipv4SocketAddr {
    fn eq(&self, other: &Self) -> bool {
        self.to_addr_and_port() == other.to_addr_and_port()
    }
}

// SAFETY: This struct is `#[repr(transparent)]`
unsafe impl AsSocketAddr for Ipv4SocketAddr {
    fn socket_domain(&self) -> SocketDomain {
        SocketDomain::Inet
    }

    unsafe fn assume_init_mut(this: &mut MaybeUninit<Self>, len: socklen_t) -> &mut Self {
        if len == 0 {
            // No address was provided — write the default address
            return this.write(Self::default());
        }
        assert!(
            len as usize == std::mem::size_of::<Self>(),
            "address length mismatch for Ipv4SocketAddr; expected {}, got {len}",
            std::mem::size_of::<Self>()
        );
        // SAFETY: The first member of this struct is a (non-zero) u16 which should be filled
        let family = unsafe { this.as_mut_ptr().cast::<u16>().read() };
        assert_eq!(
            family,
            Self::FAMILY,
            "address family mismatch for Ipv4SocketAddr"
        );
        // SAFETY: The length and family type have been checked
        unsafe { MaybeUninit::assume_init_mut(this) }
    }

    fn port(&self) -> Option<u16> {
        Some(u16::from_be(self.sin_port))
    }
}

impl std::net::ToSocketAddrs for Ipv4SocketAddr {
    type Iter = std::iter::Once<std::net::SocketAddr>;

    #[inline]
    fn to_socket_addrs(&self) -> std::io::Result<Self::Iter> {
        Ok(std::iter::once(self.to_addr_and_port().into()))
    }
}

/// An IPv6 socket address to connect to.
// Same layout as `sockaddr_in6` but with a non-zero family value
#[derive(Clone, Copy)]
#[repr(C)]
#[allow(clippy::struct_field_names)]
pub struct Ipv6SocketAddr {
    sin6_family: u16, // sa_family_t,
    sin6_port: in_port_t,
    sin6_flowinfo: u32,
    sin6_addr: in6_addr,
    sin6_scope_id: u32,
}

impl Default for Ipv6SocketAddr {
    fn default() -> Self {
        Self::new(Ipv6Addr::from_bits(0), 0)
    }
}

impl Ipv6SocketAddr {
    /// The family identifier for this socket address type.
    #[allow(clippy::cast_possible_truncation)] // AF_INET6 is a small constant (10) that fits in u16
    const FAMILY: u16 = libc::AF_INET6 as u16;

    /// Creates a new IPv6 socket address.
    // TODO: Add flow info and scope ID
    #[inline]
    pub fn new(addr: Ipv6Addr, port: u16) -> Self {
        Self {
            sin6_family: Self::FAMILY,
            sin6_port: port.to_be(),
            sin6_flowinfo: 0,
            sin6_addr: in6_addr {
                s6_addr: addr.to_bits().to_be_bytes(),
            },
            sin6_scope_id: 0,
        }
    }

    /// Sets the port on this socket address.
    #[inline]
    pub fn set_port(&mut self, port: u16) {
        self.sin6_port = port.to_be();
    }

    #[inline]
    fn to_addr_and_port(self) -> (Ipv6Addr, u16) {
        (
            Ipv6Addr::from_bits(u128::from_be_bytes(self.sin6_addr.s6_addr)),
            self.port().unwrap(),
        )
    }
}

impl From<std::net::SocketAddrV6> for Ipv6SocketAddr {
    #[inline]
    fn from(value: std::net::SocketAddrV6) -> Self {
        Self::new(*value.ip(), value.port())
    }
}

impl From<(Ipv6Addr, u16)> for Ipv6SocketAddr {
    #[inline]
    fn from((addr, port): (Ipv6Addr, u16)) -> Self {
        Self::new(addr, port)
    }
}

impl Debug for Ipv6SocketAddr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (ip_addr, port) = self.to_addr_and_port();
        let addr = format!("{ip_addr}:{port}");
        f.debug_struct("Ipv4SocketAddr")
            .field("addr", &addr)
            .finish()
    }
}

impl Display for Ipv6SocketAddr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (ip_addr, port) = self.to_addr_and_port();
        write!(f, "{ip_addr}:{port}")
    }
}

impl PartialEq for Ipv6SocketAddr {
    fn eq(&self, other: &Self) -> bool {
        self.to_addr_and_port() == other.to_addr_and_port()
    }
}

// SAFETY: This struct is `#[repr(transparent)]`
unsafe impl AsSocketAddr for Ipv6SocketAddr {
    fn socket_domain(&self) -> SocketDomain {
        SocketDomain::Inet6
    }

    unsafe fn assume_init_mut(this: &mut MaybeUninit<Self>, len: socklen_t) -> &mut Self {
        if len == 0 {
            // No address was provided — write the default address
            return this.write(Self::default());
        }
        assert!(
            len as usize == std::mem::size_of::<Self>(),
            "address length mismatch for Ipv6SocketAddr; expected {}, got {len}",
            std::mem::size_of::<Self>()
        );
        // SAFETY: The first member of this struct is a (non-zero) u16 which should be filled
        let family = unsafe { this.as_mut_ptr().cast::<u16>().read() };
        assert_eq!(
            family,
            Self::FAMILY,
            "address family mismatch for Ipv6SocketAddr"
        );
        // SAFETY: The length and family type have been checked
        unsafe { MaybeUninit::assume_init_mut(this) }
    }

    fn port(&self) -> Option<u16> {
        Some(u16::from_be(self.sin6_port))
    }
}

impl std::net::ToSocketAddrs for Ipv6SocketAddr {
    type Iter = std::iter::Once<std::net::SocketAddr>;

    #[inline]
    fn to_socket_addrs(&self) -> std::io::Result<Self::Iter> {
        Ok(std::iter::once(self.to_addr_and_port().into()))
    }
}

/// Any of the available socket addresses.
///
/// This type is the easiest to use, but comes with additional indirections.
// Invariant: All structs have a family member using the first 2 bytes,
// so we can access any variant to determine the family, then access the correct variant.
// The `unspec` variant uses family=0 to represent "no address provided".
#[derive(Clone, Copy)]
#[repr(C)]
pub union AnySocketAddr {
    unspec: UnspecSocketAddr,
    unix: UnixSocketAddr,
    ipv4: Ipv4SocketAddr,
    ipv6: Ipv6SocketAddr,
}

impl Default for AnySocketAddr {
    fn default() -> Self {
        Self {
            unspec: UnspecSocketAddr::ZERO,
        }
    }
}

/// Internal variant of [`AnySocketAddr`] representing an unspecified/absent address.
///
/// Uses family value 0 (`AF_UNSPEC`) to indicate that no address was provided by the kernel.
#[derive(Clone, Copy)]
#[repr(C)]
struct UnspecSocketAddr {
    family: u16, // always 0
    _padding: [u8; std::mem::size_of::<UnixSocketAddr>() - std::mem::size_of::<u16>()],
}

impl UnspecSocketAddr {
    const ZERO: Self = Self {
        family: 0,
        _padding: [0; std::mem::size_of::<UnixSocketAddr>() - std::mem::size_of::<u16>()],
    };
}

impl AnySocketAddr {
    /// An unspecified socket address, representing the absence of an address.
    ///
    /// This value is returned when an operation completes without providing a
    /// peer address (e.g., EOF on a connected stream socket).
    pub const UNSPEC: Self = Self {
        unspec: UnspecSocketAddr::ZERO,
    };

    /// Returns `true` if this address has an unspecified family (no address was provided).
    pub fn is_unspec(&self) -> bool {
        // SAFETY: See union documentation for invariant — first 2 bytes are the family
        unsafe { self.unspec.family == 0 }
    }

    /// Returns a reference to the inner unix socket address, if it is one.
    pub fn as_unix(&self) -> Option<&UnixSocketAddr> {
        // SAFETY: See union documentation for invariant
        unsafe {
            if self.unix.sun_family == UnixSocketAddr::FAMILY {
                Some(&self.unix)
            } else {
                None
            }
        }
    }

    /// Returns a reference to the inner IPv4 socket address, if it is one.
    pub fn as_ipv4(&self) -> Option<&Ipv4SocketAddr> {
        // SAFETY: See union documentation for invariant
        unsafe {
            if self.ipv4.sin_family == Ipv4SocketAddr::FAMILY {
                Some(&self.ipv4)
            } else {
                None
            }
        }
    }

    /// Returns a reference to the inner IPv6 socket address, if it is one.
    pub fn as_ipv6(&self) -> Option<&Ipv6SocketAddr> {
        // SAFETY: See union documentation for invariant
        unsafe {
            if self.ipv6.sin6_family == Ipv6SocketAddr::FAMILY {
                Some(&self.ipv6)
            } else {
                None
            }
        }
    }
}

macro_rules! delegate {
    ($self:ident, $addr:ident, $block:expr, $unspec:expr) => {{
        // SAFETY: See union documentation for invariant
        let family = unsafe { $self.unspec.family };
        match family {
            0 => $unspec,
            UnixSocketAddr::FAMILY => {
                // SAFETY: This is the correct variant
                let $addr = unsafe { &$self.unix };
                $block
            }
            Ipv4SocketAddr::FAMILY => {
                // SAFETY: This is the correct variant
                let $addr = unsafe { &$self.ipv4 };
                $block
            }
            Ipv6SocketAddr::FAMILY => {
                // SAFETY: This is the correct variant
                let $addr = unsafe { &$self.ipv6 };
                $block
            }
            _ => unreachable!(),
        }
    }};
}

impl From<std::net::SocketAddr> for AnySocketAddr {
    #[inline]
    fn from(value: std::net::SocketAddr) -> Self {
        match value {
            std::net::SocketAddr::V4(addr) => Self { ipv4: addr.into() },
            std::net::SocketAddr::V6(addr) => Self { ipv6: addr.into() },
        }
    }
}

impl From<(IpAddr, u16)> for AnySocketAddr {
    #[inline]
    fn from((addr, port): (IpAddr, u16)) -> Self {
        match addr {
            IpAddr::V4(addr) => Self {
                ipv4: (addr, port).into(),
            },
            IpAddr::V6(addr) => Self {
                ipv6: (addr, port).into(),
            },
        }
    }
}

impl From<SocketAddrV4> for AnySocketAddr {
    #[inline]
    fn from(addr: SocketAddrV4) -> Self {
        Self { ipv4: addr.into() }
    }
}

impl From<SocketAddrV6> for AnySocketAddr {
    #[inline]
    fn from(addr: SocketAddrV6) -> Self {
        Self { ipv6: addr.into() }
    }
}

impl From<UnixSocketAddr> for AnySocketAddr {
    fn from(value: UnixSocketAddr) -> Self {
        Self { unix: value }
    }
}

impl From<Ipv4SocketAddr> for AnySocketAddr {
    fn from(value: Ipv4SocketAddr) -> Self {
        Self { ipv4: value }
    }
}

impl From<Ipv6SocketAddr> for AnySocketAddr {
    fn from(value: Ipv6SocketAddr) -> Self {
        Self { ipv6: value }
    }
}

impl Debug for AnySocketAddr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        delegate!(
            self,
            addr,
            write!(f, "{addr:?}"),
            write!(f, "AnySocketAddr {{ unspec }}")
        )
    }
}

impl Display for AnySocketAddr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        delegate!(self, addr, write!(f, "{addr}"), write!(f, "unspec"))
    }
}

impl PartialEq for AnySocketAddr {
    fn eq(&self, other: &Self) -> bool {
        // SAFETY: See union documentation for invariant
        unsafe {
            let families = (self.unspec.family, other.unspec.family);
            match families {
                (0, 0) => true,
                (UnixSocketAddr::FAMILY, UnixSocketAddr::FAMILY) => self.unix.eq(&other.unix),
                (Ipv4SocketAddr::FAMILY, Ipv4SocketAddr::FAMILY) => self.ipv4.eq(&other.ipv4),
                (Ipv6SocketAddr::FAMILY, Ipv6SocketAddr::FAMILY) => self.ipv6.eq(&other.ipv6),
                _ => false,
            }
        }
    }
}

// SAFETY: `#[repr(transparent)]` on unions is unstable, so we use `#[repr(C)]`
// which also hopefully does the job
unsafe impl AsSocketAddr for AnySocketAddr {
    fn socket_domain(&self) -> SocketDomain {
        delegate!(self, addr, addr.socket_domain(), SocketDomain::Unspec)
    }

    unsafe fn assume_init_mut(this: &mut MaybeUninit<Self>, len: socklen_t) -> &mut Self {
        if (len as usize) < std::mem::size_of::<u16>() {
            // No address was provided — write the unspec variant (family=0)
            // SAFETY: UnspecSocketAddr has the same layout as the union
            unsafe {
                this.as_mut_ptr()
                    .cast::<UnspecSocketAddr>()
                    .write(UnspecSocketAddr::ZERO);
            }
            // SAFETY: We just wrote a valid UnspecSocketAddr at this location
            return unsafe { &mut *this.as_mut_ptr().cast::<Self>() };
        }
        // SAFETY:
        // * The first member of all variants is a (non-zero) u16 which can be read
        // * Because all variants have the same layout, the following operations are safe:
        // ** Casting between `MaybeUninit<Self>` and `MaybeUninit<Variant>`
        // ** Calling `assume_init_mut` on any variant
        // ** Casting a `&mut Variant` to `&mut Self`
        unsafe {
            let family = this.as_mut_ptr().cast::<u16>().read();
            match family {
                UnixSocketAddr::FAMILY => {
                    let this = &mut *this.as_mut_ptr().cast::<MaybeUninit<UnixSocketAddr>>();
                    let unix = UnixSocketAddr::assume_init_mut(this, len);
                    &mut *std::ptr::from_mut(unix).cast()
                }
                Ipv4SocketAddr::FAMILY => {
                    let this = &mut *this.as_mut_ptr().cast::<MaybeUninit<Ipv4SocketAddr>>();
                    let ipv4 = Ipv4SocketAddr::assume_init_mut(this, len);
                    &mut *std::ptr::from_mut(ipv4).cast()
                }
                Ipv6SocketAddr::FAMILY => {
                    let this = &mut *this.as_mut_ptr().cast::<MaybeUninit<Ipv6SocketAddr>>();
                    let ipv6 = Ipv6SocketAddr::assume_init_mut(this, len);
                    &mut *std::ptr::from_mut(ipv6).cast()
                }
                _ => panic!("unknown address family in AnySocketAddr: {family}"),
            }
        }
    }

    fn port(&self) -> Option<u16> {
        delegate!(self, addr, addr.port(), None)
    }
}

/// Zero-sized type representing the absence of a control message buffer.
///
/// Use this as the `CmsgBuffer` associated type for [`SendMsgKind`](crate::op::SendMsgKind) /
/// [`RecvMsgKind`](crate::op::RecvMsgKind) implementations that do not carry control messages.
/// Analogous to [`NoSocketAddr`] for the address type parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NoCmsg;

impl bytes::Buf for NoCmsg {
    fn remaining(&self) -> usize {
        0
    }

    fn chunk(&self) -> &[u8] {
        &[]
    }

    fn advance(&mut self, cnt: usize) {
        assert!(cnt == 0, "cannot advance NoCmsg");
    }
}

// SAFETY: `remaining_mut()` always returns 0, so `advance_mut` will never be called
// with a non-zero value.
unsafe impl bytes::BufMut for NoCmsg {
    fn remaining_mut(&self) -> usize {
        0
    }

    fn chunk_mut(&mut self) -> &mut bytes::buf::UninitSlice {
        // SAFETY: An empty slice is always valid.
        unsafe {
            bytes::buf::UninitSlice::from_raw_parts_mut(std::ptr::NonNull::dangling().as_ptr(), 0)
        }
    }

    unsafe fn advance_mut(&mut self, cnt: usize) {
        assert!(cnt == 0, "cannot advance NoCmsg");
    }
}

// SAFETY: NoCmsg has zero capacity. chunk() returns an empty slice with no backing memory.
unsafe impl crate::memory::StableBuf for NoCmsg {}
// SAFETY: NoCmsg has zero capacity. chunk_mut() returns a dangling empty slice — no allocation.
unsafe impl crate::memory::StableBufMut for NoCmsg {}

#[cfg(test)]
mod tests {
    use std::{
        mem::MaybeUninit,
        net::{SocketAddr, SocketAddrV4, SocketAddrV6, ToSocketAddrs},
        path::PathBuf,
    };

    use libc::{in_addr, in6_addr, sockaddr_in, sockaddr_in6, sockaddr_un};

    use super::*;

    // NoSocketAddr

    #[test_log::test]
    fn test_no_socket_addr_assume_init_mut_returns_unit() {
        let mut uninit = MaybeUninit::<NoSocketAddr>::uninit();
        // SAFETY: Safe to call with length 0 — NoSocketAddr is a ZST
        let addr = unsafe { NoSocketAddr::assume_init_mut(&mut uninit, 0) };
        assert_eq!(
            *addr, NoSocketAddr,
            "NoSocketAddr::assume_init_mut should return NoSocketAddr"
        );
    }

    // UnixSocketAddr

    #[test_log::test]
    fn test_unix_socket_addr_default_is_anon() {
        let addr = UnixSocketAddr::default();
        assert!(
            addr.as_cstr().is_empty(),
            "default should be the anonymous address"
        );
    }

    #[test_log::test]
    fn test_unix_socket_addr_anon_has_no_port() {
        let addr = UnixSocketAddr::ANON;
        assert_eq!(addr.port(), None, "unix sockets have no port");
    }

    #[test_log::test]
    fn test_unix_socket_addr_new_stores_path() {
        let addr = UnixSocketAddr::new("/foo/bar").expect("failed to create unix socket address");
        assert_eq!(
            addr.as_cstr(),
            c"/foo/bar",
            "path should be stored correctly"
        );
        assert!(
            format!("{addr:?}").contains("/foo/bar"),
            "Debug should include the path"
        );
        assert_eq!(
            format!("{addr}"),
            "/foo/bar",
            "Display should show the path"
        );
        assert_eq!(addr.port(), None, "unix sockets have no port");
    }

    #[test_log::test]
    fn test_unix_socket_addr_path_at_max_length_fits() {
        let path = "/this/path/is/exactly/107/characters/long/so/it/should/barely/fit/and/we/can/test/the/terminating/null/char";
        let addr = UnixSocketAddr::new(path).expect("path should fit within 107 bytes + null");
        assert_eq!(
            addr.as_cstr().to_bytes().len(),
            107,
            "path should be stored completely"
        );
    }

    #[test_log::test]
    fn test_unix_socket_addr_path_too_long_errors() {
        let path = "/this/path/is/way/too/long/to/fit/into/a/unix/socket/address/and/will/never/work/because/the/character/limit/is/108";
        let err = UnixSocketAddr::new(path).expect_err("should fail for path exceeding 107 bytes");
        assert_eq!(
            err.current_context().kind(),
            std::io::ErrorKind::InvalidInput,
        );
    }

    #[test_log::test]
    fn test_unix_socket_addr_from_path_ref() {
        let path: &Path = "/foo/bar".as_ref();
        let addr = path.into_socket_addr();
        assert_eq!(addr.as_cstr(), c"/foo/bar");
    }

    #[test_log::test]
    fn test_unix_socket_addr_from_pathbuf() {
        let path = PathBuf::from("/foo/bar");
        let addr = path.into_socket_addr();
        assert_eq!(addr.as_cstr(), c"/foo/bar");
    }

    #[test_log::test]
    #[allow(clippy::cast_possible_truncation)]
    fn test_unix_socket_addr_assume_init_mut_reads_kernel_written_address() {
        let mut uninit = MaybeUninit::<UnixSocketAddr>::uninit();
        let ptr = uninit.as_mut_ptr();

        let mut data = sockaddr_un {
            sun_family: libc::AF_UNIX as u16,
            sun_path: [0; UnixSocketAddr::MAX_PATH_LEN],
        };
        let path_data = c"/foo/bars0MeGarb4geDaT4".to_bytes_with_nul();
        // SAFETY: Casting byte slice to i8 slice is valid for path data
        unsafe {
            data.sun_path[..path_data.len()]
                .copy_from_slice(&*(std::ptr::from_ref(path_data) as *const [i8]));
        }
        // SAFETY: Pointer is valid; UnixSocketAddr has same layout as sockaddr_un
        let addr = unsafe {
            ptr.cast::<sockaddr_un>().write(data);
            UnixSocketAddr::assume_init_mut(&mut uninit, std::mem::size_of::<u16>() as u32 + 8)
        };
        assert_eq!(
            addr.as_cstr(),
            c"/foo/bar",
            "path should be truncated by the reported length"
        );
    }

    #[test_log::test]
    #[allow(clippy::cast_possible_truncation)]
    fn test_unix_socket_addr_assume_init_mut_returns_anon_for_zero_length() {
        let mut uninit = MaybeUninit::<UnixSocketAddr>::uninit();
        let ptr = uninit.as_mut_ptr();

        let data = sockaddr_un {
            sun_family: libc::AF_UNIX as u16,
            sun_path: [0; UnixSocketAddr::MAX_PATH_LEN],
        };
        // SAFETY: Pointer is valid
        let addr = unsafe {
            ptr.cast::<sockaddr_un>().write(data);
            UnixSocketAddr::assume_init_mut(&mut uninit, 0)
        };
        assert_eq!(*addr, UnixSocketAddr::ANON, "length 0 should return ANON");
    }

    #[test_log::test]
    #[should_panic(expected = "address family mismatch")]
    #[allow(clippy::cast_possible_truncation)]
    fn test_unix_socket_addr_assume_init_mut_panics_for_wrong_family() {
        let mut uninit = MaybeUninit::<UnixSocketAddr>::uninit();
        let ptr = uninit.as_mut_ptr();

        let data = sockaddr_un {
            sun_family: libc::AF_INET as u16, // wrong family
            sun_path: [0; UnixSocketAddr::MAX_PATH_LEN],
        };
        // SAFETY: Pointer is valid
        unsafe {
            ptr.cast::<sockaddr_un>().write(data);
            UnixSocketAddr::assume_init_mut(&mut uninit, std::mem::size_of::<u16>() as u32);
        }
    }

    // Ipv4SocketAddr

    #[test_log::test]
    fn test_ipv4_socket_addr_default_is_all_zeros() {
        let addr = Ipv4SocketAddr::default();
        assert_eq!(
            addr.to_addr_and_port(),
            (Ipv4Addr::from_bits(0), 0),
            "default should be 0.0.0.0:0"
        );
        assert_eq!(addr.port(), Some(0));
    }

    #[test_log::test]
    fn test_ipv4_socket_addr_new_stores_address_and_port() {
        let mut addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 123);
        addr.set_port(124);
        assert_eq!(
            addr.to_addr_and_port(),
            (Ipv4Addr::LOCALHOST, 124),
            "address and port should be stored correctly"
        );
        assert!(
            format!("{addr:?}").contains("127.0.0.1:124"),
            "Debug should include address"
        );
        assert_eq!(
            format!("{addr}"),
            "127.0.0.1:124",
            "Display should show address:port"
        );
        assert_eq!(addr.port(), Some(124));
    }

    #[test_log::test]
    fn test_ipv4_socket_addr_from_std_socket_addr_v4() {
        let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 123).into_socket_addr();
        assert_eq!(addr.to_addr_and_port(), (Ipv4Addr::LOCALHOST, 123));
    }

    #[test_log::test]
    fn test_ipv4_socket_addr_from_tuple() {
        let addr = (Ipv4Addr::LOCALHOST, 123).into_socket_addr();
        assert_eq!(addr.to_addr_and_port(), (Ipv4Addr::LOCALHOST, 123));
    }

    #[test_log::test]
    fn test_ipv4_socket_addr_to_socket_addrs_returns_single_addr() {
        let addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 123);
        let mut iter = addr.to_socket_addrs().expect("should produce an iterator");
        assert_eq!(
            iter.next(),
            Some(SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 123)))
        );
        assert_eq!(iter.next(), None, "should produce exactly one address");
    }

    #[test_log::test]
    #[allow(clippy::cast_possible_truncation)]
    fn test_ipv4_socket_addr_assume_init_mut_reads_kernel_written_address() {
        let mut uninit = MaybeUninit::<Ipv4SocketAddr>::uninit();
        let ptr = uninit.as_mut_ptr();

        let data = sockaddr_in {
            sin_family: libc::AF_INET as u16,
            sin_port: u16::to_be(123),
            sin_addr: in_addr {
                s_addr: Ipv4Addr::LOCALHOST.to_bits().to_be(),
            },
            sin_zero: [0; 8],
        };
        // SAFETY: Pointer is valid; Ipv4SocketAddr has same layout as sockaddr_in
        let addr = unsafe {
            ptr.cast::<sockaddr_in>().write(data);
            Ipv4SocketAddr::assume_init_mut(&mut uninit, std::mem::size_of::<sockaddr_in>() as u32)
        };
        assert_eq!(addr.to_addr_and_port(), (Ipv4Addr::LOCALHOST, 123));
    }

    #[test_log::test]
    #[should_panic(expected = "address family mismatch")]
    #[allow(clippy::cast_possible_truncation)]
    fn test_ipv4_socket_addr_assume_init_mut_panics_for_wrong_family() {
        let mut uninit = MaybeUninit::<Ipv4SocketAddr>::uninit();
        let ptr = uninit.as_mut_ptr();

        let data = sockaddr_in {
            sin_family: libc::AF_INET6 as u16, // wrong family
            sin_port: u16::to_be(123),
            sin_addr: in_addr {
                s_addr: Ipv4Addr::LOCALHOST.to_bits().to_be(),
            },
            sin_zero: [0; 8],
        };
        // SAFETY: Pointer is valid
        unsafe {
            ptr.cast::<sockaddr_in>().write(data);
            Ipv4SocketAddr::assume_init_mut(&mut uninit, std::mem::size_of::<sockaddr_in>() as u32);
        }
    }

    #[test_log::test]
    #[should_panic(expected = "address length mismatch")]
    #[allow(clippy::cast_possible_truncation)]
    fn test_ipv4_socket_addr_assume_init_mut_panics_for_wrong_length() {
        let mut uninit = MaybeUninit::<Ipv4SocketAddr>::uninit();
        let ptr = uninit.as_mut_ptr();

        let data = sockaddr_in {
            sin_family: libc::AF_INET as u16,
            sin_port: u16::to_be(123),
            sin_addr: in_addr {
                s_addr: Ipv4Addr::LOCALHOST.to_bits().to_be(),
            },
            sin_zero: [0; 8],
        };
        // SAFETY: Pointer is valid
        unsafe {
            ptr.cast::<sockaddr_in>().write(data);
            Ipv4SocketAddr::assume_init_mut(
                &mut uninit,
                std::mem::size_of::<sockaddr_in>() as u32 + 1, // too large
            );
        }
    }

    // Ipv6SocketAddr

    #[test_log::test]
    fn test_ipv6_socket_addr_default_is_all_zeros() {
        let addr = Ipv6SocketAddr::default();
        assert_eq!(
            addr.to_addr_and_port(),
            (Ipv6Addr::from_bits(0), 0),
            "default should be [::]:0"
        );
        assert_eq!(addr.port(), Some(0));
    }

    #[test_log::test]
    fn test_ipv6_socket_addr_new_stores_address_and_port() {
        let mut addr = Ipv6SocketAddr::new(Ipv6Addr::LOCALHOST, 123);
        addr.set_port(124);
        assert_eq!(addr.to_addr_and_port(), (Ipv6Addr::LOCALHOST, 124));
        assert!(
            format!("{addr:?}").contains("::1:124"),
            "Debug should include address"
        );
        assert_eq!(
            format!("{addr}"),
            "::1:124",
            "Display should show address:port"
        );
        assert_eq!(addr.port(), Some(124));
    }

    #[test_log::test]
    fn test_ipv6_socket_addr_from_std_socket_addr_v6() {
        let addr = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 123, 0, 0).into_socket_addr();
        assert_eq!(addr.to_addr_and_port(), (Ipv6Addr::LOCALHOST, 123));
    }

    #[test_log::test]
    fn test_ipv6_socket_addr_from_tuple() {
        let addr = (Ipv6Addr::LOCALHOST, 123).into_socket_addr();
        assert_eq!(addr.to_addr_and_port(), (Ipv6Addr::LOCALHOST, 123));
    }

    #[test_log::test]
    fn test_ipv6_socket_addr_to_socket_addrs_returns_single_addr() {
        let addr = Ipv6SocketAddr::new(Ipv6Addr::LOCALHOST, 123);
        let mut iter = addr.to_socket_addrs().expect("should produce an iterator");
        assert_eq!(
            iter.next(),
            Some(SocketAddr::V6(SocketAddrV6::new(
                Ipv6Addr::LOCALHOST,
                123,
                0,
                0
            )))
        );
        assert_eq!(iter.next(), None, "should produce exactly one address");
    }

    #[test_log::test]
    #[allow(clippy::cast_possible_truncation)]
    fn test_ipv6_socket_addr_assume_init_mut_reads_kernel_written_address() {
        let mut uninit = MaybeUninit::<Ipv6SocketAddr>::uninit();
        let ptr = uninit.as_mut_ptr();

        let data = sockaddr_in6 {
            sin6_family: libc::AF_INET6 as u16,
            sin6_port: u16::to_be(123),
            sin6_flowinfo: 0,
            sin6_addr: in6_addr {
                s6_addr: Ipv6Addr::LOCALHOST.to_bits().to_be_bytes(),
            },
            sin6_scope_id: 0,
        };
        // SAFETY: Pointer is valid; Ipv6SocketAddr has same layout as sockaddr_in6
        let addr = unsafe {
            ptr.cast::<sockaddr_in6>().write(data);
            Ipv6SocketAddr::assume_init_mut(&mut uninit, std::mem::size_of::<sockaddr_in6>() as u32)
        };
        assert_eq!(addr.to_addr_and_port(), (Ipv6Addr::LOCALHOST, 123));
    }

    #[test_log::test]
    #[should_panic(expected = "address family mismatch")]
    #[allow(clippy::cast_possible_truncation)]
    fn test_ipv6_socket_addr_assume_init_mut_panics_for_wrong_family() {
        let mut uninit = MaybeUninit::<Ipv6SocketAddr>::uninit();
        let ptr = uninit.as_mut_ptr();

        let data = sockaddr_in6 {
            sin6_family: libc::AF_INET as u16, // wrong family
            sin6_port: u16::to_be(123),
            sin6_flowinfo: 0,
            sin6_addr: in6_addr {
                s6_addr: Ipv6Addr::LOCALHOST.to_bits().to_be_bytes(),
            },
            sin6_scope_id: 0,
        };
        // SAFETY: Pointer is valid
        unsafe {
            ptr.cast::<sockaddr_in6>().write(data);
            Ipv6SocketAddr::assume_init_mut(
                &mut uninit,
                std::mem::size_of::<sockaddr_in6>() as u32,
            );
        }
    }

    #[test_log::test]
    #[should_panic(expected = "address length mismatch")]
    #[allow(clippy::cast_possible_truncation)]
    fn test_ipv6_socket_addr_assume_init_mut_panics_for_wrong_length() {
        let mut uninit = MaybeUninit::<Ipv6SocketAddr>::uninit();
        let ptr = uninit.as_mut_ptr();

        let data = sockaddr_in6 {
            sin6_family: libc::AF_INET6 as u16,
            sin6_port: u16::to_be(123),
            sin6_flowinfo: 0,
            sin6_addr: in6_addr {
                s6_addr: Ipv6Addr::LOCALHOST.to_bits().to_be_bytes(),
            },
            sin6_scope_id: 0,
        };
        // SAFETY: Pointer is valid
        unsafe {
            ptr.cast::<sockaddr_in6>().write(data);
            Ipv6SocketAddr::assume_init_mut(
                &mut uninit,
                std::mem::size_of::<sockaddr_in6>() as u32 + 1,
            );
        }
    }

    // AnySocketAddr — construction

    #[test_log::test]
    fn test_any_socket_addr_from_std_socket_addr_ipv4() {
        let addr = AnySocketAddr::from(SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 123)));
        assert!(addr.as_ipv4().is_some(), "should be recognizable as IPv4");
        assert_eq!(addr.socket_domain(), SocketDomain::Inet);
        assert_eq!(addr.port(), Some(123));
    }

    #[test_log::test]
    fn test_any_socket_addr_from_std_socket_addr_ipv6() {
        let addr = AnySocketAddr::from(SocketAddr::V6(SocketAddrV6::new(
            Ipv6Addr::LOCALHOST,
            123,
            0,
            0,
        )));
        assert!(addr.as_ipv6().is_some(), "should be recognizable as IPv6");
        assert_eq!(addr.socket_domain(), SocketDomain::Inet6);
        assert_eq!(addr.port(), Some(123));
    }

    #[test_log::test]
    fn test_any_socket_addr_from_ipv4_tuple() {
        let addr = AnySocketAddr::from((IpAddr::V4(Ipv4Addr::LOCALHOST), 123));
        assert!(addr.as_ipv4().is_some());
        assert_eq!(addr.socket_domain(), SocketDomain::Inet);
    }

    #[test_log::test]
    fn test_any_socket_addr_from_ipv6_tuple() {
        let addr = AnySocketAddr::from((IpAddr::V6(Ipv6Addr::LOCALHOST), 123));
        assert!(addr.as_ipv6().is_some());
        assert_eq!(addr.socket_domain(), SocketDomain::Inet6);
    }

    #[test_log::test]
    fn test_any_socket_addr_from_unix_socket_addr() {
        let unix = UnixSocketAddr::ANON;
        let addr = AnySocketAddr::from(unix);
        assert_eq!(
            addr.as_unix().copied(),
            Some(unix),
            "round-tripping through AnySocketAddr should preserve the address"
        );
        assert_eq!(addr.socket_domain(), SocketDomain::Unix);
        assert_eq!(addr.port(), None);
    }

    #[test_log::test]
    fn test_any_socket_addr_from_ipv4_socket_addr() {
        let ipv4 = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 123);
        let addr = AnySocketAddr::from(ipv4);
        assert_eq!(addr.as_ipv4().copied(), Some(ipv4));
    }

    #[test_log::test]
    fn test_any_socket_addr_from_ipv6_socket_addr() {
        let ipv6 = Ipv6SocketAddr::new(Ipv6Addr::LOCALHOST, 123);
        let addr = AnySocketAddr::from(ipv6);
        assert_eq!(addr.as_ipv6().copied(), Some(ipv6));
    }

    // AnySocketAddr — type accessors return None for wrong variant

    #[test_log::test]
    fn test_any_socket_addr_as_unix_returns_none_for_ipv4() {
        let addr = AnySocketAddr::from(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 80));
        assert_eq!(
            addr.as_unix(),
            None,
            "as_unix should return None for an IPv4 address"
        );
    }

    #[test_log::test]
    fn test_any_socket_addr_as_ipv4_returns_none_for_unix() {
        let addr = AnySocketAddr::from(UnixSocketAddr::ANON);
        assert_eq!(
            addr.as_ipv4(),
            None,
            "as_ipv4 should return None for a unix address"
        );
    }

    #[test_log::test]
    fn test_any_socket_addr_as_ipv6_returns_none_for_ipv4() {
        let addr = AnySocketAddr::from(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 80));
        assert_eq!(
            addr.as_ipv6(),
            None,
            "as_ipv6 should return None for an IPv4 address"
        );
    }

    // AnySocketAddr — equality

    #[test_log::test]
    fn test_any_socket_addr_equality_same_unix() {
        let a = AnySocketAddr::from(UnixSocketAddr::new("/tmp/sock").unwrap());
        let b = AnySocketAddr::from(UnixSocketAddr::new("/tmp/sock").unwrap());
        assert_eq!(a, b, "same unix path should be equal");
    }

    #[test_log::test]
    fn test_any_socket_addr_equality_same_ipv4() {
        let a = AnySocketAddr::from(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 80));
        let b = AnySocketAddr::from(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 80));
        assert_eq!(a, b, "same IPv4 address should be equal");
    }

    #[test_log::test]
    fn test_any_socket_addr_equality_same_ipv6() {
        let a = AnySocketAddr::from(Ipv6SocketAddr::new(Ipv6Addr::LOCALHOST, 80));
        let b = AnySocketAddr::from(Ipv6SocketAddr::new(Ipv6Addr::LOCALHOST, 80));
        assert_eq!(a, b, "same IPv6 address should be equal");
    }

    #[test_log::test]
    fn test_any_socket_addr_inequality_different_families() {
        let unix = AnySocketAddr::from(UnixSocketAddr::ANON);
        let ipv4 = AnySocketAddr::from(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 80));
        assert_ne!(unix, ipv4, "different address families should not be equal");
    }

    // AnySocketAddr — formatting

    #[rstest::rstest]
    #[case::unix(UnixSocketAddr::new("/foo").unwrap(), "/foo")]
    #[case::ipv4(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 123), "127.0.0.1:123")]
    #[case::ipv6(Ipv6SocketAddr::new(Ipv6Addr::LOCALHOST, 123), "::1:123")]
    #[test_log::test]
    fn test_any_socket_addr_debug(
        #[case] source: impl Into<AnySocketAddr>,
        #[case] should_contain: &str,
    ) {
        let addr = source.into();
        assert!(
            format!("{addr:?}").contains(should_contain),
            "Debug should contain the address"
        );
    }

    #[rstest::rstest]
    #[case::unix(UnixSocketAddr::new("/foo").unwrap(), "/foo")]
    #[case::ipv4(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 123), "127.0.0.1:123")]
    #[case::ipv6(Ipv6SocketAddr::new(Ipv6Addr::LOCALHOST, 123), "::1:123")]
    #[test_log::test]
    fn test_any_socket_addr_display(
        #[case] source: impl Into<AnySocketAddr>,
        #[case] display: &str,
    ) {
        let addr = source.into();
        assert_eq!(
            format!("{addr}"),
            display,
            "Display should match expected format"
        );
    }

    // AnySocketAddr — assume_init_mut (kernel-written addresses)

    #[test_log::test]
    #[allow(clippy::cast_possible_truncation)]
    fn test_any_socket_addr_assume_init_mut_returns_unspec_for_zero_length() {
        let mut uninit = MaybeUninit::<AnySocketAddr>::uninit();
        let ptr = uninit.as_mut_ptr();
        // SAFETY: Pointer is valid
        let addr = unsafe {
            ptr.cast::<sockaddr_un>().write(std::mem::zeroed());
            AnySocketAddr::assume_init_mut(&mut uninit, 0)
        };
        assert!(addr.is_unspec(), "zero length should return unspec address");
        assert_eq!(
            *addr,
            AnySocketAddr::UNSPEC,
            "zero length should equal UNSPEC constant"
        );
    }

    #[test_log::test]
    #[allow(clippy::cast_possible_truncation)]
    fn test_any_socket_addr_assume_init_mut_dispatches_to_unix() {
        let mut uninit = MaybeUninit::<AnySocketAddr>::uninit();
        let ptr = uninit.as_mut_ptr();

        let mut data = sockaddr_un {
            sun_family: libc::AF_UNIX as u16,
            sun_path: [0; UnixSocketAddr::MAX_PATH_LEN],
        };
        let path_data = c"/foo/bars0MeGarb4geDaT4".to_bytes_with_nul();
        // SAFETY: Casting byte slice to i8 slice is valid
        unsafe {
            data.sun_path[..path_data.len()]
                .copy_from_slice(&*(std::ptr::from_ref(path_data) as *const [i8]));
        }
        // SAFETY: Pointer is valid
        let addr = unsafe {
            ptr.cast::<sockaddr_un>().write(data);
            AnySocketAddr::assume_init_mut(&mut uninit, std::mem::size_of::<u16>() as u32 + 8)
        };
        let unix = addr.as_unix().expect("expected unix socket address");
        assert_eq!(unix.as_cstr(), c"/foo/bar");
    }

    #[test_log::test]
    #[allow(clippy::cast_possible_truncation)]
    fn test_any_socket_addr_assume_init_mut_dispatches_to_ipv4() {
        let mut uninit = MaybeUninit::<AnySocketAddr>::uninit();
        let ptr = uninit.as_mut_ptr();

        let data = sockaddr_in {
            sin_family: libc::AF_INET as u16,
            sin_port: u16::to_be(123),
            sin_addr: in_addr {
                s_addr: Ipv4Addr::LOCALHOST.to_bits().to_be(),
            },
            sin_zero: [0; 8],
        };
        // SAFETY: Pointer is valid
        let addr = unsafe {
            ptr.cast::<sockaddr_in>().write(data);
            AnySocketAddr::assume_init_mut(&mut uninit, std::mem::size_of::<sockaddr_in>() as u32)
        };
        let ipv4 = addr.as_ipv4().expect("expected IPv4 socket address");
        assert_eq!(ipv4.to_addr_and_port(), (Ipv4Addr::LOCALHOST, 123));
    }

    #[test_log::test]
    #[allow(clippy::cast_possible_truncation)]
    fn test_any_socket_addr_assume_init_mut_dispatches_to_ipv6() {
        let mut uninit = MaybeUninit::<AnySocketAddr>::uninit();
        let ptr = uninit.as_mut_ptr();

        let data = sockaddr_in6 {
            sin6_family: libc::AF_INET6 as u16,
            sin6_port: u16::to_be(123),
            sin6_flowinfo: 0,
            sin6_addr: in6_addr {
                s6_addr: Ipv6Addr::LOCALHOST.to_bits().to_be_bytes(),
            },
            sin6_scope_id: 0,
        };
        // SAFETY: Pointer is valid
        let addr = unsafe {
            ptr.cast::<sockaddr_in6>().write(data);
            AnySocketAddr::assume_init_mut(&mut uninit, std::mem::size_of::<sockaddr_in6>() as u32)
        };
        let ipv6 = addr.as_ipv6().expect("expected IPv6 socket address");
        assert_eq!(ipv6.to_addr_and_port(), (Ipv6Addr::LOCALHOST, 123));
    }

    #[test_log::test]
    #[should_panic(expected = "unknown address family")]
    #[allow(clippy::cast_possible_truncation)]
    fn test_any_socket_addr_assume_init_mut_panics_for_unknown_family() {
        let mut uninit = MaybeUninit::<AnySocketAddr>::uninit();
        let ptr = uninit.as_mut_ptr();

        // Write a sockaddr with an unknown family value
        let data = sockaddr_in {
            sin_family: 0xFF, // unknown family
            sin_port: 0,
            sin_addr: in_addr { s_addr: 0 },
            sin_zero: [0; 8],
        };
        // SAFETY: Pointer is valid; we're testing the unknown-family rejection path
        unsafe {
            ptr.cast::<sockaddr_in>().write(data);
            AnySocketAddr::assume_init_mut(&mut uninit, std::mem::size_of::<sockaddr_in>() as u32);
        }
    }
}
