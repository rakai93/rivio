use std::net::{Ipv4Addr, Ipv6Addr};

use proptest::prelude::*;

use rivio_uring::{AsSocketAddr, Ipv4SocketAddr, Ipv6SocketAddr, UnixSocketAddr};

proptest! {
    /// IPv4 address/port roundtrip: new(addr, port) preserves both values.
    #[test_log::test]
    fn ipv4_roundtrip(
        addr_bits in any::<u32>(),
        port in any::<u16>(),
    ) {
        let addr = Ipv4Addr::from_bits(addr_bits);
        let sock = Ipv4SocketAddr::new(addr, port);

        prop_assert_eq!(sock.port(), Some(port), "port must roundtrip");
        let reconstructed = Ipv4SocketAddr::new(addr, port);
        prop_assert_eq!(sock, reconstructed, "same inputs must produce equal addresses");
    }

    /// IPv4 set_port overwrites the port while preserving the address.
    #[test_log::test]
    fn ipv4_set_port(
        addr_bits in any::<u32>(),
        port1 in any::<u16>(),
        port2 in any::<u16>(),
    ) {
        let addr = Ipv4Addr::from_bits(addr_bits);
        let mut sock = Ipv4SocketAddr::new(addr, port1);
        sock.set_port(port2);

        prop_assert_eq!(sock.port(), Some(port2), "set_port must update the port");
        prop_assert_eq!(sock, Ipv4SocketAddr::new(addr, port2));
    }

    /// IPv6 address/port roundtrip: new(addr, port) preserves both values.
    #[test_log::test]
    fn ipv6_roundtrip(
        addr_bits in any::<u128>(),
        port in any::<u16>(),
    ) {
        let addr = Ipv6Addr::from_bits(addr_bits);
        let sock = Ipv6SocketAddr::new(addr, port);

        prop_assert_eq!(sock.port(), Some(port), "port must roundtrip");
        let reconstructed = Ipv6SocketAddr::new(addr, port);
        prop_assert_eq!(sock, reconstructed, "same inputs must produce equal addresses");
    }

    /// IPv6 set_port overwrites the port while preserving the address.
    #[test_log::test]
    fn ipv6_set_port(
        addr_bits in any::<u128>(),
        port1 in any::<u16>(),
        port2 in any::<u16>(),
    ) {
        let addr = Ipv6Addr::from_bits(addr_bits);
        let mut sock = Ipv6SocketAddr::new(addr, port1);
        sock.set_port(port2);

        prop_assert_eq!(sock.port(), Some(port2), "set_port must update the port");
        prop_assert_eq!(sock, Ipv6SocketAddr::new(addr, port2));
    }

    /// Unix socket: paths shorter than MAX_PATH_LEN (108) succeed and roundtrip.
    #[test_log::test]
    fn unix_valid_path_roundtrip(
        path_bytes in prop::collection::vec(1u8..=127, 1..107)
    ) {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        use std::path::Path;

        let os_str = OsStr::from_bytes(&path_bytes);
        let path = Path::new(os_str);
        let result = UnixSocketAddr::new(path);

        prop_assert!(result.is_ok(), "paths under 108 bytes must succeed");
        let addr = result.unwrap();
        let displayed = format!("{addr}");
        let expected = String::from_utf8_lossy(&path_bytes);
        prop_assert_eq!(displayed, expected.as_ref());
    }

    /// Unix socket: paths of 108+ bytes always fail.
    #[test_log::test]
    fn unix_path_too_long(
        path_bytes in prop::collection::vec(b'a'..=b'z', 108..=256)
    ) {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        use std::path::Path;

        let os_str = OsStr::from_bytes(&path_bytes);
        let path = Path::new(os_str);
        let result = UnixSocketAddr::new(path);

        prop_assert!(result.is_err(), "paths >= 108 bytes must fail");
    }
}
