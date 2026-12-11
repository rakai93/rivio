//! Conversion of rustls session secrets to Linux kTLS cipher-info structures.
//!
//! After the TLS handshake rustls exposes the per-direction traffic secrets
//! via [`rustls::ConnectionTrafficSecrets`].  This module converts those
//! secrets into the `tls12_crypto_info_*` structures understood by the kernel's
//! `setsockopt(SOL_TLS, TLS_TX/TLS_RX, …)` call.
//!
//! # Supported cipher suites
//!
//! | rustls variant | Kernel structure |
//! |---|---|
//! | `Aes128Gcm` (16-byte key, TLS 1.3) | `tls12_crypto_info_aes_gcm_128` |
//! | `Aes128Gcm` (32-byte key, TLS 1.2) | `tls12_crypto_info_aes_gcm_256` |
//! | `Aes256Gcm` | `tls12_crypto_info_aes_gcm_256` |
//! | `Chacha20Poly1305` | `tls12_crypto_info_chacha20_poly1305` |
//!
//! The `Aes128Gcm` TLS 1.2 case uses the 256-bit kernel structure because
//! rustls's `extract_keys` returns a 32-byte key for that variant (see
//! <https://github.com/rustls/rustls/issues/1833>).

// Respectfully taken from the `ktls` crate.

use ktls_sys::bindings as ktls;
use rustls::{ConnectionTrafficSecrets, SupportedCipherSuite};

use crate::Error;

/// Kernel kTLS cipher-info for one traffic direction (TX or RX).
///
/// Each variant wraps the corresponding `ktls_sys` structure that is passed to
/// `setsockopt(SOL_TLS, TLS_TX/TLS_RX, …)`.  The variant is chosen based on
/// the cipher suite negotiated during the TLS handshake.
///
/// Construct a `CryptoInfo` via the [`TryFrom`] implementation, which takes a
/// `(SupportedCipherSuite, (u64, ConnectionTrafficSecrets))` tuple produced by
/// [`rustls::client::UnbufferedClientConnection::dangerous_into_kernel_connection`] or
/// [`rustls::server::UnbufferedServerConnection::dangerous_into_kernel_connection`].
#[derive(Debug)]
pub enum CryptoInfo {
    /// AES-128-GCM (TLS 1.3 `TLS_AES_128_GCM_SHA256`).
    AesGcm128(ktls::tls12_crypto_info_aes_gcm_128),
    /// AES-256-GCM (TLS 1.3 `TLS_AES_256_GCM_SHA384` and TLS 1.2 suites).
    AesGcm256(ktls::tls12_crypto_info_aes_gcm_256),
    /// ChaCha20-Poly1305.
    Chacha20Poly1305(ktls::tls12_crypto_info_chacha20_poly1305),
}

impl TryFrom<(SupportedCipherSuite, (u64, ConnectionTrafficSecrets))> for CryptoInfo {
    type Error = Error;

    /// Converts a rustls cipher suite and its associated traffic secrets into a
    /// [`CryptoInfo`] value suitable for `setsockopt`.
    ///
    /// The `u64` in the tuple is the current TLS record sequence number
    /// (`rec_seq`); it is stored in big-endian byte order inside the kernel
    /// structure.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnsupportedCipherSuite`] when the `ConnectionTrafficSecrets`
    /// variant is not one of the three supported kinds.  This can only happen
    /// with future rustls releases that add new cipher suites — the enum is
    /// `#[non_exhaustive]`.
    // kTLS cipher_type constants (e.g., TLS_CIPHER_AES_GCM_256 = 52) fit in u16
    #[allow(clippy::cast_possible_truncation)]
    fn try_from(
        (cipher_suite, (seq, secrets)): (SupportedCipherSuite, (u64, ConnectionTrafficSecrets)),
    ) -> Result<Self, Self::Error> {
        let version = match cipher_suite {
            SupportedCipherSuite::Tls12(..) => libc::TLS_1_2_VERSION,
            SupportedCipherSuite::Tls13(..) => libc::TLS_1_3_VERSION,
        };

        let info = Ok(match secrets {
            ConnectionTrafficSecrets::Aes128Gcm { key, iv } => {
                let salt: [u8; 4] = iv
                    .as_ref()
                    .get(..4)
                    .expect("AES-GCM salt is 4 bytes")
                    .try_into()
                    .expect("AES-GCM salt is 4 bytes");
                let nonce: [u8; 8] = iv
                    .as_ref()
                    .get(4..)
                    .expect("AES-GCM iv is 8 bytes")
                    .try_into()
                    .expect("AES-GCM iv is 8 bytes");
                let rec_seq = seq.to_be_bytes();

                if key.as_ref().len() == 16 {
                    // TLS 1.3: genuine 16-byte AES-128 key.
                    CryptoInfo::AesGcm128(ktls::tls12_crypto_info_aes_gcm_128 {
                        info: ktls::tls_crypto_info {
                            version,
                            cipher_type: ktls::TLS_CIPHER_AES_GCM_128 as _,
                        },
                        iv: nonce,
                        key: key
                            .as_ref()
                            .try_into()
                            .expect("AES-GCM-128 key is 16 bytes"),
                        salt,
                        rec_seq,
                    })
                } else {
                    // TLS 1.2: rustls extract_keys returns a 32-byte key for this
                    // variant (see https://github.com/rustls/rustls/issues/1833).
                    CryptoInfo::AesGcm256(ktls::tls12_crypto_info_aes_gcm_256 {
                        info: ktls::tls_crypto_info {
                            version,
                            cipher_type: ktls::TLS_CIPHER_AES_GCM_256 as _,
                        },
                        iv: nonce,
                        key: key
                            .as_ref()
                            .try_into()
                            .expect("AES-GCM-256 key is 32 bytes"),
                        salt,
                        rec_seq,
                    })
                }
            }
            ConnectionTrafficSecrets::Aes256Gcm { key, iv } => {
                CryptoInfo::AesGcm256(ktls::tls12_crypto_info_aes_gcm_256 {
                    info: ktls::tls_crypto_info {
                        version,
                        cipher_type: ktls::TLS_CIPHER_AES_GCM_256 as _,
                    },
                    iv: iv
                        .as_ref()
                        .get(4..)
                        .expect("AES-GCM-256 iv is 8 bytes")
                        .try_into()
                        .expect("AES-GCM-256 iv is 8 bytes"),
                    key: key
                        .as_ref()
                        .try_into()
                        .expect("AES-GCM-256 key is 32 bytes"),
                    salt: iv
                        .as_ref()
                        .get(..4)
                        .expect("AES-GCM-256 salt is 4 bytes")
                        .try_into()
                        .expect("AES-GCM-256 salt is 4 bytes"),
                    rec_seq: seq.to_be_bytes(),
                })
            }
            ConnectionTrafficSecrets::Chacha20Poly1305 { key, iv } => {
                CryptoInfo::Chacha20Poly1305(ktls::tls12_crypto_info_chacha20_poly1305 {
                    info: ktls::tls_crypto_info {
                        version,
                        cipher_type: ktls::TLS_CIPHER_CHACHA20_POLY1305 as _,
                    },
                    iv: iv
                        .as_ref()
                        .try_into()
                        .expect("Chacha20-Poly1305 iv is 12 bytes"),
                    key: key
                        .as_ref()
                        .try_into()
                        .expect("Chacha20-Poly1305 key is 32 bytes"),
                    salt: ktls::__IncompleteArrayField::new(),
                    rec_seq: seq.to_be_bytes(),
                })
            }
            _ => {
                // Forward-compatibility: `ConnectionTrafficSecrets` is `#[non_exhaustive]`.
                // This arm handles cipher suites added by future rustls releases.  It cannot
                // be exercised in unit tests because unknown variants cannot be constructed
                // from outside rustls.
                return Err(Error::UnsupportedCipherSuite(cipher_suite));
            }
        });
        tracing::debug!(?cipher_suite, "Built kTLS crypto info for cipher suite");
        info
    }
}

impl CryptoInfo {
    /// Returns a type-erased pointer to the inner kTLS cipher-info structure.
    ///
    /// The pointer is valid for the lifetime of `self` and points to the first
    /// byte of the correctly-sized struct.  Pass it directly to
    /// `setsockopt(SOL_TLS, TLS_TX/TLS_RX, …)` together with [`CryptoInfo::size`].
    pub fn as_ptr(&self) -> *const libc::c_void {
        match self {
            CryptoInfo::AesGcm128(info) => std::ptr::from_ref(info).cast(),
            CryptoInfo::AesGcm256(info) => std::ptr::from_ref(info).cast(),
            CryptoInfo::Chacha20Poly1305(info) => std::ptr::from_ref(info).cast(),
        }
    }

    /// Returns the byte size of the inner kTLS cipher-info structure.
    ///
    /// Use this as the `optlen` argument to `setsockopt` alongside
    /// [`CryptoInfo::as_ptr`].
    pub fn size(&self) -> usize {
        match self {
            CryptoInfo::AesGcm128(info) => std::mem::size_of_val(info),
            CryptoInfo::AesGcm256(info) => std::mem::size_of_val(info),
            CryptoInfo::Chacha20Poly1305(info) => std::mem::size_of_val(info),
        }
    }
}

// SAFETY: The `CryptoInfo` enum is moved into the pinned operation struct.
// `as_opt_ptr()` returns a pointer to the inner variant data which remains
// stable as long as `self` exists (guaranteed by pinning).
unsafe impl rivio::uring::SocketOptValue for CryptoInfo {
    #[inline]
    fn as_opt_ptr(&self) -> *const std::os::raw::c_void {
        self.as_ptr()
    }

    #[inline]
    #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
    fn opt_len(&self) -> i32 {
        self.size() as i32
    }
}

#[cfg(test)]
#[allow(clippy::cast_possible_truncation)]
mod tests {
    use std::mem;

    use ktls_sys::bindings as ktls;
    use rustls::{
        ConnectionTrafficSecrets,
        crypto::{
            aws_lc_rs::cipher_suite::{
                TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256, TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
                TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256, TLS13_AES_128_GCM_SHA256,
                TLS13_AES_256_GCM_SHA384, TLS13_CHACHA20_POLY1305_SHA256,
            },
            cipher::AeadKey,
        },
    };

    use crate::crypto::CryptoInfo;

    #[repr(C)]
    struct AeadKeyRepr {
        buf: [u8; 32],
        used: usize,
    }

    /// Construct an `AeadKey` with a specific `used` length for testing.
    ///
    /// In production, 16-byte keys are produced internally by rustls's
    /// `AeadKey::new(&[u8])` which is `pub(crate)`. The only public
    /// constructor is `From<[u8; 32]>` (sets `used = 32`). We transmute
    /// from a layout-compatible `#[repr(C)]` mirror struct, with runtime
    /// assertions that validate the assumption.
    fn aead_key_with_len(data: &[u8]) -> AeadKey {
        assert!(data.len() <= 32, "AeadKey supports at most 32 bytes");
        let mut buf = [0u8; 32];
        buf[..data.len()].copy_from_slice(data);
        let repr = AeadKeyRepr {
            buf,
            used: data.len(),
        };
        assert_eq!(
            mem::size_of::<AeadKeyRepr>(),
            mem::size_of::<AeadKey>(),
            "AeadKey layout changed — update this test helper"
        );
        // SAFETY: Size equality is asserted above. If field order differs,
        // the `as_ref().len()` check below will catch it.
        let key: AeadKey = unsafe { mem::transmute(repr) };
        assert_eq!(
            key.as_ref().len(),
            data.len(),
            "AeadKey field order changed — transmute produced wrong `used`"
        );
        key
    }

    // Scenario: rustls quirk — TLS 1.2 AES-128-GCM extract_keys returns a 32-byte key via
    // Aes128Gcm variant; the code promotes this to the AES-256 kernel cipher.

    #[test_log::test]
    fn test_aes_gcm_128_key32_tls12() {
        let secrets = ConnectionTrafficSecrets::Aes128Gcm {
            key: [0; 32].into(),
            iv: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12].into(),
        };
        let info = CryptoInfo::try_from((TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256, (1u64, secrets)))
            .expect("failed to create CryptoInfo");
        let CryptoInfo::AesGcm256(info) = info else {
            panic!("expected AesGcm256 (32-byte key promoted), got {info:?}");
        };
        assert_eq!(info.info.version, libc::TLS_1_2_VERSION, "TLS version");
        assert_eq!(
            info.info.cipher_type,
            ktls::TLS_CIPHER_AES_GCM_256 as _,
            "cipher type"
        );
        assert_eq!(info.iv, [5, 6, 7, 8, 9, 10, 11, 12], "IV");
        assert_eq!(info.key, [0; 32], "key");
        assert_eq!(info.salt, [1, 2, 3, 4], "salt");
        assert_eq!(info.rec_seq, 1u64.to_be_bytes(), "sequence number");
    }

    #[test_log::test]
    fn test_aes_gcm_128_key32_tls13() {
        let secrets = ConnectionTrafficSecrets::Aes128Gcm {
            key: [0; 32].into(),
            iv: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12].into(),
        };
        let info = CryptoInfo::try_from((TLS13_AES_128_GCM_SHA256, (1u64, secrets)))
            .expect("failed to create CryptoInfo");
        let CryptoInfo::AesGcm256(info) = info else {
            panic!("expected AesGcm256 (32-byte key promoted), got {info:?}");
        };
        assert_eq!(info.info.version, libc::TLS_1_3_VERSION, "TLS version");
        assert_eq!(
            info.info.cipher_type,
            ktls::TLS_CIPHER_AES_GCM_256 as _,
            "cipher type"
        );
        assert_eq!(info.iv, [5, 6, 7, 8, 9, 10, 11, 12], "IV");
        assert_eq!(info.key, [0; 32], "key");
        assert_eq!(info.salt, [1, 2, 3, 4], "salt");
        assert_eq!(info.rec_seq, 1u64.to_be_bytes(), "sequence number");
    }

    #[test_log::test]
    fn test_aes_gcm_128_key16_tls13() {
        let secrets = ConnectionTrafficSecrets::Aes128Gcm {
            key: aead_key_with_len(&[0xAA; 16]),
            iv: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12].into(),
        };
        let info = CryptoInfo::try_from((TLS13_AES_128_GCM_SHA256, (42u64, secrets)))
            .expect("failed to create CryptoInfo");
        let CryptoInfo::AesGcm128(info) = info else {
            panic!("expected AesGcm128 (16-byte key), got {info:?}");
        };
        assert_eq!(info.info.version, libc::TLS_1_3_VERSION, "TLS version");
        assert_eq!(
            info.info.cipher_type,
            ktls::TLS_CIPHER_AES_GCM_128 as _,
            "cipher type"
        );
        assert_eq!(info.iv, [5, 6, 7, 8, 9, 10, 11, 12], "IV");
        assert_eq!(info.key, [0xAA; 16], "key");
        assert_eq!(info.salt, [1, 2, 3, 4], "salt");
        assert_eq!(info.rec_seq, 42u64.to_be_bytes(), "sequence number");
    }

    // Scenario: AES-256-GCM cipher suite negotiated, kernel receives 256-bit key material.

    #[test_log::test]
    fn test_aes_gcm_256_tls12() {
        let secrets = ConnectionTrafficSecrets::Aes256Gcm {
            key: [0; 32].into(),
            iv: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12].into(),
        };
        let info = CryptoInfo::try_from((TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384, (1u64, secrets)))
            .expect("failed to create CryptoInfo");
        let CryptoInfo::AesGcm256(info) = info else {
            panic!("expected AesGcm256, got {info:?}");
        };
        assert_eq!(info.info.version, libc::TLS_1_2_VERSION, "TLS version");
        assert_eq!(
            info.info.cipher_type,
            ktls::TLS_CIPHER_AES_GCM_256 as _,
            "cipher type"
        );
        assert_eq!(info.iv, [5, 6, 7, 8, 9, 10, 11, 12], "IV");
        assert_eq!(info.key, [0; 32], "key");
        assert_eq!(info.salt, [1, 2, 3, 4], "salt");
        assert_eq!(info.rec_seq, 1u64.to_be_bytes(), "sequence number");
    }

    #[test_log::test]
    fn test_aes_gcm_256_tls13() {
        let secrets = ConnectionTrafficSecrets::Aes256Gcm {
            key: [0; 32].into(),
            iv: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12].into(),
        };
        let info = CryptoInfo::try_from((TLS13_AES_256_GCM_SHA384, (1u64, secrets)))
            .expect("failed to create CryptoInfo");
        let CryptoInfo::AesGcm256(info) = info else {
            panic!("expected AesGcm256, got {info:?}");
        };
        assert_eq!(info.info.version, libc::TLS_1_3_VERSION, "TLS version");
        assert_eq!(
            info.info.cipher_type,
            ktls::TLS_CIPHER_AES_GCM_256 as _,
            "cipher type"
        );
        assert_eq!(info.iv, [5, 6, 7, 8, 9, 10, 11, 12], "IV");
        assert_eq!(info.key, [0; 32], "key");
        assert_eq!(info.salt, [1, 2, 3, 4], "salt");
        assert_eq!(info.rec_seq, 1u64.to_be_bytes(), "sequence number");
    }

    // Scenario: ChaCha20-Poly1305 cipher suite: full 12-byte IV passed as-is (no salt split).

    #[test_log::test]
    fn test_chacha20_poly1305_tls12() {
        let secrets = ConnectionTrafficSecrets::Chacha20Poly1305 {
            key: [0; 32].into(),
            iv: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12].into(),
        };
        let info =
            CryptoInfo::try_from((TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256, (1u64, secrets)))
                .expect("failed to create CryptoInfo");
        let CryptoInfo::Chacha20Poly1305(info) = info else {
            panic!("expected Chacha20Poly1305, got {info:?}");
        };
        assert_eq!(info.info.version, libc::TLS_1_2_VERSION, "TLS version");
        assert_eq!(
            info.info.cipher_type,
            ktls::TLS_CIPHER_CHACHA20_POLY1305 as _,
            "cipher type"
        );
        assert_eq!(
            info.iv,
            [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
            "full 12-byte IV"
        );
        assert_eq!(info.key, [0; 32], "key");
        assert_eq!(info.rec_seq, 1u64.to_be_bytes(), "sequence number");
    }

    #[test_log::test]
    fn test_chacha20_poly1305_tls13() {
        let secrets = ConnectionTrafficSecrets::Chacha20Poly1305 {
            key: [0; 32].into(),
            iv: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12].into(),
        };
        let info = CryptoInfo::try_from((TLS13_CHACHA20_POLY1305_SHA256, (1u64, secrets)))
            .expect("failed to create CryptoInfo");
        let CryptoInfo::Chacha20Poly1305(info) = info else {
            panic!("expected Chacha20Poly1305, got {info:?}");
        };
        assert_eq!(info.info.version, libc::TLS_1_3_VERSION, "TLS version");
        assert_eq!(
            info.info.cipher_type,
            ktls::TLS_CIPHER_CHACHA20_POLY1305 as _,
            "cipher type"
        );
        assert_eq!(
            info.iv,
            [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
            "full 12-byte IV"
        );
        assert_eq!(info.key, [0; 32], "key");
        assert_eq!(info.rec_seq, 1u64.to_be_bytes(), "sequence number");
    }

    // Scenario: caller passes CryptoInfo to setsockopt — as_ptr must point to the inner struct
    // and size must match so the kernel receives the right number of bytes.

    #[test_log::test]
    fn test_as_ptr_and_size_aes_gcm_128() {
        let secrets = ConnectionTrafficSecrets::Aes128Gcm {
            key: aead_key_with_len(&[0xBB; 16]),
            iv: [0; 12].into(),
        };
        let info = CryptoInfo::try_from((TLS13_AES_128_GCM_SHA256, (0u64, secrets))).unwrap();
        let CryptoInfo::AesGcm128(ref inner) = info else {
            panic!("expected AesGcm128");
        };
        assert_eq!(
            info.as_ptr(),
            std::ptr::from_ref(inner).cast::<libc::c_void>(),
            "as_ptr must point to the inner struct"
        );
        assert_eq!(
            info.size(),
            mem::size_of::<ktls::tls12_crypto_info_aes_gcm_128>(),
            "size must match the inner struct size"
        );
    }

    #[test_log::test]
    fn test_as_ptr_and_size_aes_gcm_256() {
        let secrets = ConnectionTrafficSecrets::Aes256Gcm {
            key: [0; 32].into(),
            iv: [0; 12].into(),
        };
        let info =
            CryptoInfo::try_from((TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384, (0u64, secrets))).unwrap();
        let CryptoInfo::AesGcm256(ref inner) = info else {
            panic!("expected AesGcm256");
        };
        assert_eq!(
            info.as_ptr(),
            std::ptr::from_ref(inner).cast::<libc::c_void>(),
            "as_ptr must point to the inner struct"
        );
        assert_eq!(
            info.size(),
            std::mem::size_of::<ktls::tls12_crypto_info_aes_gcm_256>(),
            "size must match the inner struct size"
        );
    }

    #[test_log::test]
    fn test_as_ptr_and_size_chacha20_poly1305() {
        let secrets = ConnectionTrafficSecrets::Chacha20Poly1305 {
            key: [0; 32].into(),
            iv: [0; 12].into(),
        };
        let info =
            CryptoInfo::try_from((TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256, (0u64, secrets)))
                .unwrap();
        let CryptoInfo::Chacha20Poly1305(ref inner) = info else {
            panic!("expected Chacha20Poly1305");
        };
        assert_eq!(
            info.as_ptr(),
            std::ptr::from_ref(inner).cast::<libc::c_void>(),
            "as_ptr must point to the inner struct"
        );
        assert_eq!(
            info.size(),
            std::mem::size_of::<ktls::tls12_crypto_info_chacha20_poly1305>(),
            "size must match the inner struct size"
        );
    }
}
