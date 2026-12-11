//! Kernel version detection and cfg flag emission for the rivio ecosystem.
//!
//! This crate is intended to be used as a **build-dependency**. Any crate that needs
//! `kernel_*` cfg flags — including `rivio` and user crates — should
//! call [`emit_kernel_cfg_flags`] in its `build.rs`:
//!
//! ```no_run
//! // build.rs
//! rivio_kernel_cfg::emit_kernel_cfg_flags();
//! ```
//!
//! # Flags
//!
//! The following cumulative cfg flags are emitted based on the detected kernel version:
//!
//! | Flag | Kernel | Operations unlocked |
//! |------|--------|-------------------|
//! | `kernel_5_6` | >= 5.6 | Baseline (read, write, openat, close, statx, send, recv, ...) |
//! | `kernel_5_7` | >= 5.7 | Splice |
//! | `kernel_5_11` | >= 5.11 | Filesystem manipulation (renameat, unlinkat, mkdirat, symlinkat, linkat) |
//! | `kernel_5_19` | >= 5.19 | Socket, UringCmd, multishot accept/recv |
//! | `kernel_6_0` | >= 6.0 | Multishot timeout |
//! | `kernel_6_1` | >= 6.1 | Multishot read, multishot recvmsg, STATX_DIOALIGN |
//! | `kernel_6_7` | >= 6.7 | SetSocketOpt, GetSocketOpt (socket options via URING_CMD) |
//! | `kernel_6_9` | >= 6.9 | Ftruncate |
//! | `kernel_6_11` | >= 6.11 | Bind, Listen |
//! | `kernel_6_13` | >= 6.13 | GetSockName (async getsockname via URING_CMD) |
//!
//! Flags are cumulative: targeting 6.13 emits all of `kernel_5_6`, `kernel_5_19`,
//! `kernel_6_0`, `kernel_6_1`, `kernel_6_9`, `kernel_6_11`, and `kernel_6_13`.
//!
//! # `latest` value
//!
//! When setting `RIVIO_KERNEL_VERSION` to `latest`, all kernel-version gated features
//! will be available.
//!
//! # Version Detection
//!
//! Priority:
//! 1. `RIVIO_KERNEL_VERSION` environment variable (for cross-compilation or CI)
//! 2. `uname -r` output (build host kernel)
//!
//! If the detected version is below 5.6, a `kernel_too_old` flag is emitted which
//! should trigger a `compile_error!` in the consuming crate.

use version_compare::Version;

/// A kernel version milestone that gates io_uring operations.
pub struct Milestone {
    /// The kernel version string (e.g. "5.19").
    pub version: &'static str,
    /// The cfg flag name emitted when this milestone is reached (e.g. "kernel_5_19").
    pub cfg_flag: &'static str,
}

/// Cumulative kernel milestones. Each unlocks operations introduced
/// at or before that kernel version.
pub const MILESTONES: &[Milestone] = &[
    Milestone {
        version: "5.6",
        cfg_flag: "kernel_5_6",
    },
    Milestone {
        version: "5.7",
        cfg_flag: "kernel_5_7",
    },
    Milestone {
        version: "5.11",
        cfg_flag: "kernel_5_11",
    },
    Milestone {
        version: "5.19",
        cfg_flag: "kernel_5_19",
    },
    Milestone {
        version: "6.0",
        cfg_flag: "kernel_6_0",
    },
    Milestone {
        version: "6.1",
        cfg_flag: "kernel_6_1",
    },
    Milestone {
        version: "6.7",
        cfg_flag: "kernel_6_7",
    },
    Milestone {
        version: "6.9",
        cfg_flag: "kernel_6_9",
    },
    Milestone {
        version: "6.11",
        cfg_flag: "kernel_6_11",
    },
    Milestone {
        version: "6.13",
        cfg_flag: "kernel_6_13",
    },
];

/// Returns the latest known milestone's version.
const fn latest_version() -> &'static str {
    MILESTONES.last().unwrap().version
}

/// Minimum supported kernel version. Below this, a `kernel_too_old` flag is emitted.
pub const MINIMUM_VERSION: &str = "5.6";

/// Detects the target kernel version and emits `cargo:rustc-cfg` flags.
///
/// Emits cumulative flags: targeting 6.11 emits `kernel_5_6`, `kernel_5_19`,
/// `kernel_6_1`, `kernel_6_9`, and `kernel_6_11`.
///
/// If the detected version is below 5.6, emits a `kernel_too_old` flag
/// that triggers a `compile_error!` in the consuming crate's `lib.rs`.
///
/// # Panics
///
/// Panics if the kernel version cannot be detected (no env var and `uname` fails)
/// or if the version string cannot be parsed.
pub fn emit_kernel_cfg_flags() {
    // Register all possible cfg flags (suppresses unknown-cfg warnings)
    for milestone in MILESTONES {
        println!("cargo::rustc-check-cfg=cfg({})", milestone.cfg_flag);
    }
    println!("cargo::rustc-check-cfg=cfg(kernel_too_old)");

    // Re-run if env var changes
    println!("cargo::rerun-if-env-changed=RIVIO_KERNEL_VERSION");

    let version_str = detect_kernel_version();
    let version = Version::from(&version_str).unwrap_or_else(|| {
        panic!("failed to parse kernel version: {version_str:?}");
    });

    let minimum = Version::from(MINIMUM_VERSION).unwrap();
    if version < minimum {
        println!("cargo::rustc-cfg=kernel_too_old");
        return;
    }

    // Emit cumulative flags
    for milestone in MILESTONES {
        let milestone_ver = Version::from(milestone.version).unwrap();
        if version >= milestone_ver {
            println!("cargo::rustc-cfg={}", milestone.cfg_flag);
        }
    }
}

fn detect_kernel_version() -> String {
    if std::env::var("DOCS_RS").is_ok() {
        return latest_version().to_string();
    }

    // Priority 1: environment variable override
    if let Ok(ver) = std::env::var("RIVIO_KERNEL_VERSION") {
        if ver == "latest" {
            return latest_version().to_string();
        }
        return ver;
    }

    // Priority 2: uname -r
    let output = std::process::Command::new("uname")
        .arg("-r")
        .output()
        .expect("failed to run `uname -r`");
    String::from_utf8(output.stdout).expect("`uname -r` output is not valid UTF-8")
}
