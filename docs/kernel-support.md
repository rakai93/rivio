# Kernel Version Support

rivio uses compile-time kernel version detection to gate io_uring operations at their
introduction version. Operations unavailable on the target kernel fall back to blocking
syscalls in rivio, while the underlying rivio-uring types simply do not exist.

## Minimum Kernel Version

**Linux 5.6** is the minimum supported kernel. Building on older kernels produces a
`compile_error!`.

## Milestones

| cfg flag | Kernel | Operations unlocked |
|----------|--------|-------------------|
| `kernel_5_6` | >= 5.6 | Baseline: read, write, openat, close, statx, send, recv, sendmsg, recvmsg, accept, connect, fsync, fallocate, madvise, splice, provide_buffers, cancel, timeout, nop |
| `kernel_5_19` | >= 5.19 | Socket, SetSocketOpt (UringCmd), multishot accept, multishot recv |
| `kernel_6_0` | >= 6.0 | Multishot timeout |
| `kernel_6_1` | >= 6.1 | Multishot read, multishot recvmsg, STATX_DIOALIGN |
| `kernel_6_9` | >= 6.9 | Ftruncate |
| `kernel_6_11` | >= 6.11 | Bind, Listen |

Flags are **cumulative**: targeting kernel 6.11 enables all flags from `kernel_5_6` upward.

## Version Detection

The kernel version is detected at build time by `rivio-kernel-cfg` (a build-dependency):

1. **`RIVIO_KERNEL_VERSION` environment variable** — checked first (for cross-compilation or CI)
2. **`uname -r`** — fallback to the build host's kernel version

Example: building for a 5.19 target on a 6.11 host:
```bash
RIVIO_KERNEL_VERSION=5.19 cargo build
```

## Chainable Trait

The [`Chainable`] trait (enabling `.chain()` for linked io_uring operations) is only
implemented when the underlying operation goes through io_uring. Attempting to chain a
fallback-only operation is a **compile error**.

```rust
// On kernel >= 6.11: compiles and uses kernel-linked SQEs
socket.bind(addr).chain(socket.listen(128)).await?;

// On kernel < 6.11: .chain() is not available — use separate awaits
socket.bind(addr).await?;
socket.listen(128).await?;
```

## Using cfg Flags in User Crates

The `kernel_*` flags do NOT propagate automatically to dependent crates. To use them
in your own code, add `rivio-kernel-cfg` as a build-dependency:

```toml
[build-dependencies]
rivio-kernel-cfg = { git = "..." }
```

```rust
// build.rs
fn main() {
    rivio_kernel_cfg::emit_kernel_cfg_flags();
}
```

Then use `#[cfg(kernel_6_11)]` etc. in your code, or `cfg_if::cfg_if!` for
conditional blocks.

## CI Testing

CI validates correct compilation and behavior at every supported kernel version using a consolidated
job structure (no per-milestone matrix):

**Lint job** — runs `cargo fmt` once, then a sequential clippy step for each milestone:
- `RIVIO_KERNEL_VERSION=5.6` through `6.13`
- Sequential steps leverage incremental compilation (each milestone only recompiles the delta)

**Unit test job** — two test runs with merged coverage:
- Full run at `RIVIO_KERNEL_VERSION=6.11` — covers all forward-path code
- Fallback-only run at `RIVIO_KERNEL_VERSION=5.6` with filter `-E 'test(/before_kernel_\d/)'` — covers all `#[cfg(not(kernel_*))]` fallback paths
- Coverage reports are merged from both runs

**Integration test job** — single run using the host kernel (no version override):
- Tests real kernel behavior end-to-end

When adding a new kernel milestone to `rivio-kernel-cfg`, add a corresponding clippy step
to `.github/workflows/rust.yml`.
