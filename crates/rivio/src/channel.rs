//! Single-threaded async channels for thread-per-core architectures.
//!
//! This module provides [`oneshot`], [`mpsc`], and [`broadcast`] channels that
//! use `Rc`-based internals with zero atomic operations. All channel types are
//! `!Send` and `!Sync` by design — they are intended for communication between
//! tasks running on the same executor thread.
//!
//! # Channel types
//!
//! | Module | Producers | Consumers | Semantics |
//! |--------|-----------|-----------|-----------|
//! | [`oneshot`] | 1 | 1 | Single value, consumed once |
//! | [`mpsc`] | N | 1 | Bounded or unbounded queue |
//! | [`broadcast`] | N | N | Bounded queue, all receivers see every message |
//! | [`watch`] | 1 | N | Single value (latest only), receivers notified on change |
//!
//! # Why not use `tokio::sync` or `futures::channel`?
//!
//! Those crates target multi-threaded runtimes and impose `Arc`, atomics, and
//! `T: Send` bounds. In a thread-per-core architecture these costs are
//! unnecessary — channels are always thread-local.
//!
//! # Examples
//!
//! ```
//! use rivio::prelude::*;
//! use rivio::channel::oneshot;
//!
//! # fn main() -> rivio::Result<()> {
//! let executor = Executor::new()?;
//! executor.block_on(async {
//!     let (tx, rx) = oneshot::channel();
//!     tx.send(42).unwrap();
//!     assert_eq!(rx.await.unwrap(), 42);
//! })?;
//! # Ok(())
//! # }
//! ```

pub mod broadcast;
pub mod mpsc;
pub mod oneshot;
pub mod watch;

/// Error returned when sending on a closed channel.
///
/// The unsent value is returned inside this error so the caller can recover it.
#[derive(Debug, PartialEq, Eq, Clone, Copy, thiserror::Error)]
#[error("channel closed")]
pub struct SendError<T>(pub T);

/// Error returned when trying to send on a full or closed channel.
#[derive(Debug, PartialEq, Eq, Clone, Copy, thiserror::Error)]
pub enum TrySendError<T> {
    /// The channel is at capacity. The value is returned so it can be retried.
    #[error("channel full")]
    Full(T),
    /// The receiving end has been dropped. The value is returned for recovery.
    #[error("channel closed")]
    Closed(T),
}

/// Error returned when receiving from a closed and empty channel.
#[derive(Debug, PartialEq, Eq, Clone, Copy, thiserror::Error)]
#[error("channel closed")]
pub struct RecvError;

/// Error returned by non-blocking receive operations.
#[derive(Debug, PartialEq, Eq, Clone, Copy, thiserror::Error)]
pub enum TryRecvError {
    /// No message is currently available but the channel is not closed.
    #[error("channel empty")]
    Empty,
    /// The channel is closed and no more messages will arrive.
    #[error("channel closed")]
    Closed,
}

/// Error returned when receiving from a [`broadcast`] channel.
#[derive(Debug, PartialEq, Eq, Clone, Copy, thiserror::Error)]
pub enum BroadcastRecvError {
    /// The channel is closed (all senders dropped).
    #[error("channel closed")]
    Closed,
    /// This receiver lagged behind and missed `n` messages.
    #[error("receiver lagged by {0} messages")]
    Lagged(u64),
}

/// Error returned by non-blocking [`broadcast`] receive operations.
#[derive(Debug, PartialEq, Eq, Clone, Copy, thiserror::Error)]
pub enum BroadcastTryRecvError {
    /// No new message is available.
    #[error("channel empty")]
    Empty,
    /// The channel is closed (all senders dropped).
    #[error("channel closed")]
    Closed,
    /// This receiver lagged behind and missed `n` messages.
    #[error("receiver lagged by {0} messages")]
    Lagged(u64),
}
