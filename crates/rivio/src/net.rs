//! Networking primitives built on top of `io_uring`.
//!
//! This module provides asynchronous networking types for TCP and general socket I/O.
//! All types are `!Send` and `!Sync` — they are bound to the executor thread they were
//! created on, following the thread-per-core design of the runtime.
//!
//! # Types
//!
//! - [`Socket`] — a generic socket parameterized by its address type. Supports TCP, UDP,
//!   Unix domain sockets, and any other address family understood by [`rivio_uring::AsSocketAddr`].
//! - [`TcpListener`] — a bound and listening TCP socket that accepts incoming connections.
//! - [`TcpStream`] — a connected TCP stream obtained by connecting or accepting.
//!
//! # Stream and Sink Wrappers
//!
//! The submodules also provide higher-level stream and sink adapters that implement the
//! `futures_util::Stream` and `futures_util::Sink` traits:
//!
//! - [`socket_send_sink::SocketSendSink`] — sends [`crate::memory::io::IoBuffer`] items over a socket.
//! - [`socket_recv_stream::SocketRecvStream`] — receives data from a socket as a stream of buffers.
//! - [`socket_recv_many_stream::SocketRecvManyStream`] — multishot receive via provided buffer groups.
//! - [`socket_recv_msg_stream::SocketRecvMsgStream`] — receives messages via `recvmsg`.
//! - [`socket_recv_msg_many_stream::SocketRecvMsgManyStream`] — multishot `recvmsg` via provided buffer groups.

pub use rivio_uring::op::{SocketOpt, SocketOptLevel};

pub mod socket;
pub use socket::{Socket, SocketMethods};
#[cfg(kernel_6_1)]
pub mod socket_recv_many_stream;
#[cfg(kernel_6_1)]
pub mod socket_recv_msg_many_stream;
pub mod socket_recv_msg_stream;
pub mod socket_recv_stream;
pub mod socket_send_sink;
pub mod tcp_listener;
pub use tcp_listener::{TcpListener, TcpListenerBuilder};
pub mod tcp_stream;
pub use tcp_stream::TcpStream;
pub mod udp_socket;
pub use udp_socket::UdpSocket;
