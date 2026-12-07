// This module is imported by each benchmark test and not every test uses every function.
#![allow(dead_code)]

use std::{
    io::Write,
    net::{Ipv4Addr, SocketAddr, TcpStream},
    thread::{self, JoinHandle},
    time::Duration,
};

use rivio::executor::{Executor, TaskQueueConfig};

/// Creates a temporary file and fills it with random data of a given size.
///
/// The size string must be a valid size for the `head -c` command.
pub fn create_temp_file(size: &str) -> tempfile::NamedTempFile {
    let file = tempfile::NamedTempFile::new().expect("failed to create temporary file");
    let path = file.path().to_str().unwrap();

    let status = std::process::Command::new("sh")
        .args(["-c", &format!("head -c {size} /dev/urandom > {path}")])
        .spawn()
        .expect("failed to spawn sh")
        .wait()
        .unwrap();
    assert!(status.success(), "failed to generate a {size} random file");

    file
}

/// Wrapper around a rivio [`Executor`] that implement's [`criterion::async_executor::AsyncExecutor`].
#[derive(Debug, Clone)]
pub struct RivioAsyncExecutor(Executor);

impl RivioAsyncExecutor {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self(
            Executor::builder()
                .io_memory(2 * 1024 * 1024)
                .build()
                .expect("failed to create executor"),
        )
    }

    pub fn new_without_io_memory() -> Self {
        Self(
            Executor::builder()
                .build()
                .expect("failed to create executor"),
        )
    }

    pub fn new_with_sqpoll() -> Self {
        Self(
            Executor::builder()
                .io_memory(2 * 1024 * 1024)
                .sqpoll(&rivio::uring::Sqpoll::new(Duration::from_millis(1000)))
                .build()
                .expect("failed to create SQPOLL executor"),
        )
    }

    pub fn new_with_queue(config: TaskQueueConfig) -> Self {
        let executor = Executor::builder()
            .io_memory(2 * 1024 * 1024)
            .build()
            .expect("failed to create executor");
        executor.create_task_queue(config);
        Self(executor)
    }

    pub fn new_with_queues(configs: Vec<TaskQueueConfig>) -> Self {
        let executor = Executor::builder()
            .io_memory(2 * 1024 * 1024)
            .build()
            .expect("failed to create executor");
        for config in configs {
            executor.create_task_queue(config);
        }
        Self(executor)
    }
}

impl criterion::async_executor::AsyncExecutor for RivioAsyncExecutor {
    fn block_on<T>(&self, future: impl Future<Output = T>) -> T {
        self.0.block_on(future).expect("failed to run future")
    }
}

/// Wrapper around a tokio runtime that implement's [`criterion::async_executor::AsyncExecutor`].
#[derive(Debug)]
pub struct TokioAsyncExecutor {
    runtime: tokio::runtime::Runtime,
    set: tokio::task::LocalSet,
}

impl TokioAsyncExecutor {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self {
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("failed to create runtime"),
            set: tokio::task::LocalSet::new(),
        }
    }
}

impl criterion::async_executor::AsyncExecutor for TokioAsyncExecutor {
    fn block_on<T>(&self, future: impl Future<Output = T>) -> T {
        self.set.block_on(&self.runtime, future)
    }
}

/// Returns `true` if the current kernel supports `IORING_OP_SOCKET`.
///
/// When this returns `false`, rivio TCP benchmarks that need to create sockets
/// (bind/connect) must be skipped.
pub fn kernel_supports_io_uring_socket() -> bool {
    let executor = Executor::builder()
        .build()
        .expect("failed to create probe executor");
    // Try to actually create a TCP listener — this is the definitive test.
    executor
        .block_on(async {
            rivio::net::TcpListener::<rivio::uring::Ipv4SocketAddr>::bind(
                rivio::uring::Ipv4SocketAddr::from((Ipv4Addr::LOCALHOST, 0u16)),
            )
            .await
        })
        .unwrap()
        .is_ok()
}

/// Spawns a background thread that continuously sends data over a TCP connection.
/// Used for `tcp_recv` benchmarks.
///
/// The sender connects to the given address during construction and then writes
/// data non-stop until the connection is closed (receiver dropped).
/// The benchmark's recv loop reads exactly `total_bytes` per iteration from the
/// continuous stream.
pub struct TcpDataSender {
    handle: Option<JoinHandle<()>>,
}

impl TcpDataSender {
    pub fn new(addr: SocketAddr, chunk_size: usize) -> Self {
        let handle = thread::spawn(move || {
            let mut stream = TcpStream::connect(addr).expect("sender failed to connect");
            let buf = vec![0xABu8; chunk_size];

            loop {
                match stream.write_all(&buf) {
                    Ok(()) => {}
                    Err(_) => return, // Connection closed, exit
                }
            }
        });

        Self {
            handle: Some(handle),
        }
    }
}

impl Drop for TcpDataSender {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            drop(handle);
        }
    }
}

/// Spawns a background thread that continuously connects to the given address.
/// Used for `tcp_accept` benchmarks.
///
/// The connector loops creating new connections as fast as possible. The TCP
/// listen backlog queues pending connections so the benchmark's accept loop
/// always finds a connection ready.
///
/// TODO: Verify whether a single background thread connecting is sufficient or if it
/// becomes the bottleneck limiting accept throughput. If so, consider spawning multiple
/// connector threads.
pub struct TcpConnector {
    handle: Option<JoinHandle<()>>,
}

impl TcpConnector {
    pub fn new(addr: SocketAddr) -> Self {
        let handle = thread::spawn(move || {
            loop {
                match TcpStream::connect(addr) {
                    Ok(_stream) => {
                        // Keep the connection alive briefly so accept() can complete.
                        // Dropping happens on next loop iteration.
                    }
                    Err(_) => return, // Listener gone, exit
                }
            }
        });

        Self {
            handle: Some(handle),
        }
    }
}

impl Drop for TcpConnector {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            drop(handle);
        }
    }
}
