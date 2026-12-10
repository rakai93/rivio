use mimalloc::MiMalloc;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

use std::{hint::black_box, io::Read, net::Ipv4Addr, time::Duration};

use bytes::{Buf, BufMut};
use criterion::{
    Criterion, Throughput, async_executor::AsyncExecutor, criterion_group, criterion_main,
};
use rivio::net::{TcpListener, TcpStream, socket::Socket, socket::SocketMethods};
use rivio::uring::{
    Ipv4SocketAddr,
    op::{AcceptFlags, RecvFlags, SendFlags, using_buf, using_buf_mut},
};

mod utils;

const TOTAL_SIZE: usize = 1024 * 1024; // 1 MB
const CHUNK_SIZE: usize = 64 * 1024; // 64 KB

/// Spawns a background thread that accepts connections on the given listener and
/// reads+discards all data until EOF. Returns the thread handle.
fn spawn_drain_thread(listener: std::net::TcpListener) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let mut buf = vec![0u8; 64 * 1024];
        while let Ok((mut stream, _)) = listener.accept() {
            loop {
                match stream.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        }
    })
}

fn tcp_send(c: &mut Criterion) {
    let mut group = c.benchmark_group("tcp_send");
    group.throughput(Throughput::Bytes(TOTAL_SIZE as u64));

    if utils::kernel_supports_io_uring_socket() {
        group.bench_function("rivio", |b| {
            let listener =
                std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0u16)).expect("failed to bind");
            let addr = listener.local_addr().expect("no local addr");
            let _drain = spawn_drain_thread(listener);

            let executor = utils::RivioAsyncExecutor::new();
            let stream = executor.block_on(async {
                TcpStream::connect(Ipv4SocketAddr::from((Ipv4Addr::LOCALHOST, addr.port())))
                    .await
                    .expect("failed to connect")
            });

            // Pre-allocate buffer outside the measured loop for reuse
            let buf_slot = std::cell::RefCell::new(Some(rivio::alloc_io_buffer(CHUNK_SIZE)));

            b.to_async(executor).iter(|| async {
                let mut sent = 0;
                while sent < TOTAL_SIZE {
                    let mut buf = buf_slot.borrow_mut().take().unwrap();
                    buf.put_bytes(0, CHUNK_SIZE);
                    let (mut returned_buf, written) = stream
                        .send(black_box(using_buf(buf)), SendFlags::default())
                        .await
                        .expect("send failed");
                    sent += written as usize;
                    returned_buf.reset();
                    *buf_slot.borrow_mut() = Some(returned_buf);
                }
            });
        });
    }

    group.bench_function("tokio", |b| {
        use tokio::io::AsyncWriteExt;

        let listener =
            std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0u16)).expect("failed to bind");
        let addr = listener.local_addr().expect("no local addr");
        let _drain = spawn_drain_thread(listener);

        let executor = utils::TokioAsyncExecutor::new();
        let stream = executor.block_on(async {
            tokio::net::TcpStream::connect(addr)
                .await
                .expect("failed to connect")
        });
        let stream = std::cell::RefCell::new(stream);

        #[allow(clippy::await_holding_refcell_ref)]
        b.to_async(executor).iter(|| async {
            let mut s = stream.borrow_mut();
            let buf = vec![0u8; CHUNK_SIZE];
            let mut sent = 0;
            while sent < TOTAL_SIZE {
                s.write_all(black_box(&buf)).await.expect("send failed");
                sent += CHUNK_SIZE;
            }
        });
    });

    group.finish();

    #[cfg(kernel_6_0)]
    {
        let mut group = c.benchmark_group("tcp_send_zc");
        group.throughput(Throughput::Bytes(TOTAL_SIZE as u64));

        group.bench_function("rivio", |b| {
            let listener =
                std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0u16)).expect("failed to bind");
            let addr = listener.local_addr().expect("no local addr");
            let _drain = spawn_drain_thread(listener);

            let executor = utils::RivioAsyncExecutor::new();
            let stream = executor.block_on(async {
                TcpStream::connect(Ipv4SocketAddr::from((Ipv4Addr::LOCALHOST, addr.port())))
                    .await
                    .expect("failed to connect")
            });

            // Pre-allocate buffer outside the measured loop for reuse
            let buf_slot = std::cell::RefCell::new(Some(rivio::alloc_io_buffer(CHUNK_SIZE)));

            b.to_async(executor).iter(|| async {
                let mut sent = 0;
                while sent < TOTAL_SIZE {
                    let mut buf = buf_slot.borrow_mut().take().unwrap();
                    buf.put_bytes(0, CHUNK_SIZE);
                    let (mut returned_buf, written) = stream
                        .send_zc(black_box(using_buf(buf)), SendFlags::default())
                        .await
                        .expect("send_zc failed");
                    sent += written as usize;
                    returned_buf.reset();
                    *buf_slot.borrow_mut() = Some(returned_buf);
                }
            });
        });

        group.finish();
    }
}

fn tcp_recv(c: &mut Criterion) {
    let mut group = c.benchmark_group("tcp_recv");
    group.throughput(Throughput::Bytes(TOTAL_SIZE as u64));

    if utils::kernel_supports_io_uring_socket() {
        group.bench_function("rivio", |b| {
            let executor = utils::RivioAsyncExecutor::new();

            // Use a std listener to get an available port and establish the data sender,
            // then re-bind inside the rivio executor during the benchmark.
            // This avoids multiple block_on calls which can hang with io_uring sockets.
            let std_listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0u16))
                .expect("failed to bind std listener");
            let addr = std_listener.local_addr().expect("no local addr");
            let _sender = utils::TcpDataSender::new(addr, CHUNK_SIZE);

            // Accept the sender's connection via std (blocking), then hand the fd to rivio
            let (accepted, _) = std_listener.accept().expect("std accept failed");
            accepted
                .set_nonblocking(true)
                .expect("set_nonblocking failed");
            let raw_fd = std::os::unix::io::IntoRawFd::into_raw_fd(accepted);
            drop(std_listener);

            // Pre-allocate buffer outside the measured loop for reuse
            let buf_slot = std::cell::RefCell::new(Some(rivio::alloc_io_buffer(CHUNK_SIZE)));

            b.to_async(executor).iter(|| async {
                // SAFETY: raw_fd is a valid connected TCP socket fd
                let socket: Socket<Ipv4SocketAddr> = unsafe { Socket::from_raw_fd(raw_fd) };
                let stream: TcpStream<Ipv4SocketAddr> = socket.into();
                let mut received = 0;
                while received < TOTAL_SIZE {
                    let buf = buf_slot.borrow_mut().take().unwrap();
                    let mut buf = stream
                        .recv(black_box(using_buf_mut(buf)), RecvFlags::default())
                        .await
                        .expect("recv failed");
                    let len = buf.remaining();
                    assert!(len > 0, "connection closed unexpectedly");
                    received += len;
                    buf.reset();
                    *buf_slot.borrow_mut() = Some(buf);
                }
                // Leak the fd — don't close it so it remains valid for the next iteration.
                // SAFETY: we reuse the same fd across iterations.
                std::mem::forget(stream);
            });
        });
    }

    group.bench_function("tokio", |b| {
        use tokio::io::AsyncReadExt;

        let executor = utils::TokioAsyncExecutor::new();

        let listener = executor.block_on(async {
            tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0u16))
                .await
                .expect("bind failed")
        });
        let addr = listener.local_addr().expect("failed to get local addr");

        let _sender = utils::TcpDataSender::new(addr, CHUNK_SIZE);

        let stream = executor.block_on(async {
            let (stream, _) = listener.accept().await.expect("accept failed");
            stream
        });
        let stream = std::cell::RefCell::new(stream);

        #[allow(clippy::await_holding_refcell_ref)]
        b.to_async(executor).iter(|| async {
            let mut s = stream.borrow_mut();
            let mut buf = vec![0u8; CHUNK_SIZE];
            let mut received = 0;
            while received < TOTAL_SIZE {
                let len = s.read(black_box(&mut buf)).await.expect("recv failed");
                assert!(len > 0, "connection closed unexpectedly");
                received += len;
            }
        });
    });
}

fn tcp_accept(c: &mut Criterion) {
    const NUM_ACCEPTS: u64 = 100;

    let mut group = c.benchmark_group("tcp_accept");
    group.throughput(Throughput::Elements(NUM_ACCEPTS));

    if utils::kernel_supports_io_uring_socket() {
        group.bench_function("rivio", |b| {
            let executor = utils::RivioAsyncExecutor::new();

            // Bind via std to avoid multiple block_on calls with io_uring sockets.
            let std_listener =
                std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0u16)).expect("failed to bind");
            std_listener
                .set_nonblocking(true)
                .expect("set_nonblocking failed");
            let addr = std_listener.local_addr().expect("no local addr");
            let raw_fd = std::os::unix::io::IntoRawFd::into_raw_fd(std_listener);
            let _connector = utils::TcpConnector::new(addr);

            b.to_async(executor).iter(|| async {
                // SAFETY: raw_fd is a valid listening TCP socket fd
                let listener: Socket<Ipv4SocketAddr> = unsafe { Socket::from_raw_fd(raw_fd) };
                for _ in 0..NUM_ACCEPTS {
                    let stream = listener
                        .accept(AcceptFlags::default())
                        .await
                        .expect("accept failed");
                    let _ = stream.close().await;
                }
                // Don't close the listener fd — reuse across iterations
                std::mem::forget(listener);
            });
        });
    }

    group.bench_function("tokio", |b| {
        let executor = utils::TokioAsyncExecutor::new();

        let listener = executor.block_on(async {
            tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0u16))
                .await
                .expect("bind failed")
        });
        let addr = listener.local_addr().expect("failed to get local addr");
        let _connector = utils::TcpConnector::new(addr);

        b.to_async(executor).iter(|| async {
            for _ in 0..NUM_ACCEPTS {
                let (stream, _) = listener.accept().await.expect("accept failed");
                drop(stream);
            }
        });
    });
}

fn tcp_request_response(c: &mut Criterion) {
    const NUM_ROUND_TRIPS: u64 = 1000;
    const MSG_SIZE: usize = 64;

    let mut group = c.benchmark_group("tcp_request_response");
    group.throughput(Throughput::Elements(NUM_ROUND_TRIPS));

    // Both server and client run as spawned tasks within the same executor.
    if utils::kernel_supports_io_uring_socket() {
        group.bench_function("rivio", |b| {
            let executor = utils::RivioAsyncExecutor::new();

            b.to_async(executor).iter(|| async {
                let (ready_tx, ready_rx) = async_channel::bounded::<Ipv4SocketAddr>(1);

                // Server: bind, signal readiness, then echo back whatever it receives
                let server = rivio::spawn(async move {
                    let listener =
                        TcpListener::bind(Ipv4SocketAddr::from((Ipv4Addr::LOCALHOST, 0u16)))
                            .await
                            .expect("bind failed");
                    ready_tx
                        .send(listener.local_addr())
                        .await
                        .expect("send ready signal failed");
                    let client = listener
                        .accept(AcceptFlags::default())
                        .await
                        .expect("accept failed");
                    let mut buf = rivio::alloc_io_buffer(MSG_SIZE);
                    for _ in 0..NUM_ROUND_TRIPS {
                        let recv_buf = client
                            .recv(using_buf_mut(buf), RecvFlags::default())
                            .await
                            .expect("recv failed");
                        assert_eq!(recv_buf.remaining(), MSG_SIZE, "short recv");
                        let (mut returned_buf, _) = client
                            .send(using_buf(recv_buf), SendFlags::default())
                            .await
                            .expect("send failed");
                        returned_buf.reset();
                        buf = returned_buf;
                    }
                });

                // Client: wait for server readiness, then send requests
                let client = rivio::spawn(async move {
                    let addr = ready_rx.recv().await.expect("recv ready signal failed");
                    let stream = TcpStream::connect(addr).await.expect("connect failed");
                    let mut send_buf = rivio::alloc_io_buffer(MSG_SIZE);
                    let mut recv_buf = rivio::alloc_io_buffer(MSG_SIZE);
                    for _ in 0..NUM_ROUND_TRIPS {
                        send_buf.put_bytes(black_box(0xAB), MSG_SIZE);
                        let (mut returned_buf, written) = stream
                            .send(using_buf(send_buf), SendFlags::default())
                            .await
                            .expect("send failed");
                        assert_eq!(written as usize, MSG_SIZE);
                        returned_buf.reset();
                        send_buf = returned_buf;

                        let mut returned_buf = stream
                            .recv(using_buf_mut(recv_buf), RecvFlags::default())
                            .await
                            .expect("recv failed");
                        assert_eq!(returned_buf.remaining(), MSG_SIZE, "short response");
                        black_box(&returned_buf);
                        returned_buf.reset();
                        recv_buf = returned_buf;
                    }
                });

                server.await;
                client.await;
            });
        });
    }

    // Both server and client are spawn_local tasks on the same single-threaded runtime.
    group.bench_function("tokio", |b| {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let executor = utils::TokioAsyncExecutor::new();

        b.to_async(executor).iter(|| async {
            let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0u16))
                .await
                .expect("bind failed");
            let addr = listener.local_addr().expect("no local addr");

            let server = tokio::task::spawn_local(async move {
                let (mut stream, _) = listener.accept().await.expect("accept failed");
                let mut buf = vec![0u8; MSG_SIZE];
                for _ in 0..NUM_ROUND_TRIPS {
                    stream.read_exact(&mut buf).await.expect("recv failed");
                    stream.write_all(&buf).await.expect("send failed");
                }
            });

            let client = tokio::task::spawn_local(async move {
                let mut stream = tokio::net::TcpStream::connect(addr)
                    .await
                    .expect("connect failed");
                let mut buf = vec![black_box(0xAB); MSG_SIZE];
                for _ in 0..NUM_ROUND_TRIPS {
                    stream.write_all(&buf).await.expect("send failed");
                    stream.read_exact(&mut buf).await.expect("recv failed");
                    black_box(&buf);
                }
            });

            server.await.expect("server task failed");
            client.await.expect("client task failed");
        });
    });
}

criterion_group!(
    name = net;
    config = Criterion::default().measurement_time(Duration::from_secs(10));
    targets = tcp_send, tcp_recv, tcp_accept, tcp_request_response
);
criterion_main!(net);
