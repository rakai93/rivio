//! Integration test for zero-copy send (`IORING_OP_SEND_ZC`).
//!
//! Requires kernel 6.0+ with io_uring support.

#![cfg(kernel_6_0)]

use std::{io::Read, net::Ipv4Addr};

use bytes::Buf;
use rivio::uring::{
    Ipv4SocketAddr,
    memory::cursor::Cursor,
    op::{SendFlags, using_buf},
};

use rivio::{
    Result,
    net::{TcpStream, socket::SocketMethods},
};

#[rivio::test(test = test_log::test)]
async fn test_send_zc_large_payload() -> Result<()> {
    let listener =
        std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0u16)).expect("failed to bind");
    let port = listener.local_addr().expect("no local addr").port();

    let expected: Vec<u8> = (0..=255u8).cycle().take(1024 * 1024).collect();
    let expected_clone = expected.clone();

    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        let mut bytes = vec![];
        stream
            .read_to_end(&mut bytes)
            .expect("failed to read from socket");
        assert_eq!(bytes, expected_clone, "received data must match sent data");
    });

    let stream: TcpStream<Ipv4SocketAddr> =
        TcpStream::connect(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, port)).await?;

    // Send the full payload via zero-copy send, handling partial sends
    let mut remaining = Cursor::from(expected);
    loop {
        if !remaining.has_remaining() {
            break;
        }
        let (buf, _bytes_sent) = stream
            .send_zc(using_buf(remaining), SendFlags::default())
            .await?;
        remaining = buf;
    }

    stream.close().await?;
    handle.join().expect("receiver thread panicked");
    Ok(())
}
