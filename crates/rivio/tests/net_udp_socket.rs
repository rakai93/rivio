use std::net::Ipv4Addr;

use rivio::uring::{
    Ipv4SocketAddr,
    memory::{IntoStableRawSlice, cursor::Cursor},
    op::{
        IntoRecvMsgKind, IntoSendMsgKind, RecvFlags, RecvMsgFlags, SendFlags, SendMsgFlags,
        SocketDomain, SocketType, using_buf, using_buf_mut,
    },
};

use rivio::{
    Result,
    net::{
        UdpSocket,
        socket::{Socket, SocketMethods},
    },
};

/// Test sendmsg/recvmsg on raw DGRAM sockets (validates underlying ops without UdpSocket).
#[rivio::test(test = test_log::test)]
async fn test_dgram_sendmsg_recvmsg() -> Result<()> {
    let receiver = Socket::create(SocketDomain::Inet, SocketType::DGRAM, 0, 0).await?;
    let recv_addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0);
    receiver.bind(recv_addr).await?;
    let recv_addr = receiver
        .local_addr()
        .expect("receiver should have local_addr after bind");

    let sender = Socket::create(SocketDomain::Inet, SocketType::DGRAM, 0, 0).await?;
    let send_addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0);
    sender.bind(send_addr).await?;
    let send_addr = sender
        .local_addr()
        .expect("sender should have local_addr after bind");

    let data = &b"hello udp"[..];
    sender
        .sendmsg(data.to_address(recv_addr), SendMsgFlags::default())
        .await?;

    let buffer = Cursor::new(vec![0u8; 64].into_stable_raw_slice());
    let result = receiver
        .recvmsg(
            buffer.record_address::<Ipv4SocketAddr>(),
            RecvMsgFlags::default(),
        )
        .await?;

    assert_eq!(result.buffer_ref().as_ref(), b"hello udp");
    assert_eq!(*result.addr(), send_addr);

    sender.close().await?;
    receiver.close().await
}

/// Test connected DGRAM sockets using send/recv (no address per-message).
#[rivio::test(test = test_log::test)]
async fn test_dgram_connected_send_recv() -> Result<()> {
    let sock_a = Socket::create(SocketDomain::Inet, SocketType::DGRAM, 0, 0).await?;
    sock_a
        .bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0))
        .await?;
    let addr_a = sock_a.local_addr().unwrap();

    let sock_b = Socket::create(SocketDomain::Inet, SocketType::DGRAM, 0, 0).await?;
    sock_b
        .bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0))
        .await?;
    let addr_b = sock_b.local_addr().unwrap();

    sock_a.connect(addr_b).await?;
    sock_b.connect(addr_a).await?;

    sock_a
        .send(using_buf(&b"from a"[..]), SendFlags::default())
        .await?;

    let buffer = Cursor::new(vec![0u8; 64].into_stable_raw_slice());
    let buffer = sock_b
        .recv(using_buf_mut(buffer), RecvFlags::default())
        .await?;
    assert_eq!(buffer.as_ref(), b"from a");

    sock_a.close().await?;
    sock_b.close().await
}

/// Test UdpSocket::bind + send_to + recv_from (convenience API).
#[rivio::test(test = test_log::test)]
async fn test_udp_socket_bind_send_to_recv_from() -> Result<()> {
    let receiver = UdpSocket::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0)).await?;
    let recv_addr = receiver.local_addr();

    let sender = UdpSocket::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0)).await?;
    let send_addr = sender.local_addr();

    sender.send_to(&b"udp payload"[..], recv_addr).await?;

    let buffer = Cursor::new(vec![0u8; 64].into_stable_raw_slice());
    let (buffer, from) = receiver.recv_from(buffer).await?;

    assert_eq!(buffer.as_ref(), b"udp payload");
    assert_eq!(from, send_addr);

    sender.close().await?;
    receiver.close().await
}

/// Test UdpSocket::connect + send/recv (connected UDP pattern).
#[rivio::test(test = test_log::test)]
async fn test_udp_socket_connect_send_recv() -> Result<()> {
    let sock_a = UdpSocket::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0)).await?;
    let addr_a = sock_a.local_addr();

    let sock_b = UdpSocket::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0)).await?;
    let addr_b = sock_b.local_addr();

    assert_eq!(sock_a.peer_addr(), None);
    assert_eq!(sock_b.peer_addr(), None);

    sock_a.connect(addr_b).await?;
    sock_b.connect(addr_a).await?;

    assert_eq!(sock_a.peer_addr(), Some(addr_b));
    assert_eq!(sock_b.peer_addr(), Some(addr_a));

    sock_a
        .send(using_buf(&b"connected"[..]), SendFlags::default())
        .await?;

    let buffer = Cursor::new(vec![0u8; 64].into_stable_raw_slice());
    let buffer = sock_b
        .recv(using_buf_mut(buffer), RecvFlags::default())
        .await?;
    assert_eq!(buffer.as_ref(), b"connected");

    sock_a.close().await?;
    sock_b.close().await
}
