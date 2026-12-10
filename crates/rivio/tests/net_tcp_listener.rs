use std::{
    net::{Ipv4Addr, SocketAddr, TcpStream},
    os::unix::net::UnixStream,
};

use error_stack::ResultExt;
#[cfg(kernel_5_19)]
use futures_util::{StreamExt, TryStreamExt};
use rivio::uring::{Ipv4SocketAddr, UnixSocketAddr, op::AcceptFlags};

use rivio::{Error, Result, net::TcpListener};

#[rivio::test(test = test_log::test)]
async fn test_bind_listen_accept_unix() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");

    let listener = TcpListener::bind(&path).await?;
    assert_eq!(listener.local_addr(), UnixSocketAddr::new(&path).unwrap());

    let handle = std::thread::spawn(move || {
        let _ = UnixStream::connect(path).expect("failed to connect");
    });

    let stream = listener.accept(AcceptFlags::default()).await?;
    stream.peer_addr();

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_bind_listen_accept_ipv4() -> Result<()> {
    let addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 12355);
    let listener = TcpListener::bind(addr).await?;
    assert_eq!(listener.local_addr(), addr);

    let handle = std::thread::spawn(move || {
        let stream = TcpStream::connect(addr).expect("failed to connect");
        stream.local_addr().expect("failed to get local address")
    });

    let stream = listener.accept(AcceptFlags::default()).await?;
    let peer_addr = handle.join().map_err(std::panic::resume_unwind).unwrap();
    let SocketAddr::V4(peer_addr) = peer_addr else {
        panic!("expected IPv4 address");
    };
    assert_eq!(stream.peer_addr(), peer_addr.into());
    Result::Ok(())
}

#[cfg(kernel_5_19)]
#[rivio::test(test = test_log::test)]
async fn test_bind_listen_accept_many_unix() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");

    let listener = TcpListener::bind(&path).await?;

    let path_clone = path.clone();
    let handle1 = std::thread::spawn(move || {
        let _ = UnixStream::connect(path_clone).expect("failed to connect");
    });
    let handle2 = std::thread::spawn(move || {
        let _ = UnixStream::connect(path).expect("failed to connect");
    });

    let accept = listener.accept_many(AcceptFlags::default());
    let connections: Vec<_> = accept.take(2).try_collect().await?;
    assert_eq!(connections.len(), 2);

    handle1.join().map_err(std::panic::resume_unwind).unwrap();
    handle2.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}
