/// Verifies that a Socket cannot be closed while a recv future borrows it.
use rivio::prelude::*;
use rivio::net::socket::SocketMethods;
use rivio::net::Socket;
use rivio::uring::{Ipv6SocketAddr, op::RecvFlags};

fn close_socket_while_recv_pending(socket: Socket<Ipv6SocketAddr>) {
    let future = socket.recv(using_buf_mut(vec![0u8; 128].into()), RecvFlags::empty());
    socket.close(); // ERROR: cannot move `socket` because it is borrowed
    drop(future);
}

fn main() {}
