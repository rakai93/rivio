/// Verifies that a Socket cannot be closed while a send future borrows it.
use rivio::prelude::*;
use rivio::net::socket::SocketMethods;
use rivio::net::Socket;
use rivio::uring::{Ipv6SocketAddr, op::SendFlags};

fn close_socket_while_send_pending(socket: Socket<Ipv6SocketAddr>) {
    let future = socket.send(using_buf(rivio::uring::memory::cursor::Cursor::new(vec![1u8; 32])), SendFlags::empty());
    socket.close(); // ERROR: cannot move `socket` because it is borrowed
    drop(future);
}

fn main() {}
