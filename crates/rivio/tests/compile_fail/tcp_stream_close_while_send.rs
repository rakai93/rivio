/// Verifies that a TcpStream cannot be closed while a send future borrows it.
use rivio::prelude::*;
use rivio::net::socket::SocketMethods;
use rivio::net::TcpStream;
use rivio::uring::op::SendFlags;

fn close_tcp_stream_while_send_pending(stream: TcpStream) {
    let future = stream.send(using_buf(rivio::uring::memory::cursor::Cursor::new(vec![1u8; 32])), SendFlags::empty());
    stream.close(); // ERROR: cannot move `stream` because it is borrowed
    drop(future);
}

fn main() {}
