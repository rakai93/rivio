#![cfg(kernel_5_19)]

use std::pin::pin;
use std::task::Waker;

use rivio_uring::{
    Result, Uring,
    op::{CheckedOpWrapper, Op, Socket, SocketDomain, SocketType},
};

#[rstest::rstest]
#[case::unix_stream(SocketDomain::Unix, SocketType::STREAM)]
#[case::unix_dgram(SocketDomain::Unix, SocketType::DGRAM)]
#[case::inet_stream(SocketDomain::Inet, SocketType::STREAM)]
#[case::inet_dgram(SocketDomain::Inet, SocketType::DGRAM)]
#[case::inet6_stream(SocketDomain::Inet6, SocketType::STREAM)]
#[case::inet6_dgram(SocketDomain::Inet6, SocketType::DGRAM)]
#[test_log::test]
fn test_create(#[case] domain: SocketDomain, #[case] r#type: SocketType) -> Result<()> {
    let waker = Waker::noop();
    let mut ring = Uring::new()?;
    let mut open = pin!(CheckedOpWrapper::new(Socket::new(domain, r#type, 0, 0)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            open.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    open.as_mut().take_result()?;
    Ok(())
}
