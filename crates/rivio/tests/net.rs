use std::sync::OnceLock;

use error_stack::ResultExt;
use rivio::uring::{
    memory::{IntoStableRawSlice, cursor::Cursor},
    op::{AcceptFlags, RecvFlags, SendFlags, using_buf, using_buf_mut},
};
use rivio::{
    Error, Result,
    net::{TcpListener, TcpStream, socket::SocketMethods},
};
use tempfile::tempdir;

const MIB: usize = 1024 * 1024;
const CHUNK_SIZE: usize = 128 * 1024;

fn test_data() -> &'static [u8] {
    static DATA: OnceLock<Vec<u8>> = OnceLock::new();
    DATA.get_or_init(|| {
        let mut data = vec![0; 16 * MIB];
        fastrand::fill(&mut data);
        data
    })
}

#[rivio::test(test = test_log::test)]
async fn test_send_file_via_sockets() -> Result<()> {
    let tempdir = tempdir().change_context(Error::IO)?;
    let path = tempdir.path().join("socket");

    let listener = TcpListener::bind(&path).await?;

    rivio::spawn(async move {
        let stream = TcpStream::connect(path).await.expect("failed to connect");

        for chunk in test_data().chunks(CHUNK_SIZE) {
            let (remaining, _) = stream
                .send(using_buf(chunk), SendFlags::default())
                .await
                .expect("failed to send");
            assert!(remaining.is_empty());
        }

        stream.close().await.expect("failed to close");
    })
    .detach();

    let connection = listener.accept(AcceptFlags::default()).await?;
    let mut buffer = Cursor::new(vec![0u8; test_data().len()].into_stable_raw_slice());

    while buffer.as_ref().len() < test_data().len() {
        buffer = connection
            .recv(using_buf_mut(buffer), RecvFlags::default())
            .await?;
    }

    assert_eq!(buffer.as_ref(), test_data());
    Ok(())
}
