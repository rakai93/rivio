//! Active HTTP/2 connection set for a single origin.

use std::rc::Rc;

use rivio::net::socket::SocketMethods;

use crate::codec::http2::connection::{Http2Connection, MuxState};

/// Set of active HTTP/2 connections for a single origin.
///
/// Wraps `Vec<Rc<Http2Connection<S>>>` with capacity and draining checks.
pub(crate) struct ConnectionSet<S: SocketMethods>(Vec<Rc<Http2Connection<S>>>);

impl<S: SocketMethods> ConnectionSet<S> {
    pub fn new() -> Self {
        Self(Vec::new())
    }

    /// Removes connections that are no longer reusable: any connection
    /// that is `Draining` or `Closed` and has no in-flight streams left.
    pub fn prune(&mut self) {
        self.0
            .retain(|c| c.state() == MuxState::Active || c.active_streams() > 0);
    }

    /// Returns a connection with available stream capacity that is not draining.
    pub fn checkout(&mut self) -> Option<Rc<Http2Connection<S>>> {
        self.prune();
        self.0.iter().find(|c| c.has_capacity()).cloned()
    }

    /// Registers a new connection in the set.
    pub fn register(&mut self, conn: Rc<Http2Connection<S>>) {
        self.0.push(conn);
    }

    /// Removes a connection from the set (by pointer equality).
    pub fn remove(&mut self, conn: &Rc<Http2Connection<S>>) {
        self.0.retain(|c| !Rc::ptr_eq(c, conn));
    }

    /// Drains the set, yielding the held `Rc<Http2Connection>`s. Used by
    /// [`Pool::Drop`](crate::client::pool::Pool) at client teardown.
    pub fn drain(&mut self) -> impl Iterator<Item = Rc<Http2Connection<S>>> + '_ {
        self.0.drain(..)
    }

    /// Whether the set is empty.
    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Number of connections in the set.
    pub fn len(&self) -> usize {
        self.0.len()
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use super::ConnectionSet;
    use crate::client::http2;
    use crate::codec::http2::connection::Http2Connection;
    use crate::server::Http2Config;
    use crate::tests::utils::TestSocket;

    const SETTINGS: u8 = 0x4;
    const ACK: u8 = 0x1;

    #[allow(clippy::cast_possible_truncation)] // payload length always fits in 24 bits for test frames
    fn build_frame(frame_type: u8, frame_flags: u8, stream_id: u32, payload: &[u8]) -> Vec<u8> {
        let len = payload.len();
        let mut frame = Vec::with_capacity(9 + len);
        frame.push((len >> 16) as u8);
        frame.push((len >> 8) as u8);
        frame.push(len as u8);
        frame.push(frame_type);
        frame.push(frame_flags);
        frame.extend_from_slice(&(stream_id & 0x7FFF_FFFF).to_be_bytes());
        frame.extend_from_slice(payload);
        frame
    }

    async fn make_conn() -> Rc<Http2Connection<TestSocket>> {
        let socket = TestSocket::new();
        socket.enqueue_recv(&build_frame(SETTINGS, 0, 0, &[]));
        socket.enqueue_recv(&build_frame(SETTINGS, ACK, 0, &[]));
        http2::dial(
            socket,
            Http2Config::default(),
            None::<Rc<crate::client::push::NoPush>>,
        )
        .await
        .unwrap()
    }

    #[rivio::test(test = test_log::test)]
    async fn test_empty_set() {
        let mut set: ConnectionSet<TestSocket> = ConnectionSet::new();
        assert!(set.is_empty());
        assert!(set.checkout().is_none());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_register_and_checkout() {
        let mut set: ConnectionSet<TestSocket> = ConnectionSet::new();
        let conn = make_conn().await;
        set.register(conn.clone());

        assert_eq!(set.len(), 1);
        let checked = set.checkout().unwrap();
        assert!(Rc::ptr_eq(&checked, &conn));
    }

    #[rivio::test(test = test_log::test)]
    async fn test_remove_by_ptr() {
        let mut set: ConnectionSet<TestSocket> = ConnectionSet::new();
        let conn1 = make_conn().await;
        let conn2 = make_conn().await;
        set.register(conn1.clone());
        set.register(conn2.clone());

        set.remove(&conn1);
        assert_eq!(set.len(), 1);
        let checked = set.checkout().unwrap();
        assert!(Rc::ptr_eq(&checked, &conn2));
    }

    #[rivio::test(test = test_log::test)]
    async fn test_checkout_retains_active_connection_with_zero_streams() {
        let mut set: ConnectionSet<TestSocket> = ConnectionSet::new();
        let conn = make_conn().await;
        assert_eq!(conn.active_streams(), 0);
        set.register(conn.clone());

        let checked = set.checkout().unwrap();
        assert!(Rc::ptr_eq(&checked, &conn));
        assert_eq!(set.len(), 1);
    }
}
