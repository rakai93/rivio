//! Lifetime-bound incoming body wrapper.
//!
//! [`BoundIncomingBody`] ties the lifetime of an [`IncomingBody`] to a
//! [`Connection`](crate::client::connection::Connection) or
//! [`MultiplexedConnection`](crate::client::multiplexed::MultiplexedConnection).
//! This compile-time tie ensures that sequential connections cannot issue a
//! new request while a response body is still alive.

use std::fmt;
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};

use rivio::net::socket::SocketMethods;
use rivio::sync::OwnedSemaphoreGuard;

use super::IncomingBody;

/// A response body bound to a connection's lifetime.
///
/// This wrapper adds a compile-time lifetime tie between the body and its
/// originating connection handle, plus an optional semaphore permit for
/// concurrent stream limiting.
///
/// - From [`Connection::request(&mut self)`](crate::client::connection::Connection::request):
///   the `'conn` lifetime borrows the connection exclusively, preventing
///   concurrent requests until the body is dropped.
/// - From [`MultiplexedConnection::send(&self)`](crate::client::multiplexed::MultiplexedConnection::request):
///   the `'conn` lifetime prevents dropping the connection while bodies are
///   alive, and the held [`OwnedSemaphoreGuard`] releases a stream permit on
///   drop.
///
/// All body methods are accessible via [`Deref`] to [`IncomingBody`].
///
/// # Example
///
/// ```no_run
/// use rivio_http::prelude::*;
///
/// # async fn example(client: Client) {
/// let mut conn = client.connection("http://example.com/").await.unwrap();
///
/// // First request — borrows `conn` exclusively via `&mut self`.
/// let response = conn.request(Method::Get, "http://example.com/a").send(Empty).await.unwrap();
/// let mut body = response.into_body();
/// // body.recv(buf).await — works via Deref to IncomingBody
/// drop(body); // releases the borrow on `conn`
///
/// // Second request — `conn` is free again.
/// let response = conn.request(Method::Get, "http://example.com/b").send(Empty).await.unwrap();
/// # }
/// ```
pub struct BoundIncomingBody<'conn, S: SocketMethods> {
    inner: IncomingBody<S>,
    permit: Option<OwnedSemaphoreGuard>,
    _conn: PhantomData<&'conn ()>,
}

impl<S: SocketMethods> BoundIncomingBody<'_, S> {
    /// Creates a bound body tied to a connection's lifetime.
    pub(crate) fn new(inner: IncomingBody<S>) -> Self {
        Self {
            inner,
            permit: None,
            _conn: PhantomData,
        }
    }

    /// Creates a bound body with a semaphore permit (for multiplexed connections).
    #[cfg(all(feature = "http2", feature = "client"))]
    pub(crate) fn with_permit(inner: IncomingBody<S>, permit: OwnedSemaphoreGuard) -> Self {
        Self {
            inner,
            permit: Some(permit),
            _conn: PhantomData,
        }
    }

    /// Unwraps the bound body, releasing the connection lifetime tie.
    ///
    /// This drops the `PhantomData` lifetime and the semaphore permit (if any),
    /// returning the inner [`IncomingBody`] as an owned value independent of
    /// the connection.
    pub(crate) fn into_inner(self) -> IncomingBody<S> {
        self.inner
    }

    /// Splits the bound body into its inner body and optional permit.
    ///
    /// Used by retry logic to temporarily release the connection borrow while
    /// preserving the permit for re-application on the final response.
    pub(crate) fn into_parts(self) -> (IncomingBody<S>, Option<OwnedSemaphoreGuard>) {
        (self.inner, self.permit)
    }

    /// Reconstructs a bound body from an inner body and optional permit.
    pub(crate) fn from_parts(inner: IncomingBody<S>, permit: Option<OwnedSemaphoreGuard>) -> Self {
        Self {
            inner,
            permit,
            _conn: PhantomData,
        }
    }
}

impl<S: SocketMethods> Deref for BoundIncomingBody<'_, S> {
    type Target = IncomingBody<S>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<S: SocketMethods> DerefMut for BoundIncomingBody<'_, S> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl<S: SocketMethods> fmt::Debug for BoundIncomingBody<'_, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoundIncomingBody")
            .field("inner", &self.inner)
            .finish()
    }
}

#[cfg(test)]
#[cfg(feature = "http1")]
mod tests {
    use std::rc::Rc;

    use rivio_codec::BufAccumulator;

    use super::*;
    use crate::body::incoming::BodyFraming;
    use crate::codec::http1::state::Http1ConnState;
    use crate::tests::utils::TestSocket;

    fn make_complete_body() -> IncomingBody<TestSocket> {
        let state = Rc::new(Http1ConnState::new(TestSocket::new()));
        IncomingBody::http1(
            state,
            BodyFraming::Done,
            0,
            8192,
            false,
            BufAccumulator::new(),
            None,
            None,
        )
    }

    #[test_log::test]
    fn test_into_inner_returns_body() {
        let body = make_complete_body();
        let bound = BoundIncomingBody::new(body);
        let inner = bound.into_inner();
        assert!(inner.is_complete());
    }

    #[test_log::test]
    fn test_deref_delegates_is_complete() {
        let body = make_complete_body();
        let bound = BoundIncomingBody::new(body);
        // Access is_complete() via Deref to IncomingBody
        assert!(bound.is_complete());
    }

    #[cfg(all(feature = "http2", feature = "client"))]
    #[rivio::test(test = test_log::test)]
    async fn test_with_permit_releases_on_drop() {
        let sem = Rc::new(rivio::sync::Semaphore::new(1));
        assert_eq!(sem.available_permits(), 1);

        let permit = Rc::clone(&sem).acquire_owned().await;
        assert_eq!(sem.available_permits(), 0);

        let body = make_complete_body();
        let bound = BoundIncomingBody::with_permit(body, permit);
        // Permit is held — no permits available
        assert_eq!(sem.available_permits(), 0);

        drop(bound);
        // After drop, permit is released
        assert_eq!(sem.available_permits(), 1);
    }
}
