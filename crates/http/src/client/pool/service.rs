//! Connection pool as a connect-level service.
//!
//! [`PoolService`] wraps the inner connector service and intercepts connection
//! requests: it first checks the pool for a reusable connection, and only falls
//! through to the inner connector on a miss. Newly established connections are
//! registered in the pool for future reuse.

use std::rc::Rc;

use error_stack::Report;
use futures_util::future::LocalBoxFuture;
use rivio::net::socket::SocketMethods;
use rivio_service::Service;
use rivio_service::util::SharedService;

use crate::client::connection::Connection;
use crate::client::error::ClientError;
use crate::client::request_service::RequestService;
use crate::origin::Origin;

#[cfg(feature = "http1")]
use crate::client::http1::Http1Config;

use super::Pool;

/// A connect-level service that adds connection pooling around an inner
/// connector.
///
/// On each request (an [`Origin`]):
/// 1. Checks the pool for a reusable connection to this origin.
/// 2. If found, returns it immediately (bypassing the inner connector).
/// 3. If not found, acquires a per-origin dial lock to prevent duplicate
///    connections, re-checks the pool, then calls the inner connector.
/// 4. Newly established connections are registered in the pool via
///    [`Connection::attach_pool`].
pub(crate) struct PoolService<S: SocketMethods> {
    inner: SharedService<Origin, Connection<S>, Report<ClientError>>,
    pool: Rc<Pool<S>>,
    #[cfg(feature = "http1")]
    http1_config: Http1Config,
    request_service: RequestService<S>,
}

impl<S: SocketMethods> PoolService<S> {
    pub(crate) fn new(
        inner: SharedService<Origin, Connection<S>, Report<ClientError>>,
        pool: Rc<Pool<S>>,
        #[cfg(feature = "http1")] http1_config: Http1Config,
        request_service: RequestService<S>,
    ) -> Self {
        Self {
            inner,
            pool,
            #[cfg(feature = "http1")]
            http1_config,
            request_service,
        }
    }
}

impl<S: SocketMethods + 'static> Service<Origin> for PoolService<S> {
    type Response = Connection<S>;
    type Error = Report<ClientError>;
    type Future = LocalBoxFuture<'static, Result<Connection<S>, Report<ClientError>>>;

    #[allow(clippy::unused_async_trait_impl)]
    async fn call(&self, origin: Origin) -> Result<Self::Future, Self::Error> {
        let inner = self.inner.clone();
        let pool = self.pool.clone();
        #[cfg(feature = "http1")]
        let http1_config = self.http1_config.clone();
        let request_service = self.request_service.clone();

        Ok(Box::pin(async move {
            // 1. Try pool checkout (with liveness probe).
            if let Some(checkout) = pool.checkout(&origin).await {
                tracing::debug!(?origin, "Pool hit, reusing existing connection");
                return Ok(Connection::from_checkout(
                    checkout,
                    &pool,
                    &origin,
                    #[cfg(feature = "http1")]
                    http1_config,
                    request_service,
                ));
            }

            // 2. No pooled connection. Acquire per-origin dial lock to prevent
            //    duplicate dials, re-check pool under the lock, then dial.
            tracing::debug!(?origin, "Pool miss, acquiring dial lock");
            let dial_lock = pool.dial_lock(&origin);
            let guard = dial_lock.lock().await;

            // Another task may have registered while we waited for the lock.
            if let Some(checkout) = pool.checkout(&origin).await {
                tracing::debug!(
                    ?origin,
                    "Pool hit after dial lock, reusing connection dialed by another task"
                );
                let conn = Connection::from_checkout(
                    checkout,
                    &pool,
                    &origin,
                    #[cfg(feature = "http1")]
                    http1_config,
                    request_service,
                );
                drop(guard);
                pool.release_dial_lock(&origin);
                return Ok(conn);
            }

            // Still empty — dial via inner connector. Holding the lock
            // prevents a sibling task from dialing in parallel.
            tracing::debug!(?origin, "Dialing new connection");
            let conn_fut = inner.call(origin.clone()).await?;
            let mut conn = conn_fut.await?;
            conn.attach_pool(&pool, &origin);
            drop(guard);
            pool.release_dial_lock(&origin);
            Ok(conn)
        }))
    }
}
