//! Internal route dispatch via type-erased dynamic dispatch.
//!
//! Each route is stored as a `Box<dyn DynRoute<S>>` enabling a flat `Vec`
//! storage model. Route matching iterates the vec in insertion order.

use std::convert::Infallible;
use std::future::Future;

use futures_util::future::LocalBoxFuture;
use regex::Regex;
use rivio::net::socket::SocketMethods;
use rivio_service::Service;

use crate::body::incoming::IncomingBody;
use crate::body::outgoing::{BoxBody, IntoBodyError, OutgoingBody};
use crate::method::Method;
use crate::request::IncomingRequest;
use crate::response::OutgoingResponse;

/// The concrete body type produced by the router for all responses.
pub type RouterBody<S> = BoxBody<S>;

/// Object-safe route trait enabling type-erased dispatch.
///
/// `dispatch` runs the service admission phase (borrows `&self`) and returns
/// a `'static` work future that is independent of the route entry.
pub(crate) trait DynRoute<S: SocketMethods> {
    fn matches(&self, request: &IncomingRequest<IncomingBody<S>>) -> bool;
    fn dispatch(
        &self,
        request: IncomingRequest<IncomingBody<S>>,
    ) -> LocalBoxFuture<
        '_,
        LocalBoxFuture<'static, Result<OutgoingResponse<RouterBody<S>>, Infallible>>,
    >;
}

/// Concrete route entry wrapping a typed service.
pub(crate) struct RouteEntry<Srv> {
    pub(crate) method: Method,
    pub(crate) pattern: Regex,
    pub(crate) service: Srv,
}

impl<S, Srv, B> DynRoute<S> for RouteEntry<Srv>
where
    S: SocketMethods,
    Srv: Service<
            IncomingRequest<IncomingBody<S>>,
            Response = OutgoingResponse<B>,
            Error = Infallible,
        >,
    Srv::Future: Future<Output = Result<OutgoingResponse<B>, Infallible>> + 'static,
    B: OutgoingBody<S> + 'static,
    B::Error: IntoBodyError,
{
    fn matches(&self, request: &IncomingRequest<IncomingBody<S>>) -> bool {
        *request.method() == self.method && self.pattern.is_match(request.uri().path())
    }

    #[allow(clippy::async_yields_async)]
    fn dispatch(
        &self,
        request: IncomingRequest<IncomingBody<S>>,
    ) -> LocalBoxFuture<
        '_,
        LocalBoxFuture<'static, Result<OutgoingResponse<RouterBody<S>>, Infallible>>,
    > {
        Box::pin(async move {
            let work_future = self.service.call(request).await.unwrap();
            let boxed: LocalBoxFuture<'static, _> = Box::pin(async move {
                let response = work_future.await.unwrap();
                Ok(response.map_body(BoxBody::new))
            });
            boxed
        })
    }
}
