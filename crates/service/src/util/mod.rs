//! Utility types for transforming requests, responses, and errors.
//!
//! These are lightweight adapters that modify what flows through a service without
//! adding complex behavior like timeouts or concurrency control.

pub mod boxed;
pub mod map_error;
pub mod map_request;
pub mod map_response;
pub mod shared;

pub use boxed::BoxService;
pub use map_error::{MapErrorLayer, MapErrorService};
pub use map_request::{MapRequestLayer, MapRequestService};
pub use map_response::{MapResponseLayer, MapResponseService};
pub use shared::SharedService;
