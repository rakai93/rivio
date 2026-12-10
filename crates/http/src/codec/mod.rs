//! HTTP wire-format codecs.

#[cfg(feature = "http1")]
pub(crate) mod http1;
// The http2 codec shares types (DriverEvent, ConnectionMode, ControlMessage,
// etc.) across the client/server feature boundary. Items gated on `server` in
// one layer are referenced unconditionally in the driver; properly splitting
// them would require duplicating significant driver logic behind cfg gates.
#[cfg(feature = "http2")]
#[allow(dead_code)]
pub(crate) mod http2;
