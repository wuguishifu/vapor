//! RESP2 and RESP3, the Redis wire protocol, as vapor uses it.
//!
//! Nothing here does I/O. The server feeds bytes it has read to a [`RequestDecoder`] and writes
//! replies with the functions in [`encode`]. Tests and tools that act as a client build commands
//! with [`encode_command`] and read replies with [`decode_value`].
//!
//! The design, and what each piece has to do, is in `docs/design.md` ("Protocol").

#![forbid(unsafe_code)]

mod double;
pub mod encode;
mod error;
mod request;
mod value;

#[cfg(test)]
mod proptests;
#[cfg(test)]
mod testing;

pub use error::ProtocolError;
pub use request::{Limits, RequestDecoder, RequestEvent};
pub use value::{Value, decode_value, encode_command};

/// The protocol version a connection speaks. Connections start in RESP2 and switch with `HELLO`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Protocol {
    #[default]
    Resp2,
    Resp3,
}
