//! QPACK header compression (RFC 9204).

pub mod decoder;
pub mod encoder;
pub mod error;

pub use decoder::{Decoder, UnblockedSection};
pub use encoder::Encoder;
pub use error::QpackError;

pub(crate) mod static_table;
pub(crate) mod table;
