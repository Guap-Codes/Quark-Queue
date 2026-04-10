//! # Quark-Queue Protocol
//! 
//! Low-level AMQP 1.0 protocol implementation: frame codec, SASL authentication,
//! and async transport layer. This crate provides the wire protocol foundation
//! for both client and broker implementations.
//! 
//! ## Architecture
//! 
//! - `framing`: AMQP 1.0 frame parsing and serialization
//! - `sasl`: Pluggable authentication mechanisms (PLAIN, ANONYMOUS)
//! - `transport`: Async TCP/TLS connection handling with Tokio codec

#![warn(missing_docs)]

pub mod framing;
pub mod sasl;
pub mod error;

// Re-export key types
pub use framing::{Frame, FrameBody, FrameCodec};
pub use sasl::{SaslMechanism, plain::SaslPlain, anonymous::SaslAnonymous};
pub use error::{ProtocolError, FrameError};

/// Result type alias for protocol operations.
///
/// This is a convenience alias for `std::result::Result<T, ProtocolError>`.
pub type Result<T> = std::result::Result<T, ProtocolError>;
