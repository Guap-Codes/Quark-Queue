//! Protocol-specific error types for AMQP 1.0 handling.
//!
//! This module defines the errors that can occur during AMQP protocol
//! operations, including I/O errors, frame parsing errors, type system
//! errors, and protocol violations.

use qq_types::TypeError;
use thiserror::Error;

/// Top-level protocol error for AMQP 1.0 operations.
///
/// This enum aggregates all possible errors that can arise when reading,
/// writing, or processing AMQP frames and performatives. It includes
/// low‑level I/O errors, frame parsing failures, type system errors,
/// and protocol‑specific conditions like authentication failure or
/// version mismatch.
#[derive(Debug, Error)]
pub enum ProtocolError {
    /// I/O error from the underlying transport (TCP or TLS).
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    /// Frame parsing or validation error.
    #[error("Frame error: {0}")]
    Frame(#[from] FrameError),

    /// Type system error originating from the `qq_types` crate.
    #[error("Type error: {0}")]
    Type(#[from] TypeError),

    /// SASL authentication failed.
    #[error("SASL authentication failed: {0}")]
    AuthenticationFailed(String),

    /// Protocol version mismatch between client and broker.
    ///
    /// The expected version is usually (1,0,0). The received version
    /// is provided in the `got` field.
    #[error("Protocol mismatch: expected {expected:?}, got {got:?}")]
    ProtocolMismatch {
        /// The expected protocol version (major, minor, revision).
        expected: (u8, u8, u8),
        /// The protocol version actually received.
        got: (u8, u8, u8),
    },

    /// A frame exceeded the maximum allowed size.
    #[error("Frame too large: {size} bytes (max: {max})")]
    FrameTooLarge {
        /// Size of the frame that was received.
        size: usize,
        /// Maximum allowed frame size (configured on connection).
        max: usize,
    },

    /// The remote peer closed the connection unexpectedly.
    #[error("Connection closed by peer: {0}")]
    ConnectionClosed(String),

    /// A timeout occurred while waiting for a frame.
    #[error("Frame timeout")]
    Timeout,

    /// An operation was attempted while the protocol state machine
    /// was in an invalid state.
    #[error("Invalid state: {0}")]
    InvalidState(String),

    /// An error occurred during TLS handshake or encryption.
    #[error("TLS error: {0}")]
    Tls(String),
}

/// Errors that occur during AMQP frame parsing or validation.
///
/// These errors are typically raised by the [`FrameCodec`](crate::framing::FrameCodec)
/// when reading from the wire or by frame constructors when building
/// malformed frames.
#[derive(Debug, Error)]
pub enum FrameError {
    /// Not enough data was available to decode a complete frame.
    ///
    /// The decoder requires exactly `need` more bytes to finish the frame.
    #[error("Incomplete frame: need {need} more bytes")]
    Incomplete {
        /// Number of additional bytes required.
        need: usize,
    },

    /// The frame type byte (first byte of the frame header) was invalid.
    #[error("Invalid frame type: {0}")]
    InvalidFrameType(u8),

    /// The frame header or body violated the AMQP wire format.
    #[error("Invalid frame format: {0}")]
    InvalidFormat(String),

    /// The channel ID in the frame header is outside the valid range (0–65535).
    #[error("Channel ID out of range: {0}")]
    InvalidChannel(u16),

    /// A required field was missing from a performative.
    ///
    /// This error is raised when constructing a performative that lacks
    /// a mandatory field according to the AMQP specification.
    #[error("Missing field: {0}")]
    MissingField(&'static str),

    /// An unexpected performative was received.
    ///
    /// For example, receiving an `attach` while waiting for `begin`.
    #[error("Unexpected performative: expected {expected}, got {got}")]
    UnexpectedPerformative {
        /// The performative that was expected.
        expected: &'static str,
        /// The performative that was actually received.
        got: String,
    },
}

