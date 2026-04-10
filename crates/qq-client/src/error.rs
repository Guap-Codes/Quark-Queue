//! Client-specific error types for the Quark-Queue client library.
//!
//! This module defines the primary error type [`ClientError`], which encompasses
//! all errors that can occur when using the client, including protocol errors,
//! type errors, connection/session/link failures, timeouts, and configuration
//! issues.
//!
//! Most lower‑level errors (e.g., [`ProtocolError`], [`TypeError`]) are converted
//! automatically via `From` implementations, making it easy to use `?` in client
//! code.

use thiserror::Error;
use qq_protocol::ProtocolError;
use qq_types::TypeError;

/// Unified error type for all client operations.
///
/// This enum covers every error that can arise when interacting with a
/// Quark‑Queue broker, from network and protocol issues to resource exhaustion.
#[derive(Debug, Error)]
pub enum ClientError {
    /// A protocol‑level error, such as invalid frame encoding, unexpected frames,
    /// or SASL negotiation failures.
    #[error("Protocol error: {0}")]
    Protocol(#[from] ProtocolError),

    /// An error in the AMQP type system, e.g., invalid encoding or out‑of‑range
    /// values when constructing or decoding messages.
    #[error("Type error: {0}")]
    Type(#[from] TypeError),

    /// The underlying connection was closed unexpectedly or on demand.
    #[error("Connection closed: {reason}")]
    ConnectionClosed {
        /// Explanation of why the connection was closed.
        reason: String,
    },

    /// The session (channel) was closed.
    #[error("Session closed: {reason}")]
    SessionClosed {
        /// Explanation of why the session was closed.
        reason: String,
    },

    /// The link (sender or receiver) was closed.
    #[error("Link closed: {reason}")]
    LinkClosed {
        /// Explanation of why the link was closed.
        reason: String,
    },

    /// An operation did not complete within the configured timeout.  
    #[error("Operation timeout: {0}")]
    Timeout(String),

    /// The client attempted an operation that is not allowed in the current state.
    #[error("Invalid state: {0}")]
    InvalidState(String),

    /// An error in client configuration, e.g., invalid URL, missing credentials,
    /// or unsupported scheme.
    #[error("Configuration error: {0}")]
    Config(String),

    /// No connection was available in the pool (if using connection pooling).
    #[error("Connection pool exhausted")]
    PoolExhausted,

    /// The send buffer is full (backpressure applied). This occurs when the
    /// remote side is not consuming messages quickly enough.
    #[error("Send buffer full")]
    SendBufferFull,

    /// The link has no credit available to send more messages.
    #[error("No credit available")]
    NoCredit,
}

impl From<tokio::time::error::Elapsed> for ClientError {
    /// Converts a Tokio timeout error into a `ClientError::Timeout`.
    fn from(_: tokio::time::error::Elapsed) -> Self {
        ClientError::Timeout("Operation timed out".into())
    }
}
