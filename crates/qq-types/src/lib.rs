//! # Quark-Queue Types
//! 
//! Foundation crate providing the complete AMQP 1.0 type system, message model,
//! and described types used across the Quark-Queue ecosystem.
//! 
//! This crate has **zero dependencies** on networking or async runtimes,
//! making it suitable for protocol parsing, client libraries, and broker logic.

#![warn(missing_docs)]

pub mod primitives;
pub mod described_types;
pub mod message;

// Re-export key types for ergonomic usage
pub use primitives::*;
pub use described_types::{DescribedType, Descriptor};
pub use message::{Message, MessageBody, Section};
pub use uuid;


/// Common result type alias to reduce boilerplate
pub type Result<T> = std::result::Result<T, TypeError>;

/// Unified error type for all type conversion and validation failures
#[derive(Debug, thiserror::Error)]
pub enum TypeError {
    /// Invalid descriptor for a described type
    #[error("Invalid descriptor: {0:?}")]
    InvalidDescriptor(Descriptor),

    /// Type conversion overflow (e.g., u64 → u32)
    #[error("Type conversion overflow: {from} → {to}")]
    Overflow {
        /// Source type name
        from: &'static str,
        /// Target type name
        to: &'static str,
    },

    /// Invalid UTF-8 sequence in string data
    #[error("Invalid UTF-8 sequence: {0}")]
    InvalidUtf8(#[from] std::str::Utf8Error),

    /// Varint encoding/decoding error
    #[error("Varint malformed: {0}")]
    InvalidVarint(&'static str),

    /// Message validation error
    #[error("Message validation: {0}")]
    MessageValidation(&'static str),

    /// Timestamp out of valid range
    #[error("Timestamp out of range")]
    InvalidTimestamp,
}

// Sanity check: ensure crate compiles without warnings
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_type_error_display() {
        let err = TypeError::InvalidDescriptor(Descriptor::Ulong(42));
        assert!(err.to_string().contains("Invalid descriptor"));
    }
}
