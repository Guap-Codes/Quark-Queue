//! SASL authentication mechanisms for AMQP 1.0.
//!
//! AMQP 1.0 uses SASL (Simple Authentication and Security Layer) for
//! authentication. This module provides a pluggable mechanism framework
//! and implementations of common mechanisms:
//!
//! - [`plain::SaslPlain`] – username/password (cleartext). **Must** be used
//!   over TLS.
//! - [`anonymous::SaslAnonymous`] – no credentials (anonymous access).
//!
//! All mechanisms implement the [`SaslMechanism`] trait, allowing the client
//! and broker to negotiate and perform the authentication exchange.
//!
//! The module also defines helper structs for constructing SASL frames:
//! [`SaslInit`], [`SaslResponse`], and [`SaslOutcome`].

pub mod anonymous;
pub mod plain;

use crate::Result;

/// Trait for SASL authentication mechanisms.
///
/// A SASL mechanism defines the authentication protocol to be used.
/// Implementations must provide the mechanism name and the initial
/// authentication data. Multi‑step mechanisms can optionally override
/// [`handle_challenge`](SaslMechanism::handle_challenge) to process
/// server challenges.
///
/// All mechanisms must be `Send + Sync` so that they can be used across
/// asynchronous tasks.
pub trait SaslMechanism: Send + Sync {
    /// Returns the IANA‑registered mechanism name (e.g., `"PLAIN"`, `"ANONYMOUS"`).
    ///
    /// This name is sent in the `SASL‑INIT` frame to select the mechanism.
    fn mechanism_name(&self) -> &str;

    /// Performs the initial step of the authentication exchange.
    ///
    /// Returns the initial response data to be sent to the server.
    /// For mechanisms that do not require an initial response (e.g.,
    /// those that start with a server challenge), this may return an
    /// empty vector.
    ///
    /// # Errors
    /// Returns an error if the mechanism cannot prepare the initial response
    /// (e.g., missing credentials).
    fn authenticate(&self) -> Result<Vec<u8>>;

    /// Handles a server challenge in a multi‑step mechanism.
    ///
    /// The default implementation returns an empty response, which is
    /// appropriate for mechanisms that complete in a single step.
    ///
    /// # Arguments
    /// * `challenge` – The challenge data sent by the server.
    ///
    /// # Returns
    /// The response to the challenge.
    ///
    /// # Errors
    /// Returns an error if the challenge cannot be processed.
    fn handle_challenge(&self, _challenge: &[u8]) -> Result<Vec<u8>> {
        Ok(Vec::new())
    }

    /// Indicates whether the mechanism provides a security layer (encryption).
    ///
    /// Returns `true` if the mechanism itself establishes a secure channel
    /// (e.g., GSSAPI with Kerberos). Mechanisms that rely on the underlying
    /// transport (like TLS) for confidentiality should return `false`.
    fn is_secure(&self) -> bool {
        false
    }
}

// ──────────────────────────────────────────────────────────────────────
// SASL frame helpers
// ──────────────────────────────────────────────────────────────────────

/// Represents a `SASL‑INIT` frame sent by the client.
///
/// This frame selects a SASL mechanism and optionally provides the
/// initial response data.
#[derive(Debug, Clone)]
pub struct SaslInit {
    /// The name of the chosen SASL mechanism.
    pub mechanism: String,
    /// Initial response data (may be empty).
    pub initial_response: Vec<u8>,
    /// Optional hostname for virtual hosting (may be used by some mechanisms).
    pub hostname: Option<String>,
}

/// Represents a `SASL‑RESPONSE` frame sent by the client.
///
/// This frame is used in multi‑step exchanges to answer a server challenge.
#[derive(Debug, Clone)]
pub struct SaslResponse {
    /// Response to the server's challenge.
    pub response: Vec<u8>,
}

/// Represents a `SASL‑OUTCOME` frame sent by the server.
///
/// This frame concludes the SASL negotiation with a result code and
/// optional additional data.
#[derive(Debug, Clone)]
pub struct SaslOutcome {
    /// SASL return code:
    /// - `0`: authentication succeeded.
    /// - `1`: authentication failed.
    /// - `2`–`7`: reserved for future use.
    pub code: u8,
    /// Additional data accompanying the outcome (e.g., error message).
    pub additional_data: Vec<u8>,
}

// ──────────────────────────────────────────────────────────────────────
// Tests
// ──────────────────────────────────────────────────────────────────────
#[cfg(test)]
mod tests {
    use super::*;

    struct TestMechanism;

    impl SaslMechanism for TestMechanism {
        fn mechanism_name(&self) -> &str { "TEST" }
        fn authenticate(&self) -> Result<Vec<u8>> { Ok(b"test".to_vec()) }
    }

    #[test]
    fn test_sasl_trait() {
        let mechanism = TestMechanism;
        assert_eq!(mechanism.mechanism_name(), "TEST");
        assert_eq!(mechanism.authenticate().unwrap(), b"test");
        assert!(!mechanism.is_secure());
    }
}
