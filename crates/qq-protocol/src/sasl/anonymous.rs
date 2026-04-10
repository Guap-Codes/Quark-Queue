//! ANONYMOUS SASL mechanism.
//!
//! Provides anonymous authentication, allowing a client to connect without
//! providing any credentials. This mechanism is defined in [RFC 4505].
//! It is typically used when the broker does not require authentication,
//! or when the client wishes to remain anonymous.
//!
//! # Security
//!
//! The ANONYMOUS mechanism provides no security; it sends no password or
//! token and does not establish a secure layer. It should only be used
//! in trusted environments or when combined with TLS encryption.
//!
//! # Example
//! ```
//! use qq_protocol::sasl::anonymous::SaslAnonymous;
//! use qq_protocol::sasl::SaslMechanism;
//!
//! let mech = SaslAnonymous::new();
//! assert_eq!(mech.mechanism_name(), "ANONYMOUS");
//! let response = mech.authenticate().unwrap();
//! assert!(response.is_empty());
//! ```
//!
//! [RFC 4505]: https://tools.ietf.org/html/rfc4505

use super::SaslMechanism;
use crate::Result;

/// ANONYMOUS SASL mechanism
#[derive(Debug, Default)]
pub struct SaslAnonymous;

/// ANONYMOUS SASL mechanism.
///
/// This struct implements the `SaslMechanism` trait for the `ANONYMOUS`
/// mechanism. It does not hold any state; the `authenticate` method
/// returns an empty challenge response, as per the specification.
impl SaslAnonymous {
    /// Creates a new ANONYMOUS mechanism instance.
    pub fn new() -> Self {
        Self
    }
}

impl SaslMechanism for SaslAnonymous {
    /// Returns the mechanism name as used in SASL negotiation.
    ///
    /// The value is always `"ANONYMOUS"`.
    fn mechanism_name(&self) -> &str {
        "ANONYMOUS"
    }

    /// Generates the initial SASL response for the ANONYMOUS mechanism.
    ///
    /// According to RFC 4505, the response may be empty or may contain
    /// a trace string (e.g., an email address). This implementation
    /// returns an empty response, which is compliant with the spec.
    ///
    /// # Returns
    /// Always returns `Ok(Vec::new())`.
    fn authenticate(&self) -> Result<Vec<u8>> {
       // ANONYMOUS typically sends an empty response or trace info.
        // We send an empty response for simplicity.
        Ok(Vec::new())
    }

    /// Indicates whether this mechanism provides a secure layer.
    ///
    /// ANONYMOUS does not provide any security, so this returns `false`.
    fn is_secure(&self) -> bool {
        false
    }
}

