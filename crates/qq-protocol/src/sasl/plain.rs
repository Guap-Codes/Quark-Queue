//! PLAIN SASL mechanism.
//!
//! Provides username/password authentication as defined in [RFC 4616].
//! The credentials are transmitted in cleartext (base64‑encoded over the wire).
//!
//! # Security Warning
//!
//! **This mechanism transmits the password in plaintext** (only obscured by base64).
//! It **MUST** only be used over a TLS‑encrypted connection (`amqps://`) or another
//! secure transport. Using PLAIN over an unencrypted channel exposes the password
//! to anyone monitoring the network.
//!
//! # Example
//! ```
//! use qq_protocol::sasl::plain::SaslPlain;
//! use qq_protocol::sasl::SaslMechanism;
//!
//! let mech = SaslPlain::new("alice", "secret")
//!     .with_authzid("bob"); // optional
//!
//! assert_eq!(mech.mechanism_name(), "PLAIN");
//! let response = mech.authenticate().unwrap();
//! // response format: authzid\0username\0password
//! assert_eq!(response, b"bob\0alice\0secret");
//! ```
//!
//! [RFC 4616]: https://tools.ietf.org/html/rfc4616

use super::SaslMechanism;
use crate::Result;

/// PLAIN SASL mechanism.
///
/// This struct holds the credentials for the PLAIN authentication mechanism.
/// It implements the [`SaslMechanism`] trait.
#[derive(Debug, Clone)]
pub struct SaslPlain {
    /// Username (required).
    username: String,
    /// Password (required).
    password: String,
    /// Authorization identity (optional). If provided, it indicates the identity
    /// to act as after authentication; otherwise the username is used.
    authzid: Option<String>,
}

impl SaslPlain {
    /// Creates a new PLAIN mechanism with the given username and password.
    ///
    /// # Arguments
    /// * `username` – The authentication identity (the user to log in as).
    /// * `password` – The password for that user.
    pub fn new(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            username: username.into(),
            password: password.into(),
            authzid: None,
        }
    }

    /// Sets an optional authorization identity.
    ///
    /// After successful authentication, the client will be authorized to act as
    /// this identity. If not set, the username is used as the authorization identity.
    ///
    /// # Arguments
    /// * `authzid` – The identity to authorize as.
    ///
    /// # Returns
    /// The same `SaslPlain` instance for method chaining.
    pub fn with_authzid(mut self, authzid: impl Into<String>) -> Self {
        self.authzid = Some(authzid.into());
        self
    }

    /// Formats the response according to the PLAIN specification:
    /// `[authzid] \0 username \0 password`.
    ///
    /// The `authzid` field is optional; if present, it is included first.
    /// Each field is separated by a NUL byte (0x00).
    fn format_response(&self) -> Vec<u8> {
        let mut resp = Vec::new();
        if let Some(authzid) = &self.authzid {
            resp.extend_from_slice(authzid.as_bytes());
        }
        resp.push(0); // NUL separator
        resp.extend_from_slice(self.username.as_bytes());
        resp.push(0); // NUL separator
        resp.extend_from_slice(self.password.as_bytes());
        resp
    }
}

impl SaslMechanism for SaslPlain {
    /// Returns the mechanism name, which is `"PLAIN"`.
    fn mechanism_name(&self) -> &str {
        "PLAIN"
    }

    /// Produces the initial SASL response containing the credentials.
    ///
    /// The response is formatted as `[authzid] \0 username \0 password` and
    /// returned as a byte vector.
    fn authenticate(&self) -> Result<Vec<u8>> {
        Ok(self.format_response())
    }

    /// Indicates whether this mechanism provides a security layer.
    ///
    /// PLAIN itself does not provide any security; it relies on the
    /// underlying transport for confidentiality. Always returns `false`.
    fn is_secure(&self) -> bool {
        false // Only secure when used over TLS!
    }
}

