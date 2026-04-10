//! Async transport layer with TLS support.
//!
//! Provides the [`Transport`] enum that wraps either a plain TCP connection
//! or a TLS‑encrypted connection, both implementing `AsyncRead` and
//! `AsyncWrite`. This allows the higher‑level framing layer to operate
//! uniformly over both transport types.
//!
//! The module also offers convenience methods to connect to a broker using
//! plain `amqp://` or TLS `amqps://` URLs.

use crate::{Result, ProtocolError, framing::{Frame, FrameCodec}};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::{TlsConnector, client::TlsStream};
use rustls::{RootCertStore, ClientConfig, pki_types::ServerName};
use std::sync::Arc;
use std::pin::Pin;
use std::task::{Context, Poll};

/// A transport that can be either plain TCP or TLS‑encrypted.
///
/// This enum unifies the two underlying connection types so that the rest of
/// the protocol stack can handle them identically. Both variants implement
/// `AsyncRead + AsyncWrite`, so you can use them with `tokio_util::codec::Framed`
/// or directly with read/write operations.
pub enum Transport {
    /// Plain TCP connection (no encryption).
    Plain(TcpStream),
    /// TLS‑encrypted connection.
    Tls(TlsStream<TcpStream>),
}

impl Transport {
    /// Connects to a plain TCP endpoint.
    ///
    /// # Arguments
    /// * `addr` – The address in `host:port` format (e.g., `"localhost:5672"`).
    ///
    /// # Returns
    /// A `Transport::Plain` on success.
    ///
    /// # Errors
    /// Returns `ProtocolError::Io` if the TCP connection fails.
    pub async fn connect_plain(addr: &str) -> Result<Self> {
        let stream = TcpStream::connect(addr).await
            .map_err(ProtocolError::Io)?;
        Ok(Transport::Plain(stream))
    }

    /// Connects to a TLS‑encrypted endpoint.
    ///
    /// This uses `rustls` with the system root certificates (via `webpki-roots`)
    /// to verify the server's certificate.
    ///
    /// # Arguments
    /// * `addr` – The address in `host:port` format.
    /// * `domain` – The domain name for TLS Server Name Indication (SNI) and
    ///   certificate verification.
    ///
    /// # Returns
    /// A `Transport::Tls` after a successful TLS handshake.
    ///
    /// # Errors
    /// Returns `ProtocolError::Tls` if the domain is invalid, the handshake fails,
    /// or the connection cannot be established.
    pub async fn connect_tls(addr: &str, domain: &str) -> Result<Self> {
        let stream = TcpStream::connect(addr).await
            .map_err(ProtocolError::Io)?;

        // Configure TLS with rustls 0.23 API
        let root_store = RootCertStore::from_iter(
            webpki_roots::TLS_SERVER_ROOTS.iter().cloned()
        );

        let config = ClientConfig::builder()
            .with_root_certificates(root_store)
            .with_no_client_auth();

        let connector = TlsConnector::from(Arc::new(config));

        // Convert domain to owned String and then to ServerName
        let domain_name = ServerName::try_from(domain.to_string())
            .map_err(|e: rustls::pki_types::InvalidDnsNameError|
                ProtocolError::Tls(format!("Invalid server name: {}", e))
            )?;

        let tls_stream = connector.connect(domain_name, stream).await
            .map_err(|e| ProtocolError::Tls(format!("TLS handshake failed: {}", e)))?;

        Ok(Transport::Tls(tls_stream))
    }

    /// Returns the peer's socket address.
    ///
    /// # Errors
    /// Returns `ProtocolError::Io` if the underlying stream cannot provide the address.
    pub fn peer_addr(&self) -> Result<std::net::SocketAddr> {
        match self {
            Transport::Plain(s) => s.peer_addr().map_err(ProtocolError::Io),
            Transport::Tls(s) => s.get_ref().0.peer_addr().map_err(ProtocolError::Io),
        }
    }

    /// Shuts down the connection gracefully.
    ///
    /// This calls `shutdown()` on the underlying stream, which may not be
    /// supported by all platforms; errors are ignored in that case.
    pub async fn shutdown(&mut self) -> Result<()> {
        match self {
            Transport::Plain(s) => {
                s.shutdown().await.map_err(ProtocolError::Io)?;
            }
            Transport::Tls(s) => {
                s.shutdown().await.map_err(ProtocolError::Io)?;
            }
        }
        Ok(())
    }
}

// ──────────────────────────────────────────────────────────────────────
// AsyncRead + AsyncWrite implementations
// ──────────────────────────────────────────────────────────────────────

impl AsyncRead for Transport {
    /// Delegates to the underlying stream’s `poll_read`.
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match &mut *self {
            Transport::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Transport::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Transport {
    /// Delegates to the underlying stream’s `poll_write`.
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match &mut *self {
            Transport::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Transport::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    /// Delegates to the underlying stream’s `poll_flush`.
    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        match &mut *self {
            Transport::Plain(s) => Pin::new(s).poll_flush(cx),
            Transport::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    /// Delegates to the underlying stream’s `poll_shutdown`.
    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        match &mut *self {
            Transport::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Transport::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

