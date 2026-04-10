//! WebSocket transport implementation for AMQP 1.0 connections.
//!
//! This module provides the [`WsServer`], which accepts incoming WebSocket
//! connections (both plain `ws://` and TLS-encrypted `wss://`) and bridges
//! them to the AMQP protocol layer. WebSocket binary frames carry AMQP
//! protocol headers and performatives.
//!
//! The server supports:
//! - Plain WebSocket connections (`ws://`)
//! - TLS-encrypted WebSocket connections (`wss://`) with certificate configuration
//! - Automatic protocol header exchange and `open` performative handshake
//! - Integration with the generic [`Session`] for frame processing
//!
//! TLS certificates and private keys are loaded from PEM files at startup,
//! with support for both PKCS#8 and RSA key formats.

use crate::server::session::{FrameSender, Session};
use crate::{server::Server, Broker};
use qq_protocol::{
    framing::{Frame, FrameCodec, frame::FrameType, FrameBody},
    ProtocolError,
};
use tokio_tungstenite::{WebSocketStream, MaybeTlsStream, tungstenite::Message};
use tokio::net::{TcpListener, TcpStream};
use futures::{SinkExt, StreamExt, stream::SplitSink};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::result::Result as StdResult;
use tokio::sync::{Mutex, watch};
use tracing::{info, debug, error};
use dashmap::DashMap;
use bytes::BytesMut;
use std::path::Path;
use tokio_rustls::{TlsAcceptor, rustls::{self, ServerConfig as RustlsConfig}};
use tokio_rustls::rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls_pemfile::{certs, pkcs8_private_keys, rsa_private_keys};
use tokio::io::{AsyncRead, AsyncWrite};

/// A frame sender adapter for WebSocket connections.
///
/// Wraps a Tokio Tungstenite `SplitSink` to implement the [`FrameSender`] trait,
/// encoding AMQP frames as WebSocket binary messages. This allows the generic
/// [`Session`] to operate over WebSocket without transport-specific knowledge.
///
/// The type parameter `S` represents the underlying stream type (plain TCP or TLS).
pub struct WsFrameSender<S>(pub Arc<Mutex<SplitSink<WebSocketStream<S>, Message>>>);

#[async_trait::async_trait]
impl<S> FrameSender for WsFrameSender<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Error = ProtocolError;

    /// Sends an AMQP frame as a WebSocket binary message.
    ///
    /// Encodes the frame to a byte buffer and transmits it as a binary WebSocket
    /// message. The frame codec handles AMQP framing; this method handles the
    /// WebSocket message encapsulation.
    ///
    /// # Arguments
    /// * `frame` - The AMQP frame to transmit.
    ///
    /// # Errors
    /// Returns a protocol error if encoding fails or the WebSocket connection
    /// is closed unexpectedly.
    async fn send_frame(&self, frame: Frame) -> StdResult<(), Self::Error> {
        let mut buf = BytesMut::new();
        frame.encode(&mut buf);
        let mut guard = self.0.lock().await;
        guard.send(Message::Binary(buf.freeze())).await
            .map_err(|e| ProtocolError::Io(std::io::Error::new(std::io::ErrorKind::Other, e)))?;
        Ok(())
    }
}

/// WebSocket server for AMQP 1.0 connections.
///
/// Accepts incoming WebSocket connections on a configured address, optionally
/// with TLS encryption. Each connection progresses through protocol handshake
/// before delegating to a [`Session`] for frame processing.
///
/// The server maintains a registry of active connections for graceful shutdown.
pub struct WsServer {
    /// The socket address to bind to (e.g., "0.0.0.0:5671").
    bind_addr: std::net::SocketAddr,
    /// Optional TLS configuration for `wss://` connections.
    /// If `None`, the server operates in plain `ws://` mode.
    tls_config: Option<Arc<RustlsConfig>>,
    /// Whether the server is currently accepting connections.
    active: AtomicBool,
    /// Monotonically increasing counter for connection IDs.
    connection_count: AtomicUsize,
    /// Map of active connection IDs to their task handles.
    /// Used to abort connections during shutdown.
    connections: Arc<DashMap<usize, tokio::task::JoinHandle<()>>>,
}

impl WsServer {
    /// Creates a new WebSocket server from configuration.
    ///
    /// Parses the WebSocket bind address and optionally loads TLS certificates
    /// if certificate and key paths are provided in the configuration.
    ///
    /// # Arguments
    /// * `config` - Server configuration containing WebSocket bind address and
    ///   optional TLS certificate/key paths.
    ///
    /// # Returns
    /// A new `WsServer` instance ready to run.
    ///
    /// # Errors
    /// Returns a configuration error if:
    /// - The bind address is not configured or cannot be parsed
    /// - TLS certificate or key files cannot be loaded
    pub fn new(config: &crate::config::ServerConfig) -> crate::Result<Self> {
        let bind_addr = config.ws_bind_addr.as_ref()
            .ok_or_else(|| crate::BrokerError::Config(
                "WebSocket bind address not configured".into()
            ))?
            .parse()
            .map_err(|e| crate::BrokerError::Config(
                format!("Invalid WebSocket bind address: {}", e)
            ))?;

        // Load TLS configuration if certificate and key paths are provided
        let tls_config = if let (Some(cert_path), Some(key_path)) = (&config.ws_tls_cert, &config.ws_tls_key) {
            Some(load_tls_config(cert_path, key_path)?)
        } else {
            None
        };

        Ok(Self {
            bind_addr,
            tls_config,
            active: AtomicBool::new(false),
            connection_count: AtomicUsize::new(0),
            connections: Arc::new(DashMap::new()),
        })
    }

    /// Handles a single WebSocket connection from accept to close.
    ///
    /// This method is generic over the underlying stream type to support both
    /// plain TCP and TLS-encrypted connections. It performs:
    /// 1. WebSocket protocol handshake (already completed by caller)
    /// 2. AMQP protocol header exchange via WebSocket binary messages
    /// 3. `open` performative handshake
    /// 4. Session establishment and frame processing loop
    ///
    /// # Arguments
    /// * `broker` - The broker instance for routing messages.
    /// * `ws_stream` - The established WebSocket stream.
    /// * `addr` - The remote peer's socket address (for logging).
    ///
    /// # Returns
    /// `Ok(())` when the connection closes normally, or an error if the
    /// handshake fails or the WebSocket is broken.
    ///
    /// # Type Parameters
    /// * `S` - The underlying stream type (plain TCP or TLS).
    async fn handle_connection<S>(
        &self,
        broker: Arc<Broker>,
        ws_stream: WebSocketStream<S>,
        addr: std::net::SocketAddr,
    ) -> Result<(), ProtocolError>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let conn_id = self.connection_count.fetch_add(1, Ordering::SeqCst);
        debug!("New WebSocket connection #{} from {}", conn_id, addr);

        let (ws_sender, mut ws_receiver) = ws_stream.split();
        let ws_sender = Arc::new(Mutex::new(ws_sender));

        // Send AMQP protocol header as WebSocket binary message
        let mut header_buf = BytesMut::new();
        Frame::protocol_header(1, 0, 0).encode(&mut header_buf);
        {
            let mut sender = ws_sender.lock().await;
            sender.send(Message::Binary(header_buf.freeze())).await
                .map_err(|e| ProtocolError::Io(std::io::Error::new(std::io::ErrorKind::Other, e)))?;
        }

        // Wait for open frame ( Wait for client's open performative)
        while let Some(msg) = ws_receiver.next().await {
            let msg = msg.map_err(|e| ProtocolError::Io(std::io::Error::new(std::io::ErrorKind::Other, e)))?;
            match msg {
                Message::Binary(data) => {
                    let mut buf = BytesMut::from(&data[..]);
                    if let Some(frame) = Frame::decode(&mut buf)? {
                        match frame.body {
                            FrameBody::Performative { name, .. } if name.as_str() == "open" => {
                                debug!("WebSocket connection #{} opened", conn_id);
                                
                                // Create session with WebSocket sender
                                let sender = Arc::new(WsFrameSender(ws_sender.clone()));
                                let session = Arc::new(Session::new(frame.header.channel, sender));

                                // Process incoming frames
                                while let Some(msg) = ws_receiver.next().await {
                                    let msg = msg.map_err(|e| ProtocolError::Io(std::io::Error::new(std::io::ErrorKind::Other, e)))?;
                                    match msg {
                                        Message::Binary(data) => {
                                            let mut buf = BytesMut::from(&data[..]);
                                            if let Some(frame) = Frame::decode(&mut buf)? {
                                                if let Err(e) = session.process_frame(&broker, frame).await {
                                                    error!("Error processing frame: {}", e);
                                                    break;
                                                }
                                            }
                                        }
                                        Message::Close(_) => break,
                                        _ => {}
                                    }
                                }
                                break;
                            }
                            _ => {}
                        }
                    }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }

        debug!("WebSocket connection #{} from {} closed", conn_id, addr);
        self.connection_count.fetch_sub(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait::async_trait]
impl Server for WsServer {
    /// Runs the WebSocket server, accepting connections until shutdown.
    ///
    /// Binds to the configured address and enters the accept loop. For each
    /// connection, performs TLS handshake if configured, then WebSocket
    /// handshake, then spawns a task to handle the AMQP protocol.
    ///
    /// # Arguments
    /// * `broker` - The broker instance shared across all connections.
    /// * `shutdown_rx` - Watch channel receiver for graceful shutdown signals.
    ///
    /// # Returns
    /// `Ok(())` when the server stops normally (via shutdown signal).
    ///
    /// # Errors
    /// Returns an error if the TCP bind fails.
    async fn run(&self, broker: Arc<Broker>, mut shutdown_rx: watch::Receiver<()>) -> crate::Result<()> {
        self.active.store(true, Ordering::Release);

        let listener = TcpListener::bind(&self.bind_addr).await
            .map_err(|e| crate::BrokerError::Io(e))?;

        info!(
            "WebSocket server listening on {}{}",
            if self.tls_config.is_some() { "wss://" } else { "ws://" },
            self.bind_addr
        );

        while self.active.load(Ordering::Acquire) {
            tokio::select! {
                accept_result = listener.accept() => {
                    let (stream, addr) = accept_result?;
                    let broker = broker.clone();
                    let server = self.clone();

                    // Spawn connection handler task
                    let handle = tokio::spawn(async move {
                        if let Some(tls_config) = &server.tls_config {
                            // TLS-encrypted WebSocket (wss://)
                            let acceptor = TlsAcceptor::from(tls_config.clone());
                            match acceptor.accept(stream).await {
                                Ok(tls_stream) => {
                                    match tokio_tungstenite::accept_async(tls_stream).await {
                                        Ok(ws) => {
                                            if let Err(e) = server.handle_connection(broker, ws, addr).await {
                                                error!("WebSocket connection error from {}: {}", addr, e);
                                            }
                                        }
                                        Err(e) => error!("WebSocket handshake failed from {}: {}", addr, e),
                                    }
                                }
                                Err(e) => error!("TLS handshake failed from {}: {}", addr, e),
                            }
                        } else {
                            // Plain WebSocket (ws://)
                            let stream = MaybeTlsStream::Plain(stream);
                            match tokio_tungstenite::accept_async(stream).await {
                                Ok(ws) => {
                                    if let Err(e) = server.handle_connection(broker, ws, addr).await {
                                        error!("WebSocket connection error from {}: {}", addr, e);
                                    }
                                }
                                Err(e) => error!("WebSocket handshake failed from {}: {}", addr, e),
                            }
                        }
                    });
                    let id = self.connection_count.load(Ordering::SeqCst);
                    self.connections.insert(id, handle);
                }
                _ = shutdown_rx.changed() => {
                    info!("WebSocket server shutdown signal received");
                    break;
                }
            }
        }

        Ok(())
    }

    /// Stops the WebSocket server gracefully.
    ///
    /// Sets the active flag to false and aborts all active connection tasks.
    /// This does not send WebSocket close frames; connections are terminated
    /// abruptly.
    ///
    /// # Returns
    /// `Ok(())` after all connections have been aborted.
    async fn stop(&self) -> crate::Result<()> {
        info!("Stopping WebSocket server");
        self.active.store(false, Ordering::Release);

        for entry in self.connections.iter() {
            entry.value().abort();
        }
        self.connections.clear();

        Ok(())
    }

    /// Returns the current number of active connections.
    async fn connection_count(&self) -> usize {
        self.connection_count.load(Ordering::Acquire)
    }
}

impl Clone for WsServer {
    fn clone(&self) -> Self {
        Self {
            bind_addr: self.bind_addr,
            tls_config: self.tls_config.clone(),
            active: AtomicBool::new(self.active.load(Ordering::Acquire)),
            connection_count: AtomicUsize::new(self.connection_count.load(Ordering::Acquire)),
            connections: Arc::clone(&self.connections),
        }
    }
}

/// Loads TLS certificate and private key from PEM files.
///
/// Attempts to load the private key as PKCS#8 first, falling back to RSA
/// if PKCS#8 fails. This provides compatibility with both modern (PKCS#8)
/// and legacy (RSA) key formats.
///
/// # Arguments
/// * `cert_path` - Path to the certificate PEM file.
/// * `key_path` - Path to the private key PEM file.
///
/// # Returns
/// A `RustlsConfig` suitable for use with `TlsAcceptor`.
///
/// # Errors
/// Returns a configuration error if:
/// - Certificate file cannot be read or parsed
/// - Private key file cannot be read or parsed
/// - No valid private key is found
/// - TLS configuration cannot be built
fn load_tls_config(cert_path: &str, key_path: &str) -> crate::Result<Arc<RustlsConfig>> {
    // Load certificates from PEM file
    let certs = certs(&mut std::io::BufReader::new(std::fs::File::open(cert_path)?))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| crate::BrokerError::Config(format!("Failed to load certificate: {}", e)))?;

    // Try PKCS#8 first, then fall back to RSA
    let key = {
        let mut pkcs8_keys = pkcs8_private_keys(&mut std::io::BufReader::new(std::fs::File::open(key_path)?))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| crate::BrokerError::Config(format!("Failed to load PKCS#8 key: {}", e)))?;
        
        if !pkcs8_keys.is_empty() {
            PrivateKeyDer::Pkcs8(pkcs8_keys.remove(0))
        } else {
            // Fall back to RSA key format
            let mut rsa_keys = rsa_private_keys(&mut std::io::BufReader::new(std::fs::File::open(key_path)?))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| crate::BrokerError::Config(format!("Failed to load RSA key: {}", e)))?;
            
            if rsa_keys.is_empty() {
                return Err(crate::BrokerError::Config("No private keys found".into()));
            }
            PrivateKeyDer::try_from(rsa_keys.remove(0))
                .map_err(|_| crate::BrokerError::Config("Invalid RSA key".into()))?
        }
    };

    // Build TLS configuration with no client authentication
    let config = RustlsConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| crate::BrokerError::Config(format!("Failed to build TLS config: {}", e)))?;

    Ok(Arc::new(config))
}


