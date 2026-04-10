// crates/qq-broker/src/server/tcp_server.rs
//! TCP transport implementation for AMQP 1.0 connections.
//!
//! This module provides the [`TcpServer`], which accepts incoming TCP connections
//! and handles the AMQP protocol handshake (protocol header exchange, `open` 
//! performative) before delegating to a [`Session`] for frame-level communication.
//!
//! The server uses Tokio's `Framed` with [`FrameCodec`] for automatic frame
//! delimiting and encoding/decoding. Each connection spawns a dedicated task
//! that runs until the client disconnects or an error occurs.

use crate::server::session::{FrameSender, Session};
use crate::{server::Server, Broker};
use qq_protocol::{
    framing::{
        transport::Transport,
        frame::{FrameType, Frame},
        FrameCodec,
        FrameBody,
    },
    FrameError,
    ProtocolError,
};
use futures::{SinkExt, StreamExt};
use qq_types::*;
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::Framed;
use std::sync::Arc;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::result::Result as StdResult;
use tokio::sync::{Mutex, watch};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::{info, debug, error};
use dashmap::DashMap;
use bytes::BytesMut;

/// A frame sender adapter for TCP connections.
///
/// Wraps a Tokio `Framed` transport to implement the [`FrameSender`] trait,
/// allowing the generic [`Session`] to send frames over TCP without knowing
/// the underlying transport details.
/// 
/// This type uses an `Arc<Mutex<...>>` to allow shared access between the
/// session (which sends responses) and the connection handler (which reads
/// requests).
pub struct TcpFrameSender(pub Arc<Mutex<Framed<Transport, FrameCodec>>>);

#[async_trait::async_trait]
impl FrameSender for TcpFrameSender {
    type Error = qq_protocol::ProtocolError;

    /// Sends a frame over the TCP connection.
    ///
    /// # Arguments
    /// * `frame` - The AMQP frame to transmit.
    ///
    /// # Errors
    /// Returns a protocol error if the frame cannot be encoded or the
    /// underlying TCP stream has been closed.
    async fn send_frame(&self, frame: Frame) -> StdResult<(), Self::Error> {
        let mut guard = self.0.lock().await;
        guard.send(frame).await?;
        // Flush to ensure data is sent immediately
        guard.flush().await.map_err(ProtocolError::Io)?;
        Ok(())
    }
}

/// TCP server for AMQP 1.0 connections.
///
/// Listens on a configured address, accepts incoming TCP connections, and
/// manages their lifecycle. Each connection progresses through:
/// 1. TCP accept and protocol header exchange
/// 2. `open` performative handshake
/// 3. Session establishment and frame processing loop
///
/// The server tracks active connections and supports graceful shutdown.
pub struct TcpServer {
    /// The socket address to bind to (e.g., "0.0.0.0:5672").
    bind_addr: SocketAddr,
    /// Whether the server is currently accepting connections.
    active: AtomicBool,
    /// Monotonically increasing counter for connection IDs.
    connection_count: AtomicUsize,
    /// Map of active connection IDs to their task handles.
    /// Used for cleanup during shutdown.
    connections: Arc<DashMap<usize, tokio::task::JoinHandle<()>>>,
}

impl TcpServer {
    /// Creates a new TCP server from configuration.
    ///
    /// # Arguments
    /// * `config` - Server configuration containing bind address and AMQP port.
    ///
    /// # Returns
    /// A new `TcpServer` instance ready to run.
    ///
    /// # Errors
    /// Returns a configuration error if the bind address cannot be parsed.
    pub fn new(config: &crate::config::ServerConfig) -> crate::Result<Self> {
        let bind_addr: SocketAddr = format!("{}:{}", config.bind_addr, config.amqp_port)
            .parse()
            .map_err(|e| crate::BrokerError::Config(format!("Invalid bind address: {}", e)))?;

        Ok(Self {
            bind_addr,
            active: AtomicBool::new(false),
            connection_count: AtomicUsize::new(0),
            connections: Arc::new(DashMap::new()),
        })
    }

    /// Handles a single TCP connection from accept to close.
    ///
    /// This method performs the AMQP connection handshake:
    /// 1. Sends the protocol header (AMQP 1.0.0)
    /// 2. Waits for client's protocol header or `open` performative
    /// 3. Sends `open` performative in response
    /// 4. Creates a [`Session`] and enters the frame processing loop
    ///
    /// # Arguments
    /// * `broker` - The broker instance for routing messages.
    /// * `stream` - The accepted TCP stream.
    /// * `addr` - The remote peer's socket address (for logging).
    ///
    /// # Returns
    /// `Ok(())` when the connection closes normally, or an error if the
    /// handshake fails or the stream is broken.
    async fn handle_connection(
        &self,
        broker: Arc<Broker>,
        mut stream: TcpStream,
        addr: SocketAddr,
    ) -> StdResult<(), ProtocolError> {
        let conn_id = self.connection_count.fetch_add(1, Ordering::SeqCst);
        debug!("New TCP connection #{} from {}", conn_id, addr);

        // 1. Read client's protocol header (8 raw bytes)
        let mut client_header = [0u8; 8];
        stream
            .read_exact(&mut client_header)
            .await
            .map_err(|e| ProtocolError::Io(e))?;

        // Validate "AMQP" prefix
        if &client_header[0..4] != b"AMQP" {
            return Err(ProtocolError::Frame(FrameError::InvalidFormat(
                "Invalid AMQP protocol header".into(),
            )));
        }

        // ✅ Correct byte positions per AMQP 1.0 spec:
        // Offset:  0-3="AMQP", 4=protocol-id, 5=major, 6=minor, 7=revision
        let protocol_id = client_header[4];  // Should be 0
        let major = client_header[5];         // Should be 1
        let minor = client_header[6];         // Should be 0
        let revision = client_header[7];      // Should be 0

        if protocol_id != 0 || major != 1 || minor != 0 {
            return Err(ProtocolError::ProtocolMismatch {
                expected: (1, 0, 0),
                got: (major, minor, revision),
            });
        }

        // 2. Send server's protocol header (RAW, correct format)
        // protocol-id=0, major=1, minor=0, revision=0
        let server_header = b"AMQP\x00\x01\x00\x00";
        stream
            .write_all(server_header)
            .await
            .map_err(|e| ProtocolError::Io(e))?;

        // 3. Switch to framed I/O for AMQP frames
        let transport = Transport::Plain(stream);
        let mut framed = Framed::new(transport, FrameCodec::new());

        // 4. Send the open performative
        let open = Frame::new(
            FrameType::Amqp,
            0,
            FrameBody::Performative {
                name: qq_types::String("open".to_string()),
                fields: create_open_frame(&broker),
                payload: bytes::Bytes::new(),
            },
        );
        framed.send(open).await?;

        // 5. Wait for client's open performative
        if let Some(frame) = framed.next().await {
            let frame = frame?;
            match frame.body {
                FrameBody::Performative { name, .. } if name.as_str() == "open" => {
                    debug!("Connection #{} opened", conn_id);

                    // Wrap framed for shared access
                    let framed_arc = Arc::new(Mutex::new(framed));
                    let sender = Arc::new(TcpFrameSender(framed_arc.clone()));
                    let session = Arc::new(Session::new(frame.header.channel, sender));

                    // Don't hold lock while processing frames
                    // Read-process loop: acquire lock only for I/O, release for processing
                    loop {
                        // Read one frame with lock held
                        let frame = {
                            let mut framed_guard = framed_arc.lock().await;
                            match framed_guard.next().await {
                                Some(Ok(frame)) => frame,
                                Some(Err(e)) => {
                                    error!("Frame read error from {}: {}", addr, e);
                                    break;
                                }
                                None => {
                                    debug!("Connection {} closed by peer", conn_id);
                                    break;
                                }
                            }
                        }; // Lock released here before processing

                        // Process frame WITHOUT holding transport lock
                        // This allows session.send_frame() to acquire the lock for responses
                        if let Err(e) = session.process_frame(&broker, frame).await {
                            error!("Error processing frame from {}: {}", addr, e);
                            break;
                        }
                    }
                }
                _ => {
                    error!("Expected open performative, got {:?}", frame.body);
                }
            }
        }

        debug!("Connection #{} closed", conn_id);
        self.connection_count.fetch_sub(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait::async_trait]
impl Server for TcpServer {
    /// Runs the TCP server, accepting connections until shutdown.
    ///
    /// Binds to the configured address and enters the accept loop. Each accepted
    /// connection spawns a new Tokio task to handle the AMQP protocol.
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

        let listener = TcpListener::bind(&self.bind_addr)
            .await
            .map_err(|e| crate::BrokerError::Io(e))?;

        info!("TCP server listening on {}", self.bind_addr);

        while self.active.load(Ordering::Acquire) {
            tokio::select! {
                accept_result = listener.accept() => {
                    let (stream, addr) = accept_result.map_err(|e| crate::BrokerError::Io(e))?;
                    let broker = broker.clone();
                    let server = self.clone();
                    let handle = tokio::spawn(async move {
                        if let Err(e) = server.handle_connection(broker, stream, addr).await {
                            error!("Connection error from {}: {}", addr, e);
                        }
                    });
                    self.connections
                        .insert(self.connection_count.load(Ordering::SeqCst), handle);
                }
                _ = shutdown_rx.changed() => {
                    info!("TCP server shutdown signal received");
                    break;
                }
            }
        }

        Ok(())
    }

    /// Stops the TCP server and aborts all active connections.
    ///
    /// Sets the active flag to false (stopping new accepts) and aborts all
    /// tracked connection handler tasks.
    ///
    /// # Returns
    /// `Ok(())` after all connections have been aborted.
    ///
    /// # Note
    ///
    /// This is a forceful shutdown. Active transfers may be interrupted.
    /// For graceful shutdown, the `run` method's shutdown channel should be used.
    async fn stop(&self) -> crate::Result<()> {
        info!("Stopping TCP server");
        self.active.store(false, Ordering::Release);

        for entry in self.connections.iter() {
            entry.value().abort();
        }

        Ok(())
    }

    /// Returns the current number of active connections.
    ///
    /// This is an approximate count due to the nature of atomic operations
    /// and concurrent connection handling.
    async fn connection_count(&self) -> usize {
        self.connection_count.load(Ordering::Acquire)
    }
}

impl Clone for TcpServer {
    /// Creates a shallow clone of the server state.
    ///
    /// The new instance shares the same connection tracking map and inherits
    /// the current state counters. Used primarily for the `run` method's
    /// internal cloning.
    fn clone(&self) -> Self {
        Self {
            bind_addr: self.bind_addr,
            active: AtomicBool::new(self.active.load(Ordering::Acquire)),
            connection_count: AtomicUsize::new(self.connection_count.load(Ordering::Acquire)),
            connections: Arc::clone(&self.connections),
        }
    }
}

/// Creates the `open` performative for the AMQP connection handshake.
///
/// Constructs the initial `open` frame sent by the broker to advertise
/// its container ID, capabilities, and limits to the client.
///
/// # Arguments
/// * `broker` - The broker instance to extract configuration from.
///
/// # Returns
/// A `DescribedType` representing the open performative with fields:
/// - Container ID (broker identifier)
/// - Max frame size
/// - Channel max
fn create_open_frame(broker: &Broker) -> DescribedType {
    DescribedType::with_code(0x10, AmqpValue::List(List(vec![
        AmqpValue::string("quark-queue-broker"), // container-id
        AmqpValue::Null, // hostname
        AmqpValue::Uint(Uint::from(broker.config().server.max_frame_size)), // max-frame-size
        AmqpValue::Uint(Uint::from(65535)), // channel-max
        AmqpValue::Null, // idle-time-out
        AmqpValue::Null, // outgoing-locales
        AmqpValue::Null, // incoming-locales
        AmqpValue::Null, // offered-capabilities
    ])))
}



