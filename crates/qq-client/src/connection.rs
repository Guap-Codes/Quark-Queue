//! AMQP connection management.
//!
//! A connection represents a TCP/TLS link to a broker, multiplexing
//! multiple sessions over a single TCP connection. This module provides
//! the [`Connection`] struct and related types for establishing and
//! managing AMQP connections.

use crate::{Result, ClientError, metrics};
use qq_protocol::{framing::{transport::Transport, Frame, FrameBody}, FrameError, ProtocolError};
use qq_protocol::sasl::{SaslMechanism, plain::SaslPlain, anonymous::SaslAnonymous};
use qq_protocol::framing::{FrameType, frame::performative};
use qq_types::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Mutex, RwLock};
use tokio::time::{timeout, Duration};
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::Arc;
use bytes::{Bytes, BytesMut};
use tracing::{debug, info, warn, error};

/// Current state of an AMQP connection.
///
/// The connection progresses through these states during its lifecycle.
#[derive(Debug, Clone, PartialEq)]
pub enum ConnectionState {
    /// Initial state before any protocol exchange.
    Start,
    /// Protocol header has been sent and received.
    HeaderExchanged,
    /// AMQP `open` handshake completed; the connection is ready.
    Opened,
    /// Connection has been closed.
    Closed,
}

/// Configuration for establishing an AMQP connection.
///
/// This struct holds all parameters needed to open a connection,
/// including the broker URL, timeouts, authentication, and client
/// identification.
#[derive(Debug, Clone)]
pub struct ConnectionConfig {
    /// Broker URL (e.g., `amqp://localhost:5672` or `amqps://example.com`).
    pub url: String,
    /// Connection timeout (default: 30 seconds).
    pub timeout: Duration,
    /// Heartbeat interval in seconds (0 to disable, default: 60).
    pub heartbeat: Duration,
    /// Maximum allowed frame size (default: 1 MiB).
    pub max_frame_size: u32,
    /// Container ID – a unique client identifier.
    /// If not specified, a random UUID is generated.
    pub container_id: String,
    /// Enable SASL authentication (default: true).
    pub sasl_enabled: bool,
    /// SASL mechanism to use (default: `"PLAIN"`).
    pub sasl_mechanism: String,
    /// Username for SASL authentication (optional).
    pub username: Option<String>,
    /// Password for SASL authentication (optional).
    pub password: Option<String>,
}

impl Default for ConnectionConfig {
    fn default() -> Self {
        Self {
            url: qq_types::String("amqp://localhost:5672".to_string()),
            timeout: Duration::from_secs(30),
            heartbeat: Duration::from_secs(60),
            max_frame_size: 1024 * 1024,
            container_id: qq_types::String(format!("qq-client-{}", uuid::Uuid::new_v4())),
            sasl_enabled: true,
            sasl_mechanism: qq_types::String("PLAIN".to_string()),
            username: None,
            password: None,
        }
    }
}

/// An active AMQP connection to a broker.
///
/// The connection manages the underlying transport, handles the
/// AMQP handshake, and provides methods to send and receive frames.
/// Sessions (channels) can be created on top of this connection.
pub struct Connection {
    /// Transport layer (TCP or TLS).
    transport: Arc<Mutex<Transport>>,
    /// Current connection state (stored as u16 for atomic operations).
    state: AtomicU16,
    /// Container ID (client identifier).
    container_id: String,
    /// Next channel ID to allocate for sessions.
    next_channel: AtomicU16,
    /// Flag indicating whether the connection is in the process of closing.
    closing: AtomicBool,
    /// Connection configuration.
    config: ConnectionConfig,
    /// Connection properties received from the broker during handshake.
    properties: RwLock<Option<Map>>,
}

impl Connection {
    /// Opens a new connection to a broker with default configuration.
    ///
    /// # Arguments
    /// * `container_id` – A unique identifier for this client (e.g., a UUID).
    /// * `url` – Broker URL (e.g., `"amqp://localhost:5672"`).
    ///
    /// # Returns
    /// A new `Connection` instance if successful.
    ///
    /// # Errors
    /// Returns `ClientError` if the connection fails due to network issues,
    /// invalid URL, or protocol mismatch.
    pub async fn open(container_id: impl Into<String>, url: impl Into<String>) -> Result<Self> {
        let config = ConnectionConfig {
            url: url.into(),
            container_id: container_id.into(),
            ..Default::default()
        };
        Self::open_with_config(config).await
    }

    /// Opens a new connection with custom configuration.
    ///
    /// # Arguments
    /// * `config` – A [`ConnectionConfig`] specifying all connection parameters.
    ///
    /// # Returns
    /// A new `Connection` instance if successful.
    ///
    /// # Errors
    /// Returns `ClientError` if the connection fails due to network issues,
    /// invalid URL, authentication failure, or protocol mismatch.
    pub async fn open_with_config(config: ConnectionConfig) -> Result<Self> {
        // Parse URL
        let url = url::Url::parse(&config.url)
            .map_err(|e| ClientError::Config(format!("Invalid URL: {}", e)))?;

        let host = url.host_str().ok_or_else(|| ClientError::Config("Missing host".into()))?;
        let port = url.port_or_known_default().ok_or_else(|| ClientError::Config("Missing port".into()))?;

        // Connect transport
        let addr = format!("{}:{}", host, port);
        let transport = match url.scheme() {
            "amqp" => Transport::connect_plain(&addr).await?,
            "amqps" => Transport::connect_tls(&addr, host).await?,
            _ => return Err(ClientError::Config(format!("Unsupported scheme: {}", url.scheme()))),
        };

        debug!("Connected to {}", addr);

        // Create connection
        let conn = Self {
            transport: Arc::new(Mutex::new(transport)),
            state: AtomicU16::new(ConnectionState::Start as u16),
            container_id: config.container_id.clone(),
            next_channel: AtomicU16::new(1),
            closing: AtomicBool::new(false),
            config,
            properties: RwLock::new(None),
        };

        // Perform AMQP handshake
        conn.handshake().await?;

        metrics::increment_connections();
        info!("Connection opened: {}", conn.container_id);

        Ok(conn)
    }

    /// Returns the container ID of this connection.
    pub fn container_id(&self) -> &str {
        &self.container_id
    }

    /// Allocates a new channel ID for a session.
    ///
    /// Channel IDs start at 1 and increase sequentially.
    pub fn allocate_channel(&self) -> u16 {
        self.next_channel.fetch_add(1, Ordering::SeqCst)
    }

    /// Checks whether the connection is open and ready for use.
    pub fn is_open(&self) -> bool {
        self.state.load(Ordering::Acquire) == ConnectionState::Opened as u16
    }

    /// Closes the connection gracefully.
    ///
    /// Sends a `close` performative to the broker and updates the internal state.
    /// If the connection is already closing or closed, this method does nothing.
    pub async fn close(&self) -> Result<()> {
        if self.closing.swap(true, Ordering::SeqCst) {
            return Ok(()); // Already closing
        }

        info!("Closing connection: {}", self.container_id);

        // Send close frame
        let close_frame = Frame::new(
            qq_protocol::framing::FrameType::Amqp,
            0,
            FrameBody::Performative {
                name: qq_types::String("close".to_string()),
                fields: DescribedType::with_code(0x18, AmqpValue::List(List(vec![]))),
                payload: Bytes::new(), // empty payload
            },
        );

        {
            let mut transport = self.transport.lock().await;
            let mut buf = BytesMut::new();
            close_frame.encode(&mut buf);
            transport.write_all(&buf).await.map_err(ProtocolError::Io)?;
        }

        // Update state
        self.state.store(ConnectionState::Closed as u16, Ordering::Release);

        metrics::decrement_connections();
        debug!("Connection closed: {}", self.container_id);

        Ok(())
    }

    /// Sends a raw AMQP frame over the connection.
    ///
    /// This method is intended for internal use by session management.
    /// It acquires the transport lock and writes the frame.
    pub(crate) async fn send_frame(&self, frame: Frame) -> Result<()> {
        let mut transport = self.transport.lock().await;
        let mut buf = BytesMut::new();
        frame.encode(&mut buf);
        transport.write_all(&buf).await.map_err(ProtocolError::Io)?;
        // Flush to ensure frame is sent
        transport.flush().await.map_err(ProtocolError::Io)?;
        Ok(())
    }  

    /// Receives a raw AMQP frame from the connection.
    ///
    /// This method reads data until a complete frame is received,
    /// respecting the configured maximum frame size. It is intended for
    /// internal use by session management.
    pub(crate) async fn recv_frame(&self) -> Result<Frame> {
        let mut transport = self.transport.lock().await;
        let mut buf = BytesMut::new();
        
        // Read at least header
        while buf.len() < 8 {
            let chunk = &mut [0u8; 512];
            let n = transport.read(chunk).await.map_err(ProtocolError::Io)?;
            if n == 0 {
                return Err(ClientError::ConnectionClosed {
                    reason: "Unexpected EOF".into(),
                });
            }
            buf.extend_from_slice(&chunk[..n]);
        }

        // Parse header to get size
        let size = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
        if size > self.config.max_frame_size as usize {
            return Err(ProtocolError::FrameTooLarge {
                size,
                max: self.config.max_frame_size as usize,
            }.into());
        }

        // Read rest of frame
        while buf.len() < size + 1 { // +1 for frame-end
            let chunk = &mut [0u8; 512];
            let n = transport.read(chunk).await.map_err(ProtocolError::Io)?;
            if n == 0 {
                return Err(ClientError::ConnectionClosed {
                    reason: "Unexpected EOF".into(),
                });
            }
            buf.extend_from_slice(&chunk[..n]);
        }

        // Decode frame
        Frame::decode(&mut buf).map_err(|e| e.into())
            .and_then(|opt| opt.ok_or_else(|| ClientError::InvalidState("Incomplete frame".into())))
    }

    /// Performs the AMQP 1.0 protocol handshake.
    ///
    /// This includes:
    /// 1. Sending the protocol header.
    /// 2. Receiving the broker's protocol header.
    /// 3. Sending an `open` performative.
    /// 4. Receiving the broker's `open` response.
    async fn handshake(&self) -> Result<()> {
        // 1. Send client protocol header (RAW 8 bytes, NOT framed!)
        // AMQP 1.0 spec: "AMQP" + protocol-id(0) + major(1) + minor(0) + revision(0)
        let mut transport = self.transport.lock().await;
        transport
            .write_all(b"AMQP\x00\x01\x00\x00")
            .await
            .map_err(ProtocolError::Io)?;
        transport.flush().await.map_err(ProtocolError::Io)?;

        // 2. Read server's protocol header (raw 8 bytes)
        let mut server_header = [0u8; 8];
        transport
            .read_exact(&mut server_header)
            .await
            .map_err(ProtocolError::Io)?;
        
        // Validate server header
        if &server_header[0..4] != b"AMQP" {
            return Err(ClientError::Protocol(ProtocolError::Frame(
                FrameError::InvalidFormat("Invalid server AMQP header".into()),
            )));
        }
        
        // Correct byte positions per AMQP 1.0 spec:
        // [4]=protocol-id, [5]=major, [6]=minor, [7]=revision
        let protocol_id = server_header[4];
        let major = server_header[5];
        let minor = server_header[6];
        let revision = server_header[7];
        
        if protocol_id != 0 || major != 1 || minor != 0 {
            return Err(ClientError::Protocol(ProtocolError::ProtocolMismatch {
                expected: (1, 0, 0),
                got: (major, minor, revision),
            }));
        }
        
        drop(transport); // Release lock before framed I/O

        // 3. Now exchange framed AMQP messages (open performative)
        let open_response = self.recv_frame().await?;
        if let FrameBody::Performative { name, fields, .. } = open_response.body {
            if name.as_str() != "open" {
                return Err(ClientError::InvalidState(format!("Expected open, got {}", name)));
            }
            *self.properties.write().await = Some(extract_properties(&fields.value)?);
        } else {
            return Err(ClientError::InvalidState("Expected performative frame".into()));
        }

        // 4. Send client's open performative (framed)
        let open_frame = Frame::new(
            FrameType::Amqp,
            0,
            FrameBody::Performative {
                name: qq_types::String("open".to_string()),
                fields: self.create_open_frame(),
                payload: Bytes::new(),
            },
        );
        self.send_frame(open_frame).await?;

        self.state.store(ConnectionState::Opened as u16, Ordering::Release);
        Ok(())

    }

    /// Processes the SASL handshake with the broker.
    ///
    /// This method takes the initial `sasl-mechanisms` frame received from the broker,
    /// selects an appropriate SASL mechanism (PLAIN if credentials are provided and supported,
    /// otherwise ANONYMOUS), sends a `sasl-init` frame, and waits for the `sasl-outcome`
    /// frame to confirm success or failure.
    async fn sasl_handshake(&self, mechanisms_frame: Frame) -> Result<()> {
        let mechanisms = match mechanisms_frame.body {
            FrameBody::Performative { name, fields, .. } if name.as_str() == "sasl-mechanisms" => fields,
            _ => return Err(ClientError::Protocol(
                ProtocolError::Frame(FrameError::InvalidFormat("Expected sasl-mechanisms".into()))
            )),
        };
        let mechanisms_list = match mechanisms.value.as_ref() {
            AmqpValue::List(list) => list,
            _ => return Err(ClientError::Protocol(
                ProtocolError::Frame(FrameError::InvalidFormat("Invalid sasl-mechanisms body".into()))
            )),
        };
        let mut supported = Vec::new();
        for mech in &mechanisms_list.0 {
            if let AmqpValue::Symbol(sym) = mech {
                supported.push(sym.0.as_str());
            }
        }
        debug!("Broker offers SASL mechanisms: {:?}", supported);

        let mechanism: Box<dyn SaslMechanism + Send + Sync> = if self.config.sasl_enabled {
            if supported.contains(&"PLAIN") && self.config.username.is_some() && self.config.password.is_some() {
                let username = self.config.username.as_ref().unwrap().0.clone(); // qq_types::String -> std::string::String
                let password = self.config.password.as_ref().unwrap().0.clone();
                Box::new(SaslPlain::new(username, password))
            } else if supported.contains(&"ANONYMOUS") {
                Box::new(SaslAnonymous::new())
            } else {
                return Err(ClientError::Config("No compatible SASL mechanism found".into()));
            }
        } else {
            return Err(ClientError::Config("Broker requires SASL but client disabled it".into()));
        };

        let init_response = mechanism.authenticate()?;
        let sasl_init = Frame::new(
            FrameType::Sasl,
            0,
            FrameBody::Performative {
                name: qq_types::String("sasl-init".to_string()),
                fields: DescribedType::with_code(performative::SASL_INIT, AmqpValue::List(List(vec![
                    AmqpValue::Symbol(Symbol(mechanism.mechanism_name().to_string())),
                    AmqpValue::Binary(Binary(Bytes::copy_from_slice(&init_response))),
                    AmqpValue::Null,
                ]))),
                payload: Bytes::new(),
            },
        );
        self.send_frame(sasl_init).await?;

        let outcome_frame = self.recv_frame().await?;
        if let FrameBody::Performative { name, fields, .. } = outcome_frame.body {
            if name.as_str() != "sasl-outcome" {
                return Err(ClientError::Protocol(
                    ProtocolError::Frame(FrameError::InvalidFormat("Expected sasl-outcome".into()))
                ));
            }
            if let AmqpValue::List(list) = fields.value.as_ref() {
                if let Some(AmqpValue::Uint(code)) = list.get(0) {
                    if code.0 != 0 {
                        return Err(ClientError::Config(format!("SASL authentication failed with code {}", code.0)));
                    }
                } else {
                    return Err(ClientError::Protocol(
                        ProtocolError::Frame(FrameError::InvalidFormat("Invalid sasl-outcome format".into()))
                    ));
                }
            } else {
                return Err(ClientError::Protocol(
                    ProtocolError::Frame(FrameError::InvalidFormat("Invalid sasl-outcome body".into()))
                ));
            }
        } else {
            return Err(ClientError::Protocol(
                ProtocolError::Frame(FrameError::InvalidFormat("Invalid sasl-outcome frame".into()))
            ));
        }

        debug!("SASL authentication succeeded");
        Ok(())
    }

    /// Constructs the `open` performative payload.
    ///
    /// The payload includes the container ID, hostname, max frame size,
    /// channel maximum, and client properties.
    fn create_open_frame(&self) -> DescribedType {
        use qq_types::primitives::*;

        let container_id = AmqpValue::String(self.container_id.clone().into());
        let hostname = AmqpValue::String(qq_types::String("localhost".to_string()));

        let properties = Map(std::collections::BTreeMap::from([
            (
                AmqpValue::Symbol(qq_types::Symbol("product".to_string())),
                AmqpValue::String(qq_types::String("quark-queue-client".to_string())),
            ),
            (
                AmqpValue::Symbol(qq_types::Symbol("version".to_string())),
                AmqpValue::String(qq_types::String(env!("CARGO_PKG_VERSION").to_string())),
            ),
        ]));

        DescribedType::with_code(0x10, AmqpValue::List(List(vec![
            container_id,
            hostname,
            AmqpValue::Uint(Uint::from(self.config.max_frame_size)),
            AmqpValue::Uint(Uint::from(65535)), // channel-max
            AmqpValue::Null, // idle-time-out
            AmqpValue::Map(properties), // properties
            AmqpValue::Null, // offered-capabilities
            AmqpValue::Null, // desired-capabilities
        ])))
    } 
}

/// Extracts connection properties from an `open` frame's value.
///
/// The properties are expected in position 6 of the open‑list (0‑based).
/// Returns an empty map if the properties are not present or malformed.
fn extract_properties(value: &AmqpValue) -> Result<Map> {
    if let AmqpValue::List(list) = value {
        if let Some(AmqpValue::Map(props)) = list.get(6) {
            return Ok(props.clone());
        }
    }
    Ok(Map(std::collections::BTreeMap::new()))
}

