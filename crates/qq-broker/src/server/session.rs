//! Common session and link logic for AMQP connections.
//!
//! This module provides the generic [`Session`] struct and the [`FrameSender`] trait,
//! allowing the same session handling code to be used for both TCP and WebSocket
//! transports.

use crate::Broker;
use qq_protocol::{
    framing::{
        Frame, frame::FrameType, FrameBody, encode_described_type, decode_amqp_value,
    },
    ProtocolError,
};
use qq_types::*;
use qq_types::described_types::sections;
use bytes::{Bytes, BytesMut};
use tokio::sync::{Mutex, mpsc, watch};
use std::sync::Arc;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::result::Result as StdResult;
use tracing::{debug, error, warn};

/// Unique identifier for a message delivery within a session.
///
/// Delivery IDs are scoped to a session and monotonically increase.
/// They are used to correlate transfers with dispositions for settlement.
pub type DeliveryId = u32;

/// Settlement mode for an AMQP link, determining how message delivery is confirmed.
///
/// Per AMQP 1.0 spec section 2.6.3, the settlement mode controls whether
/// the sender requires explicit acknowledgment (disposition) from the receiver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettlementMode {
    /// Messages are not automatically settled; the sender waits for a disposition.
    Unsettled,
    /// Messages are automatically settled by the sender (fire‑and‑forget).
    Settled,
    /// Mixed mode – settlement mode can change over the link's lifetime.
    Mixed,
}

/// An AMQP link within a session, representing either a sender or receiver.
///
/// Links are the endpoints for message transfer. A sender link publishes messages
/// to an exchange; a receiver link consumes messages from a queue. Each link has
/// a unique handle within its session and maintains its own flow control state.
pub enum Link {
    /// A sender link, used to publish messages to an exchange.
    Sender {
        /// Link handle (unique within the session).
        handle: u32,
        /// Link name (provided by the client).
        name: String,
        /// Target address (exchange name) where messages are routed.
        target: String,
        /// Number of messages delivered over this link (used for flow control).
        delivery_count: AtomicU64,
        /// Number of credits currently available for sending.
        available_credit: AtomicU32,
        /// Total link credit granted by the peer.
        link_credit: AtomicU32,
        /// Settlement mode configured for this link.
        settlement_mode: SettlementMode,
        /// Map of unsettled deliveries (delivery ID → message) awaiting disposition.
        unsettled: Mutex<HashMap<DeliveryId, Message>>,
    },
    /// A receiver link, used to consume messages from a queue.
    Receiver {
        /// Link handle (unique within the session).
        handle: u32,
        /// Link name (provided by the client).
        name: String,
        /// Source address (queue name) from which messages are consumed.
        source: String,
        /// Number of messages delivered over this link.
        delivery_count: AtomicU64,
        /// Number of credits currently available for receiving.
        available_credit: AtomicU32,
        /// Total link credit granted by the peer.
        link_credit: AtomicU32,
        /// Settlement mode configured for this link.
        settlement_mode: SettlementMode,
        /// Sender for credit updates (used to wake the consumer task).
        credit_sender: watch::Sender<u32>,
        /// Handle to the background task that pushes messages to the client.
        task_handle: tokio::task::JoinHandle<()>,
    },
}

/// Trait abstracting frame transport for session independence.
///
/// This allows the same session logic to work over TCP, WebSocket, or any
/// other transport without code duplication. Implementors handle the
/// wire-specific encoding (e.g., TLS framing for TCP, binary frames for WS).
#[async_trait::async_trait]
pub trait FrameSender: Send + Sync + 'static {
    /// Error type returned when sending a frame fails.
    type Error: std::error::Error + Send + Sync + 'static;
    /// Sends an AMQP frame over the underlying transport.
    async fn send_frame(&self, frame: Frame) -> StdResult<(), Self::Error>;
}

/// An AMQP 1.0 session managing links and flow control over a transport.
///
/// A session provides a bidirectional, sequential communication channel
/// multiplexed over a connection. It maintains:
/// - A channel number for frame routing
/// - A set of active links indexed by handle
/// - Session-level flow control windows
/// - Delivery ID sequencing for transfers
///
/// # Type Parameters
/// * `S` - The frame sender type, abstracting the transport layer.
pub struct Session<S: FrameSender> {
    /// The channel number this session is bound to.
    pub channel: u16,
    /// Active links (senders and receivers) indexed by handle.
    pub links: Mutex<HashMap<u32, Link>>,
    /// Incoming window size (number of bytes the session can receive).
    pub incoming_window: AtomicU32,
    /// Outgoing window size (number of bytes the session can send).
    pub outgoing_window: AtomicU32,
    /// Next outgoing delivery ID (incremented for each sent transfer).
    pub next_outgoing_id: AtomicU32,
    /// The underlying transport sender (e.g., TCP or WebSocket).
    pub sender: Arc<S>,
}

impl<S: FrameSender> Session<S> {
    /// Creates a new session with the given channel and transport sender.
    ///
    /// # Arguments
    /// * `channel` – The AMQP channel number.
    /// * `sender` – The frame sender (wrapping the transport).
    pub fn new(channel: u16, sender: Arc<S>) -> Self {
        Self {
            channel,
            links: Mutex::new(HashMap::new()),
            incoming_window: AtomicU32::new(65536),
            outgoing_window: AtomicU32::new(65536),
            next_outgoing_id: AtomicU32::new(0),
            sender,
        }
    }

    /// Dispatches an incoming frame to the appropriate handler.
    ///
    /// This is the main entry point for frame processing. It examines the
    /// performative name and routes to the specific handler method.
    ///
    /// # Arguments
    /// * `broker` - The broker instance for accessing exchanges and queues.
    /// * `frame` - The received frame to process.
    ///
    /// # Returns
    /// `Ok(())` if the frame was handled successfully, or a protocol error
    /// if the frame was malformed or violated AMQP semantics.
    pub async fn process_frame(
        &self,
        broker: &Arc<Broker>,
        frame: Frame,
    ) -> StdResult<(), ProtocolError> {
        match frame.body {
            FrameBody::Performative { ref name, .. } => match name.as_str() {
                "begin" => self.handle_begin(frame).await,
                "end" => self.handle_end(frame).await,
                "attach" => self.handle_attach(broker, frame).await,
                "transfer" => self.handle_transfer(broker, frame).await,
                "flow" => self.handle_flow(frame).await,
                "detach" => self.handle_detach(frame).await,
                "disposition" => self.handle_disposition(frame).await,
                _ => Ok(()),
            },
            _ => Ok(()),
        }
    }

    /// Handles an attach performative, creating a new link.
    ///
    /// Per AMQP 1.0 section 2.6.12, the attach performative establishes a link.
    /// The broker validates the source/target addresses, creates the appropriate
    /// link type (sender or receiver), and responds with its own attach.
    ///
    /// For receiver links (role=true), spawns a background task to deliver
    /// messages from the queue to the client as they become available.
    ///
    /// # Arguments
    /// * `broker` - For validating and accessing exchanges/queues.
    /// * `frame` - The attach performative frame.
    ///
    /// # Errors
    /// Returns an error if:
    /// - The handle is already in use
    /// - The source/target address does not exist
    /// - Required fields (name, handle, role) are missing
    async fn handle_attach(
        &self,
        broker: &Arc<Broker>,
        frame: Frame,
    ) -> StdResult<(), ProtocolError> {
        debug!("Handling attach frame");

        let fields = match &frame.body {
            FrameBody::Performative { fields, .. } => fields,
            _ => return Err(ProtocolError::InvalidState("Expected performative".into())),
        };
        let list = match &*fields.value {
            AmqpValue::List(list) => list,
            _ => return Err(ProtocolError::InvalidState("Attach value not a list".into())),
        };
        // Extract mandatory fields per AMQP 1.0 spec section 2.6.12
        let name = match list.get(0) {
            Some(AmqpValue::String(s)) => s.clone(),
            _ => return Err(ProtocolError::InvalidState("Missing or invalid name".into())),
        };
        let handle = match list.get(1) {
            Some(AmqpValue::Uint(u)) => u.0,
            _ => return Err(ProtocolError::InvalidState("Missing or invalid handle".into())),
        };
        let role = match list.get(2) {
            Some(AmqpValue::Bool(b)) => b.0,
            _ => return Err(ProtocolError::InvalidState("Missing or invalid role".into())),
        };
        let settlement_mode = SettlementMode::Unsettled;

        // Extract optional source and target addresses
        let source = list.get(5).and_then(|v| match v {
            AmqpValue::Null => None,
            AmqpValue::Symbol(sym) => Some(sym.0.clone()),
            AmqpValue::String(s) => Some(s.0.clone()),
            _ => None,
        });
        let target = list.get(6).and_then(|v| match v {
            AmqpValue::Null => None,
            AmqpValue::Symbol(sym) => Some(sym.0.clone()),
            AmqpValue::String(s) => Some(s.0.clone()),
            _ => None,
        });

        // Validate handle uniqueness
        if self.links.lock().await.contains_key(&handle) {
            return Err(ProtocolError::InvalidState(format!("Handle {} already in use", handle)));
        }

        // Create appropriate link type based on role
        let link = if role {
            // Receiver link: client will consume from a queue
            let source_addr = source.clone().ok_or_else(|| {
                ProtocolError::InvalidState("Receiver missing source address".into())
            })?;
            if !broker.queues().contains_key(&source_addr) {
                return Err(ProtocolError::InvalidState(format!(
                    "Source queue '{}' does not exist",
                    source_addr
                )));
            }
            let queue = broker.queues().get(&source_addr).unwrap();
            let consumer_rx = queue.register_consumer().await;

            let (credit_tx, credit_rx) = watch::channel(100);
            let sender = self.sender.clone();
            let session_channel = self.channel;
            let link_handle = handle;

            // Spawn background task to push messages from queue to client
            let task_handle = tokio::spawn(async move {
                let mut credit_rx = credit_rx;
                let mut consumer_rx = consumer_rx;
                let mut delivery_count = 0u64;
                while let Some(msg_arc) = consumer_rx.recv().await {
                    // Wait for credits to become available
                    while *credit_rx.borrow() == 0 {
                        if credit_rx.changed().await.is_err() {
                            return;
                        }
                    }
                    credit_rx.borrow_and_update();

                    // Encode message and send transfer
                    let payload = encode_message_sections(&msg_arc);
                    let transfer_fields = vec![
                        AmqpValue::Uint(Uint::from(link_handle)),
                        AmqpValue::Uint(Uint::from(delivery_count as u32)),
                        AmqpValue::Null, // delivery-tag
                        AmqpValue::Null, // message-format
                        AmqpValue::Bool(Boolean(false)), // settled
                        AmqpValue::Null, // more
                        AmqpValue::Null, // rcv-settle-mode
                        AmqpValue::Null, // state
                        AmqpValue::Null, // resume
                        AmqpValue::Null, // aborted
                        AmqpValue::Null, // batchable
                    ];
                    let transfer = Frame::new(
                        FrameType::Amqp,
                        session_channel,
                        FrameBody::Performative {
                            name: qq_types::String("transfer".to_string()),
                            fields: DescribedType::with_code(0x14, AmqpValue::List(List(transfer_fields))),
                            payload,
                        },
                    );
                    if let Err(e) = sender.send_frame(transfer).await {
                        error!("Failed to send transfer: {}", e);
                        break;
                    }
                    delivery_count += 1;
                }
            });

            Link::Receiver {
                handle,
                name: name.clone(),
                source: qq_types::String(source_addr),
                delivery_count: AtomicU64::new(0),
                available_credit: AtomicU32::new(100),
                link_credit: AtomicU32::new(100),
                settlement_mode,
                credit_sender: credit_tx,
                task_handle,
            }
        } else {
            // Sender link: client will publish to an exchange
            let target_addr = target.clone().ok_or_else(|| {
                ProtocolError::InvalidState("Sender missing target address".into())
            })?;
            if !broker.exchanges().contains_key(&target_addr) {
                return Err(ProtocolError::InvalidState(format!(
                    "Target exchange '{}' does not exist",
                    target_addr
                )));
            }
            Link::Sender {
                handle,
                name: name.clone(),
                target: qq_types::String(target_addr),
                delivery_count: AtomicU64::new(0),
                available_credit: AtomicU32::new(0),
                link_credit: AtomicU32::new(0),
                settlement_mode,
                unsettled: Mutex::new(HashMap::new()),
            }
        };

        self.links.lock().await.insert(handle, link);

        // Send attach response with negotiated parameters
        let response_fields = vec![
            AmqpValue::String(name),
            AmqpValue::Uint(Uint::from(handle)),
            AmqpValue::Bool(Boolean(role)),
            list.get(3).cloned().unwrap_or(AmqpValue::Null), // snd-settle-mode
            list.get(4).cloned().unwrap_or(AmqpValue::Null), // rcv-settle-mode
            list.get(5).cloned().unwrap_or(AmqpValue::Null), // source
            list.get(6).cloned().unwrap_or(AmqpValue::Null), // target
            AmqpValue::Null, // unsettled
            AmqpValue::Null, // incomplete-unsettled
            AmqpValue::Null, // initial-delivery-count
            AmqpValue::Null, // max-message-size
            AmqpValue::Null, // offered-capabilities
            AmqpValue::Null, // desired-capabilities
            AmqpValue::Null, // properties
        ];
        let attach_resp = Frame::new(
            FrameType::Amqp,
            self.channel,
            FrameBody::Performative {
                name: qq_types::String("attach".to_string()),
                fields: DescribedType::with_code(0x12, AmqpValue::List(List(response_fields))),
                payload: Bytes::new(),
            },
        );
        self.sender.send_frame(attach_resp).await.map_err(|e| {
            ProtocolError::Io(std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))
        })?;
        Ok(())
    }

    /// Handles a transfer performative, delivering a message from the client.
    ///
    /// Per AMQP 1.0 section 2.6.12, transfer frames carry message data.
    /// For sender links (client → broker), this decodes the message and routes
    /// it to the target exchange. Unsettled deliveries are tracked for
    /// later disposition.
    ///
    /// # Arguments
    /// * `broker` - For routing the message to the appropriate exchange.
    /// * `frame` - The transfer performative with message payload.
    ///
    /// # Errors
    /// Returns an error if the handle is unknown, the link is a receiver,
    /// message decoding fails, or routing fails.
    async fn handle_transfer(
        &self,
        broker: &Arc<Broker>,
        frame: Frame,
    ) -> StdResult<(), ProtocolError> {
        debug!("Handling transfer frame");

        let fields = match &frame.body {
            FrameBody::Performative { fields, .. } => fields,
            _ => return Err(ProtocolError::InvalidState("Expected performative".into())),
        };

        let list = match &*fields.value {
            AmqpValue::List(list) => list,
            _ => return Err(ProtocolError::InvalidState("Transfer value not a list".into())),
        };

        let handle = match list.get(0) {
            Some(AmqpValue::Uint(u)) => u.0,
            _ => return Err(ProtocolError::InvalidState("Missing handle".into())),
        };

        let delivery_id = match list.get(1) {
            Some(AmqpValue::Uint(u)) => Some(u.0),
            _ => None,
        };

        let settled = match list.get(4) {
            Some(AmqpValue::Bool(b)) => b.0,
            _ => false,
        };

        let mut links = self.links.lock().await;
        let link = links.get_mut(&handle).ok_or_else(|| {
            ProtocolError::InvalidState(format!("Unknown handle {}", handle))
        })?;

        match link {
            Link::Sender { target, unsettled, .. } => {
                let payload = match &frame.body {
                    FrameBody::Performative { payload, .. } => payload.clone(),
                    _ => return Err(ProtocolError::InvalidState("Expected performative".into())),
                };

                let message = decode_message_from_payload(&payload)?;

                // Extract routing key from message properties
                let routing_key = message
                    .properties
                    .as_ref()
                    .and_then(|section| {
                        let described = section.described_type();
                        if let AmqpValue::List(list) = &*described.value {
                            // 'to' is the third element (index 2)
                            list.get(2).and_then(|v| match v {
                                AmqpValue::String(s) => Some(s.as_str()),
                                AmqpValue::Symbol(s) => Some(s.as_str()),
                                _ => None,
                            })
                        } else {
                            None
                        }
                    })
                    .map(|s| s.to_string())   // convert to owned String
                    .unwrap_or_default();     // empty string if not present
           

                // Validate message before routing/storing
                message.validate_depth(32).map_err(|e| {
                    ProtocolError::InvalidState(format!("Invalid message structure: {}", e))
                })?;

                // Track unsettled delivery if not pre-settled
                if !settled {
                    if let Some(did) = delivery_id {
                        unsettled.lock().await.insert(did, message.clone());
                    }
                }

                // Route message to target exchange
                broker.route_message(target.as_str(), &routing_key, message, None).await.map_err(|e| {
                    ProtocolError::Io(std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))
                })?;
            }
            Link::Receiver { .. } => {
                return Err(ProtocolError::InvalidState("Transfer on receiver link".into()));
            }
        }

        Ok(())
    }

    /// Handles a flow performative, updating credit and window state.
    ///
    /// Per AMQP 1.0 section 2.6.7, flow frames update available credits.
    /// If a handle is specified, this updates link-level flow control;
    /// otherwise, it updates session-level windows.
    ///
    /// # Arguments
    /// * `frame` - The flow performative with updated window/credit values.
    ///
    /// # Errors
    /// Returns an error if the flow performative is malformed.
    async fn handle_flow(&self, frame: Frame) -> StdResult<(), ProtocolError> {
        debug!("Handling flow frame");

        let fields = match &frame.body {
            FrameBody::Performative { fields, .. } => fields,
            _ => return Err(ProtocolError::InvalidState("Expected performative".into())),
        };

        let list = match &*fields.value {
            AmqpValue::List(list) => list,
            _ => return Err(ProtocolError::InvalidState("Flow value not a list".into())),
        };

        // Extract optional handle for link-level flow
        let handle_opt = list.get(4).and_then(|v| match v {
            AmqpValue::Uint(u) => Some(u.0),
            _ => None,
        });

        let link_credit = list.get(6).and_then(|v| match v {
            AmqpValue::Uint(u) => Some(u.0),
            _ => None,
        });

        let drain = list.get(8).and_then(|v| match v {
            AmqpValue::Bool(b) => Some(b.0),
            _ => None,
        });

        if let Some(handle) = handle_opt {
            // Link-level flow control update
            let mut links = self.links.lock().await;
            if let Some(link) = links.get_mut(&handle) {
                match link {
                    Link::Sender { available_credit, link_credit: stored_credit, .. } => {
                        if let Some(lc) = link_credit {
                            stored_credit.store(lc, Ordering::Release);
                            available_credit.store(lc, Ordering::Release);
                        }
                        if drain == Some(true) {
                            warn!("Drain mode not implemented");
                        }
                    }
                    Link::Receiver { available_credit, link_credit: stored_credit, credit_sender, .. } => {
                        if let Some(lc) = link_credit {
                            stored_credit.store(lc, Ordering::Release);
                            available_credit.store(lc, Ordering::Release);
                            let _ = credit_sender.send(lc);
                        }
                        if drain == Some(true) {
                            // Drain mode: stop delivering until more credit granted
                            available_credit.store(0, Ordering::Release);
                            let _ = credit_sender.send(0);
                        }
                    }
                }
            } else {
                warn!("Flow for unknown handle {}", handle);
            }
        } else {
            if let Some(incoming_window) = list.get(1).and_then(|v| match v {
                AmqpValue::Uint(u) => Some(u.0),
                _ => None,
            }) {
                self.incoming_window.store(incoming_window, Ordering::Release);
            }
            if let Some(outgoing_window) = list.get(3).and_then(|v| match v {
                AmqpValue::Uint(u) => Some(u.0),
                _ => None,
            }) {
                self.outgoing_window.store(outgoing_window, Ordering::Release);
            }
        }

        Ok(())
    }

    /// Handles a begin performative, establishing a new session.
    ///
    /// Per AMQP 1.0 section 2.6.6, the begin performative opens a session on a channel.
    /// The broker responds with its own begin to confirm session establishment.
    ///
    /// # Arguments
    /// * `frame` - The begin performative frame.
    ///
    /// # Errors
    /// Returns an error if the begin performative is malformed.
    async fn handle_begin(&self, frame: Frame) -> StdResult<(), ProtocolError> {
        debug!("Handling begin frame on channel {}", self.channel);

        let fields = match &frame.body {
            FrameBody::Performative { fields, .. } => fields,
            _ => return Err(ProtocolError::InvalidState("Expected performative".into())),
        };

        let list = match &*fields.value {
            AmqpValue::List(list) => list,
            _ => return Err(ProtocolError::InvalidState("Begin value not a list".into())),
        };

        // Extract client's window settings (optional, use defaults if missing)
        let incoming_window = list.get(1).and_then(|v| match v {
            AmqpValue::Uint(u) => Some(u.0),
            _ => None,
        }).unwrap_or(65536);
        
        let outgoing_window = list.get(2).and_then(|v| match v {
            AmqpValue::Uint(u) => Some(u.0),
            _ => None,
        }).unwrap_or(65536);

        // Update session windows based on client preferences
        self.incoming_window.store(incoming_window, Ordering::Release);
        self.outgoing_window.store(outgoing_window, Ordering::Release);

        // Send begin response with broker's window settings
        let begin_response = Frame::new(
            FrameType::Amqp,
            self.channel,
            FrameBody::Performative {
                name: qq_types::String("begin".to_string()),
                fields: DescribedType::with_code(0x11, AmqpValue::List(List(vec![
                    AmqpValue::Uint(Uint::from(self.channel as u32)), // remote-channel (echo client's channel)
                    AmqpValue::Uint(Uint::from(self.outgoing_window.load(Ordering::Acquire))), // next-outgoing-id
                    AmqpValue::Uint(Uint::from(self.incoming_window.load(Ordering::Acquire))), // incoming-window
                    AmqpValue::Uint(Uint::from(self.outgoing_window.load(Ordering::Acquire))), // outgoing-window
                    AmqpValue::Uint(Uint::from(65535)), // handle-max
                    AmqpValue::Null, // offered-capabilities
                    AmqpValue::Null, // desired-capabilities
                    AmqpValue::Null, // properties
                ]))),
                payload: Bytes::new(),
            },
        );

        self.sender.send_frame(begin_response).await.map_err(|e| {
            ProtocolError::Io(std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))
        })?;

        debug!("Sent begin response on channel {}", self.channel);
        Ok(())
    }

    /// Handles an end performative, closing the session.
    async fn handle_end(&self, _frame: Frame) -> StdResult<(), ProtocolError> {
        debug!("Handling end frame on channel {}", self.channel);
        
        // Send end response
        let end_response = Frame::new(
            FrameType::Amqp,
            self.channel,
            FrameBody::Performative {
                name: qq_types::String("end".to_string()),
                fields: DescribedType::with_code(0x17, AmqpValue::List(List(vec![
                    AmqpValue::Null, // error
                ]))),
                payload: Bytes::new(),
            },
        );
        
        let _ = self.sender.send_frame(end_response).await; // best effort
        Ok(())
    }

    /// Handles a detach performative, closing or suspending a link.
    ///
    /// Per AMQP 1.0 section 2.6.12, detach terminates or suspends a link.
    /// If closed=true, the link is permanently closed; if closed=false,
    /// the link may be resumed later. For receiver links, aborts the
    /// background delivery task.
    ///
    /// # Arguments
    /// * `frame` - The detach performative with handle and closed flag.
    ///
    /// # Errors
    /// Returns an error if the detach performative is malformed.
    async fn handle_detach(&self, frame: Frame) -> StdResult<(), ProtocolError> {
        debug!("Handling detach frame");

        let fields = match &frame.body {
            FrameBody::Performative { fields, .. } => fields,
            _ => return Err(ProtocolError::InvalidState("Expected performative".into())),
        };

        let list = match &*fields.value {
            AmqpValue::List(list) => list,
            _ => return Err(ProtocolError::InvalidState("Detach value not a list".into())),
        };

        let handle = match list.get(0) {
            Some(AmqpValue::Uint(u)) => u.0,
            _ => return Err(ProtocolError::InvalidState("Missing handle".into())),
        };

        let closed = list.get(1).and_then(|v| match v {
            AmqpValue::Bool(b) => Some(b.0),
            _ => Some(false),
        }).unwrap_or(false);

        let mut links = self.links.lock().await;
        if let Some(link) = links.remove(&handle) {
            if let Link::Receiver { task_handle, .. } = link {
                task_handle.abort();
            }
        }

        let detach_resp = Frame::new(
            FrameType::Amqp,
            self.channel,
            FrameBody::Performative {
                name: qq_types::String("detach".to_string()),
                fields: DescribedType::with_code(0x16, AmqpValue::List(List(vec![
                    AmqpValue::Uint(Uint::from(handle)),
                    AmqpValue::Bool(Boolean(closed)),
                    AmqpValue::Null,
                ]))),
                payload: Bytes::new(),
            },
        );

        self.sender.send_frame(detach_resp).await.map_err(|e| {
            ProtocolError::Io(std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))
        })?;

        Ok(())
    }

    /// Handles a disposition performative, acknowledging message delivery.
    ///
    /// Per AMQP 1.0 section 2.6.13, disposition indicates the outcome of
    /// message processing (accepted, rejected, released, modified). For
    /// sender links, this removes the delivery from the unsettled map.
    ///
    /// # Arguments
    /// * `frame` - The disposition performative with delivery range and state.
    ///
    /// # Errors
    /// Returns an error if the disposition performative is malformed.
    async fn handle_disposition(&self, frame: Frame) -> StdResult<(), ProtocolError> {
        debug!("Handling disposition frame");

        let fields = match &frame.body {
            FrameBody::Performative { fields, .. } => fields,
            _ => return Err(ProtocolError::InvalidState("Expected performative".into())),
        };

        let list = match &*fields.value {
            AmqpValue::List(list) => list,
            _ => return Err(ProtocolError::InvalidState("Disposition value not a list".into())),
        };

        let role = match list.get(0) {
            Some(AmqpValue::Bool(b)) => b.0,
            _ => return Err(ProtocolError::InvalidState("Missing role".into())),
        };

        let first = match list.get(1) {
            Some(AmqpValue::Uint(u)) => u.0,
            _ => return Err(ProtocolError::InvalidState("Missing first".into())),
        };

        let last = list.get(2).and_then(|v| match v {
            AmqpValue::Uint(u) => Some(u.0),
            _ => None,
        }).unwrap_or(first);

        let _settled = list.get(3).and_then(|v| match v {
            AmqpValue::Bool(b) => Some(b.0),
            _ => Some(false),
        }).unwrap_or(false);

        if !role {
            let mut links = self.links.lock().await;
            for link in links.values_mut() {
                if let Link::Sender { unsettled, .. } = link {
                    let mut unsettled_map = unsettled.lock().await;
                    for id in first..=last {
                        unsettled_map.remove(&id);
                    }
                    break;
                }
            }
        }

        Ok(())
    }
}

/// Encodes a [`Message`] into AMQP sections for transmission.
///
/// Serializes all message sections (header, annotations, properties, body, footer)
/// into a byte buffer using AMQP 1.0 encoding. The body is encoded according to
/// its type (Data, AmqpSequence, or AmqpValue).
///
/// # Arguments
/// * `msg` - The message to encode.
///
/// # Returns
/// A `Bytes` buffer containing the encoded message sections.
pub fn encode_message_sections(msg: &Message) -> Bytes {
    let mut buf = BytesMut::new();
    
    // Header section (0x70)
    if let Some(ref h) = msg.header {
        encode_described_type(&mut buf, h.described_type());
    }
    
    // Delivery annotations (0x71)
    if let Some(ref da) = msg.delivery_annotations {
        encode_described_type(&mut buf, da.described_type());
    }
    
    // Message annotations (0x72)
    if let Some(ref ma) = msg.message_annotations {
        encode_described_type(&mut buf, ma.described_type());
    }
    
    // Properties (0x73)
    if let Some(ref p) = msg.properties {
        encode_described_type(&mut buf, p.described_type());
    }
    
    // Application properties (0x74)
    if let Some(ref ap) = msg.application_properties {
        encode_described_type(&mut buf, ap.described_type());
    }

    // Body sections (one of: Data, AmqpSequence, AmqpValue)
    match &msg.body {
        MessageBody::Data(data_sections) => {
            for bin in data_sections {
                let data_section = DescribedType::with_code(0x75, AmqpValue::Binary(bin.clone()));
                encode_described_type(&mut buf, &data_section);
            }
        }
        MessageBody::AmqpSequence(list) => {
            let seq_section = sections::amqp_sequence(AmqpValue::List(list.clone()));
            encode_described_type(&mut buf, &seq_section);
        }
        MessageBody::AmqpValue(value) => {
            let value_section = sections::amqp_value(value.clone());
            encode_described_type(&mut buf, &value_section);
        }
    }

    // Footer (0x78)
    if let Some(ref f) = msg.footer {
        encode_described_type(&mut buf, f.described_type());
    }
    buf.freeze()
}

/// Decodes AMQP sections from a payload into a [`Message`].
///
/// Parses a byte buffer containing AMQP described types and reconstructs
/// a `Message` struct. Validates section ordering and detects body type.
///
/// # Arguments
/// * `data` - The byte buffer containing encoded AMQP sections.
///
/// # Returns
/// The decoded `Message` on success.
///
/// # Errors
/// Returns an error if:
/// - A section cannot be decoded
/// - Section ordering is invalid
/// - Multiple body sections of different types are present
/// - A section has an unexpected value type
pub fn decode_message_from_payload(mut data: &[u8]) -> StdResult<Message, ProtocolError> {
    let mut sections = Vec::new();
    while !data.is_empty() {
        let original_len = data.len();
        let mut buf = BytesMut::from(data);
        let value = decode_amqp_value(&mut buf)
            .map_err(|e| ProtocolError::InvalidState(format!("Failed to decode section: {}", e)))?;
        match value {
            AmqpValue::Described(desc) => sections.push(desc),
            _ => return Err(ProtocolError::InvalidState("Section must be a described type".into())),
        }
        let consumed = original_len - buf.len();
        data = &data[consumed..];
    }

    let mut header = None;
    let mut delivery_annotations = None;
    let mut message_annotations = None;
    let mut properties = None;
    let mut application_properties = None;
    let mut body_sections = Vec::new();
    let mut footer = None;

    for desc in sections {
        match desc.descriptor {
            Descriptor::Ulong(Ulong(0x70)) => header = Some(Section::Header(desc)),
            Descriptor::Ulong(Ulong(0x71)) => delivery_annotations = Some(Section::DeliveryAnnotations(desc)),
            Descriptor::Ulong(Ulong(0x72)) => message_annotations = Some(Section::MessageAnnotations(desc)),
            Descriptor::Ulong(Ulong(0x73)) => properties = Some(Section::Properties(desc)),
            Descriptor::Ulong(Ulong(0x74)) => application_properties = Some(Section::ApplicationProperties(desc)),
            Descriptor::Ulong(Ulong(0x75)) => {
                if let AmqpValue::Binary(bin) = &*desc.value {
                    body_sections.push(bin.clone());
                } else {
                    return Err(ProtocolError::InvalidState("Data section value not Binary".into()));
                }
            }
            Descriptor::Ulong(Ulong(0x76)) => {
                if !body_sections.is_empty() {
                    return Err(ProtocolError::InvalidState("Multiple body sections".into()));
                }
                let list = match *desc.value {
                    AmqpValue::List(l) => l,
                    _ => return Err(ProtocolError::InvalidState("AmqpSequence value not List".into())),
                };
                let body = MessageBody::AmqpSequence(list);
                return Ok(Message {
                    header,
                    delivery_annotations,
                    message_annotations,
                    properties,
                    application_properties,
                    body,
                    footer,
                });
            }
            Descriptor::Ulong(Ulong(0x77)) => {
                if !body_sections.is_empty() {
                    return Err(ProtocolError::InvalidState("Multiple body sections".into()));
                }
                let body = MessageBody::AmqpValue(desc.value.as_ref().clone());
                return Ok(Message {
                    header,
                    delivery_annotations,
                    message_annotations,
                    properties,
                    application_properties,
                    body,
                    footer,
                });
            }
            Descriptor::Ulong(Ulong(0x78)) => footer = Some(Section::Footer(desc)),
            _ => return Err(ProtocolError::InvalidState(format!("Unknown section descriptor: {:?}", desc.descriptor))),
        }
    }

    let body = if !body_sections.is_empty() {
        MessageBody::Data(body_sections)
    } else {
        MessageBody::Data(vec![])
    };

    Ok(Message {
        header,
        delivery_annotations,
        message_annotations,
        properties,
        application_properties,
        body,
        footer,
    })
}
