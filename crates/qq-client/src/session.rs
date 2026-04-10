//! AMQP session management.
//!
//! A session multiplexes multiple links (senders and receivers) over a single
//! connection. Each session has its own flow control windows and a unique
//! channel number. Sessions are created by sending a `begin` performative and
//! are used to scope links.
//!
//! # Example
//! ```
//! # use qq_client::{Connection, Session};
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let connection = Connection::open("client-id", "amqp://localhost:5672").await?;
//! let session = Session::begin(connection).await?;
//! let sender = session.create_sender("my-queue").await?;
//! # Ok(())
//! # }
//! ```

use crate::{Result, ClientError, Connection, sender::{Sender, DeliveryState}, receiver::{Receiver, Delivery}, metrics};
use qq_protocol::framing::{Frame, FrameBody, encode_amqp_value, decode_amqp_value};
use qq_types::*;
use tokio::sync::{mpsc, Mutex, RwLock};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Weak};
use tracing::{debug, error, warn};
use bytes::{Bytes, BytesMut};

/// State of an AMQP session.
#[derive(Debug, Clone, PartialEq)]
pub enum SessionState {
    /// Initial state before `begin` is sent.
    Unmapped,
    /// `begin` has been sent but response not yet received.
    BeginReceived,
    /// Session is active and ready for links.
    Mapped,
    /// Session is ending (waiting for `end` response).
    EndReceived,
    /// Session has ended.
    Ended,
}

/// Configuration for an AMQP session.
///
/// This struct holds parameters that are negotiated during the session handshake.
#[derive(Debug, Clone)]
pub struct SessionConfig {
    /// Channel number (assigned by the connection).
    pub channel: u16,
    /// Initial incoming window size (number of bytes the receiver can accept).
    pub incoming_window: u32,
    /// Initial outgoing window size (number of bytes the sender can send).
    pub outgoing_window: u32,
    /// Maximum link handle value (limits number of links per session).
    pub handle_max: u32,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            channel: 0,
            incoming_window: 65536,
            outgoing_window: 65536,
            handle_max: 65536,
        }
    }
}

/// An active AMQP session.
///
/// A session is created from a connection and manages a set of links (senders/receivers).
/// It handles flow control via windows and processes incoming frames for its channel.
///
/// The session is responsible for:
/// - Sending and receiving session‑level frames (`begin`, `end`, `flow`).
/// - Allocating link handles.
/// - Routing frames to the appropriate link.
pub struct Session {
    /// Parent connection (weak reference to avoid cycles).
    connection: Weak<Connection>,
    /// Session configuration.
    config: SessionConfig,
    /// Current state (stored as u16 for atomic operations).
    state: AtomicU32,
    /// Next link handle to allocate.
    next_handle: AtomicU32,
    /// Incoming delivery ID counter.
    incoming_delivery_id: AtomicU32,
    /// Outgoing delivery ID counter.
    outgoing_delivery_id: AtomicU32,
    /// Available incoming window space (bytes).
    incoming_window: AtomicU32,
    /// Available outgoing window space (bytes).
    outgoing_window: AtomicU32,
    /// Receiver for frames belonging to this session (from the connection loop).
    frame_rx: Mutex<mpsc::Receiver<Frame>>,
    /// Sender for frames that need to be sent back (e.g., disposition responses).
    frame_tx: mpsc::Sender<Frame>,
    ///
    receiver_senders: Arc<Mutex<HashMap<u32, mpsc::UnboundedSender<Delivery>>>>,
    /// new
    /// Map of sender handles to their disposition senders (for routing acknowledgments).
    sender_disposition_senders: Arc<Mutex<HashMap<u32, mpsc::UnboundedSender<(u32, DeliveryState)>>>>,
    /// Track link states (handle -> closed status).
    link_states: Arc<Mutex<HashMap<u32, LinkState>>>,   
    /// Session-level flow control tracking.
    remote_incoming_window: AtomicU32,
    remote_outgoing_window: AtomicU32,
    next_incoming_id: AtomicU32,
    next_outgoing_id: AtomicU32,
    /// Maps a delivery‑id to the link handle that originated the transfer (sender link).
    /// Used to route disposition frames correctly.
    delivery_to_handle: Arc<Mutex<HashMap<u32, u32>>>,
    /// Maps a sender link handle to a channel for receiving credit updates (flow control).
    sender_credit_txs: Arc<Mutex<HashMap<u32, mpsc::UnboundedSender<u32>>>>,
    /// Maps a receiver link handle to a channel for receiving credit updates (if needed).
    receiver_credit_txs: Arc<Mutex<HashMap<u32, mpsc::UnboundedSender<u32>>>>,

}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum LinkState {
    Active,
    Detached,
    Closed,
}

impl Session {
    /// Begins a new session on the given connection.
    ///
    /// This method allocates a channel number, sends a `begin` performative,
    /// and waits for the broker's `begin` response. On success, a new `Session`
    /// is returned.
    ///
    /// # Arguments
    /// * `connection` – The connection (must be held in an `Arc`) over which the session will be established.
    ///
    /// # Returns
    /// A new `Arc<Session>`.
    ///
    /// # Errors
    /// Returns an error if the handshake fails (e.g., unexpected frame, timeout).
    pub async fn begin(connection: Arc<Connection>) -> Result<Arc<Self>> {
        let channel = connection.allocate_channel();
        let config = SessionConfig { channel, ..Default::default() };
        
        let (frame_tx, frame_rx) = mpsc::channel(128);
        
        let session = Arc::new(Self {
            connection: Arc::downgrade(&connection),
            config: config.clone(),
            state: AtomicU32::new(SessionState::Unmapped as u32),
            next_handle: AtomicU32::new(0),
            incoming_delivery_id: AtomicU32::new(0),
            outgoing_delivery_id: AtomicU32::new(0),
            incoming_window: AtomicU32::new(config.incoming_window),
            outgoing_window: AtomicU32::new(config.outgoing_window),
            frame_rx: Mutex::new(frame_rx),
            frame_tx,
            receiver_senders: Arc::new(Mutex::new(HashMap::new())),
            sender_disposition_senders: Arc::new(Mutex::new(HashMap::new())),
            link_states: Arc::new(Mutex::new(HashMap::new())),
            remote_incoming_window: AtomicU32::new(0),
            remote_outgoing_window: AtomicU32::new(0),
            next_incoming_id: AtomicU32::new(0),
            next_outgoing_id: AtomicU32::new(0),
            delivery_to_handle: Arc::new(Mutex::new(HashMap::new())),
            sender_credit_txs: Arc::new(Mutex::new(HashMap::new())),
            receiver_credit_txs: Arc::new(Mutex::new(HashMap::new())),
        });

        // Send begin frame
        session.send_begin().await?;

        // Wait for begin response
        session.wait_for_begin().await?;

        metrics::increment_sessions();
        
        let conn_id = session.connection.upgrade()
            .map(|c| c.container_id().to_string())
            .unwrap_or_else(|| "(gone)".to_string());
        debug!("Session {} started on channel {}", conn_id, session.config.channel);

        // Spawn the session loop
        let channel = session.config.channel;
        let session_clone = session.clone();
        tokio::spawn(async move {
            if let Err(e) = session_clone.run().await {
                error!("Session {} error: {}", channel, e);
            }
        });

        Ok(session)
    }

    /// Main session loop - processes incoming frames.
    pub async fn run(self: Arc<Self>) -> Result<()> {
        let mut frame_rx = self.frame_rx.lock().await;
        
        loop {
            let frame = match frame_rx.recv().await {
                Some(frame) => frame,
                None => {
                    debug!("Session {} frame channel closed", self.config.channel);
                    break;
                }
            };

            match frame.body {
                FrameBody::Performative { name, fields, payload } => {
                    match name.as_str() {
                        "transfer" => {
                            if let Err(e) = self.handle_transfer(fields, payload).await {
                                warn!("Failed to handle transfer: {}", e);
                            }
                        }
                        "disposition" => {
                            if let Err(e) = self.handle_disposition(fields).await {
                                warn!("Failed to handle disposition: {}", e);
                            }
                        }
                        "flow" => {
                            if let Err(e) = self.handle_flow(fields).await {
                                warn!("Failed to handle flow: {}", e);
                            }
                        }
                        "detach" => {
                            if let Err(e) = self.handle_detach(fields).await {
                                warn!("Failed to handle detach: {}", e);
                            }
                        }
                        "end" => {
                            debug!("Session {} received end", self.config.channel);
                            break;
                        }
                        _ => {
                            debug!("Unhandled performative: {}", name);
                        }
                    }
                }
                _ => {
                    // Ignore non-performative frames at session level
                }
            }
        }

        self.state.store(SessionState::Ended as u32, Ordering::Release);
        Ok(())
    }

    /// Handles incoming transfer frames (messages from broker to client).
    async fn handle_transfer(&self, fields: DescribedType, payload: Bytes) -> Result<()> {
        // Extract handle from transfer performative
        let list = match fields.value.as_ref() {
            AmqpValue::List(list) => list,
            _ => return Err(ClientError::InvalidState("Transfer value not a list".into())),
        };

        let handle = match list.get(0) {
            Some(AmqpValue::Uint(u)) => u.0,
            _ => return Err(ClientError::InvalidState("Missing handle".into())),
        };

        let delivery_id = match list.get(1) {
            Some(AmqpValue::Uint(u)) => u.0,
            _ => return Err(ClientError::InvalidState("Missing delivery-id".into())),
        };

        let settled = match list.get(4) {
            Some(AmqpValue::Bool(b)) => b.0,
            _ => false,
        };

        // Decode the message from payload
        let message = Self::decode_message(&payload)?;

        // Look up the receiver sender and deliver the message
        let senders = self.receiver_senders.lock().await;
        if let Some(sender) = senders.get(&handle) {
            let delivery = Delivery { delivery_id, message, settled };
            sender.send(delivery).map_err(|_| {
                ClientError::LinkClosed { reason: "Receiver closed".into() }
            })?;
        } else {
            warn!("Received transfer for unknown handle {}", handle);
        }

        Ok(())
    }

    /// Decodes message sections from payload bytes into a Message.
    fn decode_message(payload: &Bytes) -> Result<Message> {
        let mut buf = BytesMut::from(payload.as_ref());
        let mut header = None;
        let mut delivery_annotations = None;
        let mut message_annotations = None;
        let mut properties = None;
        let mut application_properties = None;
        let mut body_sections = Vec::new();
        let mut footer = None;

        while !buf.is_empty() {
            let value = decode_amqp_value(&mut buf)
                .map_err(|e| ClientError::Protocol(e))?;

            if let AmqpValue::Described(dt) = value {
                match dt.descriptor {
                    Descriptor::Ulong(Ulong(0x70)) => {
                        header = Some(Section::Header(dt));
                    }
                    Descriptor::Ulong(Ulong(0x71)) => {
                        delivery_annotations = Some(Section::DeliveryAnnotations(dt));
                    }
                    Descriptor::Ulong(Ulong(0x72)) => {
                        message_annotations = Some(Section::MessageAnnotations(dt));
                    }
                    Descriptor::Ulong(Ulong(0x73)) => {
                        properties = Some(Section::Properties(dt));
                    }
                    Descriptor::Ulong(Ulong(0x74)) => {
                        application_properties = Some(Section::ApplicationProperties(dt));
                    }
                    Descriptor::Ulong(Ulong(0x75)) => {
                        // Data section - extract binary
                        if let AmqpValue::Binary(bin) = dt.value.as_ref() {
                            body_sections.push(bin.clone());
                        }
                    }
                    Descriptor::Ulong(Ulong(0x76)) => {
                        // AmqpSequence - return as single sequence body
                        if let AmqpValue::List(list) = dt.value.as_ref() {
                            return Ok(Message {
                                header,
                                delivery_annotations,
                                message_annotations,
                                properties,
                                application_properties,
                                body: MessageBody::AmqpSequence(list.clone()),
                                footer,
                            });
                        }
                    }
                    Descriptor::Ulong(Ulong(0x77)) => {
                        // AmqpValue
                        return Ok(Message {
                            header,
                            delivery_annotations,
                            message_annotations,
                            properties,
                            application_properties,
                            body: MessageBody::AmqpValue(dt.value.as_ref().clone()),
                            footer,
                        });
                    }
                    Descriptor::Ulong(Ulong(0x78)) => {
                        footer = Some(Section::Footer(dt));
                    }
                    _ => {
                        warn!("Unknown section descriptor: {:?}", dt.descriptor);
                    }
                }
            }
        }

        // If we collected data sections, use those
        let body = if !body_sections.is_empty() {
            MessageBody::Data(body_sections)
        } else {
            MessageBody::Data(vec![]) // Empty body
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

    /// Handles disposition frames (acknowledgments from broker for published messages).
    ///
    /// Per AMQP 1.0 spec, the disposition performative (0x15) references a range of 
    /// delivery-ids and communicates their final state (accepted, rejected, etc.).
    /// This routes the disposition to the appropriate sender link(s).
    ///
    /// # Arguments
    /// * `fields` - The disposition performative fields as a described type
    async fn handle_disposition(&self, fields: DescribedType) -> Result<()> {
        let list = match fields.value.as_ref() {
            AmqpValue::List(list) => list,
            _ => {
                warn!("Disposition fields not a list");
                return Ok(());
            }
        };

        // Extract required fields (per AMQP 1.0 spec section 2.6.14)
        let role = match list.get(0) {
            Some(AmqpValue::Bool(b)) => b.0, // true = receiver, false = sender
            _ => {
                warn!("Disposition missing role");
                return Ok(());
            }
        };

        let first = match list.get(1) {
            Some(AmqpValue::Uint(u)) => u.0,
            _ => {
                warn!("Disposition missing first delivery-id");
                return Ok(());
            }
        };

        let last = match list.get(2) {
            Some(AmqpValue::Uint(u)) => u.0,
            None => first,
            _ => first,
        };

        let settled = match list.get(3) {
            Some(AmqpValue::Bool(b)) => b.0,
            _ => true, // assume settled if not specified
        };

        let state = match list.get(4) {
            Some(AmqpValue::Described(dt)) => Self::parse_delivery_state(dt),
            _ => DeliveryState::Accepted,
        };

        debug!(
            "Disposition: role={}, range={}-{}, settled={}, state={:?}",
            role, first, last, settled, state
        );

        // Only process dispositions that are meant for sender links (role == false).
        // (role == true would be the client acknowledging received messages – handled separately)
        if role {
            // This disposition is from a receiver (e.g., broker acknowledging a message
            // sent by us). We only handle the sender case here. The receiver case is
            // already covered by the client's own acknowledgment logic.
            return Ok(());
        }

        // Map delivery IDs to handles and forward the disposition
        let mut delivery_map = self.delivery_to_handle.lock().await;
        let sender_channels = self.sender_disposition_senders.lock().await;

        for delivery_id in first..=last {
            if let Some(handle) = delivery_map.get(&delivery_id) {
                if let Some(tx) = sender_channels.get(handle) {
                    if let Err(e) = tx.send((delivery_id, state.clone())) {
                        warn!("Failed to send disposition to sender handle {}: {}", handle, e);
                    }
                } else {
                    warn!("No disposition sender registered for handle {}", handle);
                }
            } else {
                warn!("No mapping found for delivery-id {}", delivery_id);
            }
        }

        if settled {
            for delivery_id in first..=last {
                delivery_map.remove(&delivery_id);
            }
        }

        Ok(())
    }

    /// Parses a delivery state from a described type.
    fn parse_delivery_state(dt: &DescribedType) -> DeliveryState {
        match &dt.descriptor {
            Descriptor::Ulong(Ulong(0x24)) => DeliveryState::Accepted,
            Descriptor::Ulong(Ulong(0x25)) => DeliveryState::Rejected,
            Descriptor::Ulong(Ulong(0x26)) => DeliveryState::Released,
            Descriptor::Ulong(Ulong(0x27)) => {
                if let AmqpValue::List(list) = dt.value.as_ref() {
                    let annotations = list.get(2)
                        .and_then(|v| match v {
                            AmqpValue::Map(m) => Some(m.clone()),
                            _ => None,
                        })
                        .unwrap_or_else(|| Map(std::collections::BTreeMap::new()));
                    DeliveryState::Modified(annotations)
                } else {
                    DeliveryState::Modified(Map(std::collections::BTreeMap::new()))
                }
            }
            _ => {
                warn!("Unknown delivery state descriptor: {:?}", dt.descriptor);
                DeliveryState::Accepted
            }
        }
    }  

    pub(crate) async fn register_delivery(&self, delivery_id: u32, handle: u32) {
        self.delivery_to_handle.lock().await.insert(delivery_id, handle);
    }

    /// Handles flow frames (credit and window updates).
    ///
    /// Flow performatives update session-level windowing and link-level credits.
    /// Per AMQP 1.0 spec section 2.6.7:
    /// - If handle is null: session-level flow control
    /// - If handle is set: link-level flow control for the specified link
    async fn handle_flow(&self, fields: DescribedType) -> Result<()> {
        let list = match fields.value.as_ref() {
            AmqpValue::List(list) => list,
            _ => {
                warn!("Flow fields not a list");
                return Ok(());
            }
        };

        // Extract session-level fields (always present)
        let next_incoming_id = Self::get_uint(list.get(0)).unwrap_or(0);
        let incoming_window = Self::get_uint(list.get(1)).unwrap_or(0);
        let next_outgoing_id = Self::get_uint(list.get(2)).unwrap_or(0);
        let outgoing_window = Self::get_uint(list.get(3)).unwrap_or(0);

        // Update session-level windows
        self.next_incoming_id.store(next_incoming_id, Ordering::Release);
        self.remote_incoming_window.store(incoming_window, Ordering::Release);
        self.next_outgoing_id.store(next_outgoing_id, Ordering::Release);
        self.remote_outgoing_window.store(outgoing_window, Ordering::Release);

        debug!(
            "Session {} flow: remote_incoming_window={}, remote_outgoing_window={}",
            self.config.channel, incoming_window, outgoing_window
        );

        // Check for link-level flow (handle present at index 4)
        if let Some(AmqpValue::Uint(handle_val)) = list.get(4) {
            let handle = handle_val.0;

            let delivery_count = Self::get_uint(list.get(5)).unwrap_or(0);
            let available = Self::get_uint(list.get(6)).unwrap_or(0);
            let drain = Self::get_bool(list.get(7)).unwrap_or(false);
            let echo = Self::get_bool(list.get(8)).unwrap_or(false);

            debug!(
                "Link {} flow: delivery_count={}, available={}, drain={}, echo={}",
                handle, delivery_count, available, drain, echo
            );

            // For a sender link, the "available" field indicates how many messages the
            // peer can receive (credits). Forward this to the sender.
            {
                let sender_credits = self.sender_credit_txs.lock().await;
                if let Some(tx) = sender_credits.get(&handle) {
                    if available > 0 {
                        let _ = tx.send(available);
                    }
                }
            }

            // Handle drain mode: the peer asks us to send all remaining messages and then
            // signal that we are drained.
            if drain {
                // Notify the sender link that it should enter drain mode.
                // The sender is responsible for sending a flow frame with drain=false
                // once it has no more messages to send.
                // We could also store a "drain_pending" flag for the handle.
                debug!("Link {} entered drain mode", handle);
                // Optionally, we could send a flow echo here, but the spec says the sender
                // should eventually send a flow with drain=false.
            }

            // Echo: respond with a flow frame containing our current state.
            if echo {
                self.send_flow_echo(handle).await?;
            }
        }

        Ok(())
    }

    /// Helper to get a u32 from an optional AmqpValue.
    fn get_uint(val: Option<&AmqpValue>) -> Option<u32> {
        match val {
            Some(AmqpValue::Uint(u)) => Some(u.0),
            _ => None,
        }
    }

    /// Helper to get a bool from an optional AmqpValue.
    fn get_bool(val: Option<&AmqpValue>) -> Option<bool> {
        match val {
            Some(AmqpValue::Bool(b)) => Some(b.0),
            _ => None,
        }
    } 

    /// Sends a flow echo in response to a flow frame with echo=true.
    async fn send_flow_echo(&self, handle: u32) -> Result<()> {
        // Build flow performative echoing our current state
        let flow = DescribedType::with_code(0x13, AmqpValue::List(List(vec![
            AmqpValue::Uint(Uint::from(self.next_outgoing_id.load(Ordering::Acquire))),
            AmqpValue::Uint(Uint::from(self.incoming_window.load(Ordering::Acquire))),
            AmqpValue::Uint(Uint::from(self.next_incoming_id.load(Ordering::Acquire))),
            AmqpValue::Uint(Uint::from(self.outgoing_window.load(Ordering::Acquire))),
            AmqpValue::Uint(Uint::from(handle)),
            AmqpValue::Null, // delivery-count (optional for echo)
            AmqpValue::Null, // available
            AmqpValue::Bool(Boolean(false)), // drain
            AmqpValue::Bool(Boolean(false)), // echo (false in response)
        ])));

        let frame = Frame::new(
            qq_protocol::framing::FrameType::Amqp,
            self.config.channel,
            FrameBody::Performative {
                name: qq_types::String("flow".to_string()),
                fields: flow,
                payload: Bytes::new(),
            },
        );

        let conn = self.get_connection()?;
        conn.send_frame(frame).await?;
        
        debug!("Sent flow echo for handle {}", handle);
        Ok(())
    }

    /// Handles detach frames (link closure or suspension).
    ///
    /// Per AMQP 1.0 spec section 2.6.12, detach is used to:
    /// - Gracefully close a link (closed=true)
    /// - Temporarily suspend a link (closed=false, allowing resume)
    async fn handle_detach(&self, fields: DescribedType) -> Result<()> {
        let list = match fields.value.as_ref() {
            AmqpValue::List(list) => list,
            _ => {
                warn!("Detach fields not a list");
                return Ok(());
            }
        };

        let handle = match list.get(0) {
            Some(AmqpValue::Uint(u)) => u.0,
            _ => {
                warn!("Detach missing handle");
                return Ok(());
            }
        };

        let closed = match list.get(1) {
            Some(AmqpValue::Bool(b)) => b.0,
            _ => false, // default to suspend
        };

        let error = list.get(2).and_then(|v| match v {
            AmqpValue::Described(dt) => Some(dt.clone()),
            _ => None,
        });

        if let Some(ref err) = error {
            warn!("Link {} detached with error: {:?}", handle, err);
        }

        // Update link state
        {
            let mut link_states = self.link_states.lock().await;
            let new_state = if closed { LinkState::Closed } else { LinkState::Detached };
            link_states.insert(handle, new_state);
        }

        // Clean up resources if the link is permanently closed
        if closed {
            // Remove delivery-id mapping for this handle (if any)
            {
                let mut delivery_map = self.delivery_to_handle.lock().await;
                delivery_map.retain(|_delivery_id, h| *h != handle);
            }

            // Remove receiver sender channel
            {
                let mut receivers = self.receiver_senders.lock().await;
                receivers.remove(&handle);
            }

            // Remove sender disposition channel
            {
                let mut senders = self.sender_disposition_senders.lock().await;
                senders.remove(&handle);
            }

            // Remove sender credit channel
            {
                let mut credit_txs = self.sender_credit_txs.lock().await;
                credit_txs.remove(&handle);
            }

            // Remove receiver credit channel (if any)
            {
                let mut credit_txs = self.receiver_credit_txs.lock().await;
                credit_txs.remove(&handle);
            }

            debug!("Link {} permanently closed and cleaned up", handle);
        } else {
            debug!("Link {} suspended (detached with closed=false)", handle);
        }

        // If the detach was initiated by the broker (we didn't send one first), we should
        // acknowledge by sending our own detach (unless we already did).
        // To avoid loops, we can check a "detach_sent" flag per handle. For simplicity,
        // we assume the client initiates detach only when it wants to close the link,
        // so broker-initiated detach is always responded to.
        if closed {
            // Send a detach frame back to confirm closure (if we haven't already)
            // This avoids leaving the broker waiting for an ack.
            let detach_response = DescribedType::with_code(0x16, AmqpValue::List(List(vec![
                AmqpValue::Uint(Uint::from(handle)),
                AmqpValue::Bool(Boolean(true)), // closed = true
                AmqpValue::Null,                // error
            ])));

            let frame = Frame::new(
                qq_protocol::framing::FrameType::Amqp,
                self.config.channel,
                FrameBody::Performative {
                    name: qq_types::String("detach".to_string()),
                    fields: detach_response,
                    payload: Bytes::new(),
                },
            );

            if let Ok(conn) = self.get_connection() {
                let _ = conn.send_frame(frame).await; // best effort
            }
        }

        Ok(())
    }

    /// Helper to get a reference to the connection if it still exists.
    pub(crate) fn get_connection(&self) -> Result<Arc<Connection>> {
        self.connection.upgrade().ok_or(ClientError::ConnectionClosed {
            reason: "Parent connection dropped".into()
        })
    }

    /// Creates a new sender (producer) link on this session.
    ///
    /// The sender will target the given address (e.g., a queue or exchange name).
    ///
    /// # Arguments
    /// * `target` – The destination address for messages.
    ///
    /// # Returns
    /// A new [`Sender`] instance.
    ///
    /// # Errors
    /// Propagates errors from [`Sender::attach`] or if the connection is gone.
    pub async fn create_sender(self: Arc<Self>, target: impl Into<String>) -> Result<Sender> {
        let handle = self.allocate_handle();
        let name = format!("sender-{}-{}", self.config.channel, handle);
        let target_std = target.into().0; // Convert qq_types::String -> std::string::String
        let sender = Sender::attach(&self, handle, name, target_std).await?;

        let (disp_tx, disp_rx) = mpsc::unbounded_channel::<(u32, DeliveryState)>();
        self.sender_disposition_senders.lock().await.insert(handle, disp_tx);
        let (credit_tx, credit_rx) = mpsc::unbounded_channel::<u32>();
        self.sender_credit_txs.lock().await.insert(handle, credit_tx);

        sender.set_channels(disp_rx, credit_rx).await;
        Ok(sender)
    }  

    /// Creates a new receiver (consumer) link on this session.
    ///
    /// The receiver will consume from the given source address.
    ///
    /// # Arguments
    /// * `source` – The source address (e.g., queue name) to consume from.
    ///
    /// # Returns
    /// A new [`Receiver`] instance.
    ///
    /// # Errors
    /// Propagates errors from [`Receiver::attach`] or if the connection is gone.
    pub async fn create_receiver(self: Arc<Self>, source: impl Into<String>) -> Result<Receiver> {
        let handle = self.allocate_handle();
        let name = format!("receiver-{}-{}", self.config.channel, handle);
        let source_std = source.into().0; // Convert qq_types::String -> std::string::String
        let receiver = Receiver::attach(&self, handle, qq_types::String(name), qq_types::String(source_std)).await?;

        let sender = receiver.sender();
        self.receiver_senders.lock().await.insert(handle, sender);
        Ok(receiver)
    }  

    /// Returns the channel ID of this session.
    pub fn channel(&self) -> u16 {
        self.config.channel
    }

    /// Allocates a new link handle (increments the handle counter).
    fn allocate_handle(&self) -> u32 {
        self.next_handle.fetch_add(1, Ordering::SeqCst)
    }

    /// Returns whether the session is in the `Mapped` (active) state.
    pub fn is_mapped(&self) -> bool {
        self.state.load(Ordering::Acquire) == SessionState::Mapped as u32
    }

    /// Sends the `begin` performative to the broker.
    async fn send_begin(&self) -> Result<()> {
        let begin = DescribedType::with_code(0x11, AmqpValue::List(List(vec![
            AmqpValue::Null, // remote-channel
            AmqpValue::Uint(Uint::from(self.config.incoming_window)),
            AmqpValue::Uint(Uint::from(self.config.outgoing_window)),
            AmqpValue::Uint(Uint::from(self.config.handle_max)),
        ])));

        let frame = Frame::new(
            qq_protocol::framing::FrameType::Amqp,
            self.config.channel,
            FrameBody::Performative { 
                name: qq_types::String("begin".to_string()), 
                fields: begin,
                payload: Bytes::new(), 
            },
        );

        let conn = self.get_connection()?;
        conn.send_frame(frame).await?;
        self.state.store(SessionState::BeginReceived as u32, Ordering::Release);

        Ok(())
    }

    /// Waits for the broker's `begin` response and updates windows.
    async fn wait_for_begin(&self) -> Result<()> {
        let conn = self.get_connection()?;
        let frame = conn.recv_frame().await?;
        
        if let FrameBody::Performative { name, fields, .. } = frame.body {
            if name.as_str() == "begin" {
                // Extract remote window settings from the response.
                if let AmqpValue::List(list) = *fields.value {
                    if let Some(AmqpValue::Uint(remote_incoming)) = list.get(1) {
                        self.outgoing_window.store(remote_incoming.0, Ordering::Release);
                    }
                    if let Some(AmqpValue::Uint(remote_outgoing)) = list.get(2) {
                        self.incoming_window.store(remote_outgoing.0, Ordering::Release);
                    }
                }
                self.state.store(SessionState::Mapped as u32, Ordering::Release);
                Ok(())
            } else {
                Err(ClientError::InvalidState(format!("Expected begin, got {}", name)))
            }
        } else {
            Err(ClientError::InvalidState("Expected performative frame".into()))
        }
    }

    /// Ends the session gracefully.
    ///
    /// Sends an `end` performative and waits for the broker's response.
    /// After this method returns, the session is no longer usable.
    ///
    /// # Errors
    /// Returns an error if the `end` frame cannot be sent.
    pub async fn end(&self) -> Result<()> {
        self.state.store(SessionState::EndReceived as u32, Ordering::Release);

        let end = DescribedType::with_code(0x17, AmqpValue::List(List(vec![
            AmqpValue::Null, // error
        ])));

        let frame = Frame::new(
            qq_protocol::framing::FrameType::Amqp,
            self.config.channel,
            FrameBody::Performative { 
                name: qq_types::String("end".to_string()), 
                fields: end,
                payload: Bytes::new(), // empty payload
            },
        );

        let conn = self.get_connection()?;
        conn.send_frame(frame).await?;
        self.state.store(SessionState::Ended as u32, Ordering::Release);

        metrics::decrement_sessions();
        debug!("Session {} ended", self.config.channel);

        Ok(())
    }

}

