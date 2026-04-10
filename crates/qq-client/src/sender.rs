//! Message sender (producer) implementation.
//!
//! This module provides the [`Sender`] type, which represents an AMQP link
//! for sending messages to a target (e.g., a queue or exchange). It handles
//! link attachment, message transfer, and optional disposition tracking for
//! settled (fire‑and‑forget) and unsettled (confirmed) delivery modes.
//!
//! # Examples
//! ```
//! # use qq_client::{Session, Sender};
//! # async fn example(session: Arc<Session>) -> Result<(), Box<dyn std::error::Error>> {
//! let sender = Sender::attach(&session, 1, "my-sender", "my-queue").await?;
//! sender.send_str("Hello, world!").await?;
//! # Ok(())
//! # }
//! ```

use crate::{Result, ClientError, Session};
use crate::metrics::record_message_published;
use qq_protocol::framing::{Frame, FrameBody};
use qq_protocol::framing::frame::{encode_amqp_value, encode_described_type};
use qq_types::*;
use qq_types::described_types::sections;
use tokio::sync::{mpsc, oneshot, Semaphore};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use tracing::{debug, warn};
use bytes::{Bytes, BytesMut, BufMut};
use hex;

/// Configuration for a message sender.
///
/// This struct defines the parameters used when attaching a sender link.
#[derive(Debug, Clone)]
pub struct SenderConfig {
    /// Link name (must be unique within the session).
    pub name: String,
    /// Target address (e.g., queue or exchange name).
    pub target: String,
    /// Settled mode. If `true`, messages are sent fire‑and‑forget without waiting for
    /// acknowledgment. If `false`, the sender waits for a disposition frame.
    pub settled: bool,
    /// Initial delivery count (used for flow control; typically 0).
    pub initial_delivery_count: u32,
    /// Timeout for waiting for a disposition (only used when `settled = false`).
    pub send_timeout: std::time::Duration,
}

impl Default for SenderConfig {
    fn default() -> Self {
        Self {
            name: qq_types::String(std::string::String::new()), 
            target: qq_types::String(std::string::String::new()), 
            settled: true,
            initial_delivery_count: 0,
            send_timeout: std::time::Duration::from_secs(30),
        }
    }
}

/// An active message sender (producer).
///
/// A sender is attached to a session and represents a link for sending messages
/// to a target. It manages delivery IDs, tracks outstanding deliveries when
/// waiting for dispositions, and provides convenient methods for sending data.
pub struct Sender {
    /// Parent session
    session: Arc<Session>,
    /// Link handle (assigned by the broker).
    handle: u32,
    /// Sender configuration.    
    config: SenderConfig,
    /// Link state (open/closed).
    state: AtomicBool,
    /// Next delivery ID to use.
    delivery_id: AtomicU32,
    /// Map of pending deliveries awaiting disposition. Maps delivery ID to a oneshot
    /// sender that will be used to signal the final delivery state.
    pending_deliveries: Arc<tokio::sync::Mutex<std::collections::HashMap<u32, oneshot::Sender<DeliveryState>>>>,
    /// Semaphore tracking available credits for unsettled messages.
    credit_semaphore: Arc<Semaphore>,
    /// Receiver for disposition frames from the session.
    disposition_rx: tokio::sync::Mutex<Option<mpsc::UnboundedReceiver<(u32, DeliveryState)>>>,
    /// Receiver for credit updates from the session.
    credit_rx: tokio::sync::Mutex<Option<mpsc::UnboundedReceiver<u32>>>,
}

impl Sender {
    /// Attaches a new sender link to the given session.
    ///
    /// This method sends an `attach` frame, waits for the broker’s response,
    /// and returns a ready-to-use `Sender`.
    ///
    /// # Arguments
    /// * `session` – The parent session.
    /// * `handle` – The link handle (should be unique within the session).
    /// * `name` – Link name (must match the name used in the attach frame).
    /// * `target` – The target address to send messages to.
    ///
    /// # Returns
    /// A new `Sender` instance.
    ///
    /// # Errors
    /// Returns an error if the attach handshake fails.
    pub(crate) async fn attach(
        session: &Arc<Session>,
        handle: u32,
        name: std::string::String,   // explicit std string 
        target: std::string::String,   // explicit std string 
    ) -> Result<Self> {
        let config = SenderConfig {
            name: qq_types::String(name),
            target: qq_types::String(target),
            ..Default::default()
        };

        let sender = Self {
            session: session.clone(),
            handle,
            config,
            state: AtomicBool::new(false),
            delivery_id: AtomicU32::new(0),
            pending_deliveries: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
            credit_semaphore: Arc::new(Semaphore::new(0)), // start with 0 credits
            disposition_rx: tokio::sync::Mutex::new(None),
            credit_rx: tokio::sync::Mutex::new(None),
        };

        // Send attach frame
        sender.send_attach().await?;

        // Wait for attach response
        sender.wait_for_attach().await?;

        debug!("Sender {} attached to '{}'", sender.config.name, sender.config.target);

        Ok(sender)
    }

    /// Sends a message.
    ///
    /// If the sender is configured with `settled = false`, this method will wait
    /// for a disposition (acknowledgment) from the broker, respecting the configured
    /// `send_timeout`.
    ///
    /// # Arguments
    /// * `message` – Anything that can be converted into a [`Message`].
    ///
    /// # Errors
    /// Returns `ClientError::Type` if the message is invalid, or a timeout/link
    /// error if disposition is not received in time.
    pub async fn send(&self, message: impl Into<Message>) -> Result<()> {
        let msg = message.into();
        
        // Validate message
        msg.validate().map_err(|e| ClientError::Type(e))?;

        // Allocate delivery ID
        let delivery_id = self.delivery_id.fetch_add(1, Ordering::SeqCst);
        
        // Send transfer frame
        self.send_transfer(delivery_id, msg).await?;

        // If not settled, wait for disposition
        if !self.config.settled {
            self.wait_for_disposition(delivery_id).await?;
        }

        record_message_published();

        Ok(())
    }

    /// Sends a message with a custom timeout.
    ///
    /// This overrides the configured `send_timeout` for this specific send operation.
    ///
    /// # Arguments
    /// * `message` – The message to send.
    /// * `timeout` – Maximum time to wait for acknowledgment (if `settled = false`).
    ///
    /// # Errors
    /// Returns `ClientError::Timeout` if the operation times out.
    pub async fn send_timeout(
        &self,
        message: impl Into<Message>,
        timeout: std::time::Duration,
    ) -> Result<()> {
        tokio::time::timeout(timeout, self.send(message)).await?
    }

    /// Closes the sender link.
    ///
    /// Sends a `detach` frame to the broker and marks the link as closed.
    ///
    /// # Errors
    /// Returns an error if the detach frame cannot be sent.
    pub async fn close(&self) -> Result<()> {
        self.state.store(false, Ordering::Release);

        let detach = DescribedType::with_code(0x16, AmqpValue::List(List(vec![
            AmqpValue::Uint(Uint::from(self.handle)),
            AmqpValue::Bool(Boolean(false)), // closed
            AmqpValue::Null, // error
        ])));

        let frame = Frame::new(
            qq_protocol::framing::FrameType::Amqp,
            self.session.channel(),
            FrameBody::Performative { 
                name: qq_types::String("detach".to_string()), 
                fields: detach,
                payload: Bytes::new(),
            },
        );
        
        let conn = self.session.get_connection()?;
        conn.send_frame(frame).await?;
      
        debug!("Sender {} detached", self.config.name);

        Ok(())
    }

    /// Sends the initial `attach` frame to establish a sender link.
    ///
    /// This constructs an `attach` performative with the sender role (`role=false`),
    /// using the configured target address and handle. The frame is sent over the
    /// session's channel. The link is used to send messages to the broker.
    ///
    /// # Returns
    /// `Ok(())` on success, or a `ClientError` if the frame cannot be sent.
    async fn send_attach(&self) -> Result<()> {
        let attach = DescribedType::with_code(0x12, AmqpValue::List(List(vec![
            AmqpValue::String(self.config.name.clone()), // name
            AmqpValue::Uint(Uint::from(self.handle)), // handle
            AmqpValue::Bool(Boolean(false)), // role=false (sender)
            AmqpValue::Null, // snd-settle-mode
            AmqpValue::Null, // rcv-settle-mode
            AmqpValue::Null, // source
            AmqpValue::Symbol(Symbol(self.config.target.0.clone())), // target
            AmqpValue::Null, // unsettled
            AmqpValue::Null, // incomplete-unsettled
            AmqpValue::Null, // initial-delivery-count
            AmqpValue::Null, // max-message-size
            AmqpValue::Null, // offered-capabilities
            AmqpValue::Null, // desired-capabilities
            AmqpValue::Null, // properties
        ])));

        let frame = Frame::new(
            qq_protocol::framing::FrameType::Amqp,
            self.session.channel(),
            FrameBody::Performative {
                name: qq_types::String("attach".to_string()), 
                fields: attach,
                payload: Bytes::new(),
            },
        );

        let conn = self.session.get_connection()?;
        conn.send_frame(frame).await?;

        Ok(())
    }

    /// Waits for the broker's `attach` response, confirming the sender link is established.
    ///
    /// Receives one frame from the connection and checks that it is an `attach`
    /// performative. On success, sets the internal state to `true` (attached).
    ///
    /// # Returns
    /// `Ok(())` if the broker responds with an `attach` frame, otherwise an error.
    async fn wait_for_attach(&self) -> Result<()> {
        
        let conn = self.session.get_connection()?;
        let frame = conn.recv_frame().await?;
        
        if let FrameBody::Performative { name, .. } = frame.body {
            if name.as_str() == "attach" {
                self.state.store(true, Ordering::Release);
                Ok(())
            } else {
                Err(ClientError::InvalidState(format!("Expected attach, got {}", name)))
            }
        } else {
            Err(ClientError::InvalidState("Expected performative frame".into()))
        }
    }

    /// Encodes an AMQP message into a sequence of sections suitable for a `transfer` frame.
    ///
    /// This function serialises the message header, delivery annotations, message annotations,
    /// properties, application properties, body sections, and footer in the correct order
    /// as defined by the AMQP 1.0 specification. Each section is encoded as a described type.
    ///
    /// # Arguments
    /// * `msg` – The AMQP message to encode.
    ///
    /// # Returns
    /// A `Bytes` buffer containing the concatenated encoded sections.
    fn encode_message_sections(msg: &Message) -> Bytes {
        let mut buf = BytesMut::new();
        
        // Encode each section in order using the generic encoder
        if let Some(header) = &msg.header {
            qq_protocol::framing::frame::encode_described_type(&mut buf, header.described_type());
        }
        if let Some(da) = &msg.delivery_annotations {
            qq_protocol::framing::frame::encode_described_type(&mut buf, da.described_type());
        }
        if let Some(ma) = &msg.message_annotations {
            qq_protocol::framing::frame::encode_described_type(&mut buf, ma.described_type());
        }
        if let Some(props) = &msg.properties {
            qq_protocol::framing::frame::encode_described_type(&mut buf, props.described_type());
        }
        if let Some(ap) = &msg.application_properties {
            qq_protocol::framing::frame::encode_described_type(&mut buf, ap.described_type());
        }
        
        // Body sections
        match &msg.body {
            MessageBody::Data(sections) => {
                for binary in sections {
                    let data_dt = qq_types::described_types::sections::data(qq_types::AmqpValue::Binary(binary.clone()));
                    qq_protocol::framing::frame::encode_described_type(&mut buf, &data_dt);
                }
            }
            MessageBody::AmqpSequence(list) => {
                let seq_dt = qq_types::described_types::sections::amqp_sequence(AmqpValue::List(list.clone()));
                qq_protocol::framing::frame::encode_described_type(&mut buf, &seq_dt);
            }
            MessageBody::AmqpValue(value) => {
                let value_dt = qq_types::described_types::sections::amqp_value(value.clone());
                qq_protocol::framing::frame::encode_described_type(&mut buf, &value_dt);
            }
        }
        
        if let Some(footer) = &msg.footer {
            qq_protocol::framing::frame::encode_described_type(&mut buf, footer.described_type());
        }
        
        buf.freeze()
    }

    /// Sends a `transfer` frame containing the given AMQP message.
    ///
    /// This method:
    /// - If the message is unsettled (requires acknowledgment), it waits for a credit permit
    ///   from the semaphore (with a timeout) before proceeding.
    /// - Encodes the message sections into the payload.
    /// - Constructs a `transfer` performative with the appropriate fields.
    /// - Sends the frame over the connection.
    /// - Registers the delivery ID with the session for future disposition tracking.
    ///
    /// # Arguments
    /// * `delivery_id` – A unique identifier for this delivery.
    /// * `message` – The AMQP message to send.
    ///
    /// # Returns
    /// `Ok(())` on success, or a `ClientError` if waiting for credit times out,
    /// the credit semaphore is closed, or sending the frame fails.
    async fn send_transfer(&self, delivery_id: u32, message: Message) -> Result<()> {
        // Wait for credit if the message is unsettled (requires acknowledgment)
        if !self.config.settled {
            // Acquire one permit from the semaphore (one credit)
            // Use the configured send_timeout to avoid indefinite wait
            let permit = tokio::time::timeout(
                self.config.send_timeout,
                self.credit_semaphore.acquire()
            )
            .await
            .map_err(|_| ClientError::Timeout("Waiting for send credit".into()))?
            .map_err(|_| ClientError::LinkClosed { reason: "Credit semaphore closed".into() })?;

            // Keep the permit alive until the frame is sent.
            // Dropping it after sending consumes the credit (no need to return it).
            let _permit = permit;
        }

        // Encode the message sections
        let payload = Self::encode_message_sections(&message);
        tracing::debug!("Payload hex (first 32 bytes): {}", hex::encode(&payload[..payload.len().min(32)]));

        // Build the transfer performative fields as a list
        let transfer_fields = vec![
            AmqpValue::Uint(Uint::from(self.handle)),                // handle
            AmqpValue::Uint(Uint::from(delivery_id)),               // delivery-id
            AmqpValue::Null,                                         // delivery-tag
            AmqpValue::Uint(Uint::from(0)),                          // message-format (0 = AMQP message)
            AmqpValue::Bool(Boolean(self.config.settled)),          // settled
            AmqpValue::Bool(Boolean(false)),                         // more (false because we send entire message)
            AmqpValue::Null,                                         // rcv-settle-mode
            AmqpValue::Null,                                         // state
            AmqpValue::Null,                                         // resume
            AmqpValue::Null,                                         // aborted
            AmqpValue::Null,                                         // batchable
        ];

        // Register delivery-id with session
        let session = self.session.clone();
        let handle = self.handle;
        let delivery_id_clone = delivery_id;
        tokio::spawn(async move {
            session.register_delivery(delivery_id_clone, handle).await;
        });

        let transfer = DescribedType::with_code(0x14, AmqpValue::List(List(transfer_fields)));

        let frame = Frame::new(
            qq_protocol::framing::FrameType::Amqp,
            self.session.channel(),
            FrameBody::Performative {
                name: qq_types::String("transfer".to_string()),
                fields: transfer,
                payload,
            },
        );

        let mut raw = BytesMut::new();
        frame.encode(&mut raw);
        eprintln!("FULL FRAME HEX: {:02x?}", &raw[..]);

        let conn = self.session.get_connection()?;
        conn.send_frame(frame).await?;
        Ok(())
    } 

    /// Waits for a disposition (acknowledgment) for a specific delivery.
    ///
    /// Inserts a oneshot channel into the pending map and waits for the broker’s
    /// response. The actual disposition is delivered via the session loop and
    /// should complete the oneshot.
    async fn wait_for_disposition(&self, delivery_id: u32) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        
        self.pending_deliveries.lock().await.insert(delivery_id, tx);

        tokio::time::timeout(self.config.send_timeout, rx).await
            .map_err(|_| ClientError::Timeout("Waiting for disposition".into()))?
            .map_err(|_| ClientError::LinkClosed { reason: "Disposition channel closed".into() })?;

        Ok(())
    }

    /// Sets up the internal channels for receiving disposition updates and credit replenishment.
    ///
    /// This method stores the provided receivers and spawns background tasks that listen
    /// for incoming messages. The disposition task forwards delivery states to pending
    /// deliveries, while the credit task adds permits to the semaphore when credits arrive.
    ///
    /// # Arguments
    /// * `disp_rx` – Receiver for disposition (delivery state) updates.
    /// * `credit_rx` – Receiver for credit replenishment values.
    pub(crate) async fn set_channels(
        &self,
        disp_rx: mpsc::UnboundedReceiver<(u32, DeliveryState)>,
        credit_rx: mpsc::UnboundedReceiver<u32>,
    ) {
        *self.disposition_rx.lock().await = Some(disp_rx);
        *self.credit_rx.lock().await = Some(credit_rx);
        // Spawn tasks to listen on these channels
        self.start_disposition_listener();
        self.start_credit_listener();
    }

    /// Starts a background task that listens for disposition (delivery state) updates.
    ///
    /// When a delivery state is received, it looks up the corresponding pending delivery
    /// by its ID and sends the state through the channel, completing the send future.
    fn start_disposition_listener(&self) {
        let mut rx = match self.disposition_rx.try_lock().unwrap().take() {
            Some(rx) => rx,
            None => return,
        };
        let pending = self.pending_deliveries.clone();
        tokio::spawn(async move {
            while let Some((delivery_id, state)) = rx.recv().await {
                if let Some(tx) = pending.lock().await.remove(&delivery_id) {
                    let _ = tx.send(state);
                }
            }
        });
    }

    /// Starts a background task that listens for credit replenishment messages.
    ///
    /// When credits are received, it adds the specified number of permits to the
    /// credit semaphore, allowing new messages to be sent.
    fn start_credit_listener(&self) {
        let mut rx = match self.credit_rx.try_lock().unwrap().take() {
            Some(rx) => rx,
            None => return,
        };
        let semaphore = self.credit_semaphore.clone();
        tokio::spawn(async move {
            while let Some(credits) = rx.recv().await {
                // Add the received credits to the semaphore
                semaphore.add_permits(credits as usize);
            }
        });
    }
}

/// Delivery state (simplified).
///
/// Represents the final outcome of a message delivery as communicated by the broker
/// in a disposition frame.
#[derive(Debug, Clone, PartialEq)]
pub enum DeliveryState {
    /// The message was accepted.
    Accepted,
    /// The message was rejected.
    Rejected,
    /// The message was released (returned to the queue).
    Released,
    /// The message was modified (with annotations).
    Modified(Map),
}


impl DeliveryState {
    /// Converts the delivery state into an AMQP value suitable for a disposition frame.
    pub fn to_amqp_value(&self) -> AmqpValue {
        match self {
            DeliveryState::Accepted => {
                AmqpValue::Described(DescribedType::with_code(0x24, AmqpValue::List(List(vec![]))))
            }
            DeliveryState::Rejected => {
                AmqpValue::Described(DescribedType::with_code(0x25, AmqpValue::List(List(vec![]))))
            }
            DeliveryState::Released => {
                AmqpValue::Described(DescribedType::with_code(0x26, AmqpValue::List(List(vec![]))))
            }
            DeliveryState::Modified(annotations) => {
                AmqpValue::Described(DescribedType::with_code(0x27, AmqpValue::List(List(vec![
                    AmqpValue::Bool(Boolean(false)), // delivery-failed
                    AmqpValue::Bool(Boolean(false)), // undeliverable-here
                    AmqpValue::Map(annotations.clone()), // message-annotations
                ]))))
            }
        }
    }
}

// ──────────────────────────────────────────────────────────────────────
// Convenience methods for common patterns
// ──────────────────────────────────────────────────────────────────────

impl Sender {
    /// Sends a UTF‑8 string message.
    ///
    /// The string is converted to bytes and placed in a `Data` section.
    ///
    /// # Arguments
    /// * `s` – The string slice to send.
    ///
    /// # Errors
    /// Propagates errors from [`Sender::send`].
    pub async fn send_str(&self, s: &str) -> Result<()> {
        let msg = Message::builder()
            .data(bytes::Bytes::copy_from_slice(s.as_bytes()))
            .build()?;
        self.send(msg).await
    }

    /// Sends a binary message.
    ///
    /// # Arguments
    /// * `data` – The byte slice to send.
    ///
    /// # Errors
    /// Propagates errors from [`Sender::send`].
    pub async fn send_bytes(&self, data: &[u8]) -> Result<()> {
        let msg = Message::builder()
            .data(bytes::Bytes::copy_from_slice(data))
            .build()?;
        self.send(msg).await
    }
}

