//! Message receiver (consumer) implementation.
//!
//! This module provides the [`Receiver`] type, which represents an AMQP link
//! for consuming messages from a source (e.g., a queue). It handles link
//! attachment, credit‑based flow control, and message delivery with optional
//! acknowledgment (accept, reject, release).

use crate::{Result, ClientError, Session};
use crate::metrics::record_message_received;
use crate::sender::DeliveryState;
use qq_protocol::framing::{Frame, FrameBody};
use qq_types::*;
use tokio::sync::{mpsc, RwLock};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use tokio::time::timeout;
use tracing::{debug, warn};
use bytes::Bytes;

/// Configuration for a message receiver.
///
/// This struct defines the parameters used when attaching a receiver link.
#[derive(Debug, Clone)]
pub struct ReceiverConfig {
    /// Link name (must be unique within the session).
    pub name: String,
    /// Source address from which messages will be consumed (e.g., a queue name).
    pub source: String,
    /// Number of credits initially granted to the sender (flow control).
    pub initial_credits: u32,
    /// If `true`, messages are automatically accepted upon receipt.
    pub auto_accept: bool,
    /// Maximum time to wait for a message in [`Receiver::recv`].
    pub recv_timeout: std::time::Duration,
}

impl Default for ReceiverConfig {
    fn default() -> Self {
        Self {
            name: qq_types::String(std::string::String::new()),
            source: qq_types::String(std::string::String::new()),
            initial_credits: 100,
            auto_accept: true,
            recv_timeout: std::time::Duration::from_secs(30),
        }
    }
}

/// An active message receiver (consumer).
///
/// A receiver is attached to a session and represents a link for consuming
/// messages from a source. It manages flow control via credits and provides
/// methods to receive and acknowledge messages.
pub struct Receiver {
    /// Parent session.
    session: Arc<Session>,
    /// Link handle (assigned by the broker).
    handle: u32,
    /// Receiver configuration.
    config: ReceiverConfig,
    /// Link state (open/closed).
    state: AtomicBool,
    /// Number of credits currently available.
    credits: AtomicU32,
    /// Sender half for delivering messages to the user.
    message_tx: mpsc::UnboundedSender<Delivery>,
    /// Receiver half for the user to consume messages.
    message_rx: mpsc::UnboundedReceiver<Delivery>,
}

/// A message that has been delivered to the receiver.
///
/// Contains the delivery ID (for acknowledgment) and the message payload.
#[derive(Debug, Clone)]
pub struct Delivery {
    /// Delivery ID (used in disposition frames).
    pub delivery_id: u32,
    /// The AMQP message.
    pub message: Message,
    /// Whether the message has already been settled by the sender.
    pub settled: bool,
}

impl Receiver {
    /// Attaches a new receiver link to the given session.
    ///
    /// This method sends an `attach` frame, waits for the broker’s response,
    /// and sends an initial `flow` frame to grant credits. It is typically
    /// called by the session, not directly by the user.
    ///
    /// # Arguments
    /// * `session` – The parent session.
    /// * `handle` – The link handle (should be unique within the session).
    /// * `name` – Link name (must match the name used in the attach frame).
    /// * `source` – The source address to consume from.
    ///
    /// # Returns
    /// A new `Receiver` instance.
    ///
    /// # Errors
    /// Returns an error if the attach handshake fails.
    pub(crate) async fn attach(
        session: &Arc<Session>,
        handle: u32,
        name: String,
        source: String,
    ) -> Result<Self> {
        let (tx, rx) = mpsc::unbounded_channel();

        let config = ReceiverConfig {
            name,
            source,
            ..Default::default()
        };

        let receiver = Self {
            session: session.clone(),
            handle,
            config,
            state: AtomicBool::new(false),
            credits: AtomicU32::new(0),
          //  message_queue: rx,
            message_tx: tx,
            message_rx: rx,
        };

        // Send attach frame
        receiver.send_attach().await?;

        // Wait for attach response
        receiver.wait_for_attach().await?;

        // Send initial flow
        receiver.send_flow().await?;

        debug!("Receiver {} attached from '{}'", receiver.config.name, receiver.config.source);

        Ok(receiver)
    }

    /// Returns a clone of the sender used to deliver messages to this receiver.
    /// This is intended for the session to push incoming messages.
    pub(crate) fn sender(&self) -> mpsc::UnboundedSender<Delivery> {
        self.message_tx.clone()
    }

    /// Receives a message, waiting up to the configured timeout.
    ///
    /// This method will first ensure enough credits are available (by sending
    /// a `flow` frame if necessary), then wait for a message from the internal
    /// queue. If the timeout elapses, it returns a `ClientError::Timeout`.
    ///
    /// # Returns
    /// A [`Delivery`] containing the message and delivery ID.
    ///
    /// # Errors
    /// Returns `ClientError::Timeout` if no message arrives within `recv_timeout`,
    /// or `ClientError::LinkClosed` if the link is closed.
    pub async fn recv(&mut self) -> Result<Delivery> {
        self.ensure_credits().await?;
        timeout(self.config.recv_timeout, self.message_rx.recv())
            .await
            .map_err(|_| ClientError::Timeout("Waiting for message".into()))?
            .ok_or_else(|| ClientError::LinkClosed { reason: "Message queue closed".into() })
    }

    /// Receives a message without a timeout (blocks until a message arrives).
    ///
    /// # Returns
    /// A [`Delivery`] containing the message and delivery ID.
    ///
    /// # Errors
    /// Returns `ClientError::LinkClosed` if the link is closed.
    pub async fn recv_blocking(&mut self) -> Result<Delivery> {
        self.ensure_credits().await?;
        self.message_rx.recv().await
            .ok_or_else(|| ClientError::LinkClosed { reason: "Message queue closed".into() })
    }

    /// Accepts a message (positive acknowledgment).
    ///
    /// This sends a `disposition` frame indicating the message was successfully
    /// processed. If `auto_accept` is enabled, the client may not need to call
    /// this explicitly.
    ///
    /// # Arguments
    /// * `delivery_id` – The delivery ID of the message to accept.
    ///
    /// # Errors
    /// Returns an error if the disposition frame cannot be sent.
    pub async fn accept(&self, delivery_id: u32) -> Result<()> {
        self.send_disposition(delivery_id, DeliveryState::Accepted).await?;
        record_message_received();
        Ok(())
    }

    /// Rejects a message (negative acknowledgment).
    ///
    /// The broker may discard the message or route it to a dead‑letter queue.
    ///
    /// # Arguments
    /// * `delivery_id` – The delivery ID of the message to reject.
    ///
    /// # Errors
    /// Returns an error if the disposition frame cannot be sent.
    pub async fn reject(&self, delivery_id: u32) -> Result<()> {
        self.send_disposition(delivery_id, DeliveryState::Rejected).await
    }

    /// Releases a message, returning it to the queue for redelivery.
    ///
    /// # Arguments
    /// * `delivery_id` – The delivery ID of the message to release.
    ///
    /// # Errors
    /// Returns an error if the disposition frame cannot be sent.
    pub async fn release(&self, delivery_id: u32) -> Result<()> {
        self.send_disposition(delivery_id, DeliveryState::Released).await
    }

    /// Closes the receiver link.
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
        debug!("Receiver {} detached", self.config.name);

        Ok(())
    }

    /// Sends the initial `attach` frame to the broker, requesting to establish a link.
    ///
    /// This constructs an `attach` performative with the receiver role (`role=true`),
    /// using the configured source address and handle. The frame is sent over the
    /// session's channel.
    ///
    /// # Returns
    /// `Ok(())` on success, or a `ClientError` if the frame cannot be sent.
    async fn send_attach(&self) -> Result<()> {
        let attach = DescribedType::with_code(0x12, AmqpValue::List(List(vec![
            AmqpValue::String(String(self.config.name.0.clone())), // name
            AmqpValue::Uint(Uint::from(self.handle)), // handle
            AmqpValue::Bool(Boolean(true)), // role=true (receiver)
            AmqpValue::Null, // snd-settle-mode
            AmqpValue::Null, // rcv-settle-mode
            AmqpValue::Symbol(Symbol(self.config.source.0.clone())), // source
            AmqpValue::Null, // target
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

    /// Waits for the broker's `attach` response, confirming link establishment.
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

    /// Sends a `flow` frame to grant message credits to the sender.
    ///
    /// This allows the broker to send messages up to `initial_credits`. The flow
    /// frame also sets the delivery count and windows. After sending, the local
    /// credit counter is updated.
    ///
    /// # Returns
    /// `Ok(())` on success, or a `ClientError` if the frame cannot be sent.
    async fn send_flow(&self) -> Result<()> {
        let flow = DescribedType::with_code(0x13, AmqpValue::List(List(vec![
            AmqpValue::Uint(Uint::from(self.session.channel() as u32)), // next-incoming-id
            AmqpValue::Uint(Uint::from(self.config.initial_credits)), // incoming-window
            AmqpValue::Uint(Uint::from(0)), // next-outgoing-id
            AmqpValue::Uint(Uint::from(65536)), // outgoing-window
            AmqpValue::Uint(Uint::from(self.handle)), // handle
            AmqpValue::Uint(Uint::from(self.config.initial_credits)), // delivery-count
            AmqpValue::Uint(Uint::from(self.config.initial_credits)), // available
            AmqpValue::Bool(Boolean(false)), // drain
            AmqpValue::Null, // echo
        ])));

        let frame = Frame::new(
            qq_protocol::framing::FrameType::Amqp,
            self.session.channel(),
            FrameBody::Performative {
                name: qq_types::String("flow".to_string()),
                fields: flow,
                payload: Bytes::new(),
            },
        );

        let conn = self.session.get_connection()?;
        conn.send_frame(frame).await?;
        self.credits.store(self.config.initial_credits, Ordering::Release);

        Ok(())
    }

    /// Ensures enough credits are available for receiving messages.
    ///
    /// If the remaining credit count drops below 10, it automatically sends a new
    /// `flow` frame to replenish credits.
    ///
    /// # Returns
    /// `Ok(())` if credits are sufficient or a new flow was sent successfully.
    async fn ensure_credits(&self) -> Result<()> {
        if self.credits.load(Ordering::Acquire) < 10 {
            self.send_flow().await?;
        }
        Ok(())
    }

    /// Sends a disposition (acknowledgment) for a delivery.
    ///
    /// This informs the broker about the outcome of a received message (e.g.,
    /// accepted, rejected, released, modified). The delivery is identified by
    /// its `delivery_id`. For `Accepted` messages, the delivery is automatically
    /// settled; for other states, it remains unsettled by default.
    ///
    /// # Arguments
    /// * `delivery_id` – The identifier of the delivery to acknowledge.
    /// * `state` – The final delivery state (`Accepted`, `Rejected`, etc.).
    ///
    /// # Returns
    /// `Ok(())` on success, or a `ClientError` if the disposition frame cannot be sent.
    async fn send_disposition(&self, delivery_id: u32, state: DeliveryState) -> Result<()> {
        let settled = match state {
            DeliveryState::Accepted => true,
            _ => false, // For Rejected/Released/Modified, the message is not settled by default
        };

        let state_value = state.to_amqp_value();

        let disposition = DescribedType::with_code(0x15, AmqpValue::List(List(vec![
            AmqpValue::Bool(Boolean(true)), // role = true (receiver)
            AmqpValue::Uint(Uint::from(delivery_id)), // first
            AmqpValue::Uint(Uint::from(delivery_id)), // last (same as first)
            AmqpValue::Bool(Boolean(settled)), // settled
            state_value, // state
            AmqpValue::Bool(Boolean(false)), // batchable
        ])));

        let frame = Frame::new(
            qq_protocol::framing::FrameType::Amqp,
            self.session.channel(),
            FrameBody::Performative {
                name: qq_types::String("disposition".to_string()),
                fields: disposition,
                payload: Bytes::new(),
            },
        );

        let conn = self.session.get_connection()?;
        conn.send_frame(frame).await?;
        Ok(())
    }
}


