//! Queue engine abstractions for message storage and retrieval.
//!
//! This module defines the common [`Queue`] trait implemented by all queue types
//! in the broker. Queues are responsible for holding messages until they are
//! consumed by clients. Two implementations are provided:
//!
//! * [`MemoryQueue`] – a fast, non‑persistent queue that stores messages in RAM.
//! * [`PersistentQueue`] – a durable queue that persists messages to a storage backend.
//!
//! All queues are thread‑safe and can be shared across tasks using an [`Arc`].
//! The module re‑exports the concrete queue types and provides a convenient
//! type alias [`QueueRef`] for `Arc<dyn Queue>`.

pub mod memory_queue;
pub mod persistent_queue;

use async_trait::async_trait;
use qq_types::*;
use crate::Result;
use std::sync::Arc;
use tokio::sync::mpsc;

// Re-export implementations
pub use memory_queue::MemoryQueue;
pub use persistent_queue::PersistentQueue;

/// Common interface that all queue implementations must satisfy.
///
/// A queue is a first‑in, first‑out (FIFO) buffer for messages. Producers
/// [`enqueue`](Queue::enqueue) messages, and consumers [`dequeue`](Queue::dequeue)
/// them. Queues may also be inspected (via [`len`](Queue::len) and
/// [`is_empty`](Queue::is_empty)), purged, or deleted.
///
/// The trait is designed to be object‑safe, allowing dynamic dispatch through
/// `Arc<dyn Queue>`. All methods are asynchronous to support I/O operations
/// (e.g., storage writes in persistent queues).
#[async_trait]
pub trait Queue: Send + Sync {
    /// Appends a message to the end of the queue.
    ///
    /// # Arguments
    /// * `message` – The AMQP message to enqueue.
    ///
    /// # Returns
    /// `Ok(())` on success.
    async fn enqueue(&self, message: Message) -> Result<()>;

    /// Removes and returns the message at the front of the queue, if any.
    ///
    /// # Returns
    /// `Ok(Some(message))` if a message was available, otherwise `Ok(None)`.
    async fn dequeue(&self) -> Result<Option<Message>>;

    /// Returns the current number of messages in the queue.
    async fn len(&self) -> usize;

    /// Returns `true` if the queue contains no messages.
    ///
    /// The default implementation checks `self.len().await == 0`.
    async fn is_empty(&self) -> bool {
        self.len().await == 0
    }

    /// Removes all messages from the queue.
    ///
    /// # Returns
    /// The number of messages that were removed.
    async fn purge(&self) -> Result<usize>;

    /// Deletes the queue, removing it from the broker.
    ///
    /// Implementations should purge all messages and clean up any associated
    /// resources (e.g., storage keys, metadata).
    async fn delete(&self) -> Result<()>;

    /// Returns a JSON snapshot of the queue's current state.
    ///
    /// This is used for management APIs and persistence. The exact content
    /// depends on the queue implementation, but typically includes the queue
    /// name, type, message count, and relevant flags.
    async fn state(&self) -> serde_json::Value;

    /// Registers a consumer that will receive messages as they arrive.
    /// Returns a receiver that will receive an `Arc<Message>` for each new message.
    /// The consumer should first drain the queue using [`dequeue`](Queue::dequeue)
    /// to get existing messages, then listen on this channel for new ones.
    async fn register_consumer(&self) -> mpsc::UnboundedReceiver<Arc<Message>>;

    /// Restores any persisted state after creation. Default implementation does nothing.
    async fn restore(&self) -> Result<()> {
        Ok(())
    }

}

/// A thread‑safe reference to a trait object implementing [`Queue`].
///
/// This alias is used throughout the broker to store and share queues.
pub type QueueRef = Arc<dyn Queue + 'static>;


