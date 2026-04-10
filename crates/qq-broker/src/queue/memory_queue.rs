//! In-memory queue implementation – fast, non‑persistent message storage.
//!
//! This module provides [`MemoryQueue`], a queue that stores all messages
//! in RAM. It offers the highest performance but loses all data when the
//! broker restarts. It is suitable for ephemeral messaging patterns,
//! temporary queues, or scenarios where persistence is not required.
//!
//! The queue is thread‑safe and can be shared across multiple Tokio tasks.
//! It uses a `Mutex<VecDeque<Message>>` for the message backlog and atomic
//! counters for tracking the queue length, exclusive flag, and auto‑delete
//! flag. All operations are asynchronous and non‑blocking.

use super::Queue;
use crate::Result;
use qq_types::*;
use async_trait::async_trait;
use tokio::sync::{Mutex, mpsc};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use tracing::debug;

/// An in‑memory queue that holds messages only in RAM.
///
/// This queue implements the [`Queue`] trait and provides the standard
/// AMQP queue operations: enqueue, dequeue, length, purge, and delete.
/// All messages are stored in a `VecDeque` protected by a `tokio::sync::Mutex`,
/// ensuring safe concurrent access.
///
/// # Performance
///
/// Operations are extremely fast because they involve only memory copies
/// and no I/O. However, the queue is **not durable** – all messages are lost
/// when the process exits or the queue is deleted.
///
/// # Thread Safety
///
/// The type is `Send + Sync` and can be shared across threads using an `Arc`.
/// Internal mutability is achieved through a combination of a `Mutex` (for the
/// message backlog) and atomics (for the message count and flags).
pub struct MemoryQueue {
    /// Name of the queue (as an AMQP String).
    name: String,
    /// The actual message backlog, stored as a double‑ended queue.
    messages: Mutex<VecDeque<Message>>,
    /// Whether this queue can only be used by the connection that declared it.
    exclusive: AtomicBool,
    /// Whether the queue should be automatically deleted when it becomes unused.
    auto_delete: AtomicBool,
    /// Current number of messages in the queue (cached for O(1) length).
    message_count: AtomicUsize,
    /// List of active consumers (senders) that will receive new messages.
    consumers: Mutex<Vec<mpsc::UnboundedSender<Arc<Message>>>>,
}

impl MemoryQueue {
    /// Creates a new in‑memory queue.
    ///
    /// # Arguments
    /// * `name` – The name of the queue (as an AMQP String).
    /// * `exclusive` – If `true`, the queue can only be used by the declaring connection.
    /// * `auto_delete` – If `true`, the queue is deleted when the last consumer goes away.
    /// * `_arguments` – Optional AMQP arguments (ignored by the memory implementation).
    ///
    /// # Returns
    /// A new `MemoryQueue` instance.
    pub async fn new(
        name: String,
        exclusive: bool,
        auto_delete: bool,
        _arguments: Option<Map>
    ) -> Result<Self> {
        Ok(Self {
            name,
            messages: Mutex::new(VecDeque::new()),
            exclusive: AtomicBool::new(exclusive),
            auto_delete: AtomicBool::new(auto_delete),
            message_count: AtomicUsize::new(0),
            consumers: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait]
impl Queue for MemoryQueue {
    /// Appends a message to the end of the queue.
    ///
    /// # Arguments
    /// * `message` – The AMQP message to enqueue.
    ///
    /// # Returns
    /// `Ok(())` on success.
    async fn enqueue(&self, message: Message) -> Result<()> {
        // Clone for consumers before moving the original.
        let msg_arc = Arc::new(message.clone());

        // Push the original message to the backlog.
        let mut queue = self.messages.lock().await;
        queue.push_back(message); // original moved here
        self.message_count.fetch_add(1, Ordering::SeqCst);
        debug!("Enqueued message to memory queue {}", self.name);

        // Broadcast to all active consumers using the cloned Arc.
        let mut consumers = self.consumers.lock().await;
        consumers.retain(|sender| sender.send(msg_arc.clone()).is_ok());
        Ok(())
    }

    /// Removes and returns the message at the front of the queue, if any.
    ///
    /// # Returns
    /// `Ok(Some(message))` if a message was available, otherwise `Ok(None)`.
    async fn dequeue(&self) -> Result<Option<Message>> {
        let mut queue = self.messages.lock().await;
        let msg = queue.pop_front();
        if msg.is_some() {
            self.message_count.fetch_sub(1, Ordering::SeqCst);
            debug!("Dequeued message from memory queue {}", self.name);
        }
        Ok(msg)
    }

    /// Returns the current number of messages in the queue.
    ///
    /// This operation is O(1) and does not lock the queue.
    async fn len(&self) -> usize {
        self.message_count.load(Ordering::Acquire)
    }

    /// Removes all messages from the queue.
    ///
    /// # Returns
    /// The number of messages that were removed.
    async fn purge(&self) -> Result<usize> {
        let mut queue = self.messages.lock().await;
        let count = queue.len();
        queue.clear();
        self.message_count.store(0, Ordering::SeqCst);
        debug!("Purged {} messages from memory queue {}", count, self.name);
        Ok(count)
    }

    /// Deletes the queue after purging all messages.
    ///
    /// # Returns
    /// `Ok(())` on success.
    async fn delete(&self) -> Result<()> {
        self.purge().await?;
        debug!("Deleted memory queue {}", self.name);
        Ok(())
    }

    /// Returns a JSON snapshot of the queue's current state.
    ///
    /// The returned object contains:
    /// * `name` – the queue name.
    /// * `type` – always `"memory"`.
    /// * `message_count` – current number of messages.
    /// * `exclusive` – whether the queue is exclusive.
    /// * `auto_delete` – whether the queue auto‑deletes.
    async fn state(&self) -> serde_json::Value {
        serde_json::json!({
            "name": self.name,
            "type": "memory",
            "message_count": self.message_count.load(Ordering::Acquire),
            "exclusive": self.exclusive.load(Ordering::Acquire),
            "auto_delete": self.auto_delete.load(Ordering::Acquire),
        })
    }

    /// Registers a consumer that will receive new messages as they arrive.
    async fn register_consumer(&self) -> mpsc::UnboundedReceiver<Arc<Message>> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.consumers.lock().await.push(tx);
        rx
    }
}


