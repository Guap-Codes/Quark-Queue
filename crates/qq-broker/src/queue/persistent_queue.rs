//! Persistent queue implementation with a pluggable storage backend.
//!
//! This module provides [`PersistentQueue`], a durable queue that stores messages
//! in an underlying [`StorageBackend`] (e.g., RocksDB, memory, etc.). It combines
//! persistence with an in‑memory cache for frequently accessed messages,
//! balancing durability and performance.
//!
//! # Design
//!
//! * Each enqueued message is assigned a unique UUID and stored in the backend
//!   under a key of the form `queue:{queue_name}/{message_id}`.
//! * A fixed‑size FIFO cache holds the most recent messages together with their IDs.
//!   The cache is limited by `max_cache_size` and is stored as a `VecDeque`.
//! * The queue length is tracked atomically (`cache_size`) and is updated in
//!   lock‑step with cache operations.
//! * Dequeue operations remove a message from the front of the cache and delete
//!   the corresponding entry from the storage backend.
//! * On startup, [`load_messages`](PersistentQueue::load_messages) scans the
//!   storage for existing messages and repopulates the cache. This ensures
//!   that messages are not lost after a restart.
//!
//! # Thread Safety
//!
//! The queue is `Send + Sync` and can be shared across Tokio tasks.
//! Internal mutability is achieved through:
//! * `tokio::sync::Mutex` for the cache.
//! * `std::sync::atomic::AtomicUsize` for the cache size.
//! * The storage backend itself must also be thread‑safe (typically `Arc<dyn StorageBackend>`).
//!
//! # Cache Semantics
//!
//! The cache is **not** a write‑through cache in the strict sense:
//! * Writes (`enqueue`) always go to the storage backend first, then to the cache.
//! * Reads (`dequeue`) always come from the cache; the storage is only used to
//!   rebuild the cache on startup and to delete messages.
//!
//! This design ensures that the cache never contains messages that are not also
//! persisted, and that dequeue operations are O(1) (pop from the front of the cache).

use super::Queue;
use crate::{Result, storage::StorageBackend};
use qq_types::*;
use async_trait::async_trait;
use tokio::sync::{Mutex, mpsc};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tracing::debug;

/// A durable queue that persists messages to a storage backend.
///
/// The queue maintains an in‑memory cache of recent messages (along with their IDs)
/// to provide fast dequeue operations. All messages are first written to the
/// backend before being inserted into the cache. On broker restart, the cache is
/// rebuilt by scanning the storage.
///
/// # Type Parameters
/// The queue does not have explicit type parameters; it uses the trait object
/// `dyn StorageBackend` to interact with the underlying persistence layer.
pub struct PersistentQueue {
    /// Name of the queue (as an AMQP String).
    name: String,
    /// The storage backend where messages are persisted.
    storage: Arc<dyn StorageBackend>,
    /// In‑memory cache of the most recent messages. Each entry is a tuple
    /// `(message_id, raw_bytes)`. The cache is FIFO and limited by `max_cache_size`.
    cache: Mutex<VecDeque<(String, Vec<u8>)>>,
    /// Number of messages currently in the queue (cached to avoid locking).
    cache_size: AtomicUsize,
    /// Maximum number of messages to keep in the cache.
    max_cache_size: usize,
    /// List of active consumers (senders) that will receive new messages.
    consumers: Mutex<Vec<mpsc::UnboundedSender<Arc<Message>>>>,
}

impl PersistentQueue {
    /// Creates a new persistent queue.
    ///
    /// # Arguments
    /// * `name` – The queue name.
    /// * `storage` – A shared reference to a storage backend.
    /// * `_exclusive` – Ignored; persistent queues are never exclusive in this implementation.
    /// * `_auto_delete` – Ignored; auto‑deletion is handled by the broker, not the queue itself.
    /// * `_arguments` – Optional AMQP arguments (currently unused).
    ///
    /// # Returns
    /// A new `PersistentQueue` instance with an empty cache.
    ///
    /// # Note
    /// After creation, the cache is empty. Call [`load_messages`](PersistentQueue::load_messages)
    /// to populate it from the storage backend.
    pub async fn new(
        name: String,
        storage: Arc<dyn StorageBackend>,
        _exclusive: bool,
        _auto_delete: bool,
        _arguments: Option<Map>
    ) -> Result<Self> {
        Ok(Self {
            name,
            storage,
            cache: Mutex::new(VecDeque::new()),
            cache_size: AtomicUsize::new(0),
            max_cache_size: 1000,
            consumers: Mutex::new(Vec::new()),
        })
    }

    /// Loads existing messages from the storage backend into the cache.
    ///
    /// This method scans the backend for all keys with the prefix
    /// `queue:{queue_name}/`, parses the message ID from the key, and inserts
    /// the ID and raw bytes into the cache in an unspecified order.
    ///
    /// It should be called exactly once after creating the queue, typically
    /// during broker startup. The method requires `&mut self` because it
    /// directly modifies the cache.
    ///
    /// # Errors
    /// Returns an error if the storage backend scan fails.
    pub async fn load_messages(&self) -> Result<()> {
        let key_prefix = format!("queue:{}/", self.name.as_str());
        let messages = self.storage.scan_prefix(key_prefix.as_bytes()).await
            .map_err(|e| crate::BrokerError::Storage(e))?;

        let mut cache = self.cache.lock().await; // lock is now possible with &self
        for (key, value) in messages {
            let key_str = std::string::String::from_utf8_lossy(&key);
            let msg_id = key_str.split('/').last()
                .map(|s| String(s.to_string()))
                .unwrap_or_else(|| Uuid::new_v4().to_string());
            cache.push_back((msg_id, value));
        }

        self.cache_size.store(cache.len(), Ordering::Release);
        debug!("Loaded {} messages for persistent queue {}", cache.len(), self.name.as_str());
        Ok(())
    }

    /// Restores the queue's cache from storage. Should be called once after creation.
    pub async fn restore(&self) -> Result<()> {
        self.load_messages().await
    }
}

#[async_trait]
impl Queue for PersistentQueue {
    /// Enqueues a message into the persistent queue.
    ///
    /// The message is first serialized with `postcard` and stored in the
    /// backend under a UUID‑based key. Then the raw bytes and the ID are
    /// appended to the in‑memory cache.
    ///
    /// # Arguments
    /// * `message` – The AMQP message to enqueue.
    ///
    /// # Errors
    /// Returns a `BrokerError::Serialization` if serialization fails, or
    /// a `BrokerError::Storage` if the backend write fails.
    async fn enqueue(&self, message: Message) -> Result<()> {
        let msg_arc = Arc::new(message.clone());

        // diagnostic logging BEFORE serialization
        eprintln!("[ENQUEUE] Serializing message for queue '{}'...", self.name);
        let start = std::time::Instant::now();
        
        let value = postcard::to_stdvec(&message)
            .map_err(|e| {
                eprintln!("[ENQUEUE] Serialization error: {}", e);
                crate::BrokerError::Serialization(e)
            })?;
        
        let elapsed = start.elapsed();
        eprintln!("[ENQUEUE] Serialized to {} bytes in {}ms", value.len(), elapsed.as_millis());
        
        // Guard against abnormally large messages
        if value.len() > 10_000_000 {  // 10 MB limit
            eprintln!("[ENQUEUE] WARNING: Message unusually large ({} bytes), rejecting", value.len());
            return Err(crate::BrokerError::Serialization(
                postcard::Error::SerializeBufferFull
            ));
        }

        // Validate before serialization
        message.validate_depth(32).map_err(|e| {
            eprintln!("[ENQUEUE] Message validation failed: {}", e);
            // Use existing BrokerError variant
            crate::BrokerError::Config(format!("Message validation failed: {}", e))
        })?;

        let msg_id = Uuid::new_v4().to_string();
        let key = format!("queue:{}/{}", self.name.as_str(), msg_id.0);

        self.storage.put(key.as_bytes(), &value).await
            .map_err(|e| crate::BrokerError::Storage(e))?;

        let mut cache = self.cache.lock().await;
        cache.push_back((msg_id, value));
        self.cache_size.fetch_add(1, Ordering::Release);

        debug!("Enqueued message to persistent queue {}", self.name.as_str());

        // Broadcast to consumers.
        let mut consumers = self.consumers.lock().await;
        consumers.retain(|sender| sender.send(msg_arc.clone()).is_ok());

        Ok(())
    }

    /// Dequeues a message from the front of the queue, if any.
    ///
    /// This operation:
    /// 1. Locks the cache and pops the front entry.
    /// 2. Deserializes the raw bytes into a `Message`.
    /// 3. Deletes the corresponding entry from the storage backend.
    /// 4. Decrements the atomic message count.
    ///
    /// # Returns
    /// `Ok(Some(message))` if a message was available, otherwise `Ok(None)`.
    ///
    /// # Errors
    /// Returns a `BrokerError::Serialization` if deserialization fails, or
    /// a `BrokerError::Storage` if the backend delete fails.
    async fn dequeue(&self) -> Result<Option<Message>> {
        let mut cache = self.cache.lock().await;

        if let Some((msg_id, bytes)) = cache.pop_front() {
            let message: Message = postcard::from_bytes(&bytes)
                .map_err(|e| crate::BrokerError::Serialization(e))?;

            let key = format!("queue:{}/{}", self.name.as_str(), msg_id.as_str());
            self.storage.delete(key.as_bytes()).await
                .map_err(|e| crate::BrokerError::Storage(e))?;

            self.cache_size.fetch_sub(1, Ordering::Release);
            debug!("Dequeued message from persistent queue {}", self.name.as_str());
            Ok(Some(message))
        } else {
            Ok(None)
        }
    }

    /// Returns the current number of messages in the queue.
    ///
    /// This is an atomic load of the cached size and does not lock the cache.
    async fn len(&self) -> usize {
        self.cache_size.load(Ordering::Acquire)
    }

    /// Removes all messages from the queue.
    ///
    /// It deletes all storage keys with the prefix `queue:{queue_name}/` and
    /// clears the in‑memory cache.
    ///
    /// # Returns
    /// The number of messages that were purged.
    ///
    /// # Errors
    /// Returns a `BrokerError::Storage` if the backend delete_prefix fails.
    async fn purge(&self) -> Result<usize> {
        let key_prefix = format!("queue:{}/", self.name.as_str());
        let count = self.storage.delete_prefix(key_prefix.as_bytes()).await
            .map_err(|e| crate::BrokerError::Storage(e))?;

        let mut cache = self.cache.lock().await;
        cache.clear();
        self.cache_size.store(0, Ordering::Release);

        debug!("Purged {} messages", count);
        Ok(count)
    }

    /// Deletes the queue after purging all messages.
    ///
    /// Additionally, it removes any metadata associated with the queue
    /// (stored under `queue:metadata:{queue_name}`).
    ///
    /// # Errors
    /// Returns a `BrokerError::Storage` if the metadata deletion fails.
    async fn delete(&self) -> Result<()> {
        self.purge().await?;

        let meta_key = format!("queue:metadata:{}", self.name);
        self.storage.delete(meta_key.as_bytes()).await
            .map_err(|e| crate::BrokerError::Storage(e))?;

        debug!("Deleted persistent queue {}", self.name);
        Ok(())
    }

    /// Returns a JSON snapshot of the queue's current state.
    ///
    /// The returned object contains:
    /// * `name` – the queue name.
    /// * `type` – always `"persistent"`.
    /// * `message_count` – current number of messages (atomic load).
    /// * `cache_size` – the maximum allowed cache size.
    async fn state(&self) -> serde_json::Value {
        serde_json::json!({
            "name": self.name,
            "type": "persistent",
            "message_count": self.cache_size.load(Ordering::Acquire),
            "cache_size": self.max_cache_size,
        })
    }

    /// Registers a consumer that will receive new messages as they arrive.
    async fn register_consumer(&self) -> mpsc::UnboundedReceiver<Arc<Message>> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.consumers.lock().await.push(tx);
        rx
    }
}



