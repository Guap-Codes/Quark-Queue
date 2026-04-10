//! Storage backend trait defining the interface for durable key‑value storage.
//!
//! This module provides the [`StorageBackend`] trait, which is implemented by
//! various storage engines (e.g., in‑memory, RocksDB, PostgreSQL). The broker
//! uses this trait to persist queues, messages, and metadata without depending
//! on a concrete storage implementation.
//!
//! All methods are asynchronous and must be thread‑safe (`Send + Sync`).
//! Implementations are expected to handle concurrent access correctly.

use super::StorageResult;
use async_trait::async_trait;

/// Key‑value storage backend trait.
///
/// A storage backend provides basic key‑value operations with support for
/// prefix scanning and deletion. Keys and values are arbitrary byte arrays.
/// The backend should be durable (unless explicitly in‑memory) and atomic
/// per single key operation; batch operations are not required by the trait.
///
/// # Concurrency
///
/// Implementations must be `Send + Sync` so that they can be shared across
/// Tokio tasks. All methods take `&self`, meaning the implementation must
/// handle internal synchronization (e.g., using `Mutex`, `RwLock`, or relying
/// on the underlying database's concurrency guarantees).
#[async_trait]
pub trait StorageBackend: Send + Sync {
    /// Retrieves the value associated with a key.
    ///
    /// # Arguments
    /// * `key` – The key to look up.
    ///
    /// # Returns
    /// * `Ok(Some(Vec<u8>))` if the key exists.
    /// * `Ok(None)` if the key does not exist.
    /// * `Err` if an underlying storage error occurs.
    async fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>>;

    /// Inserts or updates a key‑value pair.
    ///
    /// If the key already exists, its value is overwritten.
    ///
    /// # Arguments
    /// * `key` – The key.
    /// * `value` – The value to store.
    ///
    /// # Returns
    /// `Ok(())` on success, or an error if the write fails.
    async fn put(&self, key: &[u8], value: &[u8]) -> StorageResult<()>;

    /// Deletes a key and its associated value.
    ///
    /// If the key does not exist, the operation succeeds without error.
    ///
    /// # Arguments
    /// * `key` – The key to delete.
    ///
    /// # Returns
    /// `Ok(())` on success, or an error if the delete operation fails.
    async fn delete(&self, key: &[u8]) -> StorageResult<()>;

    /// Scans for all keys with a given prefix and returns them together with
    /// their values.
    ///
    /// The order of the returned vector is implementation‑defined; callers
    /// should not rely on any specific ordering.
    ///
    /// # Arguments
    /// * `prefix` – The prefix to match. Keys that start with this exact byte
    ///   sequence are included.
    ///
    /// # Returns
    /// A vector of `(key, value)` pairs for all matching keys. If no keys
    /// match, an empty vector is returned.
    ///
    /// # Errors
    /// Returns an error if the scan operation fails.
    async fn scan_prefix(&self, prefix: &[u8]) -> StorageResult<Vec<(Vec<u8>, Vec<u8>)>>;

    /// Deletes all keys that have a given prefix.
    ///
    /// # Arguments
    /// * `prefix` – The prefix to match.
    ///
    /// # Returns
    /// The number of keys that were deleted.
    ///
    /// # Errors
    /// Returns an error if the deletion operation fails.
    async fn delete_prefix(&self, prefix: &[u8]) -> StorageResult<usize>;

    /// Flushes any pending writes to durable storage.
    ///
    /// For backends that buffer writes (e.g., in‑memory or write‑behind caches),
    /// this method ensures that all previous writes are durably persisted.
    /// For backends that write synchronously, this may be a no‑op.
    ///
    /// # Returns
    /// `Ok(())` on success, or an error if the flush fails.
    async fn flush(&self) -> StorageResult<()>;
}
