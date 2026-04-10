//! In-memory storage backend for testing and ephemeral use.
//!
//! This module provides [`MemoryStorage`], a simple key‑value store that keeps
//! all data in RAM. It implements the [`StorageBackend`] trait and is intended
//! for testing, development, or scenarios where persistence is not required.
//! All data is lost when the process exits.
//!
//! The implementation uses a `BTreeMap` protected by a `RwLock` to allow
//! concurrent reads and exclusive writes. All operations are thread‑safe.

use super::{StorageBackend, StorageResult};
use async_trait::async_trait;
use std::collections::BTreeMap;
use tokio::sync::RwLock;
use std::sync::Arc;

/// An in‑memory storage backend.
///
/// Data is stored in a `BTreeMap<Vec<u8>, Vec<u8>>` wrapped in an `Arc<RwLock>>`.
/// This allows the backend to be cloned and shared across tasks. All operations
/// are performed synchronously and then immediately made visible; there is no
/// persistence or write‑ahead log.
///
pub struct MemoryStorage {
    /// The underlying map storing key‑value pairs.
    data: Arc<RwLock<BTreeMap<Vec<u8>, Vec<u8>>>>,
}

impl MemoryStorage {
    /// Creates a new empty in‑memory storage backend.
    pub fn new() -> Self {
        Self {
            data: Arc::new(RwLock::new(BTreeMap::new())),
        }
    }
}

#[async_trait]
impl StorageBackend for MemoryStorage {
    /// Retrieves the value associated with a key.
    ///
    /// Acquires a read lock and returns a clone of the value if present.
    async fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        let data = self.data.read().await;
        Ok(data.get(key).cloned())
    }

    /// Inserts or updates a key‑value pair.
    ///
    /// Acquires a write lock and inserts the key‑value pair. The key and value
    /// are converted to `Vec<u8>` to own the data.
    async fn put(&self, key: &[u8], value: &[u8]) -> StorageResult<()> {
        let mut data = self.data.write().await;
        data.insert(key.to_vec(), value.to_vec());
        Ok(())
    }

    /// Deletes a key and its associated value.
    ///
    /// Acquires a write lock and removes the key if it exists. No error is
    /// returned if the key is missing.
    async fn delete(&self, key: &[u8]) -> StorageResult<()> {
        let mut data = self.data.write().await;
        data.remove(key);
        Ok(())
    }

    /// Scans for all keys with a given prefix.
    ///
    /// Acquires a read lock and collects all key‑value pairs whose keys start
    /// with the specified prefix. The order is determined by the `BTreeMap`
    /// iteration order (sorted by key).
    async fn scan_prefix(&self, prefix: &[u8]) -> StorageResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let data = self.data.read().await;
        Ok(data
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    /// Deletes all keys with a given prefix.
    ///
    /// Acquires a write lock, collects all keys that start with the prefix,
    /// removes them one by one, and returns the number of deleted entries.
    async fn delete_prefix(&self, prefix: &[u8]) -> StorageResult<usize> {
        let mut data = self.data.write().await;
        let keys: Vec<_> = data
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect();
        let count = keys.len();
        for key in keys {
            data.remove(&key);
        }
        Ok(count)
    }

    /// Flushes pending writes – a no‑op for in‑memory storage.
    async fn flush(&self) -> StorageResult<()> {
        // No-op for memory storage
        Ok(())
    }
}

impl Default for MemoryStorage {
    fn default() -> Self {
        Self::new()
    }
}
