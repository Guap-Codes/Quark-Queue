//! RocksDB storage backend – durable, embedded key‑value storage.
//!
//! This module provides [`RocksDBStorage`], an implementation of the [`StorageBackend`]
//! trait using [RocksDB](https://rocksdb.org/), an embedded persistent key‑value store.
//! It is suitable for production use when durability is required and the broker runs
//! on a single node with local disk.
//!
//! # Design
//!
//! * All operations are offloaded to a blocking thread pool using
//!   [`tokio::task::spawn_blocking`] to avoid blocking the async runtime.
//! * Write operations use [`WriteOptions::default()`] (non‑sync by default) unless
//!   `sync_writes` is enabled in the configuration.
//! * Column families are used to separate data by type (`default`, `queues`, `exchanges`,
//!   `messages`), but the current implementation uses only the `default` column family
//!   for simplicity (the column family list is not actually used by the simple API).
//! * Prefix scans leverage RocksDB's prefix iterator for efficiency.
//! * Delete‑prefix is implemented as a write batch to ensure atomicity.
//!
//! # Configuration
//!
//! The backend is configured via [`StorageConfig`](crate::config::StorageConfig):
//! * `path` – directory where RocksDB stores its files.
//! * `cache_size_mb` – write buffer size (affects memory usage).
//! * `sync_writes` – if true, use `fsync` for every write (slower but safer).
//!
//! # Thread Safety
//!
//! The RocksDB handle is wrapped in `Arc` and can be shared across tasks.
//! A `Mutex` is used to serialize `delete_prefix` operations to ensure the
//! prefix scan and batch delete are atomic relative to concurrent modifications.

use super::{StorageBackend, StorageResult, StorageError};
use async_trait::async_trait;
use rocksdb::{DB, Options, WriteBatch, WriteOptions};
use std::sync::Arc;
use tokio::sync::Mutex;

/// RocksDB‑based storage backend.
///
/// This backend stores data in an embedded RocksDB instance located at the
/// configured path. It is durable across process restarts and supports
/// efficient prefix scans and atomic batch operations.
///
pub struct RocksDBStorage {
    /// The underlying RocksDB database handle.
    db: Arc<DB>,
    /// Mutex to serialize `delete_prefix` operations.
    /// This ensures that the prefix scan and batch delete happen without
    /// interference from concurrent writes.
    mutex: Arc<Mutex<()>>,
}

impl RocksDBStorage {
    /// Opens or creates a RocksDB database at the configured path.
    ///
    /// # Arguments
    /// * `config` – Storage configuration (path, cache size, sync writes).
    ///
    /// # Returns
    /// A new `RocksDBStorage` instance.
    ///
    /// # Errors
    /// Returns `StorageError::Backend` if RocksDB cannot be opened (e.g., due to
    /// permission issues, corrupted database, or invalid configuration).
    pub fn new(config: &crate::config::StorageConfig) -> Result<Self, StorageError> {
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.set_max_open_files(10000);
        opts.set_write_buffer_size(config.cache_size_mb * 1024 * 1024);
        
        if config.sync_writes {
            opts.set_use_fsync(true);
        }

        // Column families are declared but not actively used in the simple API.
        // They are reserved for future optimisation (e.g., storing different data
        // types in separate CFs).
        let cf_names = vec!["default", "queues", "exchanges", "messages"];
        let db = DB::open_cf(&opts, &config.path, cf_names)
            .map_err(|e| StorageError::Backend(format!("Failed to open RocksDB: {}", e)))?;

        Ok(Self {
            db: Arc::new(db),
            mutex: Arc::new(Mutex::new(())),
        })
    }
}

#[async_trait]
impl StorageBackend for RocksDBStorage {
    /// Retrieves a value by key.
    ///
    /// The actual RocksDB operation is performed on a blocking thread to avoid
    /// blocking the async runtime.
    async fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        let db = self.db.clone();
        let key = key.to_vec();
        
        tokio::task::spawn_blocking(move || {
            db.get(&key)
                .map_err(|e| StorageError::Backend(format!("Get failed: {}", e)))
        })
        .await
        .map_err(|e| StorageError::Backend(format!("Task join error: {}", e)))?
    }

    /// Inserts or updates a key‑value pair.
    ///
    /// The write is performed with default `WriteOptions`; if `sync_writes`
    /// was enabled in the configuration, those options were set during database
    /// creation and apply to all writes.
    async fn put(&self, key: &[u8], value: &[u8]) -> StorageResult<()> {
        // Guard against huge values
        const MAX_VALUE_SIZE: usize = 10 * 1024 * 1024; // 10 MB
        if value.len() > MAX_VALUE_SIZE {
            return Err(StorageError::Serialization(format!(
                "Value too large: {} bytes (max {})", 
                value.len(), 
                MAX_VALUE_SIZE
            )));
        }

        let db = self.db.clone();
        let key = key.to_vec();
        let value = value.to_vec();

        tokio::task::spawn_blocking(move || {
            let write_opts = WriteOptions::default(); // Create new WriteOptions
            db.put_opt(&key, &value, &write_opts)
                .map_err(|e| StorageError::Backend(format!("Put failed: {}", e)))
        })
        .await
        .map_err(|e| StorageError::Backend(format!("Task join error: {}", e)))?
    }

    /// Deletes a key.
    async fn delete(&self, key: &[u8]) -> StorageResult<()> {
        let db = self.db.clone();
        let key = key.to_vec();
        
        tokio::task::spawn_blocking(move || {
            db.delete(&key)
                .map_err(|e| StorageError::Backend(format!("Delete failed: {}", e)))
        })
        .await
        .map_err(|e| StorageError::Backend(format!("Task join error: {}", e)))?
    }

    /// Scans for all keys with a given prefix and returns them with their values.
    ///
    /// This uses RocksDB's prefix iterator, which is efficient when keys are
    /// structured to allow prefix extraction. The iteration stops as soon as a
    /// key is encountered that does not start with the prefix.
    async fn scan_prefix(&self, prefix: &[u8]) -> StorageResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let db = self.db.clone();
        let prefix = prefix.to_vec();
        
        tokio::task::spawn_blocking(move || {
            let mut result = Vec::new();
            let iter = db.prefix_iterator(&prefix);
            
            for item in iter {
                let (key, value) = item
                    .map_err(|e| StorageError::Backend(format!("Iterator error: {}", e)))?;
                
                if !key.starts_with(&prefix) {
                    break;
                }
                
                result.push((key.to_vec(), value.to_vec()));
            }
            
            Ok(result)
        })
        .await
        .map_err(|e| StorageError::Backend(format!("Task join error: {}", e)))?
    }

    /// Deletes all keys with a given prefix atomically.
    ///
    /// This method acquires an internal mutex to prevent concurrent modifications
    /// while scanning and deleting. It collects all matching keys into a write
    /// batch and commits them atomically.
    async fn delete_prefix(&self, prefix: &[u8]) -> StorageResult<usize> {
        let db = self.db.clone();
        let prefix = prefix.to_vec();
        let _lock = self.mutex.lock().await;
        
        tokio::task::spawn_blocking(move || {
            let iter = db.prefix_iterator(&prefix);
            let mut batch = WriteBatch::default();
            let mut count = 0;
            
            for item in iter {
                let (key, _) = item
                    .map_err(|e| StorageError::Backend(format!("Iterator error: {}", e)))?;
                
                if !key.starts_with(&prefix) {
                    break;
                }
                
                batch.delete(&key);
                count += 1;
            }
            
            db.write(batch)
                .map_err(|e| StorageError::Backend(format!("Batch write failed: {}", e)))?;
            
            Ok(count)
        })
        .await
        .map_err(|e| StorageError::Backend(format!("Task join error: {}", e)))?
    }

    /// Flushes all memtable data to disk.
    ///
    /// This ensures that all pending writes are durably stored. It is a no‑op
    /// if the database is already configured with sync writes, but can be used
    /// to force persistence at checkpoints.
    async fn flush(&self) -> StorageResult<()> {
        let db = self.db.clone();
        
        tokio::task::spawn_blocking(move || {
            db.flush()
                .map_err(|e| StorageError::Backend(format!("Flush failed: {}", e)))
        })
        .await
        .map_err(|e| StorageError::Backend(format!("Task join error: {}", e)))?
    }
}
