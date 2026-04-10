//! Storage backend abstractions for persistent message storage.
//!
//! This module defines the [`StorageBackend`] trait and provides several concrete
//! implementations:
//!
//! * [`memory::MemoryStorage`] – in‑memory store for testing and ephemeral use.
//! * [`rocksdb_impl::RocksDBStorage`] – durable storage using RocksDB.
//!
//! The module also defines common error types ([`StorageError`]) and a result alias
//! ([`StorageResult`]) used throughout the storage layer.

pub mod backend;
pub mod rocksdb_impl;
pub mod memory;

pub use backend::StorageBackend;
pub use memory::MemoryStorage;


/// Storage‑specific result type.
///
/// This is a convenient alias for `std::result::Result<T, StorageError>` used by
/// all storage backend operations.
pub type StorageResult<T> = std::result::Result<T, StorageError>;

/// Storage errors
#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    /// An I/O error occurred (e.g., file not found, permission denied).
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    
    /// A serialization or deserialization error (e.g., when converting data to/from bytes).
    #[error("Serialization error: {0}")]
    Serialization(String),
    
    /// The requested key was not found in the storage.
    #[error("Key not found")]
    NotFound,

    /// An error specific to the underlying storage backend (e.g., RocksDB corruption).
    #[error("Backend error: {0}")]
    Backend(String),
}
