//! Quark-Queue Broker Library
//!
//! This crate provides the core implementation of the Quark-Queue message broker.
//! It includes the main broker runtime, exchange and queue abstractions, storage backends,
//! network servers (TCP and WebSocket), a management API, and clustering support.
//!
//! # Organization
//!
//! The library is organized into several modules:
//!
//! * `broker` – Core broker state machine and routing engine.
//! * `config` – Configuration structures for the broker and its components.
//! * `server` – Network servers for AMQP (TCP) and AMQP-over-WebSocket.
//! * `queue` – Queue implementations (in-memory and persistent).
//! * `exchange` – Exchange implementations (direct, topic, fanout, headers).
//! * `storage` – Storage backend trait and implementations (memory, RocksDB, etc.).
//! * `management` – HTTP management API and Prometheus metrics.
//! * `cluster` – Clustering and node membership (SWIM‑based gossip).
//!
//! # Re-exports
//!
//! For convenience, key types from `qq-types` and `qq-protocol` are re-exported
//! at the crate root. The main broker types are also re-exported.
//!
//! # Example
//!
//! ```no_run
//! use qq_broker::{Broker, BrokerConfig};
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let config = BrokerConfig::default_config();
//! let broker = Broker::new(config).await?;
//! broker.run().await?;
//! # Ok(())
//! # }
//! ```
//!
//! This is the main library entry point. The actual broker daemon
//! binary is in `src/bin/qqd.rs`.

#![warn(missing_docs)]

pub mod broker;
pub mod config;
pub mod server;
pub mod queue;
pub mod exchange;
pub mod storage;
pub mod management;
pub mod cluster;

// Re-export core broker types
pub use broker::{Broker, BrokerState, BrokerError};
pub use config::BrokerConfig;

/// Re-export of all public types from `qq-types`.
///
/// This includes AMQP primitive types (`Ubyte`, `Uint`, `String`, etc.),
/// message structures, described types, and the `AmqpValue` enum.
pub use qq_types::*;

/// Re-export of all public types from `qq-protocol`.
///
/// This includes the AMQP frame layer, protocol errors, and transport abstractions.
pub use qq_protocol::*;

/// Broker‑specific result type.
///
/// This is a convenient alias for `std::result::Result<T, BrokerError>` used
/// throughout the broker implementation.
pub type Result<T> = std::result::Result<T, BrokerError>;
