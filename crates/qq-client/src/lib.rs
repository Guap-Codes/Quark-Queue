//! # Quark-Queue Client
//! 
//! High-performance async AMQP 1.0 client SDK for Rust.
//! 
//! ## Features
//! 
//! - **Async-first**: Built on Tokio for high concurrency
//! - **Connection pooling**: Reuse connections efficiently
//! - **Flow control**: Credit-based backpressure
//! - **Automatic recovery**: Handles transient failures
//! - **Metrics**: Built-in telemetry with `metrics` crate
//! 
//! ## Example
//! 
//! ```no_run
//! use qq_client::{Connection, Session};
//! 
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let mut conn = Connection::open("my-app", "amqp://localhost:5672").await?;
//!     let mut session = Session::begin(&mut conn).await?;
//!     
//!     let mut sender = session.create_sender("orders").await?;
//!     sender.send("Hello, Quark!").await?;
//!     
//!     Ok(())
//! }
//! ```

#![warn(missing_docs)]

pub mod connection;
pub mod session;
pub mod sender;
pub mod receiver;
pub mod pool;
pub mod metrics;
mod error;

// Re-export key types
pub use connection::Connection;
pub use session::Session;
pub use sender::Sender;
pub use receiver::Receiver;
pub use pool::{ConnectionPool, PoolConfig};
pub use error::ClientError;

pub type Result<T> = std::result::Result<T, ClientError>;

// Export important types from dependencies
pub use qq_types::{Message, AmqpValue};
