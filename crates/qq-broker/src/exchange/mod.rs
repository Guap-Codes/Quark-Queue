//! Exchange engine abstractions for message routing.
//!
//! This module defines the core `Exchange` trait and the four standard AMQP
//! exchange types:
//!
//! * **Direct** – routes messages to queues with an exact routing key match.
//! * **Topic** – routes messages using pattern matching on routing keys (supports `*` and `#`).
//! * **Fanout** – broadcasts every message to all bound queues (ignores routing key).
//! * **Headers** – routes messages based on header key‑value pairs (ignores routing key).
//!
//! Each exchange type is implemented in its own submodule and re‑exported here.
//! All exchanges are thread‑safe and can be shared across tasks via `Arc<dyn Exchange>`.

pub mod direct;
pub mod topic;
pub mod fanout;
pub mod headers;

use async_trait::async_trait;
use crate::Result;
use qq_types::*;
use std::sync::Arc;

// Re-export the concrete exchange implementations for convenience.
pub use direct::DirectExchange;
pub use topic::TopicExchange;
pub use fanout::FanoutExchange;
pub use headers::HeadersExchange;

/// The type of an exchange, as defined by the AMQP specification.
///
/// Each variant corresponds to a different routing strategy:
/// * `Direct` – exact match on routing key.
/// * `Topic` – pattern match on routing key (wildcards `*` and `#`).
/// * `Fanout` – broadcast to all bound queues.
/// * `Headers` – match on header fields (ignores routing key).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExchangeType {
    /// Direct exchange – routes messages with exact routing key match.
    Direct,
    /// Topic exchange – routes messages using pattern matching (supports `*` and `#`).
    Topic,
    /// Fanout exchange – broadcasts messages to all bound queues.
    Fanout,
    /// Headers exchange – routes messages based on header key‑value pairs.
    Headers,
}

/// The core trait that all exchange implementations must satisfy.
///
/// An exchange is responsible for accepting messages from producers and
/// delivering them to one or more queues according to its routing rules.
/// Each exchange maintains a set of bindings that associate queues with
/// routing criteria (keys, patterns, or header constraints).
///
/// All methods are asynchronous and must be `Send + Sync` so that the
/// exchange can be shared safely across concurrent tasks.
#[async_trait]
pub trait Exchange: Send + Sync {
    /// Route a message to the queues whose bindings match the given routing key
    /// and optional headers.
    ///
    /// # Arguments
    /// * `routing_key` – The routing key from the message.
    /// * `headers` – Optional headers from the message (used only by headers exchanges).
    ///
    /// # Returns
    /// A list of queue names (as AMQP `String`s) that should receive the message.
    /// The list may be empty if no bindings match.
    async fn route(&self, routing_key: &str, headers: Option<&Map>) -> Result<Vec<String>>;

    /// Bind a queue to this exchange using the specified routing key and optional arguments.
    ///
    /// After a successful bind, messages that match the routing criteria will be
    /// delivered to the given queue.
    ///
    /// # Arguments
    /// * `queue_name` – The name of the queue to bind.
    /// * `routing_key` – The routing key or pattern for the binding.
    /// * `arguments` – Implementation‑specific arguments (e.g., header match rules for headers exchanges).
    async fn bind(&self, queue_name: String, routing_key: String, arguments: Option<Map>) -> Result<()>;

    /// Remove a binding between this exchange and a queue.
    ///
    /// After unbinding, the queue will no longer receive messages that match
    /// the given routing key.
    ///
    /// # Arguments
    /// * `queue_name` – The name of the queue to unbind.
    /// * `routing_key` – The routing key or pattern that was used in the binding.
    async fn unbind(&self, queue_name: &str, routing_key: &str) -> Result<()>;

    /// Return the name of this exchange.
    fn name(&self) -> &str;

    /// Return the type of this exchange (one of the `ExchangeType` variants).
    fn exchange_type(&self) -> ExchangeType;

    /// Return a JSON representation of the exchange's current state.
    ///
    /// This is used for persistence and management APIs. The exact structure
    /// depends on the exchange implementation, but it typically includes the
    /// name, type, durability flags, and current bindings.
    async fn state(&self) -> serde_json::Value;
}

/// Type alias for exchange references
/// A thread‑safe reference to a trait object implementing `Exchange`.
///
/// This alias is used throughout the broker to store and share exchanges.
pub type ExchangeRef = Arc<dyn Exchange + 'static>;
