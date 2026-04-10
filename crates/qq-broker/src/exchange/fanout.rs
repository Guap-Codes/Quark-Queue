//! Fanout exchange - broadcasts messages to all bound queues.
//!
//! A fanout exchange ignores the routing key and headers when routing messages.
//! Every message published to a fanout exchange is delivered to **all** queues
//! that are bound to it. This is useful for broadcast scenarios where multiple
//! consumers should receive the same message, such as event notifications or
//! log distribution.
//!
//! # Example
//! ```
//! use qq_broker::exchange::{FanoutExchange, Exchange};
//! use qq_types::String;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let exchange = FanoutExchange::new("logs", true, false);
//! let queue_a = String::from("queue-a".to_string());
//! let queue_b = String::from("queue-b".to_string());
//!
//! // Bind both queues – routing key is irrelevant and ignored
//! exchange.bind(queue_a.clone(), "ignored".to_string(), None).await?;
//! exchange.bind(queue_b.clone(), "anything".to_string(), None).await?;
//!
//! // Route a message with any routing key – both queues receive it
//! let matched_queues = exchange.route("unused", None).await?;
//! assert_eq!(matched_queues.len(), 2);
//! assert!(matched_queues.contains(&queue_a));
//! assert!(matched_queues.contains(&queue_b));
//! # Ok(())
//! # }
//! ```

use super::Exchange;
use crate::Result;
use qq_types::*;
use async_trait::async_trait;
use tokio::sync::RwLock;
use std::collections::HashSet;
use std::sync::Arc;
use std::string::String as StdString;

/// A fanout exchange that broadcasts every message to all bound queues.
///
/// This exchange maintains a simple set of queue names. When a message arrives,
/// regardless of its routing key or headers, it is delivered to every queue in the set.
/// The fanout exchange is ideal for publish‑subscribe patterns where all subscribers
/// should receive a copy of each message.
///
/// The exchange is thread‑safe and can be shared across many tasks.
pub struct FanoutExchange {
    /// The name of the exchange (as an AMQP String).
    name: String,
    /// Set of queue names bound to this exchange, stored as standard Rust strings
    /// for efficient hashing and lookup.
    bindings: Arc<RwLock<HashSet<StdString>>>, 
    /// Whether the exchange survives a broker restart.
    durable: bool,
    /// Whether the exchange is automatically deleted when the last queue is unbound.
    auto_delete: bool,
}

impl FanoutExchange {
    /// Creates a new fanout exchange and returns it wrapped in an `Arc`.
    ///
    /// # Arguments
    /// * `name` - The name of the exchange.
    /// * `durable` - If `true`, the exchange will survive broker restarts.
    /// * `auto_delete` - If `true`, the exchange is automatically deleted when
    ///   the last queue is unbound.
    ///
    /// # Returns
    /// A thread‑safe reference‑counted pointer to the new exchange.
    pub fn new(name: &str, durable: bool, auto_delete: bool) -> Arc<Self> {
        Arc::new(Self {
            name: String(name.to_string()),
            bindings: Arc::new(RwLock::new(HashSet::new())), 
            durable,
            auto_delete,
        })
    }
}

#[async_trait]
impl Exchange for FanoutExchange {
    /// Routes a message to all bound queues.
    ///
    /// Both `_routing_key` and `_headers` are ignored; the message is always
    /// delivered to every queue currently bound to the exchange.
    ///
    /// # Returns
    /// A list of all queue names bound to this exchange.
    async fn route(&self, _routing_key: &str, _headers: Option<&Map>) -> Result<Vec<String>> {
        let bindings = self.bindings.read().await;
        Ok(bindings.iter().cloned().map(|s| String(s)).collect())
    }

    /// Binds a queue to this exchange.
    ///
    /// The `_routing_key` and `_arguments` parameters are ignored – a fanout exchange
    /// does not use them. The queue is added to the internal set of bound queues.
    ///
    /// # Arguments
    /// * `queue_name` - The name of the queue to bind.
    /// * `_routing_key` - Ignored.
    /// * `_arguments` - Ignored.
    async fn bind(&self, queue_name: String, _routing_key: String, _arguments: Option<Map>) -> Result<()> {
        let mut bindings = self.bindings.write().await;
        bindings.insert(queue_name.to_string());
        Ok(())
    }

    /// Unbinds a queue from this exchange.
    ///
    /// The `_routing_key` is ignored. The queue is removed from the internal set.
    /// If this was the last bound queue and `auto_delete` is `true`, the exchange
    /// will be removed automatically (handled by the broker, not here).
    ///
    /// # Arguments
    /// * `queue_name` - The name of the queue to unbind.
    /// * `_routing_key` - Ignored.
    async fn unbind(&self, queue_name: &str, _routing_key: &str) -> Result<()> {
        let mut bindings = self.bindings.write().await;
        bindings.remove(queue_name);
        Ok(())
    }

    /// Returns the name of the exchange.
    fn name(&self) -> &str {
        &self.name
    }

    /// Returns the type of this exchange (always `ExchangeType::Fanout`).
    fn exchange_type(&self) -> super::ExchangeType {
        super::ExchangeType::Fanout
    }

    /// Returns a JSON snapshot of the exchange's current state.
    ///
    /// The returned JSON includes the exchange name, type, durability,
    /// auto‑delete flag, and a list of bound queue names. Note that `blocking_read()`
    /// is used here for simplicity; in an async context you may wish to avoid
    /// blocking operations in a synchronous method.
    async fn state(&self) -> serde_json::Value {
        let bindings = self.bindings.read().await;
        serde_json::json!({
            "name": self.name,
            "type": "fanout",
            "durable": self.durable,
            "auto_delete": self.auto_delete,
            "bindings": bindings.iter().collect::<Vec<_>>(), // collect into a Vec for JSON
        })
    }  
}
