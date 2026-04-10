//! Direct exchange - routes messages to queues with exact routing key match.
//!
//! A direct exchange delivers messages to queues based on a message routing key.
//! The binding between a queue and the exchange uses a routing key that must
//! match exactly with the routing key of the message. This is the simplest
//! routing strategy and is suitable for point-to-point communication where
//! each message should go to a specific queue.
//!
//! # Example
//! ```
//! use qq_broker::exchange::{DirectExchange, Exchange};
//! use qq_types::{String, Map};
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let exchange = DirectExchange::new("my-direct", true, false);
//! let queue_name = String::from("my-queue".to_string());
//! let routing_key = String::from("order.created".to_string());
//!
//! // Bind a queue with a routing key
//! exchange.bind(queue_name.clone(), routing_key.clone(), None).await?;
//!
//! // Route a message – only queues bound with the exact routing key receive it
//! let matched_queues = exchange.route("order.created", None).await?;
//! assert_eq!(matched_queues, vec![queue_name.0]);
//! # Ok(())
//! # }
//! ```

use super::Exchange;
use crate::Result;
use qq_types::*;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

/// A direct exchange that routes messages to queues based on an exact routing key match.
///
/// Each binding associates a queue with a specific routing key. When a message arrives,
/// its routing key is looked up in the internal map; all queues bound to that exact key
/// receive the message. If no binding matches, the message is discarded.
///
/// This exchange is thread-safe and can be shared across multiple tasks.
pub struct DirectExchange {
    /// The name of the exchange (as an AMQP String).
    name: String,
    /// Map from routing key (as a standard Rust String) to list of queue names.
    /// The queue names are stored as AMQP Strings to maintain type safety.
    bindings: Arc<RwLock<HashMap<std::string::String, Vec<String>>>>, 
    /// Whether the exchange survives a broker restart.
    durable: bool,
    /// Whether the exchange is automatically deleted when no queues are bound.
    auto_delete: bool,
}

impl DirectExchange {
    /// Creates a new direct exchange and returns it wrapped in an `Arc`.
    ///
    /// # Arguments
    /// * `name` - The name of the exchange.
    /// * `durable` - If `true`, the exchange will survive broker restarts.
    /// * `auto_delete` - If `true`, the exchange is automatically deleted when
    ///   the last queue is unbound.
    ///
    /// # Returns
    /// A thread-safe reference-counted pointer to the new exchange.
    pub fn new(name: &str, durable: bool, auto_delete: bool) -> Arc<Self> {
        Arc::new(Self {
            name: String(name.to_string()),
            bindings: Arc::new(RwLock::new(HashMap::new())),
            durable,
            auto_delete,
        })
    }
}

#[async_trait]
impl Exchange for DirectExchange {
    /// Routes a message by looking up the exact `routing_key` in the bindings map.
    ///
    /// The `_headers` parameter is ignored by direct exchanges.
    ///
    /// # Returns
    /// A list of queue names that are bound to the given routing key.
    async fn route(&self, routing_key: &str, _headers: Option<&Map>) -> Result<Vec<String>> {
        let bindings = self.bindings.read().await;
        Ok(bindings.get(routing_key).cloned().unwrap_or_default())
    }

    /// Binds a queue to this exchange with a specific routing key.
    ///
    /// If the routing key already has bindings, the queue is appended to the list.
    /// Duplicate bindings are not prevented; the same queue may appear multiple times
    /// for the same routing key (though that is usually not useful).
    ///
    /// # Arguments
    /// * `queue_name` - The name of the queue to bind.
    /// * `routing_key` - The exact routing key for which this queue should receive messages.
    /// * `_arguments` - Optional binding arguments (ignored by direct exchanges).
    async fn bind(&self, queue_name: String, routing_key: String, _arguments: Option<Map>) -> Result<()> {
        let mut bindings = self.bindings.write().await;
        bindings.entry(routing_key.to_string()).or_insert_with(Vec::new).push(queue_name);
        Ok(())
    }

    /// Unbinds a queue from this exchange for the given routing key.
    ///
    /// If the queue is the last one for that routing key, the entire entry is removed.
    ///
    /// # Arguments
    /// * `queue_name` - The name of the queue to unbind.
    /// * `routing_key` - The routing key from which the queue should be unbound.
    async fn unbind(&self, queue_name: &str, routing_key: &str) -> Result<()> {
        let mut bindings = self.bindings.write().await;
        if let Some(queues) = bindings.get_mut(routing_key) {
            queues.retain(|q| q.0 != queue_name);
            if queues.is_empty() {
                bindings.remove(routing_key);
            }
        }
        Ok(())
    }

    /// Returns the name of the exchange.
    fn name(&self) -> &str {
        &self.name
    }

    /// Returns the type of this exchange (always `ExchangeType::Direct`).
    fn exchange_type(&self) -> super::ExchangeType {
        super::ExchangeType::Direct
    }

    /// Returns a JSON snapshot of the exchange's current state.
    ///
    /// The returned JSON includes the exchange name, type, durability,
    /// auto-delete flag, and the current bindings map. The bindings are
    /// obtained by blocking the current thread (for simplicity in a synchronous
    /// context). In an async context, consider using a different approach.
    async fn state(&self) -> serde_json::Value {
        let bindings = self.bindings.read().await;
        serde_json::json!({
            "name": self.name,
            "type": "direct",
            "durable": self.durable,
            "auto_delete": self.auto_delete,
            "bindings": bindings.clone(), 
        })
    }
}
