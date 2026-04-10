//! Headers exchange - routes messages based on header key‑value pairs.
//!
//! A headers exchange ignores the routing key and instead uses message headers
//! (from the `application_properties` or `message_annotations`) to route messages.
//! Each binding specifies a set of header constraints; a message is delivered to a
//! queue **only if** all the headers listed in the binding are present in the message
//! **and** their values match exactly.
//!
//! This implementation uses the **AND** semantics (i.e., `x-match = all` in AMQP
//! terminology). There is no support for `x-match = any` at this time.
//!
//! # Example
//! ```
//! use qq_broker::exchange::{HeadersExchange, Exchange};
//! use qq_types::{AmqpValue, Map, String};
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let exchange = HeadersExchange::new("image-processor", true, false);
//! let queue = String::from("thumbnails".to_string());
//!
//! // Bind the queue with header constraints: format = jpeg, size > 1024
//! let mut rules = Map::default();
//! rules.insert(AmqpValue::string("format"), AmqpValue::string("jpeg"));
//! rules.insert(AmqpValue::string("min_size"), AmqpValue::Uint(1024u32.into()));
//!
//! exchange.bind(queue.clone(), "".to_string(), Some(rules)).await?;
//!
//! // A message with matching headers will be routed to "thumbnails"
//! let mut headers = Map::default();
//! headers.insert(AmqpValue::string("format"), AmqpValue::string("jpeg"));
//! headers.insert(AmqpValue::string("min_size"), AmqpValue::Uint(2048u32.into()));
//!
//! let matched = exchange.route("any-routing-key", Some(&headers)).await?;
//! assert_eq!(matched, vec![queue]);
//! # Ok(())
//! # }
//! ```

use super::Exchange;
use crate::Result;
use qq_types::*;
use async_trait::async_trait;
use tokio::sync::RwLock;
use std::collections::HashMap;
use std::sync::Arc;
use serde_json::json;

/// A headers exchange that routes messages by matching header fields.
///
/// Bindings to this exchange include a set of header key‑value pairs (the match rules).
/// When a message arrives, its headers are compared against each binding's rules.
/// If **all** keys in the binding are present in the message headers **and** have the
/// same values, the message is delivered to the associated queue.
///
/// The exchange is thread‑safe and can be shared across tasks.
pub struct HeadersExchange {
    /// Name of the exchange (as an AMQP String).
    name: String,
    /// List of bindings, each containing a queue name and a set of header match rules.
    bindings: Arc<RwLock<Vec<Binding>>>,
    /// Whether the exchange survives a broker restart.
    durable: bool,
    /// Whether the exchange is automatically deleted when the last queue is unbound.
    auto_delete: bool,
}

/// A binding between a queue and a set of header matching rules.
struct Binding {
    /// Name of the bound queue (as an AMQP String).
    queue_name: String,
    /// Map of header key‑value pairs that must all match for the binding to apply.
    match_rules: Map, 
}

impl HeadersExchange {
    /// Creates a new headers exchange and returns it wrapped in an `Arc`.
    ///
    /// # Arguments
    /// * `name` - The name of the exchange.
    /// * `durable` - If `true`, the exchange survives broker restarts.
    /// * `auto_delete` - If `true`, the exchange is deleted when the last queue is unbound.
    ///
    /// # Returns
    /// A thread‑safe reference‑counted pointer to the new exchange.
    pub fn new(name: &str, durable: bool, auto_delete: bool) -> Arc<Self> {
        Arc::new(Self {
            name: qq_types::String(name.to_string()),
            bindings: Arc::new(RwLock::new(Vec::new())),
            durable,
            auto_delete,
        })
    }

    /// Checks whether a given set of message headers matches a binding's rules.
    ///
    /// For every (key, expected_value) pair in `rules`, the function verifies that
    /// `message_headers` contains the same key and that the values are equal.
    /// If any key is missing or the values differ, the match fails.
    ///
    /// # Arguments
    /// * `message_headers` - The headers from the incoming message.
    /// * `rules` - The binding's match rules.
    ///
    /// # Returns
    /// `true` if all rules are satisfied, `false` otherwise.
    fn headers_match(message_headers: &Map, rules: &Map) -> bool {
        for (key, expected_value) in rules.0.iter() {
            if let Some(actual_value) = message_headers.0.get(key) {
                if actual_value != expected_value {
                    return false;
                }
            } else {
                return false; // Required header missing
            }
        }
        true
    }
}

#[async_trait]
impl Exchange for HeadersExchange {
    /// Routes a message by matching its headers against all bindings.
    ///
    /// The `_routing_key` is ignored. If `headers` is `None`, an empty list is returned.
    ///
    /// # Returns
    /// A list of queue names for which all header rules are satisfied.
    async fn route(&self, _routing_key: &str, headers: Option<&Map>) -> Result<Vec<String>> {
        let bindings = self.bindings.read().await;
        let mut matching_queues = Vec::new();

        if let Some(message_headers) = headers {
            for binding in bindings.iter() {
                if Self::headers_match(message_headers, &binding.match_rules) {
                    matching_queues.push(binding.queue_name.clone());
                }
            }
        }

        Ok(matching_queues)
    }

    /// Binds a queue to this exchange with header matching rules.
    ///
    /// The `_routing_key` is ignored. The `arguments` map **must** contain the header
    /// matching rules. If `arguments` is `None`, an error is returned.
    ///
    /// # Arguments
    /// * `queue_name` - The name of the queue to bind.
    /// * `_routing_key` - Ignored (use an empty string).
    /// * `arguments` - A map of header key‑value pairs that the binding requires.
    ///
    /// # Errors
    /// Returns `BrokerError::Config` if `arguments` is `None`.
    async fn bind(&self, queue_name: String, _routing_key: String, arguments: Option<Map>) -> Result<()> {
        let rules = arguments.ok_or_else(|| {
            crate::BrokerError::Config("Headers exchange requires arguments".into())
        })?;

        let mut bindings = self.bindings.write().await;
        bindings.push(Binding {
            queue_name,
            match_rules: rules,
        });
        Ok(())
    }

    /// Unbinds a queue from this exchange.
    ///
    /// The `_routing_key` is ignored. All bindings for the given queue are removed.
    /// (Note: if a queue has multiple bindings with different rule sets, all are removed.)
    ///
    /// # Arguments
    /// * `queue_name` - The name of the queue to unbind.
    /// * `_routing_key` - Ignored.
    async fn unbind(&self, queue_name: &str, _routing_key: &str) -> Result<()> {
        let mut bindings = self.bindings.write().await;
        bindings.retain(|b| b.queue_name.0 != queue_name);
        Ok(())
    }

    /// Returns the name of the exchange.
    fn name(&self) -> &str {
        &self.name
    }

    /// Returns the type of this exchange (always `ExchangeType::Headers`).
    fn exchange_type(&self) -> super::ExchangeType {
        super::ExchangeType::Headers
    }

    /// Returns a JSON snapshot of the exchange's current state.
    ///
    /// The returned JSON includes the exchange name, type, durability,
    /// auto‑delete flag, and a list of bindings with their match rules.
    async fn state(&self) -> serde_json::Value {
        let bindings = self.bindings.read().await;
        let bindings_vec: Vec<serde_json::Value> = bindings
            .iter()
            .map(|b| {
                json!({
                    "queue_name": b.queue_name,
                    "match_rules": serde_json::to_value(&b.match_rules).unwrap(),
                })
            })
            .collect();

        json!({
            "name": self.name,
            "type": "headers",
            "durable": self.durable,
            "auto_delete": self.auto_delete,
            "bindings": bindings_vec,
        })
    }
}
