//! Topic exchange - routes messages using pattern matching on routing keys.
//!
//! A topic exchange routes messages to queues based on wildcard matches between
//! the routing key of the message and the binding pattern specified when the queue
//! was bound. This is useful for implementing publish‑subscribe patterns where
//! consumers can express interest in a subset of messages based on categories or topics.
//!
//! The routing key is a dot‑separated list of words (e.g., `"stock.usd.update"`).
//! Patterns may contain two special wildcard characters:
//! * `*` (star) matches exactly one word.
//! * `#` (hash) matches zero or more words.
//!
//! # Examples
//! ```
//! use qq_broker::exchange::{TopicExchange, Exchange};
//! use qq_types::String;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let exchange = TopicExchange::new("stock-ticker", true, false);
//! let queue_eur = String::from("eur-queue".to_string());
//! let queue_usd = String::from("usd-queue".to_string());
//!
//! // Bind with patterns
//! exchange.bind(queue_eur.clone(), "stock.eur.*".to_string(), None).await?;
//! exchange.bind(queue_usd.clone(), "stock.usd.*".to_string(), None).await?;
//!
//! // A message with routing key "stock.eur.update" goes to the EUR queue
//! let matched_eur = exchange.route("stock.eur.update", None).await?;
//! assert_eq!(matched_eur, vec![queue_eur]);
//!
//! // A message with routing key "stock.usd.update" goes to the USD queue
//! let matched_usd = exchange.route("stock.usd.update", None).await?;
//! assert_eq!(matched_usd, vec![queue_usd]);
//!
//! // A message with routing key "stock.eur.create" also goes to EUR queue
//! let matched_eur2 = exchange.route("stock.eur.create", None).await?;
//! assert_eq!(matched_eur2, vec![queue_eur]);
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


/// A topic exchange that routes messages by pattern‑matching the routing key.
///
/// Bindings are stored as a map from a binding pattern (as a standard Rust string)
/// to a list of queue names. When a message is routed, its routing key is compared
/// against each pattern using AMQP wildcard rules. All queues whose pattern matches
/// receive the message.
///
/// The exchange is thread‑safe and can be shared across tasks.
pub struct TopicExchange {
    /// Name of the exchange (as an AMQP String).
    name: String,
    /// Map from binding pattern (standard string) to list of queue names (AMQP Strings).
    bindings: Arc<RwLock<HashMap<std::string::String, Vec<String>>>>,
    /// Whether the exchange survives a broker restart.
    durable: bool,
    /// Whether the exchange is automatically deleted when the last queue is unbound.
    auto_delete: bool,
}

impl TopicExchange {
    /// Creates a new topic exchange and returns it wrapped in an `Arc`.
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
            bindings: Arc::new(RwLock::new(HashMap::new())),
            durable,
            auto_delete,
        })
    }

    /// Determines whether a routing key matches a binding pattern.
    ///
    /// Implements AMQP 0-9-1 topic matching rules:
    /// - `*` (asterisk) matches exactly one word in the routing key.
    /// - `#` (hash) matches zero or more words (like a wildcard that spans multiple segments).
    ///
    /// The routing key and pattern are split on dot (`.`) and matched recursively.
    ///
    /// # Arguments
    /// * `pattern` - The binding pattern (may contain `*` and `#`).
    /// * `routing_key` - The message's routing key.
    ///
    /// # Returns
    /// `true` if the key matches the pattern according to AMQP rules.
    fn match_pattern(pattern: &str, routing_key: &str) -> bool {
        let pattern_parts: Vec<&str> = if pattern.is_empty() {
            Vec::new()
        } else {
            pattern.split('.').collect()
        };
        let key_parts: Vec<&str> = if routing_key.is_empty() {
            Vec::new()
        } else {
            routing_key.split('.').collect()
        };
        Self::match_parts(&pattern_parts, &key_parts)
    }

    /// Recursively matches pattern segments against key segments.
    fn match_parts(pattern: &[&str], key: &[&str]) -> bool {
        match (pattern, key) {
            // Both empty: exact match.
            ([], []) => true,
            // Pattern empty but key not empty: only possible if last pattern was #,
            // but that case would have been handled by the # branches. So no match.
            ([], _) => false,
            // Pattern has at least one segment.
            (p, k) => match p[0] {
                "#" => {
                    // '#' matches zero or more words.
                    // Try matching zero words: skip the '#' and compare remaining pattern with full key.
                    if Self::match_parts(&p[1..], k) {
                        return true;
                    }
                    // Try matching one or more words: consume one word from key and try again
                    // with the same pattern (because '#' can still match more).
                    if !k.is_empty() && Self::match_parts(p, &k[1..]) {
                        return true;
                    }
                    false
                }
                "*" => {
                    // '*' matches exactly one word.
                    !k.is_empty() && Self::match_parts(&p[1..], &k[1..])
                }
                word => {
                    // Exact word match required.
                    !k.is_empty() && word == k[0] && Self::match_parts(&p[1..], &k[1..])
                }
            },
        }
    }
}

#[async_trait]
impl Exchange for TopicExchange {
    /// Routes a message by matching its routing key against all binding patterns.
    ///
    /// The `_headers` parameter is ignored by topic exchanges.
    ///
    /// # Returns
    /// A list of queue names for which the binding pattern matches the routing key.
    async fn route(&self, routing_key: &str, _headers: Option<&Map>) -> Result<Vec<String>> {
        let bindings = self.bindings.read().await;
        let mut matching_queues = Vec::new();

        for (pattern, queues) in bindings.iter() {
            if Self::match_pattern(pattern.as_str(), routing_key) {
                matching_queues.extend_from_slice(queues);
            }
        }

        Ok(matching_queues)
    }

    /// Binds a queue to this exchange with a pattern.
    ///
    /// The `_arguments` parameter is ignored. The queue is added to the list for the
    /// given binding pattern. If the pattern already exists, the queue is appended.
    ///
    /// # Arguments
    /// * `queue_name` - The name of the queue to bind.
    /// * `routing_key` - The binding pattern (may include `*` and `#`).
    /// * `_arguments` - Ignored.
    async fn bind(&self, queue_name: String, routing_key: String, _arguments: Option<Map>) -> Result<()> {
        let mut bindings = self.bindings.write().await;
        bindings.entry(routing_key.to_string()).or_insert_with(Vec::new).push(queue_name);
        Ok(())
    }


    /// Unbinds a queue from this exchange for a specific pattern.
    ///
    /// If the queue is the last one for that pattern, the entire entry is removed.
    ///
    /// # Arguments
    /// * `queue_name` - The name of the queue to unbind.
    /// * `routing_key` - The binding pattern from which to remove the queue.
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

    /// Returns the type of this exchange (always `ExchangeType::Topic`).
    fn exchange_type(&self) -> super::ExchangeType {
        super::ExchangeType::Topic
    }

    /// Returns a JSON snapshot of the exchange's current state.
    ///
    /// The returned JSON includes the exchange name, type, durability,
    /// auto‑delete flag, and a copy of the current binding map.
    /// Note that `blocking_read()` is used here; in an async context you may wish
    /// to avoid blocking in a synchronous method.
    async fn state(&self) -> serde_json::Value {
        let bindings = self.bindings.read().await;
        serde_json::json!({
            "name": self.name,
            "type": "topic",
            "durable": self.durable,
            "auto_delete": self.auto_delete,
            "bindings": bindings.clone(),
        })
    }

}


