//! HTTP management API server.
//!
//! This module provides a RESTful API for managing and monitoring the broker.
//! The API runs as an independent HTTP server alongside the main AMQP server.
//! It allows administrators to:
//!
//! * Check broker health (`/health`)
//! * Retrieve broker statistics (`/stats`)
//! * List, inspect, and delete exchanges and queues
//! * Purge queues
//! * List and manage bindings
//! * Expose Prometheus metrics (if enabled)
//!
//! # Architecture
//!
//! The management server is built with [Axum](https://docs.rs/axum). It holds a
//! shared state containing a `OnceCell<Arc<Broker>>`. The broker is typically
//! set after the server is created (by calling `set_broker`), because the broker
//! itself may not be fully initialized when the management server is constructed.
//!
//! Two helper macros simplify handler implementation:
//! * `with_broker!` – for handlers that need read‑only access and return a
//!   `(StatusCode, Json<Value>)` tuple.
//! * `with_broker_result!` – for handlers that may return a `Result`; it unwraps
//!   the result and converts errors into JSON error responses.
//!
//! # Endpoints
//!
//! | Method | Path                           | Description                         |
//! |--------|--------------------------------|-------------------------------------|
//! | GET    | `/health`                      | Health check (always returns 200 OK) |
//! | GET    | `/stats`                       | Broker statistics                   |
//! | GET    | `/exchanges`                   | List all exchanges                  |
//! | GET    | `/exchanges/{name}`            | Get details of a specific exchange  |
//! | DELETE | `/exchanges/{name}`            | Delete an exchange                  |
//! | GET    | `/queues`                      | List all queues                     |
//! | GET    | `/queues/{name}`               | Get details of a specific queue     |
//! | DELETE | `/queues/{name}`               | Delete a queue                      |
//! | POST   | `/queues/{name}/purge`         | Purge all messages from a queue     |
//! | GET    | `/bindings`                    | List all bindings                   |
//! | POST   | `/bindings/{exchange}/{queue}` | Bind a queue to an exchange         |
//! | DELETE | `/bindings/{exchange}/{queue}` | Unbind a queue from an exchange     |
//! | GET    | `/metrics` (configurable)      | Prometheus metrics (if enabled)     |
//!
//! # Example
//!
//! ```no_run
//! use qq_broker::{Broker, management::ManagementServer};
//! use std::sync::Arc;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let config = qq_broker::config::ManagementConfig::default();
//! let server = ManagementServer::new(&config).await?;
//!
//! // Later, when the broker is ready:
//! let broker = Arc::new(Broker::new(Default::default()).await?);
//! server.set_broker(broker);
//!
//! // Run the server (this will block)
//! server.run().await?;
//! # Ok(())
//! # }
//! ```

use crate::{Broker, BrokerError};
use crate::exchange::ExchangeType;
use qq_types::{AmqpValue, Map, Boolean, Uint, Int, Ulong, Long, String as AmqpString};
use std::collections::BTreeMap;
use axum::{
    Router, routing::{get, post, delete},
    extract::{Path, State, Query},
    http::StatusCode,
    Json,
    response::IntoResponse,
};
use serde_json::{json, Value};
use std::sync::Arc;
use std::net::SocketAddr;
use tokio::net::TcpListener;
use tokio::sync::{OnceCell, watch};
use tracing::info;

/// Helper macro for handlers that need broker access.
///
/// If the broker is not yet set, it returns `503 SERVICE_UNAVAILABLE`.
/// Otherwise, it clones the `Arc<Broker>` and passes it to the provided
/// asynchronous closure. The closure must return a tuple of
/// `(StatusCode, Json<Value>)`.
///
/// # Example
/// ```
/// async fn list_exchanges(state: State<Arc<ManagementState>>) -> (StatusCode, Json<Value>) {
///     with_broker!(state, |broker: Arc<Broker>| async move {
///         let exchanges = broker.exchanges().iter().map(|e| e.value().state()).collect();
///         (StatusCode::OK, Json(Value::Array(exchanges)))
///     })
/// }
/// ```
macro_rules! with_broker {
    ($state:expr, $handler:expr) => {{
        match $state.broker.get() {
            Some(broker) => {
                let broker = Arc::clone(broker);
                $handler(broker).await
            }
            None => (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error": "Broker not initialized"})),
            ),
        }
    }};
}

/// Helper macro for handlers that need broker access and return a `Result`.
///
/// If the broker is not set, returns `503 SERVICE_UNAVAILABLE`.
/// Otherwise, it calls the handler, which must return a
/// `crate::Result<(StatusCode, Json<Value>)>`. On success, the inner tuple is
/// returned; on error, a `500 INTERNAL_SERVER_ERROR` with the error message
/// is returned.
///
/// # Example
/// ```
/// async fn delete_exchange(
///     Path(name): Path<String>,
///     State(state): State<Arc<ManagementState>>,
/// ) -> (StatusCode, Json<Value>) {
///     with_broker_result!(state, |broker: Arc<Broker>| async move {
///         broker.delete_exchange(&name).await?;
///         Ok::<_, crate::BrokerError>((StatusCode::NO_CONTENT, Json(json!({}))))
///     })
/// }
/// ```
macro_rules! with_broker_result {
    ($state:expr, $handler:expr) => {{
        match $state.broker.get() {
            Some(broker) => {
                let broker = Arc::clone(broker);
                match $handler(broker).await {
                    Ok(result) => result,
                    Err(e) => (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({"error": format!("{}", e)})),
                    ),
                }
            }
            None => (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error": "Broker not initialized"})),
            ),
        }
    }};
}


/// Shared state for the management API.
///
/// Holds an optional reference to the broker. The broker is stored in a
/// `OnceCell` because it may not be available when the server is created.
/// It is set exactly once via `ManagementServer::set_broker`.
struct ManagementState {
    broker: OnceCell<Arc<Broker>>,
}


#[derive(serde::Deserialize)]
struct BindRequest {
    routing_key: String,
    #[serde(default)]
    arguments: Option<serde_json::Value>,
}

/// HTTP management API server.
///
/// This server runs independently and provides RESTful endpoints for
/// broker administration. It must be configured with a bind address and port,
/// and the broker must be supplied via `set_broker` before the server
/// can handle requests that require it.
pub struct ManagementServer {
    config: crate::config::ManagementConfig,
    state: Arc<ManagementState>,
}

impl ManagementServer {
    /// Creates a new management server with the given configuration.
    ///
    /// The broker is not yet set; it must be provided later using
    /// [`set_broker`](ManagementServer::set_broker). This allows the server
    /// to be created early in the startup sequence.
    pub async fn new(config: &crate::config::ManagementConfig) -> crate::Result<Self> {
        Ok(Self {
            config: config.clone(),
            state: Arc::new(ManagementState {
                broker: OnceCell::new(),
            }),
        })
    }

    /// Sets the broker instance that this server will use.
    ///
    /// This method should be called exactly once, after the broker has been
    /// fully initialized. If called more than once, subsequent calls are ignored
    /// (the first value is kept).
    pub fn set_broker(&self, broker: Arc<Broker>) {
        let _ = self.state.broker.set(broker);
    }

    /// Runs the management server, binding to the configured address and port.
    ///
    /// This method starts an HTTP server and blocks until a shutdown signal
    /// is received (e.g., via Ctrl+C). It returns an error if binding fails
    /// or if the server encounters a fatal error while running.
    pub async fn run(&self, mut shutdown_rx: watch::Receiver<()>) -> crate::Result<()> {
        let addr: SocketAddr = format!("{}:{}", self.config.bind_addr, self.config.port)
            .parse()
            .map_err(|e| crate::BrokerError::Management(format!("Invalid bind address: {}", e)))?;

        let listener = TcpListener::bind(addr).await
            .map_err(|e| crate::BrokerError::Management(format!("Failed to bind: {}", e)))?;

        info!("Management API listening on http://{}", addr);

        axum::serve(listener, self.create_router())
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.changed().await;
                info!("Management API shutting down");
            })
            .await
            .map_err(|e| crate::BrokerError::Management(format!("Server error: {}", e)))
    }

    /// Creates the Axum router with all configured endpoints.
    fn create_router(&self) -> Router {
        let prometheus_enabled = self.config.prometheus_enabled;
        
        Router::new()
            .route("/health", get(health_check))
            .route("/stats", get(get_stats))
            .route("/config", get(get_config)) // newly added
            .route("/exchanges", get(list_exchanges))
            .route("/exchanges/{name}", get(get_exchange).delete(delete_exchange))
            .route("/exchanges", post(create_exchange))
            .route("/queues", get(list_queues))
            .route("/queues", post(create_queue))
            .route("/queues/{name}", get(get_queue).delete(delete_queue))
            .route("/queues/{name}/purge", post(purge_queue))
            .route("/bindings", get(list_bindings))
            .route("/bindings/{exchange}/{queue}", post(bind_queue).delete(unbind_queue))
            .route(self.config.prometheus_path.as_str(), get(move || async move {
                if prometheus_enabled {
                    crate::management::metrics::gather_metrics().await
                } else {
                    (StatusCode::NOT_FOUND, "Metrics disabled".to_string())
                }
            }))
            .with_state(self.state.clone())
    }
}

/// Health check endpoint.
///
/// Always returns `200 OK` with a JSON body `{"status": "ok"}`.
/// This endpoint does not require the broker to be initialized.
async fn health_check() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({"status": "ok"})))
}

/// Retrieve broker statistics.
///
/// Returns a JSON object containing current broker metrics such as
/// number of exchanges, queues, connections, etc. Requires the broker
/// to be initialized; otherwise returns `503 Service Unavailable`.
async fn get_stats(
    State(state): State<Arc<ManagementState>>,
) -> (StatusCode, Json<Value>) {
    match state.broker.get() {
        Some(broker) => {
            let stats = broker.stats().await;
            // Serialization is infallible for BrokerStats because it derives Serialize.
            (StatusCode::OK, Json(serde_json::to_value(stats).unwrap()))
        }
        None => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error": "Broker not initialized"})),
        ),
    }
}

/// List all exchanges.
///
/// Returns an array of exchange states. Each state is a JSON object
/// containing the exchange’s name, type, durability, bindings, etc.
async fn list_exchanges(
    State(state): State<Arc<ManagementState>>,
) -> (StatusCode, Json<Value>) {
    with_broker!(state, |broker: Arc<Broker>| async move {
        // Collect owned Arc<dyn Exchange> to release the iterator lock.
        let exchanges: Vec<_> = broker.exchanges().iter().map(|entry| entry.value().clone()).collect();
        let mut states = Vec::new();
        for exchange in exchanges {
            states.push(exchange.state().await);
        }
        (StatusCode::OK, Json(Value::Array(states)))
    })
}

/// Get details of a specific exchange.
///
/// If the exchange exists, returns its state; otherwise returns `404 Not Found`.

async fn get_exchange(
    Path(name): Path<String>,
    State(state): State<Arc<ManagementState>>,
) -> (StatusCode, Json<Value>) {
    with_broker!(state, |broker: Arc<Broker>| async move {
        if let Some(entry) = broker.exchanges().get(&name) {
            let exchange = entry.value().clone(); // release lock before .await
            (StatusCode::OK, Json(exchange.state().await))
        } else {
            (StatusCode::NOT_FOUND, Json(json!({"error": "Exchange not found"})))
        }
    })
}

/// Delete an exchange.
///
/// If successful, returns `204 No Content`. If the exchange does not exist,
/// returns `404 Not Found`. Other errors (e.g., internal broker errors)
/// result in `500 Internal Server Error`.
async fn delete_exchange(
    Path(name): Path<String>,
    State(state): State<Arc<ManagementState>>,
) -> (StatusCode, Json<Value>) {
    with_broker_result!(state, |broker: Arc<Broker>| async move {
        broker.delete_exchange(&name).await?;
        Ok::<_, crate::BrokerError>((StatusCode::NO_CONTENT, Json(json!({}))))
    })
}

/// Handles the `POST /exchanges` request to create a new exchange.
///
/// The request body must be a JSON object with the following fields:
/// - `name` (string, required): The name of the exchange.
/// - `type` (string, required): Exchange type, one of `"direct"`, `"topic"`, `"fanout"`, `"headers"`.
/// - `durable` (bool, optional): Whether the exchange survives broker restarts (default `false`).
/// - `auto_delete` (bool, optional): Whether the exchange is deleted when the last queue is unbound (default `false`).
/// - `arguments` (object, optional): Additional exchange‑specific arguments (e.g., alternate exchange).
///
/// # Returns
/// - `201 Created` with an empty JSON object on success.
/// - `400 Bad Request` if required fields are missing or the exchange type is unknown.
/// - `409 Conflict` if an exchange with the same name already exists (handled by the broker).
/// - `500 Internal Server Error` for other broker errors.
///
/// # Example request
/// ```json
/// {
///   "name": "my-exchange",
///   "type": "direct",
///   "durable": true,
///   "auto_delete": false,
///   "arguments": null
/// }
/// ```
async fn create_exchange(
    State(state): State<Arc<ManagementState>>,
    Json(payload): Json<serde_json::Value>,
) -> (StatusCode, Json<Value>) {
    with_broker_result!(state, |broker: Arc<Broker>| async move {
        let name = payload["name"]
            .as_str()
            .ok_or_else(|| BrokerError::Management("Missing 'name'".into()))?
            .to_string();

        let typ_str = payload["type"]
            .as_str()
            .ok_or_else(|| BrokerError::Management("Missing 'type'".into()))?;

        let exchange_type = match typ_str {
            "direct" => ExchangeType::Direct,
            "topic" => ExchangeType::Topic,
            "fanout" => ExchangeType::Fanout,
            "headers" => ExchangeType::Headers,
            _ => return Err(BrokerError::Management(format!("Unknown exchange type: {}", typ_str))),
        };

        let durable = payload["durable"].as_bool().unwrap_or(false);
        let auto_delete = payload["auto_delete"].as_bool().unwrap_or(false);
        let arguments = payload.get("arguments").and_then(|v| {
            serde_json::from_value(v.clone()).ok()
        });

        broker.create_exchange(name, exchange_type, durable, auto_delete, arguments).await?;
        Ok::<_, BrokerError>((StatusCode::CREATED, Json(json!({}))))
    })
}

/// Handles the `POST /queues` request to create a new queue.
///
/// The request body must be a JSON object with the following fields:
/// - `name` (string, required): The name of the queue.
/// - `durable` (bool, optional): Whether the queue and its messages survive broker restarts (default `false`).
/// - `exclusive` (bool, optional): Whether the queue can only be used by the declaring connection (default `false`).
/// - `auto_delete` (bool, optional): Whether the queue is deleted when the last consumer unsubscribes (default `false`).
/// - `arguments` (object, optional): Additional queue‑specific arguments (e.g., TTL, max length).
///
/// # Returns
/// - `201 Created` with an empty JSON object on success.
/// - `400 Bad Request` if the `name` field is missing.
/// - `409 Conflict` if a queue with the same name already exists.
/// - `500 Internal Server Error` for other broker errors.
///
/// # Example request
/// ```json
/// {
///   "name": "my-queue",
///   "durable": true,
///   "exclusive": false,
///   "auto_delete": false,
///   "arguments": null
/// }
/// ```
async fn create_queue(
    State(state): State<Arc<ManagementState>>,
    Json(payload): Json<serde_json::Value>,
) -> (StatusCode, Json<Value>) {
    with_broker_result!(state, |broker: Arc<Broker>| async move {
        let name = payload["name"]
            .as_str()
            .ok_or_else(|| BrokerError::Management("Missing 'name'".into()))?
            .to_string();
        let durable = payload["durable"].as_bool().unwrap_or(false);
        let exclusive = payload["exclusive"].as_bool().unwrap_or(false);
        let auto_delete = payload["auto_delete"].as_bool().unwrap_or(false);
        let arguments = payload.get("arguments").and_then(|v| serde_json::from_value(v.clone()).ok());

        broker.create_queue(name, durable, exclusive, auto_delete, arguments).await?;
        Ok::<_, BrokerError>((StatusCode::CREATED, Json(json!({}))))
    })
}

/// List all queues.
///
/// Returns an array of queue states. Each state includes the queue’s name,
/// type (memory/persistent), message count, and other properties.
async fn list_queues(
    State(state): State<Arc<ManagementState>>,
) -> (StatusCode, Json<Value>) {
    with_broker!(state, |broker: Arc<Broker>| async move {
        let queues: Vec<_> = broker.queues().iter().map(|entry| entry.value().clone()).collect();
        let mut states = Vec::new();
        for queue in queues {
            states.push(queue.state().await);   
        }
        (StatusCode::OK, Json(Value::Array(states)))
    })
}

/// Get details of a specific queue.
///
/// If the queue exists, returns its state; otherwise returns `404 Not Found`.
async fn get_queue(
    Path(name): Path<String>,
    State(state): State<Arc<ManagementState>>,
) -> (StatusCode, Json<Value>) {
    with_broker!(state, |broker: Arc<Broker>| async move {
        if let Some(entry) = broker.queues().get(&name) {
            let queue = entry.value().clone();
            (StatusCode::OK, Json(queue.state().await))
        } else {
            (StatusCode::NOT_FOUND, Json(json!({"error": "Queue not found"})))
        }
    })
}

/// Delete a queue.
///
/// If successful, returns `204 No Content`. If the queue does not exist,
/// returns `404 Not Found`. Other errors result in `500 Internal Server Error`.
async fn delete_queue(
    Path(name): Path<String>,
    State(state): State<Arc<ManagementState>>,
) -> (StatusCode, Json<Value>) {
    with_broker_result!(state, |broker: Arc<Broker>| async move {
        broker.delete_queue(&name).await?;
        Ok::<_, BrokerError>((StatusCode::NO_CONTENT, Json(json!({}))))
    })
}

/// Purge all messages from a queue.
///
/// On success, returns a JSON object with a `message` field indicating the
/// number of purged messages. If the queue does not exist, returns `404 Not Found`.
/// Errors during purging result in `500 Internal Server Error`.
async fn purge_queue(
    Path(name): Path<String>,
    State(state): State<Arc<ManagementState>>,
) -> (StatusCode, Json<Value>) {
    with_broker!(state, |broker: Arc<Broker>| async move {
        if let Some(entry) = broker.queues().get(&name) {
            let queue = entry.value().clone();
            match queue.purge().await {
                Ok(count) => (
                    StatusCode::OK,
                    Json(json!({"message": format!("Purged {} messages", count)})),
                ),
                Err(e) => (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"error": e.to_string()})),
                ),
            }
        } else {
            (StatusCode::NOT_FOUND, Json(json!({"error": "Queue not found"})))
        }
    })
}

//============================================
//      Helper Function
//============================================

/// Converts a JSON value into an AMQP `Map` (a typed map of `AmqpValue`).
///
/// The JSON must be an object where keys become `AmqpValue::String` and values are mapped as:
/// - JSON strings → `AmqpValue::String`
/// - JSON numbers → `AmqpValue::Uint` (≤ `u32::MAX`), `Ulong` (≤ `u64::MAX`), `Int` (fits `i32`), or `Long` (fits `i64`)
/// - JSON booleans → `AmqpValue::Bool`
/// - JSON null → `AmqpValue::Null`
///
/// Any other JSON type (e.g., array) returns an error.
///
/// # Arguments
/// * `json` – A reference to a `serde_json::Value` that must be a JSON object.
///
/// # Returns
/// * `Ok(Map)` – The converted AMQP map.
/// * `Err(BrokerError::Management)` – If the JSON is not an object or contains an unsupported type.
fn json_to_map(json: &serde_json::Value) -> Result<Map, BrokerError> {
    let obj = json.as_object().ok_or_else(|| {
        BrokerError::Management("Arguments must be a JSON object".into())
    })?;

    let mut map = BTreeMap::new();
    for (key, value) in obj {
        // AMQP key is always a string (converted to AmqpValue::String)
        let amqp_key = AmqpValue::String(AmqpString(key.clone()));

        let amqp_value = match value {
            serde_json::Value::String(s) => AmqpValue::String(AmqpString(s.clone())),
            serde_json::Value::Number(n) => {
                // Try to fit into u32 first, else u64, else error
                if let Some(u) = n.as_u64() {
                    if u <= u32::MAX as u64 {
                        AmqpValue::Uint(Uint(u as u32))
                    } else {
                        AmqpValue::Ulong(Ulong(u))
                    }
                } else if let Some(i) = n.as_i64() {
                    if i >= i32::MIN as i64 && i <= i32::MAX as i64 {
                        AmqpValue::Int(Int(i as i32))
                    } else {
                        AmqpValue::Long(Long(i))
                    }
                } else {
                    return Err(BrokerError::Management("Unsupported number type".into()));
                }
            }
            serde_json::Value::Bool(b) => AmqpValue::Bool(Boolean(*b)),
            serde_json::Value::Null => AmqpValue::Null,
            _ => return Err(BrokerError::Management("Unsupported argument value type".into())),
        };
        map.insert(amqp_key, amqp_value);
    }
    Ok(Map(map))
}


//==============================================
//          Bindings
//==============================================

/// List all bindings.
///
/// Returns an array of objects, each containing the exchange name and its
/// bindings (as extracted from the exchange’s state). The exact structure
/// depends on the exchange type.
async fn list_bindings(
    State(state): State<Arc<ManagementState>>,
) -> (StatusCode, Json<Value>) {
    with_broker!(state, |broker: Arc<Broker>| async move {
        let mut bindings = Vec::new();
        let exchanges: Vec<_> = broker.exchanges().iter().map(|entry| (entry.key().clone(), entry.value().clone())).collect();
        for (exchange_name, exchange) in exchanges {
            let state = exchange.state().await;
            if let Some(b) = state.get("bindings") {
                bindings.push(json!({
                    "exchange": exchange_name,
                    "bindings": b,
                }));
            }
        }
        (StatusCode::OK, Json(Value::Array(bindings)))
    })
}

/// Bind a queue to an exchange.
///
/// The default binding uses the routing key `"routing_key"` and no arguments.
/// On success, returns `201 Created`. If the exchange or queue does not exist,
/// or if binding fails, returns an appropriate error status (currently always
/// `400 Bad Request` for simplicity).
async fn bind_queue(
    Path((exchange, queue)): Path<(String, String)>,
    State(state): State<Arc<ManagementState>>,
    Json(payload): Json<BindRequest>,
) -> (StatusCode, Json<Value>) {
    with_broker_result!(state, |broker: Arc<Broker>| async move {
        let args = match payload.arguments {
            Some(v) => Some(json_to_map(&v)?),
            None => None,
        };
        broker.bind_queue(&exchange, &queue, payload.routing_key, args).await?;
        Ok::<_, BrokerError>((StatusCode::CREATED, Json(json!({}))))
    })
}

/// Unbind a queue from an exchange.
///
/// On success, returns `204 No Content`. If the binding does not exist,
/// returns `400 Bad Request`.
async fn unbind_queue(
    Path((exchange, queue)): Path<(String, String)>,
    State(state): State<Arc<ManagementState>>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> (StatusCode, Json<Value>) {
    let routing_key = params.get("routing_key").map(|s| s.as_str()).unwrap_or("");
    with_broker_result!(state, |broker: Arc<Broker>| async move {
        broker.unbind_queue(&exchange, &queue, routing_key).await?;
        Ok::<_, crate::BrokerError>((StatusCode::NO_CONTENT, Json(json!({}))))
    })
}


/// Handler for `GET /config`.
///
/// Returns the broker’s current configuration as a JSON object.
/// Requires the broker to be initialized; otherwise returns `503 Service Unavailable`.
///
/// # Returns
/// - `200 OK` with the configuration JSON.
/// - `503 Service Unavailable` if the broker is not yet set.
async fn get_config(
    State(state): State<Arc<ManagementState>>,
) -> impl IntoResponse {
    with_broker!(state, |broker: Arc<Broker>| async move {
        let config = broker.config().clone();
        (StatusCode::OK, Json(serde_json::to_value(config).unwrap()))
    })
}
