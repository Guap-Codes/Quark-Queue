//! Core broker state machine and message routing engine.
//!
//! This module defines the central [`Broker`] struct, which is the heart of a Quark-Queue
//! broker instance. It is responsible for:
//!
//! * Maintaining the runtime state of the broker (starting, running, stopping, stopped).
//! * Managing the registry of exchanges and queues, using lock‑free concurrent maps.
//! * Routing incoming AMQP messages from exchanges to bound queues.
//! * Coordinating the lifecycle of all server components:
//!     - TCP server (AMQP 1.0 over TCP)
//!     - WebSocket server (AMQP 1.0 over WebSocket, optional)
//!     - HTTP management API server
//!     - Cluster manager (optional)
//! * Persisting and restoring broker state via a pluggable storage backend.
//! * Providing graceful shutdown and signal handling.
//!
//! The broker is designed to be shared across concurrent tasks and is therefore
//! returned wrapped in an `Arc`. All public methods accept `&self` and use interior
//! mutability where necessary.

use crate::{
    config::BrokerConfig,
    server::{TcpServer, WsServer, Server},
    queue::{Queue, QueueRef, MemoryQueue, PersistentQueue},
    exchange::{Exchange, ExchangeRef, ExchangeType, DirectExchange, TopicExchange, FanoutExchange, HeadersExchange},
    storage::{StorageBackend, StorageError},
    management::ManagementServer,
    cluster::ClusterManager,
};
use qq_protocol::framing::{Frame, FrameBody};
use qq_types::*;
use std::sync::Arc;
use std::string::String;
use tokio::sync::{RwLock, Mutex, watch};
use tokio::task::JoinError;
use dashmap::DashMap;
use tracing::{info, error, debug, warn};
use thiserror::Error;
use serde::{Serialize, Deserialize};
use postcard;


/// Errors that can occur during broker operations.
///
/// This enum encompasses all error types that may be returned by the broker,
/// including configuration errors, I/O errors, serialization failures,
/// storage backend errors, protocol violations, and more.
#[derive(Error, Debug)]
pub enum BrokerError {
    /// An error related to broker or server configuration.
    #[error("Configuration error: {0}")]
    Config(String),
    
    /// An I/O error, typically from the underlying `std::io` or `tokio` operations.
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    /// An error during serialization or deserialization with `postcard`.
    #[error("Serialization error: {0}")]
    Serialization(#[from] postcard::Error),
    
    /// An error from the storage backend (e.g., RocksDB, in‑memory).
    #[error("Storage error: {0}")]
    Storage(#[from] StorageError),
    
    /// An AMQP protocol error from the `qq_protocol` crate.
    #[error("Protocol error: {0}")]
    Protocol(#[from] qq_protocol::ProtocolError),
    
    /// The requested exchange does not exist.
    #[error("Exchange not found: {0}")]
    ExchangeNotFound(String),
    
    /// The requested queue does not exist.
    #[error("Queue not found: {0}")]
    QueueNotFound(String),
    
    /// An error related to clustering or membership.
    #[error("Clustering error: {0}")]
    Cluster(String),
   
    /// An error from the management HTTP API.
    #[error("Management API error: {0}")]
    Management(String),
}

impl From<JoinError> for BrokerError {
    fn from(e: JoinError) -> Self {
        BrokerError::Management(format!("Background task panicked: {}", e))
    }
}


/// Result type alias for broker operations.
pub type Result<T> = std::result::Result<T, BrokerError>;


/// Snapshot of the broker’s state used for persistence.
///
/// This struct is serialized and stored in the storage backend via `postcard`.
/// Currently only the state representations of exchanges and queues are saved.
#[derive(serde::Serialize, serde::Deserialize)]
struct BrokerStateSnapshot {
    /// Serialized state of each exchange.
    exchanges: Vec<serde_json::Value>,
    /// Serialized state of each queue.
    queues: Vec<serde_json::Value>,
}

/// Current lifecycle state of the broker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum BrokerState {
    /// Broker is initializing components and loading persisted state.
    Starting,
    /// Broker is fully operational and processing messages.
    Running,
    /// Broker is shutting down gracefully; no new connections are accepted.
    Stopping,
    /// Broker has completed shutdown.
    Stopped,
}

/// Core broker instance.
///
/// An instance of `Broker` coordinates all broker components. It is usually
/// wrapped in an `Arc` and shared across many asynchronous tasks. Most methods
/// are `async` and operate immutably, relying on interior mutability via
/// `DashMap`, `RwLock`, and `Atomic` types.
pub struct Broker {
    /// Broker configuration (immutable after creation).
    config: Arc<BrokerConfig>,
    /// Current lifecycle state, protected by a read‑write lock.
    state: Arc<RwLock<BrokerState>>,
    /// Concurrent map of exchange names to exchange references.
    exchanges: Arc<DashMap<String, ExchangeRef>>,
    /// Concurrent map of queue names to queue references.
    queues: Arc<DashMap<String, QueueRef>>,
    /// Pluggable storage backend (e.g., in‑memory, RocksDB).
    storage: Arc<dyn StorageBackend>,
    /// Handle to the TCP server.
    tcp_server: Arc<TcpServer>,
    /// Optional handle to the WebSocket server.
    ws_server: Option<Arc<WsServer>>,
    /// Handle to the HTTP management API server.
    mgmt_server: Arc<ManagementServer>,
    /// Optional handle to the cluster manager.
    cluster_manager: Option<Arc<ClusterManager>>,
}

/// Broker statistics snapshot
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerStats {
    /// Current lifecycle state of the broker.
    pub state: BrokerState,
    /// Total number of exchanges currently registered.
    pub exchanges: usize,
    /// Total number of queues currently registered.
    pub queues: usize,
    /// Number of active client connections (TCP + WebSocket).
    pub connections: usize,
    /// Number of nodes in the cluster (or `1` if clustering is disabled).
    pub cluster_nodes: usize,
}


impl Broker {
    /// Creates a new broker instance and initializes all its components.
    ///
    /// This method performs the following steps:
    /// 1. Instantiates the storage backend according to the configuration.
    /// 2. Creates the TCP server (and optionally the WebSocket server).
    /// 3. Initializes the management API server.
    /// 4. Sets up the cluster manager if enabled.
    /// 5. Loads previously persisted state (exchanges, queues).
    /// 6. Creates the default AMQP exchanges (`amq.direct`, `amq.topic`, etc.).
    ///
    /// # Arguments
    ///
    /// * `config` - Complete broker configuration.
    ///
    /// # Returns
    ///
    /// A new `Arc<Broker>` on success, or a [`BrokerError`] on failure.
    ///
    /// # Errors
    ///
    /// This function can fail if:
    /// * The storage backend cannot be initialized.
    /// * The servers cannot be bound to their addresses.
    /// * The management server creation fails.
    /// * The cluster manager creation fails.
    /// * State deserialization fails.
    ///
    /// # Example
    ///
    /// ```
    /// let config = BrokerConfig::default_config();
    /// let broker = Broker::new(config).await?;
    /// ```
    pub async fn new(config: BrokerConfig) -> Result<Arc<Self>> {
        // Initialize storage backend
        let storage: Arc<dyn StorageBackend> = match config.storage.backend {
            crate::config::StorageBackend::Memory => {
                Arc::new(crate::storage::memory::MemoryStorage::new())
            }
            crate::config::StorageBackend::RocksDB => {
                Arc::new(crate::storage::rocksdb_impl::RocksDBStorage::new(&config.storage)?)
            }
            _ => return Err(BrokerError::Config("Unsupported storage backend".into())),
        };

        // Initialize servers
        let tcp_server = Arc::new(TcpServer::new(&config.server)?);
        
        let ws_server = if config.server.ws_bind_addr.is_some() {
            Some(Arc::new(WsServer::new(&config.server)?))
        } else {
            None
        };

        // Initialize management server
        let mgmt_server = Arc::new(ManagementServer::new(&config.management).await?);

        // Initialize cluster manager if enabled
        let cluster_manager = if config.cluster.enabled {
            Some(Arc::new(ClusterManager::new(&config.cluster)?))
        } else {
            None
        };

        let broker = Arc::new(Self {
            config: Arc::new(config),
            state: Arc::new(RwLock::new(BrokerState::Starting)),
            exchanges: Arc::new(DashMap::new()),
            queues: Arc::new(DashMap::new()),
            storage,
            tcp_server,
            ws_server,
            mgmt_server: mgmt_server.clone(),
            cluster_manager,
        });

        // Set the broker in the management server
        mgmt_server.set_broker(broker.clone());

        // Load persisted exchanges and queues
        broker.load_state().await?;

        // Create default exchanges if they don't exist
        broker.create_default_exchanges().await?;

        Ok(broker)
    }

    /// Starts the broker and runs until a shutdown signal is received.
    ///
    /// This method:
    /// * Transitions the broker state to `Running`.
    /// * Spawns the TCP, WebSocket, management, and clustering tasks.
    /// * Waits for `SIGINT` / `SIGTERM` (via `tokio::signal::ctrl_c`).
    /// * Initiates graceful shutdown and waits for all tasks to complete.
    ///
    /// # Arguments
    ///
    /// `self` must be wrapped in an `Arc`. This method consumes the `Arc` reference
    /// and should be called as `broker.run().await`.
    ///
    /// # Returns
    ///
    /// `Ok(())` after a successful shutdown.
    ///
    /// # Errors
    ///
    /// Returns an error if any of the spawned servers fail to start or if
    /// the shutdown signal cannot be captured.
    ///
    /// # Panics
    ///
    /// If any of the critical server tasks fail, the process exits with code `1`.
    pub async fn run(self: Arc<Self>) -> Result<()> {
        *self.state.write().await = BrokerState::Running;
        info!("Broker starting...");

        // Create a shutdown channel
        let (shutdown_tx, shutdown_rx) = watch::channel(());
        let shutdown_rx_clone = shutdown_rx.clone();

        // Start TCP server
        let tcp_handle = {
            let broker = self.clone();
            let shutdown_rx = shutdown_rx_clone.clone();
            tokio::spawn(async move {
                if let Err(e) = broker.tcp_server.run(broker.clone(), shutdown_rx).await {
                    error!("TCP server error: {}", e);
                    std::process::exit(1);
                }
            })
        };

        // WebSocket server (if enabled)
        let ws_handle = if let Some(ws_server) = &self.ws_server {
            let broker = self.clone();
            let ws_server = ws_server.clone();
            let shutdown_rx = shutdown_rx_clone.clone();
            Some(tokio::spawn(async move {
                if let Err(e) = ws_server.run(broker, shutdown_rx).await {
                    error!("WebSocket server error: {}", e);
                    std::process::exit(1);
                }
            }))
        } else {
            None
        };

        // Management server
        let mgmt_handle = {
            let mgmt_server = self.mgmt_server.clone();
            let shutdown_rx = shutdown_rx_clone.clone();
            tokio::spawn(async move {
                if let Err(e) = mgmt_server.run(shutdown_rx).await {
                    error!("Management server error: {}", e);
                    std::process::exit(1);
                }
            })
        };

        info!("Broker running on {}", self.config.server.bind_addr);

        // Wait for shutdown signal
        tokio::signal::ctrl_c().await?;
        info!("Shutdown signal received");

        // Send shutdown signal to all components
        let _ = shutdown_tx.send(());
        // Give components a moment to start shutting down
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        // Call the broker's shutdown (stops accepting new connections, saves state)
        self.shutdown().await?;

        // Wait for tasks to complete
        tcp_handle.await?;
        if let Some(handle) = ws_handle { handle.await?; }
        mgmt_handle.await?;

        Ok(())
    }

    /// Gracefully shuts down the broker.
    ///
    /// Steps performed:
    /// * Changes state to `Stopping`.
    /// * Stops accepting new connections on TCP and WebSocket servers.
    /// * Persists the current state (exchanges, queues) to storage.
    /// * Waits for all active sessions to close.
    /// * Changes state to `Stopped`.
    ///
    /// This method is automatically called by [`Broker::run`] after a shutdown
    /// signal, but may also be invoked manually.
    pub async fn shutdown(&self) -> Result<()> {
        *self.state.write().await = BrokerState::Stopping;
        info!("Shutting down broker");

        // Stop accepting new connections
        self.tcp_server.stop().await?;
        if let Some(ws) = &self.ws_server {
            ws.stop().await?;
        }

        // Save state
        self.save_state().await?;

        // Close all sessions and links
        *self.state.write().await = BrokerState::Stopped;
        Ok(())
    }


    /// Creates the standard AMQP 1.0 default exchanges if they do not already exist.
    ///
    /// The following exchanges are created as durable system resources:
    /// * `amq.direct`  – direct routing
    /// * `amq.topic`   – topic (pattern) routing
    /// * `amq.fanout`  – broadcast routing
    /// * `amq.headers` – header‑based routing
    ///
    /// This method is called automatically during [`Broker::new`].
    async fn create_default_exchanges(&self) -> Result<()> {
        use crate::exchange::{DirectExchange, TopicExchange, FanoutExchange, HeadersExchange};

        let exchanges = vec![
            ("amq.direct", ExchangeType::Direct),
            ("amq.topic", ExchangeType::Topic),
            ("amq.fanout", ExchangeType::Fanout),
            ("amq.headers", ExchangeType::Headers),
        ];

        for (name, typ) in exchanges {
            if !self.exchanges.contains_key(name) {
                // Default exchanges are typically durable system resources
                let exchange: ExchangeRef = match typ {
                    ExchangeType::Direct => DirectExchange::new(name, true, false),
                    ExchangeType::Topic => TopicExchange::new(name, true, false),
                    ExchangeType::Fanout => FanoutExchange::new(name, true, false),
                    ExchangeType::Headers => HeadersExchange::new(name, true, false),
                };
                self.exchanges.insert(name.to_string(), exchange);
                debug!("Created default exchange: {}", name);
            }
        }

        Ok(())
    }

    /// Routes an AMQP message from an exchange to the appropriate bound queues.
    ///
    /// This is the core message routing function. It:
    /// 1. Looks up the exchange by name.
    /// 2. Asks the exchange to evaluate the routing key and headers, returning a list of matching queue names.
    /// 3. Enqueues the message to each matching queue (if the queue still exists).
    ///
    /// # Arguments
    ///
    /// * `exchange_name` – Name of the exchange to route through.
    /// * `routing_key`   – Routing key used by the exchange.
    /// * `message`       – The AMQP message to be routed.
    /// * `headers`       – Optional header map used by header exchanges.
    ///
    /// # Returns
    ///
    /// The number of queues that successfully received the message.
    ///
    /// # Errors
    ///
    /// * `BrokerError::ExchangeNotFound` – if the exchange does not exist.
    /// * Any error returned by the exchange’s `route` method or the queue’s `enqueue` method
    pub async fn route_message(
        &self,
        exchange_name: &str,
        routing_key: &str,
        message: Message,
        headers: Option<&Map>,
    ) -> Result<usize> {
        let exchange = self.exchanges.get(exchange_name)
            .ok_or_else(|| BrokerError::ExchangeNotFound(exchange_name.to_string()))?;

        // Get matching queues
        let queues = exchange.route(routing_key, headers).await?;
        let mut delivered = 0;

        for queue_name in queues {
            let queue_name = queue_name.as_str(); // Convert once
            if let Some(queue) = self.queues.get(queue_name) {
                queue.enqueue(message.clone()).await?;
                delivered += 1;
            } else {
                warn!("Queue {} not found for exchange {}", queue_name, exchange_name);
            }
        }

        Ok(delivered)
    }

    /// Creates a new exchange and registers it with the broker.
    ///
    /// # Arguments
    ///
    /// * `name`        – Unique name of the exchange.
    /// * `typ`         – Type of exchange (direct, topic, fanout, headers).
    /// * `durable`     – If `true`, the exchange will survive broker restarts.
    /// * `auto_delete` – If `true`, the exchange will be deleted when the last queue is unbound.
    /// * `_arguments`  – Implementation‑specific arguments (currently unused).
    ///
    /// # Errors
    ///
    /// * `BrokerError::Config` – if an exchange with the same name already exists.
    /// * Errors from the exchange constructor (e.g., invalid arguments).
    pub async fn create_exchange(
        &self,
        name: String,
        typ: ExchangeType,
        durable: bool,
        auto_delete: bool,
        _arguments: Option<Map>,
    ) -> Result<()> {
        if self.exchanges.contains_key(&name) {
            return Err(BrokerError::Config(format!("Exchange {} already exists", name)));
        }

        let exchange: ExchangeRef = match typ {
            ExchangeType::Direct => crate::exchange::DirectExchange::new(&name, durable, auto_delete),
            ExchangeType::Topic => crate::exchange::TopicExchange::new(&name, durable, auto_delete),
            ExchangeType::Fanout => crate::exchange::FanoutExchange::new(&name, durable, auto_delete),
            ExchangeType::Headers => crate::exchange::HeadersExchange::new(&name, durable, auto_delete),
        };

        self.exchanges.insert(name.clone(), exchange);

        info!("Created exchange: {} ({:?})", name, typ);
        Ok(())
    }

    /// Deletes an exchange.
    ///
    /// The exchange is removed from the broker’s registry. Any bindings associated
    /// with this exchange are also removed (handled by the exchange implementation).
    ///
    /// # Arguments
    ///
    /// * `name` – Name of the exchange to delete.
    ///
    /// # Errors
    ///
    /// * `BrokerError::ExchangeNotFound` – if no exchange with that name exists.
    pub async fn delete_exchange(&self, name: &str) -> Result<()> {
        self.exchanges.remove(name)
            .ok_or_else(|| BrokerError::ExchangeNotFound(name.to_string()))?;
        
        info!("Deleted exchange: {}", name);
        Ok(())
    }

    /// Creates a new queue and registers it with the broker.
    ///
    /// The queue type is selected based on the `durable` flag:
    /// * `true`  – [`PersistentQueue`](crate::queue::PersistentQueue) backed by storage.
    /// * `false` – [`MemoryQueue`](crate::queue::MemoryQueue) (in‑memory only).
    ///
    /// # Arguments
    ///
    /// * `name`        – Unique name of the queue.
    /// * `durable`     – If `true`, the queue and its messages will survive broker restarts.
    /// * `exclusive`   – If `true`, the queue can only be used by the connection that declared it.
    /// * `auto_delete` – If `true`, the queue is deleted when the last consumer unsubscribes.
    /// * `arguments`   – Implementation‑specific arguments (e.g., TTL, max length).
    ///
    /// # Errors
    ///
    /// * `BrokerError::Config` – if a queue with the same name already exists.
    /// * Errors from the queue constructor (e.g., storage errors).
    pub async fn create_queue(
        &self,
        name: String,
        durable: bool,
        exclusive: bool,
        auto_delete: bool,
        arguments: Option<Map>,
    ) -> Result<()> {
        if self.queues.contains_key(&name) {
            return Err(BrokerError::Config(format!("Queue {} already exists", name)));
        }

        let queue: QueueRef = if durable {
            Arc::new(crate::queue::PersistentQueue::new(
                qq_types::String(name.clone()),
                self.storage.clone(),
                exclusive,
                auto_delete,
                arguments
            ).await?)
        } else {
            Arc::new(crate::queue::MemoryQueue::new(
                qq_types::String(name.clone()),
                exclusive,
                auto_delete,
                arguments
            ).await?)
        };

        self.queues.insert(name.clone(), queue);
        info!("Created queue: {} (durable: {})", name, durable);
        Ok(())
    }

    /// Deletes a queue.
    ///
    /// The queue is removed from the broker’s registry. All messages still in the
    /// queue are purged, and the queue’s storage is cleaned up.
    ///
    /// # Arguments
    ///
    /// * `name` – Name of the queue to delete.
    ///
    /// # Errors
    ///
    /// * `BrokerError::QueueNotFound` – if no queue with that name exists.
    /// * Errors from the queue’s `delete` method.
    pub async fn delete_queue(&self, name: &str) -> Result<()> {
        let (_, queue) = self.queues.remove(name)
            .ok_or_else(|| BrokerError::QueueNotFound(name.to_string()))?;
        
        queue.delete().await?;
        info!("Deleted queue: {}", name);
        Ok(())
    }

    /// Binds a queue to an exchange with a routing key.
    ///
    /// After binding, messages published to the exchange with a matching routing key
    /// (or matching headers, for header exchanges) will be routed to this queue.
    ///
    /// # Arguments
    ///
    /// * `exchange_name` – Name of the exchange.
    /// * `queue_name`    – Name of the queue.
    /// * `routing_key`   – Routing key for the binding.
    /// * `arguments`     – Optional binding arguments (e.g., header matching conditions).
    ///
    /// # Errors
    ///
    /// * `BrokerError::ExchangeNotFound` – if the exchange does not exist.
    /// * Errors from the exchange’s `bind` method.
    pub async fn bind_queue(
        &self,
        exchange_name: &str,
        queue_name: &str,
        routing_key: String,
        arguments: Option<Map>,
    ) -> Result<()> {
        let exchange = self.exchanges.get(exchange_name)
            .ok_or_else(|| BrokerError::ExchangeNotFound(exchange_name.to_string()))?;
        
        exchange.bind(
            qq_types::String(queue_name.to_string()), 
            qq_types::String(routing_key.clone()), 
            arguments
        ).await?;
        info!("Bound queue {} to exchange {} with key {}", queue_name, exchange_name, routing_key);
        Ok(())
    }

    /// Unbinds a queue from an exchange.
    ///
    /// Removes an existing binding. Messages will no longer be routed to the queue
    /// via this binding.
    ///
    /// # Arguments
    ///
    /// * `exchange_name` – Name of the exchange.
    /// * `queue_name`    – Name of the queue.
    /// * `routing_key`   – Routing key of the binding to remove.
    ///
    /// # Errors
    ///
    /// * `BrokerError::ExchangeNotFound` – if the exchange does not exist.
    /// * Errors from the exchange’s `unbind` method.
    pub async fn unbind_queue(
        &self,
        exchange_name: &str,
        queue_name: &str,
        routing_key: &str,
    ) -> Result<()> {
        let exchange = self.exchanges.get(exchange_name)
            .ok_or_else(|| BrokerError::ExchangeNotFound(exchange_name.to_string()))?;
        
        exchange.unbind(queue_name, routing_key).await?;
        info!("Unbound queue {} from exchange {}", queue_name, exchange_name);
        Ok(())
    }

    /// Returns a snapshot of current broker statistics.
    ///
    /// This information is exposed via the management API and can be used for
    /// monitoring, health checks, and debugging.
    pub async fn stats(&self) -> BrokerStats {
        BrokerStats {
            state: self.state.read().await.clone(),
            exchanges: self.exchanges.len(),
            queues: self.queues.len(),
            connections: self.tcp_server.connection_count().await,
            cluster_nodes: self.cluster_manager.as_ref().map(|c| c.node_count()).unwrap_or(1),
        }
    }
    
    /// Persists the current broker state to storage.
    ///
    /// Serializes the state of all exchanges and queues using `postcard` and
    /// writes it under the key `"broker_state"`. This allows the broker to
    /// recover its non‑runtime state after a restart.
    async fn save_state(&self) -> Result<()> {
        // Collect exchange states
        let mut exchanges = Vec::new();
        for entry in self.exchanges.iter() {
            exchanges.push(entry.value().state().await);
        }

        // Collect queue states
        let mut queues = Vec::new();
        for entry in self.queues.iter() {
            queues.push(entry.value().state().await);
        }

        let state = BrokerStateSnapshot { exchanges, queues };
        self.storage.put("broker_state".as_bytes(), &postcard::to_stdvec(&state)?).await
            .map_err(|e| BrokerError::Storage(e))?;
        
        Ok(())
    }  

    /// Loads previously persisted broker state from storage.
    ///
    /// This method is called during [`Broker::new`]. It reads the serialized state
    /// and attempts to reconstruct exchanges and queues. Currently the restoration
    /// logic is a placeholder; the real implementation will depend on how
    /// exchanges and queues implement serialization.
    async fn load_state(&self) -> Result<()> {
        if let Some(data) = self.storage.get("broker_state".as_bytes()).await
            .map_err(|e| BrokerError::Storage(e))? {

            let state: BrokerStateSnapshot = postcard::from_bytes(&data)
                .map_err(|e| BrokerError::Serialization(e))?;

            // Restore exchanges
            for exchange_state in state.exchanges {
                let typ = exchange_state["type"].as_str().unwrap_or("direct");
                let name = exchange_state["name"].as_str().unwrap_or("");
                let durable = exchange_state["durable"].as_bool().unwrap_or(false);
                let auto_delete = exchange_state["auto_delete"].as_bool().unwrap_or(false);

                let exchange: ExchangeRef = match typ {
                    "direct" => {
                        let ex = DirectExchange::new(name, durable, auto_delete);
                        // Restore bindings
                        if let Some(bindings) = exchange_state["bindings"].as_object() {
                            for (key, queues) in bindings {
                                if let Some(queues_arr) = queues.as_array() {
                                    for qv in queues_arr {
                                        if let Some(qname) = qv.as_str() {
                                            ex.bind(String(qname.to_string()), String(key.to_string()), None).await?;
                                        }
                                    }
                                }
                            }
                        }
                        ex as ExchangeRef
                    }
                    "topic" => {
                        let ex = TopicExchange::new(name, durable, auto_delete);
                        // Restore bindings (same as direct)
                        if let Some(bindings) = exchange_state["bindings"].as_object() {
                            for (key, queues) in bindings {
                                if let Some(queues_arr) = queues.as_array() {
                                    for qv in queues_arr {
                                        if let Some(qname) = qv.as_str() {
                                            ex.bind(String(qname.to_string()), String(key.to_string()), None).await?;
                                        }
                                    }
                                }
                            }
                        }
                        ex as ExchangeRef
                    }
                    "fanout" => {
                        let ex = FanoutExchange::new(name, durable, auto_delete);
                        // Restore bindings (list of queue names)
                        if let Some(bindings) = exchange_state["bindings"].as_array() {
                            for qv in bindings {
                                if let Some(qname) = qv.as_str() {
                                    ex.bind(String(qname.to_string()), String("".to_string()), None).await?;
                                }
                            }
                        }
                        ex as ExchangeRef
                    }
                    "headers" => {
                        let ex = HeadersExchange::new(name, durable, auto_delete);
                        // Restore bindings (list of objects with queue_name and match_rules)
                        if let Some(bindings) = exchange_state["bindings"].as_array() {
                            for binding in bindings {
                                let queue_name = binding["queue_name"].as_str().unwrap_or("");
                                let match_rules_val = &binding["match_rules"];
                                // Convert back to Map
                                let match_rules: Map = serde_json::from_value(match_rules_val.clone())
                                    .map_err(|e| BrokerError::Config(format!("Failed to parse match rules: {}", e)))?;
                                ex.bind(String(queue_name.to_string()), String("".to_string()), Some(match_rules)).await?;
                            }
                        }
                        ex as ExchangeRef
                    }
                    _ => {
                        warn!("Unknown exchange type '{}' in saved state", typ);
                        continue;
                    }
                };
                self.exchanges.insert(name.to_string(), exchange);
            }

            // Restore queues
            for queue_state in state.queues {
                let typ = queue_state["type"].as_str().unwrap_or("memory");
                let name = queue_state["name"].as_str().unwrap_or("");
                let exclusive = queue_state["exclusive"].as_bool().unwrap_or(false);
                let auto_delete = queue_state["auto_delete"].as_bool().unwrap_or(false);

                let queue: QueueRef = match typ {
                    "memory" => {
                        Arc::new(MemoryQueue::new(
                            String(name.to_string()),
                            exclusive,
                            auto_delete,
                            None,
                        ).await?)
                    }
                    "persistent" => {
                        let q = PersistentQueue::new(
                            String(name.to_string()),
                            self.storage.clone(),
                            exclusive,
                            auto_delete,
                            None,
                        ).await?;
                        q.restore().await?; // load messages from storage
                        Arc::new(q)  /*as QueueRef*/
                    }
                    _ => {
                        warn!("Unknown queue type '{}' in saved state", typ);
                        continue;
                    }
                };
                self.queues.insert(name.to_string(), queue);
            }

            debug!("Loaded broker state from storage");
        }

        Ok(())
    }  

    //////////////////////
    // Getter functions //
    //////////////////////


    /// Returns a reference to the exchange registry.
    ///
    /// This is primarily used by the management API to list exchanges and
    /// obtain their state. The returned `DashMap` can be accessed concurrently.
    pub fn exchanges(&self) -> &DashMap<String, ExchangeRef> {
        &self.exchanges
    }

    /// Returns a reference to the queue registry.
    ///
    /// This is primarily used by the management API to list queues and
    /// obtain their state. The returned `DashMap` can be accessed concurrently.
    pub fn queues(&self) -> &DashMap<String, QueueRef> {
        &self.queues
    }

    /// Returns a reference to the broker configuration.
    ///
    /// The configuration is immutable once the broker has been created.   
    pub fn config(&self) -> &BrokerConfig {
        &self.config
    }
}

