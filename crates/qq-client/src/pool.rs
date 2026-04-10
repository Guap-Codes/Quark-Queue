//! Connection pooling for efficient resource usage.
//!
//! This module provides a connection pool for AMQP connections, allowing
//! multiple sessions to share a set of underlying connections. It manages
//! connection lifecycle, health checks, and enforces a maximum connection
//! limit. The implementation is based on the `deadpool` crate.

use crate::{Connection, connection::ConnectionConfig, ClientError, Result};
use deadpool::managed::{Manager, Metrics, Object, Pool, PoolError, RecycleResult, RecycleError, Status};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, warn};

/// Configuration for the connection pool.
///
/// Controls the size, idle behaviour, timeouts, and health‑check settings of the pool.
#[derive(Debug, Clone)]
pub struct PoolConfig {
    /// Maximum number of connections allowed in the pool.
    pub max_connections: usize,
    /// Minimum number of idle connections to keep alive.
    pub min_idle: usize,
    /// Timeout for acquiring a connection.
    pub timeout: Duration,
    /// Whether to run periodic health checks on idle connections.
    pub health_check: bool,
    /// Interval between health checks.
    pub health_check_interval: Duration,
}

impl Default for PoolConfig {
    /// Creates a default pool configuration with:
    /// - `max_connections = 10`
    /// - `min_idle = 2`
    /// - `timeout = 30 seconds`
    /// - `health_check = true`
    /// - `health_check_interval = 300 seconds`
    fn default() -> Self {
        Self {
            max_connections: 10,
            min_idle: 2,
            timeout: Duration::from_secs(30),
            health_check: true,
            health_check_interval: Duration::from_secs(300),
        }
    }
}

/// Manager for creating and recycling AMQP connections.
///
/// Implements the `deadpool::managed::Manager` trait to handle connection
/// creation and validation before returning a connection to the pool.s
#[derive(Clone)]
pub struct ConnectionManager {
    config: ConnectionConfig,
}

impl ConnectionManager {
    /// Creates a new `ConnectionManager` that will use the given configuration
    /// to establish AMQP connections.
    pub fn new(config: ConnectionConfig) -> Self {
        Self { config }
    }
}

impl Manager for ConnectionManager {
    type Type = Arc<Connection>;
    type Error = ClientError;

   /// Asynchronously creates a new AMQP connection.
   ///
   /// The connection is opened using the stored configuration and wrapped in an `Arc`.
   fn create(&self) -> impl Future<Output = Result<Self::Type>> + Send {
        let config = self.config.clone();
        async move {
            let conn = Connection::open_with_config(config).await?;
            debug!("Created new AMQP connection");
            Ok(Arc::new(conn))
        }
    }

    /// Checks whether an existing connection is still healthy before returning it to the pool.
    ///
    /// If the connection is closed, it is discarded (recycle error). Otherwise it is kept.
    fn recycle(&self, conn: &mut Arc<Connection>, _metrics: &Metrics) -> impl Future<Output = RecycleResult<Self::Error>> + Send {
        let is_open = conn.is_open();
        async move {
            if is_open {
                debug!("Recycling healthy connection");
                Ok(())
            } else {
                warn!("Connection is closed, discarding from pool");
                Err(RecycleError::from(ClientError::ConnectionClosed {
                    reason: "Connection is closed".into()
                }))
            }
        }
    }
}

/// A pool of AMQP connections.
///
/// This struct manages a set of reusable AMQP connections. It supports
/// automatic connection creation, recycling, health checks, and configurable
/// limits. Use `ConnectionPool::get()` to obtain a connection that will be
/// automatically returned to the pool when dropped.
pub struct ConnectionPool {
    pool: Pool<ConnectionManager>,
    config: PoolConfig,
}

impl ConnectionPool {
    /// Creates a new connection pool with the given configuration and base
    /// connection settings.
    ///
    /// The pool will be initialised with the minimum number of idle connections
    /// (`config.min_idle`) pre‑created.
    ///
    /// # Arguments
    /// * `config` – Pool behaviour settings (size, timeouts, health checks).
    /// * `base_config` – Connection parameters (host, port, SASL credentials, etc.).
    ///
    /// # Returns
    /// * `Ok(Arc<Self>)` – A reference‑counted pool instance.
    /// * `Err(ClientError)` – If the pool builder fails or pre‑creation of idle connections fails.
    pub async fn new(config: PoolConfig, base_config: ConnectionConfig) -> Result<Arc<Self>> {
        let manager = ConnectionManager::new(base_config);
        
        let timeouts = deadpool::managed::Timeouts {
            create: Some(config.timeout),
            wait: Some(config.timeout),
            recycle: Some(config.timeout),
        };
        
        let pool = Pool::builder(manager)
            .max_size(config.max_connections)
            .timeouts(timeouts)
            .build()
            .map_err(|_| ClientError::PoolExhausted)?;

        let min_idle = config.min_idle;
        let pool_arc = Arc::new(Self { pool, config });

        // Pre‑create the minimum number of idle connections
        let mut handles = Vec::new();
        for _ in 0..min_idle {
            let pool = pool_arc.pool.clone();
            handles.push(tokio::spawn(async move {
                pool.get().await.map_err(|e| {
                    error!("Failed to pre-create connection: {}", e);
                    ClientError::PoolExhausted
                })?;
                Ok::<_, ClientError>(())
            }));
        }

        for handle in handles {
            let inner_result = handle.await.map_err(|e| ClientError::InvalidState(e.to_string()))?;
            inner_result?;
        }

        debug!("Connection pool initialized with {} connections", min_idle);
        Ok(pool_arc)
    }  
    
    /// Acquires a connection from the pool.
    ///
    /// The returned object automatically returns to the pool when dropped.
    /// If no connection is available within the configured timeout, an error is returned.
    ///
    /// # Returns
    /// * `Ok(Object<ConnectionManager>)` – A managed connection object.
    /// * `Err(ClientError::PoolExhausted)` – If the pool is exhausted and the timeout is reached.
    pub async fn get(&self) -> Result<Object<ConnectionManager>> {
        self.pool.get().await.map_err(|e| {
            error!("Failed to get connection: {}", e);
            ClientError::PoolExhausted
        })
    }

    /// Returns statistics about the pool.
    ///
    /// The returned `Status` includes information such as the number of
    /// connections currently in use, idle, and total.
    pub fn status(&self) -> Status {
        self.pool.status()
    }
}


