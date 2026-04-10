//! Broker configuration management.
//!
//! This module defines the configuration structures for the Quark-Queue broker.
//! Configuration is loaded from TOML files and can be programmatically created
//! or modified. The main entry point is [`BrokerConfig`], which aggregates
//! settings for networking, storage, management API, clustering, and logging.
//!
//! # Example
//!
//! ```toml
//! [server]
//! bind_addr = "0.0.0.0"
//! amqp_port = 5672
//! max_frame_size = 1048576
//!
//! [storage]
//! backend = "RocksDB"
//! path = "/var/lib/quark-queue/data"
//!
//! [management]
//! enabled = true
//! port = 8080
//!
//! [cluster]
//! enabled = false
//!
//! [logging]
//! level = "info"
//! format = "Pretty"
//! ```
//!
//! Default configurations are provided for all sections; they can be obtained
//! via [`BrokerConfig::default_config()`] and then selectively overridden.

use crate::broker::BrokerError;
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;
use crate::Result;
use qq_types::Uuid;

/// Complete configuration for a Quark-Queue broker instance.
///
/// This struct aggregates all subsections that control the broker’s behaviour.
/// It can be loaded from a TOML file using [`BrokerConfig::load()`] or created
/// programmatically.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerConfig {
    /// Server (network listener) configuration.
    pub server: ServerConfig,
    /// Storage backend configuration (e.g., RocksDB, in‑memory).
    pub storage: StorageConfig,
    /// HTTP management API configuration.
    pub management: ManagementConfig,
    /// Cluster membership and consensus configuration.
    pub cluster: ClusterConfig,
    /// Logging and telemetry configuration.
    pub logging: LogConfig,
}

/// Network listener settings for AMQP and WebSocket.
///
/// Controls the addresses, ports, TLS, and protocol‑level limits.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    /// IP address to bind the TCP listener (e.g., `"0.0.0.0"`, `"127.0.0.1"`).
    pub bind_addr: String,
    /// Optional IP address and port for WebSocket listener.
    /// If `None`, WebSocket support is disabled.
    pub ws_bind_addr: Option<String>,
    /// Port for the AMQP 1.0 TCP listener (default: 5672).
    pub amqp_port: u16,
    /// Enable TLS encryption for both TCP and WebSocket connections.
    pub tls_enabled: bool,
    /// Path to the TLS certificate file (PEM format).
    /// Required if `tls_enabled` is true.
    pub tls_cert: Option<String>,
    /// Path to the TLS private key file (PEM format).
    /// Required if `tls_enabled` is true.
    pub tls_key: Option<String>,
   /// Enable TLS encryption for WebSocket connections.
    /// If `None`, uses the same setting as `tls_enabled`.
    pub ws_tls_enabled: Option<bool>,
    /// Path to the TLS certificate file for WebSocket (PEM format).
    /// If `None`, uses `tls_cert`.
    pub ws_tls_cert: Option<String>,
    /// Path to the TLS private key file for WebSocket (PEM format).
    /// If `None`, uses `tls_key`.
    pub ws_tls_key: Option<String>,
    /// Maximum allowed AMQP frame size in bytes (default: 1 MiB).
    pub max_frame_size: u32,
    /// Connection idle timeout after which a client is disconnected.
    #[serde(with = "humantime_serde")]
    pub idle_timeout: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1".to_string(),
            ws_bind_addr: None,
            amqp_port: 5672,
            tls_enabled: false,
            tls_cert: None,
            tls_key: None,
            ws_tls_enabled: None,
            ws_tls_cert: None,
            ws_tls_key: None,
            max_frame_size: 1024 * 1024, // 1MB
            idle_timeout: Duration::from_secs(300),
        }
    }
}

impl ServerConfig {
    /// Get effective WebSocket certificate path
    pub fn ws_cert_path(&self) -> Option<&str> {
        self.ws_tls_cert.as_deref().or(self.tls_cert.as_deref())
    }
    
    /// Get effective WebSocket key path  
    pub fn ws_key_path(&self) -> Option<&str> {
        self.ws_tls_key.as_deref().or(self.tls_key.as_deref())
    }
}

/// Configuration for the persistent storage backend.
///
/// Selects the backend type and provides backend‑specific options.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    /// Which storage backend to use.
    pub backend: StorageBackend,
    /// Filesystem path for embedded backends (RocksDB) or connection string
    /// for network databases (PostgreSQL).
    pub path: String,
    /// If true, force synchronous writes to disk (durability over performance).
    pub sync_writes: bool,
    /// Cache size in megabytes for the storage engine.
    pub cache_size_mb: usize,
}

/// Supported storage backends.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum StorageBackend {
    /// In‑memory only; data is lost on restart.
    Memory,
    /// Embedded RocksDB (persistent, key‑value).
    RocksDB,
    /// PostgreSQL relational database (requires external server).
    PostgreSQL,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            backend: StorageBackend::RocksDB,
            path: "/var/lib/quark-queue/data".to_string(),
            sync_writes: false,
            cache_size_mb: 128,
        }
    }
}

/// Configuration for the HTTP management API.
///
/// Controls whether the API is enabled, its network binding, and metrics.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManagementConfig {
    /// Enable the HTTP management API (default: true).
    pub enabled: bool,
    /// IP address to bind the HTTP listener (e.g., `"127.0.0.1"`).
    pub bind_addr: String,
    /// Port for the HTTP API (default: 8080).
    pub port: u16,
    /// Enable Prometheus metrics exposition.
    pub prometheus_enabled: bool,
    /// HTTP path where Prometheus metrics are served (e.g., `"/metrics"`).
    pub prometheus_path: String,
}

impl Default for ManagementConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            bind_addr: "127.0.0.1".to_string(),
            port: 8080,
            prometheus_enabled: true,
            prometheus_path: "/metrics".to_string(),
        }
    }
}

/// Configuration for cluster membership and consensus.
///
/// When enabled, the broker participates in a Raft‑based cluster.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterConfig {
    /// Enable clustering mode.
    pub enabled: bool,
    /// Unique identifier for this node within the cluster.
    /// Automatically generated if not provided.
    pub node_id: String,
    /// IP address to bind the cluster communication socket (gossip + Raft).
    pub bind_addr: String,
    /// Port for cluster communication.
    pub cluster_port: u16,
    /// List of seed node addresses (e.g., `"192.168.1.10:5673"`) used for
    /// joining an existing cluster.
    pub seeds: Vec<String>,
    /// Election timeout for Raft leader election.
    #[serde(with = "humantime_serde")]
    pub election_timeout: Duration,
    /// Heartbeat interval between leader and followers.
    #[serde(with = "humantime_serde")]
    pub heartbeat_interval: Duration,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            node_id: format!("node-{}", Uuid::new_v4()),
            bind_addr: "127.0.0.1".to_string(),
            cluster_port: 5673,
            seeds: vec![],
            election_timeout: Duration::from_millis(1500),
            heartbeat_interval: Duration::from_millis(500),
        }
    }
}

/// Logging configuration.
///
/// Controls log verbosity, output format, and optional file output.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogConfig {
    /// Log level (e.g., `"error"`, `"warn"`, `"info"`, `"debug"`, `"trace"`).
    pub level: String,
    /// Log output format.
    pub format: LogFormat,
    /// Optional file path to write logs; if `None`, logs go to stderr.
    pub file: Option<String>,
}

/// Log output format.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum LogFormat {
    /// Human‑readable, coloured output (default).
    Pretty,
    /// Structured JSON lines (suitable for machine parsing).
    Json,
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            level: "info".to_string(),
            format: LogFormat::Pretty,
            file: None,
        }
    }
}

impl BrokerConfig {
    /// Loads a configuration from a TOML file.
    ///
    /// # Arguments
    ///
    /// * `path` – Path to the TOML configuration file.
    ///
    /// # Errors
    ///
    /// Returns `BrokerError::Config` if the file cannot be read or parsed.
    ///
    /// # Example
    ///
    /// ```
    /// let config = BrokerConfig::load("broker.toml")?;
    /// ```
    pub fn load<P: AsRef<Path>>(path: P) -> Result<Self> {
        let contents = std::fs::read_to_string(path)
            .map_err(|e| crate::BrokerError::Config(format!("Failed to read config: {}", e)))?;
        
        let config: Self = toml::from_str(&contents)
            .map_err(|e| crate::BrokerError::Config(format!("Failed to parse config: {}", e)))?;

        Ok(config)
    }

    /// Saves the configuration to a TOML file.
    ///
    /// The file is written with pretty formatting (human‑readable).
    ///
    /// # Arguments
    ///
    /// * `path` – Destination file path.
    ///
    /// # Errors
    ///
    /// Returns `BrokerError::Config` if serialization or file writing fails.
    pub fn save<P: AsRef<Path>>(&self, path: P) -> Result<()> {
        let contents = toml::to_string_pretty(self)
            .map_err(|e| crate::BrokerError::Config(format!("Failed to serialize config: {}", e)))?;
        
        std::fs::write(path, contents)
            .map_err(|e| crate::BrokerError::Config(format!("Failed to write config: {}", e)))?;
        
        Ok(())
    }


    /// Generates a default configuration.
    ///
    /// All subsections are initialized with their respective `Default` values.
    /// This is useful as a starting point for manual tweaking.
    pub fn default_config() -> Self {
        Self {
            server: ServerConfig::default(),
            storage: StorageConfig::default(),
            management: ManagementConfig::default(),
            cluster: ClusterConfig::default(),
            logging: LogConfig::default(),
        }
    }
}
