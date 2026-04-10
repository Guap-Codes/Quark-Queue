//! Cluster management and node state coordination.
//!
//! This module defines the core data structures and logic for clustering in
//! Quark-Queue. It manages the state of nodes within a cluster, including their
//! roles (Leader, Follower, Candidate), health status, and the Raft term number.
//!
//! The main component is the [`ClusterManager`], which oversees the cluster’s
//! lifecycle, integrates with the gossip protocol for membership dissemination,
//! and provides cluster state information to other parts of the broker.
//!
//! ## Overview
//!
//! * [`NodeState`] – Represents a single node’s view of another node’s state.
//! * [`NodeRole`] – Role of a node in the Raft‑like consensus protocol.
//! * [`ClusterManager`] – High‑level manager that spawns gossip tasks and
//!   maintains the node list.
//!
//! Clustering is enabled via the `cluster.enabled` configuration flag. When
//! enabled, the broker participates in a gossip‑based membership protocol and
//! can perform leader election and state replication (Raft is used internally).

use crate::config::ClusterConfig;
use crate::Result;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{info, debug, error};
use std::net::SocketAddr;

/// State information about a single node in the cluster.
///
/// This struct is exchanged between nodes via the gossip protocol and is also
/// used locally to track the status of peers. Each node maintains a list of
/// `NodeState` for all known members (including itself).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeState {
    /// Unique identifier of the node.
    pub id: String,
    /// Network address of the node (used for gossip and RPC).
    pub address: SocketAddr,
    /// Current role of the node (Leader, Follower, Candidate).
    pub role: NodeRole,
    /// Raft term number; incremented on each election.
    pub term: u64,
    /// Whether the node is considered healthy (responsive to pings).
    pub healthy: bool,
}

/// Role of a node in the Raft consensus algorithm.
///
/// * `Leader` – Handles all client requests and replicates log entries.
/// * `Follower` – Passively follows the leader and responds to RPCs.
/// * `Candidate` – Node that has started an election to become leader.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub enum NodeRole {
    /// Node is the current leader.
    Leader,
    /// Node is a follower, accepting updates from the leader.
    Follower,
    /// Node is campaigning to become leader.
    Candidate,
}

/// High‑level cluster manager.
///
/// The `ClusterManager` is responsible for:
/// * Maintaining the list of known cluster nodes.
/// * Starting and supervising the gossip protocol task.
/// * Providing cluster membership information to other components (e.g., for
///   health checks, monitoring, and replication).
///
/// It is created only when clustering is enabled in the configuration.
pub struct ClusterManager {
    /// Clustering configuration (immutable).
    config: Arc<ClusterConfig>,
    /// List of known peer nodes (excluding self). Protected by an `RwLock` for
    /// concurrent access from gossip and API handlers.
    nodes: Arc<RwLock<Vec<NodeState>>>,
    /// Identifier of this node.
    node_id: String,
}

impl ClusterManager {
    /// Creates a new cluster manager instance.
    ///
    /// # Arguments
    ///
    /// * `config` – The cluster configuration section from the broker config.
    ///
    /// # Returns
    ///
    /// A new `ClusterManager`, or an error if clustering is not enabled.
    ///
    /// # Errors
    ///
    /// * `BrokerError::Config` – if `config.enabled` is `false`.
    pub fn new(config: &ClusterConfig) -> Result<Self> {
        if !config.enabled {
            return Err(crate::BrokerError::Config("Clustering not enabled".into()));
        }

        // Use the node_id field directly instead of constructing from non-existent fields
        let node_id = config.node_id.clone();

        Ok(Self {
            config: Arc::new(config.clone()),
            nodes: Arc::new(RwLock::new(Vec::new())),
            node_id,
        })
    }

    /// Starts the cluster manager and its background tasks.
    ///
    /// This method does nothing if clustering is disabled (which is checked at
    /// construction time). When enabled, it:
    /// * Constructs the gossip protocol instance using `bind_addr` and `cluster_port`.
    /// * Spawns the gossip task to run in the background.
    ///
    /// # Returns
    ///
    /// `Ok(())` on success. Errors may arise from binding the gossip socket.
    pub async fn run(&self) -> Result<()> {
        if !self.config.enabled {
            return Ok(());
        }

        info!("Cluster manager starting for node {}", self.node_id);

        // Start gossip protocol
        // Construct gossip address from bind_addr and cluster_port
        let gossip_addr = format!("{}:{}", self.config.bind_addr, self.config.cluster_port);
        let gossip = crate::cluster::gossip::GossipProtocol::new(
            gossip_addr,
            self.node_id.clone(),
        ).await?; // Added .await? since new() is async

        tokio::spawn(async move {
            if let Err(e) = gossip.run().await {
                error!("Gossip protocol error: {}", e);
            }
        });

        Ok(())
    }

    /// Returns the number of nodes currently in the cluster.
    ///
    /// This count includes this node itself. It is used by the broker statistics
    /// and management API to report cluster size.
    ///
    /// # Note
    ///
    /// This method uses `blocking_read()` because it is called from synchronous
    /// contexts (e.g., the `stats()` method). If called from an async context,
    /// consider using `read().await` directly instead.
    pub fn node_count(&self) -> usize {
        // +1 for this node
        self.nodes.blocking_read().len() + 1
    }

    /// Returns the identifier of this node.
    pub fn node_id(&self) -> &str {
        &self.node_id
    }
}
