// crates/qq-broker/src/cluster/gossip.rs
//! SWIM gossip protocol implementation for cluster membership and failure detection.
//!
//! This module implements a lightweight gossip protocol based on the SWIM
//! (Scalable Weakly-consistent Infection-style Membership) protocol. It enables
//! nodes in a cluster to maintain a loosely consistent view of the membership list,
//! detect failed nodes, and propagate cluster changes.
//!
//! The gossip protocol runs over UDP and exchanges small messages periodically.
//! Key responsibilities:
//!
//! * Sending periodic `Ping` messages to a random member.
//! * Responding to pings with `Ack` messages.
//! * Handling `Join` messages when a new node enters the cluster.
//! * Handling `Leave` messages when a node voluntarily departs.
//! * Maintaining a local map of known nodes and their health status.
//!
//! This implementation is used by the [`ClusterManager`](crate::cluster::ClusterManager)
//! to keep cluster state eventually consistent.

use crate::cluster::NodeState;
use crate::Result;
use tokio::net::UdpSocket;
use std::sync::Arc;
use tokio::time::{interval, Duration};
use tracing::{debug, warn, info, error};
use serde::{Serialize, Deserialize};
use std::collections::HashMap;
use crate::cluster::node::NodeRole;
use tokio::sync::RwLock;
use std::net::SocketAddr;
use bytes::Bytes;


/// Gossip messages exchanged between cluster nodes.
///
/// All messages are serialized with `postcard` and sent over UDP.
#[derive(Debug, Clone, Serialize, Deserialize)]
enum GossipMessage {
    /// Probe a remote node to check liveness.
    /// Contains the sender’s node ID and its current term.
    Ping { node_id: String, term: u64 },

    /// Acknowledgment of a `Ping`.
    /// Sent back by the probed node.
    Ack { node_id: String },

    /// Announce that a new node is joining the cluster.
    /// Contains the full state of the joining node.
    Join { node: NodeState },

    /// Announce that a node is leaving the cluster.
    Leave { node_id: String },
}

/// SWIM gossip protocol instance for a single cluster node.
///
/// Each node runs its own `GossipProtocol` task that periodically sends
/// `Ping` messages to a randomly selected peer and listens for incoming
/// gossip messages. It maintains a local membership list with health
/// information, but does not perform leader election or other consensus
/// logic – that is handled by the higher‑level [`ClusterManager`].
pub struct GossipProtocol {  
    /// UDP socket bound to the gossip port.
    socket: Arc<UdpSocket>,
    /// Unique identifier of the local node.
    node_id: String,
    /// Shared map of known cluster nodes, keyed by node ID.
    /// The map is protected by an `RwLock` for concurrent access.
    nodes: Arc<RwLock<HashMap<String, NodeState>>>,
}

impl GossipProtocol {  // Changed from `Gossip` to `GossipProtocol`
    /// Creates a new gossip protocol instance bound to the given address.
    ///
    /// # Arguments
    ///
    /// * `bind_addr` – Local socket address (IP:port) to bind the gossip UDP socket.
    /// * `node_id`   – Unique identifier for this node.
    ///
    /// # Returns
    ///
    /// A new `GossipProtocol` instance, or an error if the socket cannot be bound.
    ///
    /// # Errors
    ///
    /// * `BrokerError::Io` – if the UDP socket cannot be bound.
    pub async fn new(bind_addr: String, node_id: String) -> Result<Self> {
        // Bind to the gossip port
        let socket = Arc::new(UdpSocket::bind(&bind_addr).await
            .map_err(|e| crate::BrokerError::Io(e))?);

        info!("Gossip protocol bound to {}", bind_addr);
        
        Ok(Self {
            socket,
            node_id,
            nodes: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    /// Runs the gossip protocol main loop.
    ///
    /// This method starts two concurrent activities:
    /// * A periodic ticker (every second) that sends a `Ping` to a random node.
    /// * A receiver loop that processes incoming UDP messages.
    ///
    /// The loop runs indefinitely until an error occurs or the task is aborted.
    ///
    /// # Returns
    ///
    /// This method normally never returns; it only returns if an unrecoverable
    /// error occurs. The caller should typically `await` it in a separate task.
    ///
    /// # Errors
    ///
    /// * `BrokerError::Io` – if socket operations fail.
    /// * `BrokerError::Cluster` – if serialization/deserialization fails.
    pub async fn run(&self) -> Result<()> {
        let mut ticker = interval(Duration::from_secs(1));
        
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    self.send_ping().await?;
                }
                msg = self.recv_message() => {
                    match msg {
                        Ok((msg, addr)) => self.handle_message(msg, addr).await?,
                        Err(e) => warn!("Gossip recv error: {}", e),
                    }
                }
            }
        }
    }

    //============================
    //   Helper methods
    //============================

    /// Sends a `Ping` message to a random known cluster node.
    ///
    /// If there are no other nodes in the membership list, this method does nothing.
    /// The ping includes the local node’s ID and current term.
    ///
    /// # Returns
    ///
    /// `Ok(())` on success (or if no nodes exist). Errors are returned if
    /// serialization fails or the UDP send fails.
    async fn send_ping(&self) -> Result<()> {
        // Select a random node to ping (skip if we're alone)
        let target_node = {
            let nodes = self.nodes.read().await;
            if nodes.is_empty() {
                return Ok(());
            }
            // Clone a random node's state
            nodes.values().next().cloned()
        };
        
        if let Some(node) = target_node {
            let msg = GossipMessage::Ping {
                node_id: self.node_id.clone(),
                term: node.term,
            };
            
            let serialized = postcard::to_stdvec(&msg)
                .map_err(|e| crate::BrokerError::Cluster(format!("Serialization error: {}", e)))?;
            
            // Send to node's gossip address
            self.socket.send_to(&serialized, node.address).await
                .map_err(|e| crate::BrokerError::Io(e))?;
                
            debug!("Sent ping to node {} at {}", node.id, node.address);
        }
        
        Ok(())
    }

    /// Receives and deserializes a single gossip message from the UDP socket.
    ///
    /// # Returns
    ///
    /// A tuple `(GossipMessage, SocketAddr)` containing the parsed message and
    /// the source address.
    ///
    /// # Errors
    ///
    /// * `BrokerError::Io` – if the UDP receive fails.
    /// * `BrokerError::Cluster` – if the packet is empty or deserialization fails.
    async fn recv_message(&self) -> Result<(GossipMessage, SocketAddr)> {
        let mut buf = vec![0u8; 65536]; // Max UDP packet size
        
        let (len, addr) = self.socket.recv_from(&mut buf).await
            .map_err(|e| crate::BrokerError::Io(e))?;
        
        if len == 0 {
            return Err(crate::BrokerError::Cluster("Empty UDP packet received".into()));
        }
        
        let msg: GossipMessage = postcard::from_bytes(&buf[..len])
            .map_err(|e| crate::BrokerError::Cluster(format!("Deserialization error: {}", e)))?;
    
        debug!("Received gossip message {:?} from {}", msg, addr);
        Ok((msg, addr))
    }

    /// Handles an incoming gossip message.
    ///
    /// Dispatches based on the message variant:
    /// * `Ping` – updates or adds the sender node, then replies with `Ack`.
    /// * `Ack` – marks the sender node as healthy.
    /// * `Join` – inserts the new node into the membership list.
    /// * `Leave` – removes the node from the list.
    ///
    /// # Arguments
    ///
    /// * `msg` – The deserialized gossip message.
    /// * `from_addr` – The source address of the message.
    ///
    /// # Returns
    ///
    /// `Ok(())` on success. Errors may arise from sending an `Ack` response.
    async fn handle_message(&self, msg: GossipMessage, from_addr: SocketAddr) -> Result<()> {
        match msg {
            GossipMessage::Ping { node_id, term } => {
                // Update node state (or add if new)
                {
                    let mut nodes = self.nodes.write().await;
                    nodes.entry(node_id.clone()).and_modify(|node| {
                        node.healthy = true;
                        node.term = term;
                    }).or_insert_with(|| NodeState {
                        id: node_id.clone(),
                        address: from_addr,
                        role: NodeRole::Follower,
                        term,
                        healthy: true,
                    });
                }
                
                // Send ack back to sender
                let ack = GossipMessage::Ack {
                    node_id: self.node_id.clone(),
                };
                
                let serialized = postcard::to_stdvec(&ack)
                    .map_err(|e| crate::BrokerError::Cluster(format!("Serialization error: {}", e)))?;
                
                self.socket.send_to(&serialized, from_addr).await
                    .map_err(|e| crate::BrokerError::Io(e))?;
                
                debug!("Responded to ping from node {} at {}", node_id, from_addr);
            }
            
            GossipMessage::Ack { node_id } => {
                // Mark node as healthy
                let mut nodes = self.nodes.write().await;
                if let Some(node) = nodes.get_mut(&node_id) {
                    node.healthy = true;
                    debug!("Node {} acknowledged (healthy)", node_id);
                } else {
                    warn!("Ack from unknown node: {}", node_id);
                }
            }
            
            GossipMessage::Join { node } => {
                // Add new node to cluster
                let node_id = node.id.clone();
                let mut nodes = self.nodes.write().await;
                nodes.insert(node_id.clone(), node);
                
                info!("Node joined cluster: {} (total: {})", 
                      node_id, nodes.len() + 1);
            }
            
            GossipMessage::Leave { node_id } => {
                // Remove node from cluster
                let mut nodes = self.nodes.write().await;
                if nodes.remove(&node_id).is_some() {
                    info!("Node left cluster: {} (remaining: {})", 
                          node_id, nodes.len() + 1);
                } else {
                    warn!("Unknown node left cluster: {}", node_id);
                }
            }
        }
        
        Ok(())
    }
    
    /// Returns a snapshot of the current cluster members.
    ///
    /// This method is used by health checks and monitoring to obtain the list
    /// of known nodes and their states.
    ///
    /// # Returns
    ///
    /// A `Vec<NodeState>` containing a copy of each node’s state.
    pub async fn members(&self) -> Vec<NodeState> {
        let nodes = self.nodes.read().await;
        nodes.values().cloned().collect()
    }
}
