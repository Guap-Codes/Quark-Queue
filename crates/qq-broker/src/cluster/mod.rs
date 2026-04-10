//! Clustering and cluster membership management.
//!
//! This module provides the clustering functionality for Quark-Queue, enabling
//! multiple broker instances to form a cluster for high availability, load
//! distribution, and state replication.
//!
//! ## Overview
//!
//! The clustering subsystem consists of two main components:
//!
//! * **`gossip`** – A SWIM‑based gossip protocol that disseminates membership
//!   information, detects node failures, and maintains an eventually consistent
//!   view of the cluster.
//! * **`node`** – The cluster manager and node state definitions, including
//!   roles (Leader, Follower, Candidate) and Raft‑like term tracking. The
//!   [`ClusterManager`] coordinates the gossip task and provides cluster
//!   information to the rest of the broker.
//!
//! When clustering is enabled (via `cluster.enabled` in the configuration),
//! each node runs its own gossip protocol instance and maintains a list of
//! known peers. This information is used for leader election, replication,
//! and exposing cluster status through the management API.
//!
//! ## Public API
//!
//! The module re‑exports the primary types needed by other parts of the broker:
//!
//! * [`ClusterManager`] – High‑level manager for cluster operations.
//! * [`NodeState`] – State of a cluster node (ID, address, role, term, health).

pub mod gossip;
pub mod node;

pub use node::{ClusterManager, NodeState};
