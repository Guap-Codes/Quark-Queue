//! Server listener modules for accepting client connections.
//!
//! This module provides the common [`Server`] trait and two concrete implementations:
//!
//! * [`tcp_server::TcpServer`] – Listens for plain TCP connections and speaks the
//!   AMQP 1.0 protocol over TCP.
//! * [`websocket::WsServer`] – Listens for TCP connections, upgrades them to
//!   WebSocket, and then tunnels AMQP frames over WebSocket.
//!
//! Both servers are designed to be run concurrently and share the same broker instance.
//! They implement the [`Server`] trait, which provides a uniform interface for starting,
//! stopping, and monitoring each server.

pub mod session;
pub mod tcp_server;
pub mod websocket;
use std::sync::Arc;
use tokio::sync::watch;

pub use tcp_server::TcpServer;
pub use websocket::WsServer;

/// Common interface for all connection servers.
///
/// A server is responsible for listening on a configured address, accepting incoming
/// connections, and handling the AMQP protocol (either directly over TCP or tunneled
/// over WebSocket). The trait is designed to be object‑safe so that different server
/// types can be managed polymorphically.
///
/// All methods are asynchronous and must be `Send + Sync` to allow the server to be
/// shared across tasks.
#[async_trait::async_trait]
pub trait Server: Send + Sync {
    /// Starts the server and begins accepting connections.
    ///
    /// This method should block until the server is stopped (either by a call to
    /// [`stop`](Server::stop) or by an external signal). It typically spawns tasks
    /// for each accepted connection.
    ///
    /// # Arguments
    /// * `broker` – The broker instance that will handle message routing and state.
    ///
    /// # Returns
    /// `Ok(())` when the server shuts down cleanly, or an error if binding or
    /// accepting fails.
    async fn run(&self, broker: Arc<crate::Broker>, shutdown_rx: watch::Receiver<()>) -> crate::Result<()>;
    
    /// Stops the server gracefully.
    ///
    /// This method signals the server to stop accepting new connections and
    /// should initiate shutdown of existing connections if possible.
    async fn stop(&self) -> crate::Result<()>;
   
    /// Returns the current number of active client connections.
    async fn connection_count(&self) -> usize;
}
