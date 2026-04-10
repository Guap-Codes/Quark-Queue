//! Management API and metrics for broker administration.
//!
//! This module provides two complementary facilities:
//!
//! * A RESTful HTTP management API (via [`api::ManagementServer`]) for inspecting and
//!   manipulating broker resources (exchanges, queues, bindings).
//! * A Prometheus metrics exporter (via [`metrics::init_prometheus`]) for monitoring
//!   broker performance and health.
//!
//! The management server runs independently from the main AMQP server and can be
//! configured separately. It must be supplied with a reference to the broker after
//! the broker has been created (using [`ManagementServer::set_broker`]).
//!
//! The metrics system is a global recorder that should be initialized once at startup.
//! After initialization, metrics can be gathered on demand (e.g., for the `/metrics`
//! endpoint) using [`metrics::gather_metrics`].

pub mod api;
pub mod metrics;

pub use api::ManagementServer;
pub use metrics::init_prometheus;
