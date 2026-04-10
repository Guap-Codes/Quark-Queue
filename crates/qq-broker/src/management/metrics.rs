// crates/qq-broker/src/management/metrics.rs
//! Prometheus metrics exporter for the broker.
//!
//! This module sets up a Prometheus metrics recorder that can be used throughout
//! the broker to collect and expose metrics. It provides a global handle that
//! can be used to render a snapshot of all metrics in the Prometheus text format
//! for an HTTP endpoint (e.g., `/metrics`).
//!
//! The exporter runs as a background Tokio task and periodically updates the
//! metrics registry. The [`gather_metrics`] function can be called from any
//! asynchronous context to obtain the current metrics payload.
//!
//! # Metrics
//!
//! The following metrics are described (and thus appear with help text in the
//! Prometheus output):
//!
//! * `qq_broker.messages.routed.total` – counter of messages routed through exchanges.
//! * `qq_broker.messages.enqueued.total` – counter of messages enqueued into queues.
//! * `qq_broker.messages.dequeued.total` – counter of messages dequeued from queues.
//! * `qq_broker.queues.count` – gauge of the number of queues.
//! * `qq_broker.exchanges.count` – gauge of the number of exchanges.
//! * `qq_broker.connections.active` – gauge of active client connections.
//! * `qq_broker.storage.write.duration` – histogram of storage write durations.
//! * `qq_broker.storage.read.duration` – histogram of storage read durations.
//!
//! # Panics
//!
//! [`init_prometheus`] will panic if:
//! * The Prometheus recorder cannot be built (e.g., due to misconfiguration).
//! * Another metrics recorder has already been installed globally.
//! * The global handle has already been set (should only be called once).
//!
//! # Example
//!
//! ```no_run
//! use qq_broker::management::metrics;
//!
//! // Initialize once at startup.
//! metrics::init_prometheus();
//!
//! // Later, in an HTTP handler:
//! let (status, body) = metrics::gather_metrics().await;
//! ```

use metrics::{describe_counter, describe_gauge, describe_histogram};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use std::sync::OnceLock;

// Global Prometheus handle, used to render metrics on demand.
static PROMETHEUS_HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();

/// Initializes the global Prometheus metrics recorder.
///
/// This function must be called exactly once, before any metrics are recorded.
/// It performs the following steps:
/// 1. Builds a Prometheus recorder and its associated background exporter task.
/// 2. Retrieves a handle to the recorder (for later rendering).
/// 3. Installs the recorder as the global metrics recorder.
/// 4. Spawns the exporter task to run in the background.
/// 5. Stores the handle in a global `OnceLock`.
/// 6. Describes all metrics that will be used (providing help text).
///
/// # Panics
///
/// Panics if:
/// * The recorder cannot be built.
/// * Another global recorder has already been installed.
/// * The global handle has already been set (i.e., if called twice).
pub fn init_prometheus() {
    // Build the recorder and exporter future
    let (recorder, exporter_future) = PrometheusBuilder::new()
        .build()
        .expect("Failed to build Prometheus recorder");

    // Get the handle BEFORE installing the recorder
    let handle = recorder.handle();

    // Install the recorder globally
    metrics::set_global_recorder(recorder)
        .expect("Failed to install Prometheus recorder");

    // Spawn the exporter future to run in the background
    tokio::spawn(exporter_future);

    // Store the handle globally
    if let Err(already_set) = PROMETHEUS_HANDLE.set(handle) {
        panic!("Prometheus handle already initialized: {:?}", already_set);
    }

    // Describe metrics (adds help text to the Prometheus output)
    describe_counter!("qq_broker.messages.routed.total", "Total messages routed");
    describe_counter!("qq_broker.messages.enqueued.total", "Total messages enqueued");
    describe_counter!("qq_broker.messages.dequeued.total", "Total messages dequeued");
    
    describe_gauge!("qq_broker.queues.count", "Number of queues");
    describe_gauge!("qq_broker.exchanges.count", "Number of exchanges");
    describe_gauge!("qq_broker.connections.active", "Active connections");
    
    describe_histogram!("qq_broker.storage.write.duration", "Storage write duration");
    describe_histogram!("qq_broker.storage.read.duration", "Storage read duration");
}

/// Gathers the current metrics snapshot in Prometheus text format.
///
/// This function returns a tuple suitable for use with Axum handlers:
/// an HTTP status code and a string containing the metrics payload.
///
/// If the metrics system has been initialized, the status is `200 OK` and
/// the body contains the rendered metrics. If not initialized, the status
/// is `500 Internal Server Error` and the body contains an error message.
pub async fn gather_metrics() -> (axum::http::StatusCode, String) {
    match PROMETHEUS_HANDLE.get() {
        Some(handle) => {
            let metrics = handle.render();
            (axum::http::StatusCode::OK, metrics)
        }
        None => (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            "Prometheus metrics not initialized".to_string(),
        ),
    }
}

