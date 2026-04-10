//! Client-side metrics and telemetry.
//!
//! This module provides lightweight instrumentation for the Quark‑Queue client
//! using the [`metrics`] crate. It defines counters, histograms, and gauges to
//! monitor client activity, which can be exported to various backends such as
//! Prometheus, StatsD, or `stdout`.
//!
//! The metrics are described once (via [`init_metrics`]) to provide human‑readable
//! help text. After that, the recording functions (e.g., [`record_message_published`])
//! can be called from anywhere in the client code to increment counters or
//! observe durations.

use metrics::{counter, histogram, gauge, describe_counter, describe_histogram, describe_gauge};

/// Initialises metric descriptors for all client metrics.
///
/// This function should be called exactly once at client startup (e.g., in the
/// library initialisation) to provide descriptions for each metric. It does
/// not affect the actual recording of metrics.
pub fn init_metrics() {
    describe_counter!(
        "qq.messages.published.total",
        "Total number of messages published"
    );
    describe_counter!(
        "qq.messages.received.total",
        "Total number of messages received"
    );
    describe_histogram!(
        "qq.send.duration.seconds",
        "Time to send a message"
    );
    describe_histogram!(
        "qq.receive.duration.seconds",
        "Time to receive a message"
    );
    describe_gauge!(
        "qq.connections.active",
        "Number of active connections"
    );
    describe_gauge!(
        "qq.sessions.active",
        "Number of active sessions"
    );
}

/// Records one published message by incrementing the `qq.messages.published.total` counter.
#[inline]
pub fn record_message_published() {
    counter!("qq.messages.published.total").increment(1);
}

/// Records one received message by incrementing the `qq.messages.received.total` counter.
#[inline]
pub fn record_message_received() {
    counter!("qq.messages.received.total").increment(1);
}

/// Observes the duration of a message send operation.
///
/// The duration is recorded in seconds as a floating‑point value.
#[inline]
pub fn record_send_duration(duration: std::time::Duration) {
    histogram!("qq.send.duration.seconds").record(duration.as_secs_f64());
}

/// Observes the duration of a message receive operation.
///
/// The duration is recorded in seconds as a floating‑point value.
#[inline]
pub fn record_receive_duration(duration: std::time::Duration) {
    histogram!("qq.receive.duration.seconds").record(duration.as_secs_f64());
}

/// Increments the gauge of active connections by 1.
#[inline]
pub fn increment_connections() {
    gauge!("qq.connections.active").increment(1.0);
}

/// Decrements the gauge of active connections by 1.
#[inline]
pub fn decrement_connections() {
    gauge!("qq.connections.active").decrement(1.0);
}

/// Increments the gauge of active sessions by 1.
#[inline]
pub fn increment_sessions() {
    gauge!("qq.sessions.active").increment(1.0);
}

/// Decrements the gauge of active sessions by 1.
#[inline]
pub fn decrement_sessions() {
    gauge!("qq.sessions.active").decrement(1.0);
}

