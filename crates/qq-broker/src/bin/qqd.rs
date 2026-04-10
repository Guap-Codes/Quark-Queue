//! Quark-Queue Broker Daemon
//!
//! This is the main entry point for running a Quark-Queue broker instance.
//! The daemon loads configuration from a TOML file, initializes the broker,
//! and manages its lifecycle, including graceful shutdown on SIGINT/SIGTERM.
//!
//! # Usage
//!
//! ```bash
//! qqd --config broker.toml
//! ```
//!
//! Command-line arguments can override configuration options. See [`Args`] for details.

use clap::Parser;
use qq_broker::{Broker, BrokerConfig};
use tokio::signal;
use tracing::{info, error};
use tracing_subscriber::{fmt, EnvFilter};
use std::path::PathBuf;

/// Command-line arguments for the Quark-Queue broker daemon.
///
/// These arguments can be used to override the configuration file and adjust
/// runtime behavior such as logging verbosity.
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Path to the broker configuration file.
    ///
    /// The configuration file must be in TOML format and contain the
    /// necessary settings for the broker, including server, storage,
    /// management API, and clustering options.
    #[arg(short, long, default_value = "/etc/quark-queue/broker.toml")]
    config: PathBuf,

    /// Override the TCP bind address.
    ///
    /// This will replace the `server.bind_addr` setting from the configuration
    /// file. The format should be an IP address, e.g. "0.0.0.0" or "127.0.0.1".
    #[arg(short, long)]
    bind: Option<String>,

    /// Enable debug-level logging for the broker and protocol crates.
    ///
    /// When enabled, sets the log level for `qq_broker` and `qq_protocol`
    /// to `debug`. The overall log level can still be controlled via the
    /// `RUST_LOG` environment variable.
    #[arg(short, long)]
    debug: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    // --------------------------------------------------------------------
    // Logging initialization
    // --------------------------------------------------------------------
    let filter = if args.debug {
        EnvFilter::from_default_env()
            .add_directive("qq_broker=debug".parse()?)
            .add_directive("qq_protocol=debug".parse()?)
    } else {
        EnvFilter::from_default_env()
            .add_directive("qq_broker=info".parse()?)
    };

    fmt::fmt()
        .with_env_filter(filter)
        .init();

    info!("Starting Quark-Queue daemon v{}", env!("CARGO_PKG_VERSION"));

    // --------------------------------------------------------------------
    // Configuration loading
    // --------------------------------------------------------------------
    let mut config = BrokerConfig::load(&args.config)?;

    if let Some(bind) = args.bind {
        config.server.bind_addr = bind;
    }

    // --------------------------------------------------------------------
    // Broker initialization and execution
    // --------------------------------------------------------------------
    let broker = Broker::new(config).await?;

    // The broker's run method internally waits for a shutdown signal
    // (Ctrl+C) and handles graceful shutdown. It will return only after
    // the broker has stopped.
    if let Err(e) = broker.run().await {
        error!("Broker error: {}", e);
        std::process::exit(1);
    }

    info!("Quark-Queue daemon stopped");
    Ok(())
}

