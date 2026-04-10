//! # qqctl - Quark-Queue Command Line Interface
//!
//! This is the main entry point for the `qqctl` CLI tool, which provides a
//! command‑line interface to manage a Quark‑Queue broker. It can create and
//! delete queues and exchanges, inspect broker status, and perform other
//! administrative tasks.
//!
//! # Usage
//!
//! ```bash
//! qqctl --help
//! qqctl queue list
//! qqctl exchange create --name my-exchange --type topic
//! qqctl broker stats
//! ```
//!
//! # Configuration
//!
//! The CLI reads a configuration file from `~/.config/quark-queue/qqctl.toml`
//! (see [`CONFIG_PATH`]). If the file does not exist, a default configuration
//! is created on first run. Command‑line arguments override the corresponding
//! configuration settings.
//!
//! # Authentication
//!
//! If an `auth_token` is set in the configuration, it is sent as a Bearer token
//! in the `Authorization` header of all API requests.

use clap::{Parser, Subcommand, CommandFactory};
use colored::Colorize;
use commands::{queue::QueueCommand, exchange::ExchangeCommand, broker::BrokerCommand};
use config::{CliConfig, CONFIG_PATH};
use tracing::{error, info, debug};
use std::time::Duration;

mod commands;
mod config;

type Result<T> = std::result::Result<T, anyhow::Error>;

/// Quark-Queue CLI - Manage your message broker
#[derive(Parser)]
#[command(name = "qqctl")]
#[command(about = "Quark-Queue Management CLI", long_about = None, version)]
struct Cli {
    /// Subcommand to execute
    #[command(subcommand)]
    command: Commands,

    /// Management API endpoint (overrides config)
    ///
    /// Can also be set via the environment variable `QQ_API_URL`.
    #[arg(short, long, global = true, env = "QQ_API_URL")]
    api_url: Option<String>,

    /// Timeout for API requests (seconds)
    #[arg(short, long, global = true, default_value = "30")]
    timeout: u64,

    /// Output format (overides config)
    #[arg(short = 'o', long, global = true, value_enum, default_value = "table")]
    output: OutputFormat,

    /// Enable debug logging
    #[arg(short = 'D', long, global = true)]
    debug: bool,

    /// Dump raw API responses to stderr
    #[arg(long, global = true)]
    raw: bool,
}

/// Output format for commands that return data.
///
/// This controls how the CLI formats the output of successful API responses.
/// The default is `Table`.
#[derive(Debug, Clone, PartialEq, Copy, clap::ValueEnum)]
enum OutputFormat {
    /// Human‑readable table (aligned columns)
    Table,
    /// JSON format (compact)
    Json,
    /// YAML format
    Yaml,
    /// Pretty‑printed JSON with indentation
    Pretty,
}

/// Available subcommands of `qqctl`.
#[derive(Subcommand)]
enum Commands {
    /// Queue management commands (list, create, delete, purge)
    #[command(subcommand)]
    Queue(QueueCommand),

    /// Exchange management commands (list, create, delete)
    #[command(subcommand)]
    Exchange(ExchangeCommand),

    /// Broker management commands (stats, health, etc.)
    #[command(subcommand)]
    Broker(BrokerCommand),

    /// Generate shell completion
    Completion {
        /// Shell type (bash, zsh, fish, etc.)
        #[arg(value_enum)]
        shell: clap_complete::Shell,
    },

    /// Show configuration information
    Config {
        /// Show only the default config file path
        #[arg(long)]
        path: bool,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    // Initialize logging
    let filter = if cli.debug {
        "qq_cli=debug,reqwest=debug"
    } else {
        "qq_cli=info"
    };
    tracing_subscriber::fmt::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new(filter))
        .init();

    // Load or create config
    let mut config = if let Ok(cfg) = CliConfig::load() {
        cfg
    } else {
        debug!("No config found, creating default at {}", CONFIG_PATH);
        let default = CliConfig::default();
        default.save().await?;
        default
    };

    // Override with CLI args
    if let Some(url) = &cli.api_url {
        config.api_url = url.clone();
    }
    config.timeout = Duration::from_secs(cli.timeout);

    // Dispatch command
    match cli.command {
        Commands::Queue(cmd) => commands::queue::execute(cmd, &config, cli.output, cli.raw).await,
        Commands::Exchange(cmd) => commands::exchange::execute(cmd, &config, cli.output, cli.raw).await,
        Commands::Broker(cmd) => commands::broker::execute(cmd, &config, cli.output, cli.raw).await,
        
        Commands::Completion { shell } => {
            let mut cmd = Cli::command();
            let name = cmd.get_name().to_string();
            clap_complete::generate(shell, &mut cmd, name, &mut std::io::stdout());
            Ok(())
        }
        
        Commands::Config { path } => {
            if path {
                println!("{}", CONFIG_PATH);
            } else {
                println!("{}", serde_json::to_string_pretty(&config)?);
            }
            Ok(())
        }
    }
}

/// Prints a formatted success message in green with a checkmark.
///
/// # Example
/// ```
/// success("Queue created");
/// // Output: ✓ Queue created (in green)
/// ```
pub fn success(msg: impl AsRef<str>) {
    println!("{}", format!("✓ {}", msg.as_ref()).green());
}

/// Prints a formatted error message in red with a cross.
///
/// The message is written to stderr.
///
/// # Example
/// ```
/// error_msg("Queue not found");
/// // Output to stderr: ✗ Queue not found (in red)
/// ```
pub fn error_msg(msg: impl AsRef<str>) {
    eprintln!("{}", format!("✗ {}", msg.as_ref()).red());
}

/// Prints a formatted warning message in yellow with a warning symbol.
///
/// # Example
/// ```
/// warning("Configuration file missing, using defaults");
/// // Output: ⚠ Configuration file missing, using defaults (in yellow)
/// ```
pub fn warning(msg: impl AsRef<str>) {
    println!("{}", format!("⚠ {}", msg.as_ref()).yellow());
}

/// Prints the raw API response if the `--raw` flag was set.
///
/// This is used by command implementations to optionally show the exact
/// JSON/YAML/whatever returned by the broker.
///
/// # Arguments
/// * `raw` – The raw response string.
/// * `print_raw` – Whether to actually print (usually the value of `cli.raw`).
pub fn print_raw_response(raw: &str, print_raw: bool) {
    if print_raw {
        println!("{}", "=== Raw API Response ===".dimmed());
        println!("{}", raw);
        println!("{}", "========================".dimmed());
    }
}
