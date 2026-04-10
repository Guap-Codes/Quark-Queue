//! Broker management commands for `qqctl`.
//!
//! This module provides subcommands to query and manage the broker itself:
//! * `status` – show the current broker state (starting, running, etc.)
//! * `health` – perform a health check
//! * `stats` – retrieve detailed broker statistics
//! * `config` – show the broker's configuration (currently placeholder)

use super::print_formatted;
use crate::{Result, OutputFormat, config::RequestContext};
use serde_json::json;
use crossterm::style::Stylize;
use clap::Subcommand;

/// Broker management commands
#[derive(Subcommand)]
pub enum BrokerCommand {
    /// Show current broker status (state, uptime, etc.)
    Status,

    /// Check broker health (returns `{"status": "ok"}` if healthy)
    Health,

    /// Show detailed broker statistics (queues, exchanges, connections, etc.)
    Stats,

    /// Show broker configuration (currently shows only API connection info)
    Config,
}

/// Execute a broker subcommand.
///
/// # Arguments
/// * `cmd` – The subcommand to execute.
/// * `config` – CLI configuration (used to build the request context).
/// * `format` – Output format (table, json, etc.).
/// * `raw` – If true, print the raw API response.
pub async fn execute(
    cmd: BrokerCommand,
    config: &crate::config::CliConfig,
    format: OutputFormat,
    raw: bool,
) -> Result<()> {
    let ctx = RequestContext::from_config(config);

    match cmd {
        BrokerCommand::Status => get_status(&ctx, format, raw).await,
        BrokerCommand::Health => check_health(&ctx, format, raw).await,
        BrokerCommand::Stats => get_stats(&ctx, format, raw).await,
        BrokerCommand::Config => get_config(&ctx, format, raw).await,
    }
}

/// Fetch and display broker status.
async fn get_status(ctx: &RequestContext, format: OutputFormat, raw: bool) -> Result<()> {
    let response = ctx.get("/stats").send().await?;
    
    if !response.status().is_success() {
        let error = response.json::<serde_json::Value>().await?;
        anyhow::bail!("Failed to get broker status: {}", error["error"]);
    }
    
    let status = response.json::<serde_json::Value>().await?;
    print_formatted(&status, format, raw)?;
    
    // Human-readable summary
    if !raw && format == OutputFormat::Table {
        if let Some(state) = status["state"].as_str() {
            match state {
                "Running" => crate::success(format!("Broker is {}", state)),
                "Stopped" => crate::error_msg(format!("Broker is {}", state)),
                _ => crate::warning(format!("Broker state: {}", state)),
            }
        }
    }
    
    Ok(())
}

/// Perform a health check.
async fn check_health(ctx: &RequestContext, format: OutputFormat, raw: bool) -> Result<()> {
    let response = ctx.get("/health").send().await?;
    
    let health = response.json::<serde_json::Value>().await?;
    print_formatted(&health, format, raw)?;
    
    if !raw {
        if let Some(status) = health["status"].as_str() {
            match status {
                "ok" => crate::success("Broker is healthy"),
                _ => crate::error_msg(format!("Health check failed: {}", status)),
            }
        }
    }
    
    Ok(())
}

/// Fetch and display broker statistics.
async fn get_stats(ctx: &RequestContext, format: OutputFormat, raw: bool) -> Result<()> {
    let response = ctx.get("/stats").send().await?;
    
    if !response.status().is_success() {
        let error = response.json::<serde_json::Value>().await?;
        anyhow::bail!("Failed to get broker stats: {}", error["error"]);
    }
    
    let stats = response.json::<serde_json::Value>().await?;
    print_formatted(&stats, format, raw)?;
    
    if !raw && format == OutputFormat::Table {
        println!();
        if let Some(queues) = stats["queues"].as_u64() {
            println!("📊 {} queues", queues.to_string().cyan());
        }
        if let Some(exchanges) = stats["exchanges"].as_u64() {
            println!("📨 {} exchanges", exchanges.to_string().cyan());
        }
        if let Some(connections) = stats["connections"].as_u64() {
            println!("🔗 {} active connections", connections.to_string().cyan());
        }
    }
    
    Ok(())
}

/// Show broker configuration.
///
/// Currently this endpoint does not exist in the broker; it returns a placeholder
/// with the connection information used by the CLI.
async fn get_config(ctx: &RequestContext, format: OutputFormat, raw: bool) -> Result<()> {
    let response = ctx.get("/config").send().await?;

    if !response.status().is_success() {
        let error = response.json::<serde_json::Value>().await?;
        anyhow::bail!("Failed to get broker config: {}", error["error"]);
    }

    let config = response.json::<serde_json::Value>().await?;
    print_formatted(&config, format, raw)?;
    Ok(())
}


