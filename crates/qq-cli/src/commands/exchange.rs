//! Exchange management commands for `qqctl`.
//!
//! This module provides subcommands to manage exchanges on a Quark‑Queue broker:
//! * `list` – list all exchanges
//! * `get` – show details of a specific exchange
//! * `create` – create a new exchange
//! * `delete` – delete an existing exchange
//! * `bind` – bind a queue to an exchange with a routing key
//! * `unbind` – remove a binding between a queue and an exchange

use super::{print_formatted, confirm};
use crate::{Result, OutputFormat, config::RequestContext};
use serde_json::{json, Value};
use clap::Subcommand;
use reqwest::RequestBuilder;



/// Exchange management commands
#[derive(Subcommand)]
pub enum ExchangeCommand {
    /// List all exchanges (returns an array of exchange states).
    List,
    
    /// Get exchange details
    Get {
        /// Exchange name
        name: String,
    },
    
    /// Create a new exchange with the given properties
    Create {
        /// Exchange name
        name: String,
        
        /// Exchange type (direct, topic, fanout, headers)
        #[arg(short = 'e', long, value_enum)]
        exchange_type: ExchangeType,
        
        /// If true, the exchange will survive broker restarts.
        #[arg(long)]
        durable: bool,
        
        /// If true, the exchange is automatically deleted when the last queue is unbound.
        #[arg(long)]
        auto_delete: bool,
        
        /// Additional exchange arguments as a JSON string (e.g., '{"alternate-exchange":"amq.fallback"}').
        #[arg(long)]
        arguments: Option<String>,
    },
    
    /// Delete an exchange and all its bindings.
    Delete {
        /// Exchange name
        name: String,
        
        /// Skip confirmation prompt
        #[arg(short, long)]
        force: bool,
    },
    
    /// Bind a queue to an exchange
    Bind {
        /// Exchange name
        exchange: String,
        
        /// Queue name
        queue: String,
        
        /// Routing key used for binding
        #[arg(short = 'k', long)]
        routing_key: String,
        
        /// Additional binding arguments (JSON)
        #[arg(long)]
        arguments: Option<String>,
    },
    
    /// Unbind a queue from an exchange
    Unbind {
        /// Exchange name
        exchange: String,
        
        /// Queue name
        queue: String,
        
        /// Routing key of the binding to remove.
        #[arg(short = 'k', long)]
        routing_key: String,
    },
}

/// Valid exchange types as accepted by the broker's management API.
#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub enum ExchangeType {
    /// Direct exchange – exact match on routing key.
    Direct,
    /// Topic exchange – pattern match (supports `*` and `#`).
    Topic,
    /// Fanout exchange – broadcasts to all bound queues.
    Fanout,
    /// Headers exchange – matches on header key‑value pairs.
    Headers,
}

/// Execute an exchange subcommand.
///
/// # Arguments
/// * `cmd` – The subcommand to execute.
/// * `config` – CLI configuration (used to build the request context).
/// * `format` – Output format (table, json, etc.).
/// * `raw` – If true, print the raw API response.
pub async fn execute(
    cmd: ExchangeCommand,
    config: &crate::config::CliConfig,
    format: OutputFormat,
    raw: bool,
) -> Result<()> {
    let ctx = RequestContext::from_config(config);

    match cmd {
        ExchangeCommand::List => list_exchanges(&ctx, format, raw).await,
        ExchangeCommand::Get { name } => get_exchange(&ctx, name, format, raw).await,
        ExchangeCommand::Create { name, exchange_type, durable, auto_delete, arguments } => {
            let type_str = match exchange_type {
                ExchangeType::Direct => "direct",
                ExchangeType::Topic => "topic",
                ExchangeType::Fanout => "fanout",
                ExchangeType::Headers => "headers",
            }.to_string();
            create_exchange(&ctx, name, type_str, durable, auto_delete, arguments, format, raw).await
        }
        ExchangeCommand::Delete { name, force } => delete_exchange(&ctx, name, force, format, raw).await,
        ExchangeCommand::Bind { exchange, queue, routing_key, arguments } => {
            bind_queue(&ctx, exchange, queue, routing_key, arguments, format, raw).await
        }
        ExchangeCommand::Unbind { exchange, queue, routing_key } => {
            unbind_queue(&ctx, exchange, queue, routing_key, format, raw).await
        }
    }
}

/// Fetches and displays a list of all exchanges.
async fn list_exchanges(ctx: &RequestContext, format: OutputFormat, raw: bool) -> Result<()> {
    let response = ctx.get("/exchanges").send().await?;
    
    if !response.status().is_success() {
        let error = response.json::<serde_json::Value>().await?;
        anyhow::bail!("Failed to list exchanges: {}", error["error"]);
    }
    
    let exchanges = response.json::<serde_json::Value>().await?;
    print_formatted(&exchanges, format, raw)?;
    Ok(())
}

/// Fetches and displays details of a single exchange by name.
async fn get_exchange(
    ctx: &RequestContext,
    name: String,
    format: OutputFormat,
    raw: bool,
) -> Result<()> {
    let response = ctx.get(&format!("/exchanges/{}", name)).send().await?;
    
    if response.status() == 404 {
        anyhow::bail!("Exchange '{}' not found", name);
    }
    
    if !response.status().is_success() {
        let error = response.json::<serde_json::Value>().await?;
        anyhow::bail!("Failed to get exchange: {}", error["error"]);
    }
    
    let exchange = response.json::<serde_json::Value>().await?;
    print_formatted(&exchange, format, raw)?;
    Ok(())
}

/// Creates a new exchange with the specified parameters.
async fn create_exchange(
    ctx: &RequestContext,
    name: String,
    exchange_type: String,
    durable: bool,
    auto_delete: bool,
    arguments: Option<String>,
    format: OutputFormat,
    raw: bool,
) -> Result<()> {
    let args = arguments.map(|s| serde_json::from_str::<Value>(&s)).transpose()?;
    let valid_types = ["direct", "topic", "fanout", "headers"];
    
    if !valid_types.contains(&exchange_type.as_str()) {
        anyhow::bail!(
            "Invalid exchange type '{}'. Must be one of: {}",
            exchange_type,
            valid_types.join(", ")
        );
    }
    
    let payload = json!({
        "name": name,
        "type": exchange_type,
        "durable": durable,
        "auto_delete": auto_delete,
        "arguments": args,
    });

    let response = ctx.post("/exchanges")
        .json(&payload)
        .send()
        .await?;
    
    let status = response.status(); // Capture status before consuming body
    
    if status == 409 {
        anyhow::bail!("Exchange '{}' already exists", payload["name"]);
    }
    
    if !status.is_success() {
        let error_text = response.text().await.unwrap_or_default();
        if error_text.is_empty() {
            anyhow::bail!("Failed to create exchange (HTTP {})", status);
        } else {
            let error: Value = serde_json::from_str(&error_text)?;
            anyhow::bail!("Failed to create exchange: {}", error["error"]);
        }
    }
    
    // Handle empty success response (e.g., 204 No Content)
    let response_text = response.text().await?;
    if response_text.is_empty() {
        crate::success(format!("Exchange '{}' created successfully", payload["name"]));
        return Ok(());
    }
    
    let created: Value = serde_json::from_str(&response_text)?;
    print_formatted(&created, format, raw)?;
    crate::success(format!("Exchange '{}' created successfully", payload["name"]));
    Ok(())
}

/// Deletes an exchange by name, with optional force flag to skip confirmation.
async fn delete_exchange(
    ctx: &RequestContext,
    name: String,
    force: bool,
    format: OutputFormat,
    raw: bool,
) -> Result<()> {
    if !force && !confirm(&format!("Are you sure you want to delete exchange '{}'? All bindings will be lost.", name)).await? {
        crate::warning("Operation cancelled");
        return Ok(());
    }
    
    let response = ctx.delete(&format!("/exchanges/{}", name)).send().await?;
    
    if response.status() == 404 {
        anyhow::bail!("Exchange '{}' not found", name);
    }
    
    if !response.status().is_success() {
        let error = response.json::<serde_json::Value>().await?;
        anyhow::bail!("Failed to delete exchange: {}", error["error"]);
    }
    
    crate::success(format!("Exchange '{}' deleted successfully", name));
    Ok(())
}

/// Binds a queue to an exchange with a routing key and optional arguments.
async fn bind_queue(
    ctx: &RequestContext,
    exchange: String,
    queue: String,
    routing_key: String,
    arguments: Option<String>,
    format: OutputFormat,
    raw: bool,
) -> Result<()> {
    let args = match arguments {
            Some(ref s) => {
                let value: serde_json::Value = serde_json::from_str(s)
                    .map_err(|e| anyhow::anyhow!("Invalid JSON in --arguments: {}", e))?;
                // Validate that the parsed JSON is an object
                if !value.is_object() {
                    anyhow::bail!("--arguments must be a JSON object (key-value pairs) for headers exchange bindings");
                }
                Some(value)
            }
            None => None,
        };

    let payload = json!({
        "exchange": exchange,
        "queue": queue,
        "routing_key": routing_key,
        "arguments": args,
    });
    
    let response = ctx.post(&format!("/bindings/{}/{}", exchange, queue))
        .json(&payload)
        .send()
        .await?;
    
    let status = response.status();
    if !status.is_success() {
        let error_text = response.text().await.unwrap_or_default();
        if error_text.is_empty() {
            anyhow::bail!("Failed to bind queue (HTTP {})", status);
        } else {
            let error: Value = serde_json::from_str(&error_text)?;
            anyhow::bail!("Failed to bind queue: {}", error["error"]);
        }
    }
    
    let response_text = response.text().await?;
    if response_text.is_empty() {
        crate::success(format!(
            "Queue '{}' bound to exchange '{}' with key '{}'",
            queue, exchange, routing_key
        ));
        return Ok(());
    }
    
    let result: Value = serde_json::from_str(&response_text)?;
    print_formatted(&result, format, raw)?;
    
    crate::success(format!(
        "Queue '{}' bound to exchange '{}' with key '{}'",
        queue, exchange, routing_key
    ));
    Ok(())
}

/// Unbinds a queue from an exchange for the given routing key.
async fn unbind_queue(
    ctx: &RequestContext,
    exchange: String,
    queue: String,
    routing_key: String,
    format: OutputFormat,
    raw: bool,
) -> Result<()> {
    let response = ctx.delete(&format!("/bindings/{}/{}", exchange, queue))
        .query(&[("routing_key", &routing_key)])
        .send()
        .await?;
    
    let status = response.status();
    if !status.is_success() {
        let error_text = response.text().await.unwrap_or_default();
        if error_text.is_empty() {
            anyhow::bail!("Failed to unbind queue (HTTP {})", status);
        } else {
            let error: Value = serde_json::from_str(&error_text)?;
            anyhow::bail!("Failed to unbind queue: {}", error["error"]);
        }
    }
    
    let response_text = response.text().await?;
    if response_text.is_empty() {
        crate::success(format!(
            "Queue '{}' unbound from exchange '{}' with key '{}'",
            queue, exchange, routing_key
        ));
        return Ok(());
    }
    
    let result: Value = serde_json::from_str(&response_text)?;
    print_formatted(&result, format, raw)?;
    
    crate::success(format!(
        "Queue '{}' unbound from exchange '{}' with key '{}'",
        queue, exchange, routing_key
    ));
    Ok(())
}

