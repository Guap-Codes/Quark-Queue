//! Queue management commands for `qqctl`.
//!
//! This module provides subcommands to manage queues on a Quark‑Queue broker:
//! * `list` – list all queues
//! * `get` – show details of a specific queue
//! * `create` – create a new queue
//! * `delete` – delete an existing queue
//! * `purge` – remove all messages from a queue
//!
//! All commands communicate with the broker's management API and support
//! configurable output formats (table, JSON, YAML, pretty).

use super::{print_formatted, confirm};
use crate::{Result, OutputFormat, config::RequestContext};
use serde_json::{json, Value};
use clap::Subcommand;
use qq_client::{Connection, connection::ConnectionConfig, Session};
use qq_types::{Message, message::MessageProperties};
use bytes::Bytes;
use std::sync::Arc;

/// Queue management commands
#[derive(Subcommand)]
pub enum QueueCommand {
    /// List all queues (returns an array of queue states)
    List,
    
    /// Get queue details
    Get {
        /// Queue name
        name: String,
    },
    
    /// Create a new queue with the given properties.
    Create {
        /// Queue name
        name: String,
        
        /// Make queue durable (survives broker restart)
        #[arg(short, long)]
        durable: bool,
        
        /// Make queue exclusive (single connection only)
        #[arg(short, long)]
        exclusive: bool,
        
        /// Auto-delete queue when last consumer disconnects
        #[arg(long)]
        auto_delete: bool,
        
        /// Additional arguments (JSON)
        #[arg(long)]
        arguments: Option<String>,
    },
    
    /// Delete a queue
    Delete {
        /// Queue name
        name: String,
        
        /// Skip confirmation prompt
        #[arg(short, long)]
        force: bool,
    },
    
    /// Purge all messages from a queue without deleting the queue itself.
    Purge {
        /// Queue name
        name: String,
        
        /// Skip confirmation prompt
        #[arg(short, long)]
        force: bool,
    },

    Publish {
        /// Exchange or queue name
        target: String,
        /// Routing key (optional, default "")
        #[arg(long)]
        routing_key: Option<String>,
        /// Message content
        #[arg(long)]
        message: String,
    },
}

/// Execute a queue subcommand.
///
/// # Arguments
/// * `cmd` – The subcommand to execute.
/// * `config` – CLI configuration (used to build the request context).
/// * `format` – Output format (table, json, etc.).
/// * `raw` – If true, print the raw API response.
pub async fn execute(
    cmd: QueueCommand,
    config: &crate::config::CliConfig,
    format: OutputFormat,
    raw: bool,
) -> Result<()> {
    let ctx = RequestContext::from_config(config);

    match cmd {
        QueueCommand::List => list_queues(&ctx, format, raw).await,
        QueueCommand::Get { name } => get_queue(&ctx, name, format, raw).await,
        QueueCommand::Create { name, durable, exclusive, auto_delete, arguments } => {
            create_queue(&ctx, name, durable, exclusive, auto_delete, arguments, format, raw).await
        }
        QueueCommand::Delete { name, force } => delete_queue(&ctx, name, force, format, raw).await,
        QueueCommand::Purge { name, force } => purge_queue(&ctx, name, force, format, raw).await,
        QueueCommand::Publish { target, routing_key, message } => {
            publish_message(&ctx, target, routing_key, message, format, raw).await
        }
    }
}

/// Fetches and displays a list of all queues.
async fn list_queues(ctx: &RequestContext, format: OutputFormat, raw: bool) -> Result<()> {
    let response = ctx.get("/queues").send().await?;
    
    if !response.status().is_success() {
        let error = response.json::<serde_json::Value>().await?;
        anyhow::bail!("Failed to list queues: {}", error["error"]);
    }
    
    let queues = response.json::<serde_json::Value>().await?;
    print_formatted(&queues, format, raw)?;
    Ok(())
}

/// Fetches and displays details of a single queue by name.
async fn get_queue(
    ctx: &RequestContext,
    name: String,
    format: OutputFormat,
    raw: bool,
) -> Result<()> {
    let response = ctx.get(&format!("/queues/{}", name)).send().await?;
    
    if response.status() == 404 {
        anyhow::bail!("Queue '{}' not found", name);
    }
    
    if !response.status().is_success() {
        let error = response.json::<serde_json::Value>().await?;
        anyhow::bail!("Failed to get queue: {}", error["error"]);
    }
    
    let queue = response.json::<serde_json::Value>().await?;
    print_formatted(&queue, format, raw)?;
    Ok(())
}

/// Creates a new queue with the specified parameters.
async fn create_queue(
    ctx: &RequestContext,
    name: String,
    durable: bool,
    exclusive: bool,
    auto_delete: bool,
    arguments: Option<String>,
    format: OutputFormat,
    raw: bool,
) -> Result<()> {
    let args = arguments.map(|s| serde_json::from_str::<Value>(&s)).transpose()?;


    let payload = json!({
        "name": name,
        "durable": durable,
        "exclusive": exclusive,
        "auto_delete": auto_delete,
        "arguments": args,
    });
    
    let response = ctx.post("/queues")
        .json(&payload)
        .send()
        .await?;
    
    if response.status() == 409 {
        anyhow::bail!("Queue '{}' already exists", payload["name"]);
    }
    
    if !response.status().is_success() {
        let error = response.json::<serde_json::Value>().await?;
        anyhow::bail!("Failed to create queue: {}", error["error"]);
    }
    
    let created = response.json::<serde_json::Value>().await?;
    print_formatted(&created, format, raw)?;
    
    crate::success(format!("Queue '{}' created successfully", payload["name"]));
    Ok(())
}

/// Deletes a queue by name, with optional force flag to skip confirmation.
async fn delete_queue(
    ctx: &RequestContext,
    name: String,
    force: bool,
    format: OutputFormat,
    raw: bool,
) -> Result<()> {
    if !force && !confirm(&format!("Are you sure you want to delete queue '{}'? This cannot be undone.", name)).await? {
        crate::warning("Operation cancelled");
        return Ok(());
    }
    
    let response = ctx.delete(&format!("/queues/{}", name)).send().await?;
    
    if response.status() == 404 {
        anyhow::bail!("Queue '{}' not found", name);
    }
    
    if !response.status().is_success() {
        let error = response.json::<serde_json::Value>().await?;
        anyhow::bail!("Failed to delete queue: {}", error["error"]);
    }
    
    crate::success(format!("Queue '{}' deleted successfully", name));
    Ok(())
}

/// Purges all messages from a queue (keeps the queue itself).
///
/// On success, the broker returns a JSON object with a `"message"` field
/// indicating the number of purged messages.
async fn purge_queue(
    ctx: &RequestContext,
    name: String,
    force: bool,
    format: OutputFormat,
    raw: bool,
) -> Result<()> {
    if !force && !confirm(&format!("Are you sure you want to purge queue '{}'? All messages will be lost.", name)).await? {
        crate::warning("Operation cancelled");
        return Ok(());
    }
    
    let response = ctx.post(&format!("/queues/{}/purge", name)).send().await?;
    
    if response.status() == 404 {
        anyhow::bail!("Queue '{}' not found", name);
    }
    
    if !response.status().is_success() {
        let error = response.json::<serde_json::Value>().await?;
        anyhow::bail!("Failed to purge queue: {}", error["error"]);
    }
    
    let result = response.json::<serde_json::Value>().await?;
    print_formatted(&result, format, raw)?;
    
    let message = result["message"].as_str().unwrap_or("Queue purged");
    crate::success(message);
    Ok(())
}

/// Publishes a message to an exchange or queue using the AMQP 1.0 protocol.
///
/// This function establishes a temporary AMQP connection, creates a sender link
/// for the given target (exchange name), and sends the message body with the
/// provided routing key placed in the message’s `to` field.
///
/// # Important Limitations
/// - The broker address is hardcoded to `amqp://localhost:5672`.
/// - The message is sent as a binary data section with UTF‑8 encoded text.
/// - No message headers (application properties) are set – therefore **headers
///   exchanges will not route this message** because they require specific
///   header key‑value pairs to match their bindings.
/// - The routing key is passed in the `to` field, which works for **direct,
///   topic, and fanout** exchanges, but is ignored by **headers** exchanges.
///
/// # Arguments
/// * `_ctx` – Unused request context (reserved for future HTTP‑based publishing).
/// * `target` – The name of the exchange (or queue) to publish to.
/// * `routing_key` – Optional routing key; if provided, placed in the message’s `to` property.
/// * `message` – The message body as a plain string.
/// * `_format` – Unused output format (publishing does not produce output).
/// * `_raw` – Unused raw flag.
///
/// # Returns
/// * `Ok(())` on success.
/// * `Err` if connection, session, sender creation, or sending fails.
async fn publish_message(
    _ctx: &RequestContext,
    target: String,
    routing_key: Option<String>, 
    message: String,
    _format: OutputFormat,
    _raw: bool,
) -> Result<()> {
    let conn = Arc::new(Connection::open(
        qq_types::String("qqctl-publisher".to_string()),
        qq_types::String("amqp://localhost:5672".to_string()),
    ).await?);

    let session = Session::begin(conn.clone()).await?;
    let sender = session.create_sender(qq_types::String(target.clone())).await?;

    // Build properties with the routing key in the `to` field
    let properties = MessageProperties {
        to: routing_key.map(qq_types::String),   // Option<String> → becomes Null if None
        ..Default::default()
    };

    let msg = Message::builder()
        .data(Bytes::copy_from_slice(message.as_bytes()))
        .properties(properties)
        .build()?;

    sender.send(msg).await?;

    let _ = conn.close().await;
    crate::success(format!("Message published to '{}'", target));
    Ok(())
}
