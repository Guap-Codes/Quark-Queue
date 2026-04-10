//! Command module for `qqctl` CLI.
//!
//! This module contains the subcommand implementations for the Quark-Queue CLI tool.
//! It is organized into submodules:
//! * [`queue`] – queue management (list, get, create, delete, purge)
//! * [`exchange`] – exchange management (list, get, create, delete, bind, unbind)
//! * [`broker`] – broker management (status, health, stats, config)
//!
//! The module also provides two helper functions used across subcommands:
//! * [`print_formatted`] – formats output according to the selected [`OutputFormat`]
//!   and optional raw flag.
//! * [`confirm`] – prompts the user for confirmation before executing destructive
//!   operations (delete, purge).

pub mod queue;
pub mod exchange;
pub mod broker;

use crate::{OutputFormat, Result};
use qq_types::*;
use serde::Serialize;
use comfy_table::{Table, presets::UTF8_FULL};
use crossterm::style::Stylize;

/// Formats and prints data according to the specified output format and raw flag.
///
/// # Behavior
///
/// * If `raw` is `true`, the data is printed as a pretty‑JSON string prefixed with
///   a header, using [`crate::main::print_raw_response`]. No other formatting is applied.
/// * Otherwise, the output format is used:
///   * `OutputFormat::Table` – tries to render an array of objects as a table,
///     extracting headers from the first object's keys. If the data is a single object,
///     it prints each key‑value pair on a separate line. Falls back to plain JSON
///     for other JSON types.
///   * `OutputFormat::Json` – pretty‑printed JSON.
///   * `OutputFormat::Yaml` – YAML representation.
///   * `OutputFormat::Pretty` – pretty‑printed JSON (same as `Json` for now).
///
/// # Arguments
/// * `data` – The data to format. Must implement `Serialize`.
/// * `format` – The desired output format.
/// * `raw` – If true, prints the raw JSON response (with a header) regardless of `format`.
///
/// # Errors
/// Returns an error if serialization to JSON or YAML fails.
pub fn print_formatted<T: Serialize>(data: &T, format: OutputFormat, raw: bool) -> Result<()> {
    if raw {
        let json = serde_json::to_string_pretty(data)?;
        crate::print_raw_response(&json, true);
        return Ok(());
    }

    match format {
        OutputFormat::Table => {
            let json = serde_json::to_value(data)?;
            if let serde_json::Value::Array(arr) = json {
                if let Some(first) = arr.first() {
                    let mut table = Table::new();
                    table.load_preset(UTF8_FULL);
                    
                    // Extract headers from first object
                    if let serde_json::Value::Object(map) = first {
                        let headers: Vec<std::string::String> = map.keys().map(|k| k.to_uppercase()).collect();
                        table.set_header(headers);
                    }
                    
                    // Add rows
                    for item in arr {
                        if let serde_json::Value::Object(map) = item {
                            let row: Vec<std::string::String> = map.values()
                                .map(|v| match v {
                                    serde_json::Value::String(s) => s.clone(),
                                    serde_json::Value::Number(n) => n.to_string(),
                                    serde_json::Value::Bool(b) => b.to_string(),
                                    serde_json::Value::Null => "null".to_string(),
                                    _ => serde_json::to_string(v).unwrap_or_default(),
                                })
                                .collect();
                            table.add_row(row);
                        }
                    }
                    
                    println!("{}", table);
                }
            } else if let serde_json::Value::Object(map) = json {
                for (key, value) in map {
                    println!("{}: {}", key.bold(), value);
                }
            } else {
                println!("{}", json);
            }
        }
        OutputFormat::Json => {
            println!("{}", serde_json::to_string_pretty(data)?);
        }
        OutputFormat::Yaml => {
            println!("{}", yaml_serde::to_string(data)?);
        }
        OutputFormat::Pretty => {
            println!("{}", serde_json::to_string_pretty(data)?);
        }
    }
    
    Ok(())
}

/// Prompts the user for a yes/no confirmation.
///
/// Uses the `dialoguer` crate to display an interactive prompt.
/// The default answer is `false` (no).
///
/// # Arguments
/// * `prompt` – The message to display (e.g., "Are you sure you want to delete queue X?").
///
/// # Returns
/// * `Ok(true)` if the user confirmed (typed "yes" or "y").
/// * `Ok(false)` if the user declined (typed "no" or "n") or pressed Ctrl+C.
/// * `Err` if the prompt fails due to I/O or terminal issues.
pub async fn confirm(prompt: &str) -> Result<bool> {
    use dialoguer::Confirm;
    
    Ok(Confirm::new()
        .with_prompt(prompt)
        .default(false)
        .interact()?)
}
