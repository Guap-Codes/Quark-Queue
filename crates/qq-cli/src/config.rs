//! CLI configuration management.
//!
//! This module handles loading and saving the CLI configuration for `qqctl`,
//! the Quark-Queue command-line tool. It defines the configuration structure,
//! default values, and a request context for making authenticated API calls
//! to the broker's management endpoint.

use serde::{Deserialize, Serialize};
use anyhow::Context;
use std::path::PathBuf;
use std::time::Duration;

/// Default configuration file path (expanded using `shellexpand`).
///
/// The path is `~/.config/quark-queue/qqctl.toml`. The tilde is expanded
/// to the user's home directory when the configuration is loaded or saved.
pub const CONFIG_PATH: &str = "~/.config/quark-queue/qqctl.toml";


/// CLI configuration for `qqctl`.
///
/// This structure holds all settings that can be persisted in a TOML file,
/// such as the management API endpoint, timeout, output format, and
/// authentication token.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CliConfig {
    /// Management API endpoint (e.g., `http://localhost:8080`).
    pub api_url: String,

    /// Request timeout in seconds (converted to a [`Duration`]).
    pub timeout: Duration,

    /// Default output format for commands that return data.
    pub default_format: OutputFormat,

    /// Enable verbose logging (prints additional information).
    pub verbose: bool,

    /// Optional authentication token for the management API.
    /// If present, it is sent as a Bearer token in the `Authorization` header.
    pub auth_token: Option<String>,
}

/// Output format for CLI commands.
///
/// Commands that return data can format the output as a human‑readable table,
/// JSON, or YAML.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum OutputFormat {
    /// Tabular output, aligned for readability.
    Table,
    /// JSON format (compact or pretty depending on context).
    Json,
    /// YAML format.
    Yaml,
}

impl Default for CliConfig {
    /// Returns the default configuration.
    ///
    /// * `api_url`: `"http://localhost:8080"`
    /// * `timeout`: 30 seconds
    /// * `default_format`: `OutputFormat::Table`
    /// * `verbose`: `false`
    /// * `auth_token`: `None`
    fn default() -> Self {
        Self {
            api_url: "http://localhost:8080".to_string(),
            timeout: Duration::from_secs(30),
            default_format: OutputFormat::Table,
            verbose: false,
            auth_token: None,
        }
    }
}

impl CliConfig {
    /// Loads the configuration from the default file location.
    ///
    /// The file path is taken from [`CONFIG_PATH`] with tilde expansion.
    /// The file must be a valid TOML document matching the [`CliConfig`] structure.
    ///
    /// # Errors
    /// Returns an error if the file cannot be read or the TOML parsing fails.
    pub fn load() -> Result<Self, Box<dyn std::error::Error>> {
        let path = shellexpand::tilde(CONFIG_PATH).into_owned();
        let contents = std::fs::read_to_string(path)?;
        let config: Self = toml::from_str(&contents)?;
        Ok(config)
    }
    
    /// Saves the configuration to the default file location.
    ///
    /// The file path is taken from [`CONFIG_PATH`] with tilde expansion.
    /// If the parent directory does not exist, it is created recursively.
    /// The configuration is written as a pretty‑printed TOML document.
    ///
    /// # Errors
    /// Returns an error if the directory cannot be created, the file cannot be
    /// written, or serialization to TOML fails.
    pub async fn save(&self) -> anyhow::Result<()> {
        let path_str = shellexpand::tilde(CONFIG_PATH).into_owned();
        let path = PathBuf::from(path_str);
        
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await
                .with_context(|| format!("Failed to create config directory: {:?}", parent))?;
        }
        
        let contents = toml::to_string_pretty(self)
            .with_context(|| "Failed to serialize config to TOML")?;
        tokio::fs::write(path, contents).await
            .with_context(|| "Failed to write config file")?;
        Ok(())
    }
}

/// Context for making HTTP requests to the management API.
///
/// This struct holds a `reqwest::Client` pre‑configured with the appropriate
/// timeout and authentication token. It provides convenience methods for
/// building GET, POST, and DELETE requests with the base URL and auth header
/// already applied.
pub struct RequestContext {
    /// The underlying HTTP client.
    pub client: reqwest::Client,
    /// Base URL of the management API (e.g., `http://localhost:8080`).
    pub base_url: String,
    /// Request timeout (copied from configuration).
    pub timeout: Duration,
    /// Optional Bearer token for authentication.
    pub auth_token: Option<String>,
}

impl RequestContext {
    /// Creates a new request context from a [`CliConfig`].
    ///
    /// The HTTP client is built with the timeout from the configuration.
    /// If the client cannot be built (e.g., due to system limitations),
    /// this method panics – this is considered a fatal error because the CLI
    /// cannot operate without an HTTP client.
    pub fn from_config(config: &CliConfig) -> Self {
        let client = reqwest::ClientBuilder::new()
            .timeout(config.timeout)
            .build()
            .expect("Failed to create HTTP client");
        
        Self {
            client,
            base_url: config.api_url.clone(),
            timeout: config.timeout,
            auth_token: config.auth_token.clone(),
        }
    }
    
    /// Builds a GET request to the given path.
    ///
    /// The full URL is constructed as `{base_url}{path}`.
    /// If an authentication token is configured, a `Bearer` token header is added.
    pub fn get(&self, path: &str) -> reqwest::RequestBuilder {
        let url = format!("{}{}", self.base_url, path);
        let mut req = self.client.get(url);
        
        if let Some(token) = &self.auth_token {
            req = req.bearer_auth(token);
        }
        
        req
    }
    
    /// Builds a POST request to the given path.
    ///
    /// The full URL is constructed as `{base_url}{path}`.
    /// If an authentication token is configured, a `Bearer` token header is added.
    pub fn post(&self, path: &str) -> reqwest::RequestBuilder {
        let url = format!("{}{}", self.base_url, path);
        let mut req = self.client.post(url);
        
        if let Some(token) = &self.auth_token {
            req = req.bearer_auth(token);
        }
        
        req
    }
    
    /// Builds a DELETE request to the given path.
    ///
    /// The full URL is constructed as `{base_url}{path}`.
    /// If an authentication token is configured, a `Bearer` token header is added.
    pub fn delete(&self, path: &str) -> reqwest::RequestBuilder {
        let url = format!("{}{}", self.base_url, path);
        let mut req = self.client.delete(url);
        
        if let Some(token) = &self.auth_token {
            req = req.bearer_auth(token);
        }
        
        req
    }
}
