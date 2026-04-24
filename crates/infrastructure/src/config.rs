//! Layered configuration: `config/default.toml` → env vars.
//!
//! Secrets (PRIVATE_KEY, POLY_API_KEY, POLY_PASSPHRASE, POLY_API_SECRET) come
//! exclusively from the environment and are never written to disk.

use serde::Deserialize;

use crate::error::{InfraError, InfraResult};

#[derive(Debug, Clone, Deserialize)]
pub struct Settings {
    // ── Endpoints ────────────────────────────────────────────────────
    #[serde(default = "default_clob_http_url")]
    pub clob_http_url: String,
    #[serde(default = "default_gamma_api_url")]
    pub gamma_api_url: String,
    #[serde(default = "default_clob_ws_url")]
    pub clob_ws_url: String,

    // ── Redis ────────────────────────────────────────────────────────
    #[serde(default = "default_redis_url")]
    pub redis_url: String,

    // ── Collector ────────────────────────────────────────────────────
    #[serde(default = "default_discovery_interval")]
    pub discovery_interval_secs: u64,
    #[serde(default = "default_ws_shard_size")]
    pub ws_shard_size: usize,
    #[serde(default = "default_snapshot_concurrency")]
    pub snapshot_concurrency: usize,
    #[serde(default = "default_book_ttl")]
    pub book_ttl_secs: u64,
    #[serde(default = "default_gamma_limit")]
    pub gamma_limit: u32,
    #[serde(default = "default_clob_http_timeout")]
    pub clob_http_timeout_secs: u64,

    // ── Order API ────────────────────────────────────────────────────
    #[serde(default = "default_order_api_bind")]
    pub order_api_bind: String,
    #[serde(default = "default_order_api_max_parallelism")]
    pub order_api_max_parallelism: usize,

    // ── Polymarket credentials (from env only) ──────────────────────
    #[serde(default)]
    pub private_key: String,
    #[serde(default)]
    pub poly_api_key: String,
    #[serde(default)]
    pub poly_passphrase: String,
    #[serde(default)]
    pub poly_api_secret: String,
    #[serde(default)]
    pub poly_funder_address: String,
    #[serde(default)]
    pub poly_signature_type: i32,

    // ── Logging ──────────────────────────────────────────────────────
    #[serde(default = "default_log_format")]
    pub log_format: String,
}

fn default_clob_http_url() -> String {
    "https://clob.polymarket.com".to_string()
}
fn default_gamma_api_url() -> String {
    "https://gamma-api.polymarket.com".to_string()
}
fn default_clob_ws_url() -> String {
    "wss://ws-subscriptions-clob.polymarket.com/ws/market".to_string()
}
fn default_redis_url() -> String {
    "redis://127.0.0.1:6379".to_string()
}
fn default_discovery_interval() -> u64 {
    300
}
fn default_ws_shard_size() -> usize {
    50
}
fn default_snapshot_concurrency() -> usize {
    10
}
fn default_book_ttl() -> u64 {
    3600
}
fn default_gamma_limit() -> u32 {
    500
}
fn default_clob_http_timeout() -> u64 {
    15
}
fn default_order_api_bind() -> String {
    "0.0.0.0:8080".to_string()
}
fn default_order_api_max_parallelism() -> usize {
    64
}
fn default_log_format() -> String {
    "pretty".to_string()
}

impl Settings {
    /// Load from `config/default.toml` (optional) then environment variables.
    ///
    /// All fields can be overridden by uppercase env vars of the same name.
    pub fn load() -> InfraResult<Self> {
        let builder = config::Config::builder()
            .add_source(config::File::with_name("config/default").required(false))
            .add_source(config::File::with_name("config/local").required(false))
            .add_source(
                config::Environment::default()
                    .try_parsing(true)
                    .separator("__"),
            );

        let settings: Settings = builder
            .build()
            .map_err(|e| InfraError::Config(e.to_string()))?
            .try_deserialize()
            .map_err(|e| InfraError::Config(e.to_string()))?;

        Ok(settings)
    }

    pub fn require_private_key(&self) -> InfraResult<&str> {
        if self.private_key.trim().is_empty() {
            return Err(InfraError::Config(
                "PRIVATE_KEY is required for the order API".into(),
            ));
        }
        Ok(&self.private_key)
    }
}
