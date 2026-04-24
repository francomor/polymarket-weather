//! Collector — long-running process that keeps Redis in sync with the live
//! CLOB order book for every Polymarket weather market ending today or tomorrow.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use application::WeatherSyncManager;
use infrastructure::external::{ClobBookClient, GammaClient, MarketWsClient};
use infrastructure::redis_store::BookRepository;
use infrastructure::Settings;
use tokio_util::sync::CancellationToken;
use tracing::info;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    let settings = Settings::load().context("loading settings")?;
    shared::telemetry::init(
        "info,collector=debug,application=debug,infrastructure=info",
        &settings.log_format,
    );

    info!(
        gamma = %settings.gamma_api_url,
        ws = %settings.clob_ws_url,
        redis = %settings.redis_url,
        shard_size = settings.ws_shard_size,
        snapshot_concurrency = settings.snapshot_concurrency,
        interval_secs = settings.discovery_interval_secs,
        "collector starting"
    );

    let gamma = Arc::new(GammaClient::new(
        settings.gamma_api_url.clone(),
        settings.gamma_limit,
    )?);
    let books = Arc::new(ClobBookClient::new(
        settings.clob_http_url.clone(),
        settings.clob_http_timeout_secs,
    )?);
    let ws = Arc::new(MarketWsClient::new(settings.clob_ws_url.clone()));
    let repo = BookRepository::connect(&settings.redis_url, settings.book_ttl_secs).await?;

    if !repo.ping().await {
        anyhow::bail!("redis ping failed at {}", settings.redis_url);
    }

    let shutdown = CancellationToken::new();
    let manager = WeatherSyncManager::new(
        gamma,
        books,
        ws,
        repo,
        settings.ws_shard_size,
        settings.snapshot_concurrency,
        settings.discovery_interval_secs,
    );

    let cancel = shutdown.clone();
    tokio::spawn(async move {
        if let Err(e) = tokio::signal::ctrl_c().await {
            tracing::error!(error = %e, "ctrl+c listener failed");
        }
        info!("ctrl+c received; shutting down");
        cancel.cancel();
    });

    let heartbeat_cancel = shutdown.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(60));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = ticker.tick() => info!("collector heartbeat"),
                _ = heartbeat_cancel.cancelled() => break,
            }
        }
    });

    manager.run(shutdown).await?;
    info!("collector stopped");
    Ok(())
}
