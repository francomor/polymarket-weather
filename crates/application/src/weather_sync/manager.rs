//! Weather-sync manager — orchestrates discovery, REST prefetch, and WS shards.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;
use futures::stream::{self, StreamExt};
use infrastructure::external::clob_book_client::SnapshotContext;
use infrastructure::external::{ClobBookClient, GammaClient, MarketWsClient};
use infrastructure::redis_store::BookRepository;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::error::AppResult;

use super::shard_pool::ShardPool;

const SNAPSHOT_CONCURRENCY: usize = 10;

/// Per-asset context needed to interpret incoming WS events.
#[derive(Debug, Clone)]
pub(super) struct MarketMeta {
    pub condition_id: String,
    pub outcome: String,
    pub neg_risk: bool,
    pub tick_size: Decimal,
}

pub struct WeatherSyncManager {
    gamma: Arc<GammaClient>,
    books: Arc<ClobBookClient>,
    ws: Arc<MarketWsClient>,
    repo: BookRepository,
    shard_size: usize,
    discovery_interval: Duration,
}

impl WeatherSyncManager {
    pub fn new(
        gamma: Arc<GammaClient>,
        books: Arc<ClobBookClient>,
        ws: Arc<MarketWsClient>,
        repo: BookRepository,
        shard_size: usize,
        discovery_interval_secs: u64,
    ) -> Self {
        Self {
            gamma,
            books,
            ws,
            repo,
            shard_size,
            discovery_interval: Duration::from_secs(discovery_interval_secs),
        }
    }

    /// Drive the discovery + sync loop until `shutdown` fires.
    pub async fn run(self, shutdown: CancellationToken) -> AppResult<()> {
        let index = Arc::new(DashMap::new());
        let mut ctx = SyncCycle {
            gamma: self.gamma,
            books: self.books,
            repo: self.repo.clone(),
            index: index.clone(),
            pool: ShardPool::new(self.ws, self.repo, index, shutdown.clone(), self.shard_size),
        };

        let mut ticker = tokio::time::interval(self.discovery_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    info!("weather sync shutting down");
                    return Ok(());
                }
                _ = ticker.tick() => {
                    if let Err(e) = ctx.run_once().await {
                        error!(error = %e, "discovery cycle failed");
                    }
                }
            }
        }
    }
}

struct SyncCycle {
    gamma: Arc<GammaClient>,
    books: Arc<ClobBookClient>,
    repo: BookRepository,
    index: Arc<DashMap<String, MarketMeta>>,
    pool: ShardPool,
}

impl SyncCycle {
    async fn run_once(&mut self) -> AppResult<()> {
        let (start, end) = shared::today_and_tomorrow_window();
        let markets = self.gamma.list_weather_markets(start, end).await?;

        let mut wanted: Vec<(String, MarketMeta)> =
            Vec::with_capacity(markets.iter().map(|m| m.tokens.len()).sum());
        for market in &markets {
            for token in &market.tokens {
                wanted.push((
                    token.token_id.clone(),
                    MarketMeta {
                        condition_id: market.condition_id.clone(),
                        outcome: token.outcome.clone(),
                        neg_risk: market.neg_risk,
                        tick_size: dec!(0.01),
                    },
                ));
            }
        }

        info!(
            markets = markets.len(),
            assets = wanted.len(),
            "weather discovery cycle"
        );

        let currently = self.pool.subscribed_ids();
        let added: Vec<(String, MarketMeta)> = wanted
            .into_iter()
            .filter(|(id, _)| !currently.contains(id))
            .collect();
        let wanted_ids: HashSet<&str> = currently
            .iter()
            .map(String::as_str)
            .chain(added.iter().map(|(id, _)| id.as_str()))
            .collect();
        let removed: Vec<String> = currently
            .iter()
            .filter(|id| !wanted_ids.contains(id.as_str()))
            .cloned()
            .collect();

        // Register added assets in the index BEFORE subscribing so the WS
        // consumer has context when events arrive.
        for (id, meta) in &added {
            self.index.insert(id.clone(), meta.clone());
        }

        // Prefetch REST snapshots concurrently — the subsequent WS `initial_dump`
        // book event will overwrite with the latest state.
        let timestamp_ms = shared::unix_now_ms();
        let books = self.books.clone();
        let repo = self.repo.clone();
        stream::iter(added.iter().map(|(id, meta)| {
            let books = books.clone();
            let repo = repo.clone();
            let id = id.clone();
            let meta = meta.clone();
            async move {
                let ctx = SnapshotContext {
                    condition_id: &meta.condition_id,
                    outcome: &meta.outcome,
                    neg_risk: meta.neg_risk,
                };
                match books.get_book(&id, ctx, timestamp_ms).await {
                    Ok(Some(snapshot)) => {
                        if let Err(e) = repo.upsert_snapshot(&snapshot).await {
                            warn!(error = %e, asset_id = %id, "initial snapshot upsert failed");
                        }
                    }
                    Ok(None) => {}
                    Err(e) => warn!(error = %e, asset_id = %id, "initial /book fetch failed"),
                }
            }
        }))
        .buffer_unordered(SNAPSHOT_CONCURRENCY)
        .for_each(|_| async {})
        .await;

        if !added.is_empty() {
            let ids: Vec<String> = added.into_iter().map(|(id, _)| id).collect();
            self.pool.subscribe_many(ids).await;
        }
        if !removed.is_empty() {
            self.pool.unsubscribe_many(removed.iter().cloned()).await;
            for id in &removed {
                self.index.remove(id);
                if let Err(e) = self.repo.delete_book(id).await {
                    warn!(error = %e, asset_id = %id, "book delete failed");
                }
            }
        }

        Ok(())
    }
}
