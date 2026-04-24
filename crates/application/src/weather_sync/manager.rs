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

/// Per-asset context needed to interpret incoming WS events.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct MarketMeta {
    pub condition_id: String,
    pub outcome: String,
    pub neg_risk: bool,
    pub tick_size: Decimal,
}

/// Splits a desired subscription set against the currently-subscribed one.
///
/// `added` contains the entries of `wanted` whose id is not in `currently`
/// (new subscriptions to open), `removed` contains the ids in `currently`
/// that no longer appear in `wanted` (subscriptions to close).
fn compute_subscription_diff(
    wanted: Vec<(String, MarketMeta)>,
    currently: &HashSet<String>,
) -> (Vec<(String, MarketMeta)>, Vec<String>) {
    let wanted_ids: HashSet<&str> = wanted.iter().map(|(id, _)| id.as_str()).collect();
    let removed: Vec<String> = currently
        .iter()
        .filter(|id| !wanted_ids.contains(id.as_str()))
        .cloned()
        .collect();
    let added: Vec<(String, MarketMeta)> = wanted
        .into_iter()
        .filter(|(id, _)| !currently.contains(id))
        .collect();
    (added, removed)
}

pub struct WeatherSyncManager {
    gamma: Arc<GammaClient>,
    books: Arc<ClobBookClient>,
    ws: Arc<MarketWsClient>,
    repo: BookRepository,
    shard_size: usize,
    snapshot_concurrency: usize,
    discovery_interval: Duration,
}

impl WeatherSyncManager {
    pub fn new(
        gamma: Arc<GammaClient>,
        books: Arc<ClobBookClient>,
        ws: Arc<MarketWsClient>,
        repo: BookRepository,
        shard_size: usize,
        snapshot_concurrency: usize,
        discovery_interval_secs: u64,
    ) -> Self {
        Self {
            gamma,
            books,
            ws,
            repo,
            shard_size,
            snapshot_concurrency,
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
            snapshot_concurrency: self.snapshot_concurrency,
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
    snapshot_concurrency: usize,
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
        let (added, removed) = compute_subscription_diff(wanted, &currently);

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
        .buffer_unordered(self.snapshot_concurrency)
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

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(outcome: &str) -> MarketMeta {
        MarketMeta {
            condition_id: "cond1".into(),
            outcome: outcome.into(),
            neg_risk: false,
            tick_size: dec!(0.01),
        }
    }

    fn currently(ids: &[&str]) -> HashSet<String> {
        ids.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn diff_empty_inputs() {
        let (added, removed) = compute_subscription_diff(vec![], &HashSet::new());
        assert!(added.is_empty());
        assert!(removed.is_empty());
    }

    #[test]
    fn diff_all_new() {
        let wanted = vec![
            ("a".to_string(), meta("Yes")),
            ("b".to_string(), meta("No")),
        ];
        let (added, removed) = compute_subscription_diff(wanted.clone(), &HashSet::new());
        assert_eq!(added, wanted);
        assert!(removed.is_empty());
    }

    #[test]
    fn diff_all_removed() {
        // Regression for the original bug: with an empty `wanted`, every id in
        // `currently` must land in `removed`. The previous implementation kept
        // `removed` always empty.
        let (added, removed) = compute_subscription_diff(vec![], &currently(&["a", "b"]));
        assert!(added.is_empty());
        let removed: HashSet<String> = removed.into_iter().collect();
        assert_eq!(removed, currently(&["a", "b"]));
    }

    #[test]
    fn diff_partial_overlap() {
        let wanted = vec![
            ("a".to_string(), meta("Yes")),
            ("c".to_string(), meta("Yes")),
        ];
        let (added, removed) = compute_subscription_diff(wanted, &currently(&["a", "b"]));
        assert_eq!(added, vec![("c".to_string(), meta("Yes"))]);
        assert_eq!(removed, vec!["b".to_string()]);
    }

    #[test]
    fn diff_identical() {
        let wanted = vec![
            ("a".to_string(), meta("Yes")),
            ("b".to_string(), meta("No")),
        ];
        let (added, removed) = compute_subscription_diff(wanted, &currently(&["a", "b"]));
        assert!(added.is_empty());
        assert!(removed.is_empty());
    }

    #[test]
    fn diff_preserves_meta() {
        let wanted = vec![("a".to_string(), meta("Yes"))];
        let (added, _) = compute_subscription_diff(wanted, &HashSet::new());
        assert_eq!(added, vec![("a".to_string(), meta("Yes"))]);
    }
}
