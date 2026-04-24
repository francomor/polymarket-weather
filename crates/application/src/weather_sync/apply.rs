//! Dispatch parsed [`WsEvent`]s to the Redis book repository.
//!
//! Runs as a per-shard consumer task. The global market index supplies the
//! condition_id / outcome / neg_risk that aren't present on every WS frame.

use std::sync::Arc;

use dashmap::DashMap;
use domain::enums::Side;
use domain::value_objects::OrderBookSnapshot;
use infrastructure::external::{PriceChangeInner, WsEvent};
use infrastructure::redis_store::BookRepository;
use rust_decimal::Decimal;
use tokio::sync::mpsc;
use tracing::{debug, warn};

use super::manager::MarketMeta;

pub(super) async fn consume_shard(
    shard_id: usize,
    mut events: mpsc::Receiver<WsEvent>,
    repo: BookRepository,
    index: Arc<DashMap<String, MarketMeta>>,
) {
    while let Some(event) = events.recv().await {
        match event {
            WsEvent::Book(frame) => {
                let Some(meta) = index.get(&frame.asset_id).map(|r| r.value().clone()) else {
                    debug!(asset_id = %frame.asset_id, shard = shard_id, "book for unknown asset — skipped");
                    continue;
                };

                // No sort: `upsert_snapshot` stores levels by price-keyed hash
                // fields; order is re-established on read in `load_snapshot`.
                let snapshot = OrderBookSnapshot {
                    asset_id: frame.asset_id.clone(),
                    condition_id: meta.condition_id,
                    outcome: meta.outcome,
                    neg_risk: meta.neg_risk,
                    bids: frame.parsed_bids(),
                    asks: frame.parsed_asks(),
                    tick_size: meta.tick_size,
                    last_price: None,
                    hash: frame.hash.clone(),
                    timestamp_ms: frame.timestamp_ms(),
                };

                if let Err(e) = repo.upsert_snapshot(&snapshot).await {
                    warn!(error = %e, asset_id = %frame.asset_id, "book upsert failed");
                }
            }
            WsEvent::PriceChange(pc) => {
                let ts = pc.timestamp_ms();
                for inner in pc.price_changes {
                    apply_price_change(&repo, inner, ts).await;
                }
            }
            WsEvent::LastTradePrice(lt) => {
                if let Ok(price) = lt.price.parse::<Decimal>() {
                    if let Err(e) = repo.apply_last_trade(&lt.asset_id, price, lt.timestamp_ms()).await {
                        warn!(error = %e, asset_id = %lt.asset_id, "last-trade apply failed");
                    }
                }
            }
            WsEvent::TickSizeChange(ts_ev) => {
                if let Ok(new_tick) = ts_ev.new_tick_size.parse::<Decimal>() {
                    if let Err(e) = repo
                        .apply_tick_size_change(&ts_ev.asset_id, new_tick, ts_ev.timestamp_ms())
                        .await
                    {
                        warn!(error = %e, asset_id = %ts_ev.asset_id, "tick-size apply failed");
                    }
                }
            }
            WsEvent::Reconnected => {
                debug!(shard = shard_id, "ws reconnected — awaiting initial_dump");
            }
        }
    }
    debug!(shard = shard_id, "ws event consumer ended");
}

async fn apply_price_change(repo: &BookRepository, inner: PriceChangeInner, timestamp_ms: i64) {
    let Ok(price) = inner.price.parse::<Decimal>() else { return };
    let Ok(size) = inner.size.parse::<Decimal>() else { return };
    let side = match inner.side.to_ascii_uppercase().as_str() {
        "BUY" => Side::Buy,
        "SELL" => Side::Sell,
        other => {
            debug!(side = %other, "unknown side in price_change");
            return;
        }
    };
    if let Err(e) = repo
        .apply_price_change(&inner.asset_id, side, price, size, inner.hash.as_deref(), timestamp_ms)
        .await
    {
        warn!(error = %e, asset_id = %inner.asset_id, "price-change apply failed");
    }
}
