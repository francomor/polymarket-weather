//! Dispatch parsed [`WsEvent`]s to the Redis book repository.
//!
//! Runs as a per-shard consumer task. The shared `index` is a set of
//! subscribed asset_ids — pure membership, no metadata. Everything
//! tick/condition/outcome related is sourced either from the REST `/book`
//! snapshot (written once by the manager on discovery) or from subsequent WS
//! `tick_size_change` frames, and lives in Redis. The WS `Book` handler uses
//! [`BookRepository::replace_book_levels`] which preserves `meta:*` fields,
//! so there is no in-memory cache to keep in sync.

use std::sync::Arc;

use dashmap::DashSet;
use domain::enums::Side;
use infrastructure::external::{PriceChangeInner, WsEvent};
use infrastructure::redis_store::BookRepository;
use rust_decimal::Decimal;
use tokio::sync::mpsc;
use tracing::{debug, warn};

pub(super) async fn consume_shard(
    shard_id: usize,
    mut events: mpsc::Receiver<WsEvent>,
    repo: BookRepository,
    index: Arc<DashSet<String>>,
) {
    while let Some(event) = events.recv().await {
        match event {
            WsEvent::Book(frame) => {
                if !index.contains(&frame.asset_id) {
                    debug!(asset_id = %frame.asset_id, shard = shard_id, "book for unknown asset — skipped");
                    continue;
                }

                let bids = frame.parsed_bids();
                let asks = frame.parsed_asks();
                match repo
                    .replace_book_levels(
                        &frame.asset_id,
                        &bids,
                        &asks,
                        frame.hash.as_deref(),
                        frame.timestamp_ms(),
                    )
                    .await
                {
                    Ok(()) => debug!(
                        asset_id = %frame.asset_id,
                        shard = shard_id,
                        bids = bids.len(),
                        asks = asks.len(),
                        hash = frame.hash.as_deref().unwrap_or(""),
                        "redis: book levels replaced"
                    ),
                    Err(e) => {
                        warn!(error = %e, asset_id = %frame.asset_id, "book replace failed");
                    }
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
                    match repo.apply_last_trade(&lt.asset_id, price, lt.timestamp_ms()).await {
                        Ok(()) => debug!(
                            asset_id = %lt.asset_id,
                            price = %price,
                            shard = shard_id,
                            "redis: last trade updated"
                        ),
                        Err(e) => {
                            warn!(error = %e, asset_id = %lt.asset_id, "last-trade apply failed");
                        }
                    }
                }
            }
            WsEvent::TickSizeChange(ts_ev) => {
                if let Ok(new_tick) = ts_ev.new_tick_size.parse::<Decimal>() {
                    match repo
                        .apply_tick_size_change(&ts_ev.asset_id, new_tick, ts_ev.timestamp_ms())
                        .await
                    {
                        Ok(()) => debug!(
                            asset_id = %ts_ev.asset_id,
                            new_tick = %new_tick,
                            shard = shard_id,
                            "redis: tick size updated"
                        ),
                        Err(e) => {
                            warn!(error = %e, asset_id = %ts_ev.asset_id, "tick-size apply failed");
                        }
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
    match repo
        .apply_price_change(&inner.asset_id, side, price, size, inner.hash.as_deref(), timestamp_ms)
        .await
    {
        Ok(()) => debug!(
            asset_id = %inner.asset_id,
            side = ?side,
            price = %price,
            size = %size,
            "redis: price change applied"
        ),
        Err(e) => {
            warn!(error = %e, asset_id = %inner.asset_id, "price-change apply failed");
        }
    }
}
