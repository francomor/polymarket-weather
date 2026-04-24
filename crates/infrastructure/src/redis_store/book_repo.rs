//! Redis book repository — the only place that knows Redis exists.

use std::collections::HashMap;

use domain::enums::Side;
use domain::value_objects::{OrderBookLevel, OrderBookSnapshot};
use redis::AsyncCommands;
use rust_decimal::Decimal;

use crate::error::InfraResult;

use super::keys::{
    field_ask, field_bid, key_active_set, key_book, parse_side_price_field, side_field, FieldKind,
    META_HASH, META_LAST_PRICE, META_MARKET, META_NEG_RISK, META_OUTCOME, META_TICK_SIZE,
    META_TIMESTAMP,
};

#[derive(Clone)]
pub struct BookRepository {
    conn: redis::aio::ConnectionManager,
    ttl_secs: u64,
}

impl BookRepository {
    pub async fn connect(url: &str, ttl_secs: u64) -> InfraResult<Self> {
        let client = redis::Client::open(url)?;
        let conn = redis::aio::ConnectionManager::new(client).await?;
        Ok(Self { conn, ttl_secs })
    }

    pub async fn ping(&self) -> bool {
        let mut conn = self.conn.clone();
        redis::cmd("PING")
            .query_async::<String>(&mut conn)
            .await
            .map(|r| r == "PONG")
            .unwrap_or(false)
    }

    /// Full-book snapshot. Atomic: old levels are cleared, all meta + levels
    /// re-set, TTL refreshed.
    pub async fn upsert_snapshot(&self, book: &OrderBookSnapshot) -> InfraResult<()> {
        let key = key_book(&book.asset_id);
        let mut conn = self.conn.clone();

        let mut pipe = redis::pipe();
        pipe.atomic().cmd("DEL").arg(&key).ignore();

        let hset = pipe.cmd("HSET");
        hset.arg(&key)
            .arg(META_MARKET)
            .arg(&book.condition_id)
            .arg(META_OUTCOME)
            .arg(&book.outcome)
            .arg(META_NEG_RISK)
            .arg(book.neg_risk.to_string())
            .arg(META_TIMESTAMP)
            .arg(book.timestamp_ms.to_string())
            .arg(META_TICK_SIZE)
            .arg(book.tick_size.to_string());

        if let Some(ref h) = book.hash {
            hset.arg(META_HASH).arg(h);
        }
        if let Some(ref lp) = book.last_price {
            hset.arg(META_LAST_PRICE).arg(lp.to_string());
        }

        for level in &book.bids {
            hset.arg(field_bid(&level.price)).arg(level.size.to_string());
        }
        for level in &book.asks {
            hset.arg(field_ask(&level.price)).arg(level.size.to_string());
        }
        hset.ignore();

        pipe.cmd("EXPIRE").arg(&key).arg(self.ttl_secs).ignore();
        pipe.cmd("SADD").arg(key_active_set()).arg(&book.asset_id).ignore();

        pipe.query_async::<()>(&mut conn).await?;
        Ok(())
    }

    /// Replace the level fields (`bid:*` / `ask:*`) for `asset_id` atomically
    /// while preserving every `meta:*` field — notably `tick_size`. This is the
    /// WS `Book`-frame path, distinct from `upsert_snapshot`, which is the
    /// initialization path (REST prefetch) and rewrites the entire hash.
    ///
    /// Keeping tick_size out of the WS write is what lets `MarketMeta` drop the
    /// field altogether: the WS event no longer needs an in-memory cache of a
    /// value only CLOB `/book` and `tick_size_change` frames are authoritative
    /// for.
    ///
    /// Two round-trips: one `HKEYS` to learn which level fields exist, then an
    /// atomic pipeline that `HDEL`s the stale levels, `HSET`s the new levels
    /// and timestamp/hash, and refreshes the TTL. Events for a given asset are
    /// processed sequentially by a single shard consumer, so the two-trip
    /// sequence cannot race against another writer for the same asset.
    pub async fn replace_book_levels(
        &self,
        asset_id: &str,
        bids: &[OrderBookLevel],
        asks: &[OrderBookLevel],
        hash: Option<&str>,
        timestamp_ms: i64,
    ) -> InfraResult<()> {
        let key = key_book(asset_id);
        let mut conn = self.conn.clone();

        let existing_fields: Vec<String> =
            redis::cmd("HKEYS").arg(&key).query_async(&mut conn).await?;
        let stale_level_fields: Vec<String> = existing_fields
            .into_iter()
            .filter(|f| f.starts_with("bid:") || f.starts_with("ask:"))
            .collect();

        let mut pipe = redis::pipe();
        pipe.atomic();

        if !stale_level_fields.is_empty() {
            let hdel = pipe.cmd("HDEL").arg(&key);
            for f in &stale_level_fields {
                hdel.arg(f);
            }
            hdel.ignore();
        }

        if !bids.is_empty() || !asks.is_empty() {
            let hset = pipe.cmd("HSET").arg(&key);
            for level in bids {
                hset.arg(field_bid(&level.price)).arg(level.size.to_string());
            }
            for level in asks {
                hset.arg(field_ask(&level.price)).arg(level.size.to_string());
            }
            hset.ignore();
        }

        let meta_hset = pipe
            .cmd("HSET")
            .arg(&key)
            .arg(META_TIMESTAMP)
            .arg(timestamp_ms.to_string());
        if let Some(h) = hash {
            meta_hset.arg(META_HASH).arg(h);
        }
        meta_hset.ignore();

        pipe.cmd("EXPIRE").arg(&key).arg(self.ttl_secs).ignore();
        pipe.cmd("SADD").arg(key_active_set()).arg(asset_id).ignore();

        pipe.query_async::<()>(&mut conn).await?;
        Ok(())
    }

    /// A single side-level delta plus a timestamp/hash bump.
    pub async fn apply_price_change(
        &self,
        asset_id: &str,
        side: Side,
        price: Decimal,
        size: Decimal,
        hash: Option<&str>,
        timestamp_ms: i64,
    ) -> InfraResult<()> {
        let key = key_book(asset_id);
        let field = side_field(side, &price);

        let mut pipe = redis::pipe();
        pipe.atomic();
        if size.is_zero() {
            pipe.cmd("HDEL").arg(&key).arg(&field).ignore();
        } else {
            pipe.cmd("HSET")
                .arg(&key)
                .arg(&field)
                .arg(size.to_string())
                .ignore();
        }
        self.touch_meta(&mut pipe, &key, &[(META_TIMESTAMP, timestamp_ms.to_string())]);
        if let Some(h) = hash {
            self.touch_meta(&mut pipe, &key, &[(META_HASH, h.to_string())]);
        }
        pipe.query_async::<()>(&mut self.conn.clone()).await?;
        Ok(())
    }

    pub async fn apply_last_trade(
        &self,
        asset_id: &str,
        price: Decimal,
        timestamp_ms: i64,
    ) -> InfraResult<()> {
        self.set_meta_fields(
            asset_id,
            &[
                (META_LAST_PRICE, price.to_string()),
                (META_TIMESTAMP, timestamp_ms.to_string()),
            ],
        )
        .await
    }

    pub async fn apply_tick_size_change(
        &self,
        asset_id: &str,
        new_tick_size: Decimal,
        timestamp_ms: i64,
    ) -> InfraResult<()> {
        self.set_meta_fields(
            asset_id,
            &[
                (META_TICK_SIZE, new_tick_size.to_string()),
                (META_TIMESTAMP, timestamp_ms.to_string()),
            ],
        )
        .await
    }

    pub async fn delete_book(&self, asset_id: &str) -> InfraResult<()> {
        let key = key_book(asset_id);
        redis::pipe()
            .atomic()
            .cmd("DEL")
            .arg(&key)
            .ignore()
            .cmd("SREM")
            .arg(key_active_set())
            .arg(asset_id)
            .ignore()
            .query_async::<()>(&mut self.conn.clone())
            .await?;
        Ok(())
    }

    pub async fn active_assets(&self) -> InfraResult<Vec<String>> {
        let members: Vec<String> = self.conn.clone().smembers(key_active_set()).await?;
        Ok(members)
    }

    /// Reconstruct the full snapshot from the hash. Returns `None` if missing.
    pub async fn load_snapshot(&self, asset_id: &str) -> InfraResult<Option<OrderBookSnapshot>> {
        let key = key_book(asset_id);
        let map: HashMap<String, String> = self.conn.clone().hgetall(&key).await?;
        if map.is_empty() {
            return Ok(None);
        }
        Ok(Some(snapshot_from_hash(asset_id, &map)))
    }

    // ── private helpers ─────────────────────────────────────────────

    async fn set_meta_fields(&self, asset_id: &str, fields: &[(&str, String)]) -> InfraResult<()> {
        let key = key_book(asset_id);
        let mut pipe = redis::pipe();
        pipe.atomic();
        self.touch_meta(&mut pipe, &key, fields);
        pipe.query_async::<()>(&mut self.conn.clone()).await?;
        Ok(())
    }

    fn touch_meta(&self, pipe: &mut redis::Pipeline, key: &str, fields: &[(&str, String)]) {
        let hset = pipe.cmd("HSET").arg(key);
        for (f, v) in fields {
            hset.arg(*f).arg(v);
        }
        hset.ignore();
        pipe.cmd("EXPIRE").arg(key).arg(self.ttl_secs).ignore();
    }
}

fn snapshot_from_hash(asset_id: &str, map: &HashMap<String, String>) -> OrderBookSnapshot {
    let mut bids: Vec<OrderBookLevel> = Vec::new();
    let mut asks: Vec<OrderBookLevel> = Vec::new();

    for (field, value) in map {
        match parse_side_price_field(field) {
            FieldKind::Bid(price) => {
                if let Ok(size) = value.parse::<Decimal>() {
                    bids.push(OrderBookLevel { price, size });
                }
            }
            FieldKind::Ask(price) => {
                if let Ok(size) = value.parse::<Decimal>() {
                    asks.push(OrderBookLevel { price, size });
                }
            }
            _ => {}
        }
    }

    bids.sort_by_key(|b| std::cmp::Reverse(b.price));
    asks.sort_by_key(|a| a.price);

    let parse_dec = |k: &str| map.get(k).and_then(|s| s.parse::<Decimal>().ok());
    let parse_bool = |k: &str| map.get(k).map(|s| s == "true").unwrap_or(false);
    let parse_i64 = |k: &str| map.get(k).and_then(|s| s.parse::<i64>().ok()).unwrap_or(0);

    OrderBookSnapshot {
        asset_id: asset_id.to_string(),
        condition_id: map.get(META_MARKET).cloned().unwrap_or_default(),
        outcome: map.get(META_OUTCOME).cloned().unwrap_or_default(),
        neg_risk: parse_bool(META_NEG_RISK),
        bids,
        asks,
        tick_size: parse_dec(META_TICK_SIZE).unwrap_or_else(|| rust_decimal_macros::dec!(0.01)),
        last_price: parse_dec(META_LAST_PRICE),
        hash: map.get(META_HASH).cloned(),
        timestamp_ms: parse_i64(META_TIMESTAMP),
    }
}
