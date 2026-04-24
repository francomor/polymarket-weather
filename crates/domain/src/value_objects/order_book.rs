//! Order book snapshot — the REST-prefetch write-path payload.
//!
//! Populated by `ClobBookClient::fetch_snapshot` and handed to
//! `BookRepository::upsert_snapshot`, which writes each level as a Redis hash
//! field. Readers reconstruct and sort out-of-process (see `src_py/`).

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderBookLevel {
    pub price: Decimal,
    pub size: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderBookSnapshot {
    pub asset_id: String,
    pub condition_id: String,
    pub outcome: String,
    pub neg_risk: bool,
    pub bids: Vec<OrderBookLevel>,
    pub asks: Vec<OrderBookLevel>,
    pub tick_size: Decimal,
    pub last_price: Option<Decimal>,
    pub hash: Option<String>,
    pub timestamp_ms: i64,
}
