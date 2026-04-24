//! Polymarket market-channel WebSocket frame types.
//!
//! The server sends either a single event object or an array of events (e.g. on
//! initial `book` dump). `WsEventFrame` is tagged by `event_type` to dispatch safely.

use domain::value_objects::OrderBookLevel;
use rust_decimal::Decimal;
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "event_type", rename_all = "snake_case")]
pub enum WsEventFrame {
    Book(BookFrame),
    PriceChange(PriceChangeFrame),
    LastTradePrice(LastTradePriceFrame),
    TickSizeChange(TickSizeChangeFrame),
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BookFrame {
    pub asset_id: String,
    pub market: String,
    #[serde(default)]
    pub bids: Vec<RawLevel>,
    #[serde(default)]
    pub asks: Vec<RawLevel>,
    pub timestamp: String,
    #[serde(default)]
    pub hash: Option<String>,
}

impl BookFrame {
    pub fn timestamp_ms(&self) -> i64 {
        shared::parse_ms_or_now(&self.timestamp)
    }

    pub fn parsed_bids(&self) -> Vec<OrderBookLevel> {
        parsed_levels(&self.bids)
    }

    pub fn parsed_asks(&self) -> Vec<OrderBookLevel> {
        parsed_levels(&self.asks)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct RawLevel {
    pub price: String,
    pub size: String,
}

impl RawLevel {
    pub fn parsed(&self) -> Option<OrderBookLevel> {
        let price = self.price.parse::<Decimal>().ok()?;
        let size = self.size.parse::<Decimal>().ok()?;
        Some(OrderBookLevel { price, size })
    }
}

fn parsed_levels(raw: &[RawLevel]) -> Vec<OrderBookLevel> {
    raw.iter().filter_map(RawLevel::parsed).collect()
}

#[derive(Debug, Clone, Deserialize)]
pub struct PriceChangeFrame {
    pub market: String,
    pub price_changes: Vec<PriceChangeInner>,
    pub timestamp: String,
}

impl PriceChangeFrame {
    pub fn timestamp_ms(&self) -> i64 {
        shared::parse_ms_or_now(&self.timestamp)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct PriceChangeInner {
    pub asset_id: String,
    pub price: String,
    pub size: String,
    pub side: String,
    #[serde(default)]
    pub hash: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct LastTradePriceFrame {
    pub asset_id: String,
    pub price: String,
    pub timestamp: String,
}

impl LastTradePriceFrame {
    pub fn timestamp_ms(&self) -> i64 {
        shared::parse_ms_or_now(&self.timestamp)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct TickSizeChangeFrame {
    pub asset_id: String,
    pub new_tick_size: String,
    pub timestamp: String,
}

impl TickSizeChangeFrame {
    pub fn timestamp_ms(&self) -> i64 {
        shared::parse_ms_or_now(&self.timestamp)
    }
}

/// Parse a server message that may be a single event or an array of events.
pub fn parse_message(text: &str) -> serde_json::Result<Vec<WsEventFrame>> {
    let value: serde_json::Value = serde_json::from_str(text)?;
    match value {
        serde_json::Value::Array(items) => items
            .into_iter()
            .map(serde_json::from_value::<WsEventFrame>)
            .collect(),
        serde_json::Value::Object(_) => {
            let ev: WsEventFrame = serde_json::from_value(value)?;
            Ok(vec![ev])
        }
        _ => Ok(Vec::new()),
    }
}
