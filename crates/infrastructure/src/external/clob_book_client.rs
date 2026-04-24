//! CLOB REST client — fetches the initial order-book snapshot.
//!
//! `GET /book?token_id=<id>` returns the aggregated bids/asks for a CLOB token.

use domain::value_objects::{OrderBookLevel, OrderBookSnapshot};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::Deserialize;
use tracing::warn;

use crate::error::{InfraError, InfraResult};

pub struct ClobBookClient {
    http: reqwest::Client,
    base_url: String,
}

#[derive(Debug, Clone, Copy)]
pub struct SnapshotContext<'a> {
    pub condition_id: &'a str,
    pub outcome: &'a str,
    pub neg_risk: bool,
}

impl ClobBookClient {
    pub fn new(base_url: impl Into<String>, timeout_secs: u64) -> InfraResult<Self> {
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(timeout_secs))
            .build()?;
        Ok(Self {
            http,
            base_url: base_url.into().trim_end_matches('/').to_string(),
        })
    }

    /// Fetch the book for a single CLOB token. Returns `None` if the server has
    /// no book data for this token (e.g. market just created, not yet funded).
    pub async fn get_book(
        &self,
        token_id: &str,
        ctx: SnapshotContext<'_>,
        timestamp_ms: i64,
    ) -> InfraResult<Option<OrderBookSnapshot>> {
        let url = format!("{}/book?token_id={}", self.base_url, token_id);
        let resp = self.http.get(&url).send().await?;
        if resp.status().as_u16() == 429 {
            return Err(InfraError::Http("CLOB rate-limited (429)".into()));
        }
        if !resp.status().is_success() {
            warn!(token_id, status = %resp.status(), "CLOB /book non-200");
            return Ok(None);
        }

        let body: BookBody = resp.json().await?;

        let mut bids = levels(body.bids);
        let mut asks = levels(body.asks);
        bids.sort_by_key(|b| std::cmp::Reverse(b.price));
        asks.sort_by_key(|a| a.price);

        let tick_size = body
            .tick_size
            .or(body.min_tick_size)
            .and_then(|s| s.parse::<Decimal>().ok())
            .unwrap_or_else(|| {
                warn!(
                    token_id,
                    "no tick_size in /book response — defaulting to 0.01"
                );
                dec!(0.01)
            });

        Ok(Some(OrderBookSnapshot {
            asset_id: token_id.to_string(),
            condition_id: ctx.condition_id.to_string(),
            outcome: ctx.outcome.to_string(),
            neg_risk: ctx.neg_risk,
            bids,
            asks,
            tick_size,
            last_price: None,
            hash: body.hash,
            timestamp_ms,
        }))
    }
}

fn levels(raw: Option<Vec<RawLevel>>) -> Vec<OrderBookLevel> {
    raw.unwrap_or_default()
        .into_iter()
        .filter_map(|l| {
            let price = l.price.parse::<Decimal>().ok()?;
            let size = l.size.parse::<Decimal>().ok()?;
            Some(OrderBookLevel { price, size })
        })
        .collect()
}

#[derive(Debug, Deserialize)]
struct BookBody {
    #[serde(default)]
    bids: Option<Vec<RawLevel>>,
    #[serde(default)]
    asks: Option<Vec<RawLevel>>,
    #[serde(default)]
    tick_size: Option<String>,
    #[serde(default)]
    min_tick_size: Option<String>,
    #[serde(default)]
    hash: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RawLevel {
    price: String,
    size: String,
}
