//! Order request received by the order-api — the input to a signed order submission.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::enums::{OrderType, Side};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderRequest {
    pub token_id: String,
    pub side: Side,
    pub price: Decimal,
    pub size: Decimal,
    #[serde(default = "default_order_type")]
    pub order_type: OrderType,

    /// Required for [`OrderType::Gtd`]: seconds from now until expiration.
    /// Must be `>= 60` — the CLOB rejects GTD orders with less than a
    /// 60-second security buffer. The order-api router enforces this.
    #[serde(default)]
    pub expiration: Option<u64>,

    /// If true, the order is rejected if it would immediately match (post-only).
    /// Guarantees maker fee rates.
    #[serde(default)]
    pub post_only: Option<bool>,
}

fn default_order_type() -> OrderType {
    OrderType::Gtc
}
