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
    /// The CLOB also adds a 60-second security buffer on top.
    #[serde(default)]
    pub expiration: Option<u64>,

    /// Overrides auto-detected neg-risk flag for the EIP-712 domain.
    /// Use this when the market is a neg-risk CTF and you want to force the
    /// neg-risk exchange domain, or vice-versa.
    #[serde(default)]
    pub neg_risk: Option<bool>,

    /// If true, the order is rejected if it would immediately match (post-only).
    /// Guarantees maker fee rates.
    #[serde(default)]
    pub post_only: Option<bool>,

    /// Builder attribution code (`0x` + 64 hex chars). Optional.
    #[serde(default)]
    pub builder: Option<String>,
}

fn default_order_type() -> OrderType {
    OrderType::Gtc
}
