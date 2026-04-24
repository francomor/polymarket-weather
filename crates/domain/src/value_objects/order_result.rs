//! Result of submitting a single signed order to the CLOB.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderOutcome {
    pub token_id: String,
    pub success: bool,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filled_size: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub average_price: Option<Decimal>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub transaction_hashes: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub trade_ids: Vec<String>,
}

impl OrderOutcome {
    pub fn failed(token_id: impl Into<String>, error: impl Into<String>) -> Self {
        Self {
            token_id: token_id.into(),
            success: false,
            status: "error".to_string(),
            order_id: None,
            error: Some(error.into()),
            filled_size: None,
            average_price: None,
            transaction_hashes: Vec::new(),
            trade_ids: Vec::new(),
        }
    }
}
