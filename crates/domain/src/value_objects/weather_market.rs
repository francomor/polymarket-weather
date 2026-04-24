//! Weather market discovered from the Gamma API.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutcomeToken {
    pub token_id: String,
    pub outcome: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WeatherMarket {
    pub condition_id: String,
    pub question: String,
    pub slug: String,
    pub event_slug: Option<String>,
    pub end_date: Option<DateTime<Utc>>,
    pub neg_risk: bool,
    pub tokens: Vec<OutcomeToken>,
}

impl WeatherMarket {
    pub fn token_ids(&self) -> impl Iterator<Item = &str> {
        self.tokens.iter().map(|t| t.token_id.as_str())
    }

    pub fn outcome_for(&self, token_id: &str) -> Option<&str> {
        self.tokens
            .iter()
            .find(|t| t.token_id == token_id)
            .map(|t| t.outcome.as_str())
    }
}
