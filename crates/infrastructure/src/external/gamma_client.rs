//! Polymarket Gamma API client — weather market discovery.
//!
//! Fetches events tagged `weather` with `end_date` in the today+tomorrow window,
//! then flattens their child markets into [`WeatherMarket`] value objects.

use chrono::{DateTime, Utc};
use domain::value_objects::{OutcomeToken, WeatherMarket};
use serde::Deserialize;
use tracing::{debug, warn};

use crate::error::{InfraError, InfraResult};

const WEATHER_TAG_SLUG: &str = "weather";

pub struct GammaClient {
    http: reqwest::Client,
    base_url: String,
    limit: u32,
}

impl GammaClient {
    pub fn new(base_url: impl Into<String>, limit: u32) -> InfraResult<Self> {
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(15))
            .build()?;
        Ok(Self {
            http,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            limit,
        })
    }

    /// Fetch weather markets ending between `start` and `end` (inclusive).
    ///
    /// Queries `GET /events?tag_slug=weather&active=true&closed=false&end_date_min=…&end_date_max=…`
    /// and flattens each event's `markets[]` into [`WeatherMarket`]s. Markets whose
    /// `clobTokenIds` or `outcomes` are absent or unparseable are skipped with a warn log.
    pub async fn list_weather_markets(
        &self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> InfraResult<Vec<WeatherMarket>> {
        let url = format!("{}/events", self.base_url);

        let start_str = start.to_rfc3339();
        let end_str = end.to_rfc3339();

        let response = self
            .http
            .get(&url)
            .query(&[
                ("tag_slug", WEATHER_TAG_SLUG),
                ("active", "true"),
                ("closed", "false"),
                ("archived", "false"),
                ("end_date_min", start_str.as_str()),
                ("end_date_max", end_str.as_str()),
                ("limit", self.limit.to_string().as_str()),
            ])
            .send()
            .await?
            .error_for_status()?;

        let events: Vec<GammaEvent> = response.json().await?;
        debug!(
            events = events.len(),
            from = %start_str,
            to = %end_str,
            "gamma weather events fetched"
        );

        let mut out = Vec::new();
        for event in events {
            let event_slug = event.slug.clone();
            for market in event.markets.into_iter().flatten() {
                match convert_market(&event_slug, market) {
                    Ok(Some(m)) => out.push(m),
                    Ok(None) => {}
                    Err(e) => warn!(error = %e, "skipping market"),
                }
            }
        }
        Ok(out)
    }
}

fn convert_market(
    event_slug: &Option<String>,
    m: GammaMarket,
) -> InfraResult<Option<WeatherMarket>> {
    // Only markets that are live (active, not closed, not archived) are useful.
    if !m.active.unwrap_or(false) || m.closed.unwrap_or(false) || m.archived.unwrap_or(false) {
        return Ok(None);
    }

    let token_ids = match m.clob_token_ids.as_deref() {
        Some(s) if !s.is_empty() => parse_json_array_of_strings(s)?,
        _ => return Ok(None),
    };
    let outcomes = match m.outcomes.as_deref() {
        Some(s) if !s.is_empty() => parse_json_array_of_strings(s)?,
        _ => return Ok(None),
    };

    if token_ids.len() != outcomes.len() || token_ids.is_empty() {
        return Ok(None);
    }

    let tokens = token_ids
        .into_iter()
        .zip(outcomes)
        .map(|(token_id, outcome)| OutcomeToken { token_id, outcome })
        .collect();

    Ok(Some(WeatherMarket {
        condition_id: m.condition_id.unwrap_or_default(),
        question: m.question.unwrap_or_default(),
        slug: m.slug.unwrap_or_default(),
        event_slug: event_slug.clone(),
        end_date: m.end_date,
        neg_risk: m.neg_risk.unwrap_or(false),
        tokens,
    }))
}

fn parse_json_array_of_strings(s: &str) -> InfraResult<Vec<String>> {
    serde_json::from_str::<Vec<String>>(s).map_err(|e| InfraError::Parse(e.to_string()))
}

// ── Gamma wire types (subset) ────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct GammaEvent {
    #[serde(default)]
    slug: Option<String>,
    #[serde(default)]
    markets: Option<Vec<GammaMarket>>,
}

#[derive(Debug, Deserialize)]
struct GammaMarket {
    #[serde(default, rename = "conditionId")]
    condition_id: Option<String>,
    #[serde(default)]
    question: Option<String>,
    #[serde(default)]
    slug: Option<String>,
    #[serde(default, rename = "clobTokenIds")]
    clob_token_ids: Option<String>,
    #[serde(default)]
    outcomes: Option<String>,
    #[serde(default, rename = "endDate")]
    end_date: Option<DateTime<Utc>>,
    #[serde(default)]
    active: Option<bool>,
    #[serde(default)]
    closed: Option<bool>,
    #[serde(default)]
    archived: Option<bool>,
    #[serde(default, rename = "negRisk")]
    neg_risk: Option<bool>,
}
