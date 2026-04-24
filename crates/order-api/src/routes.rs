//! HTTP handlers.

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json as JsonResponse};
use axum::Json;
use domain::enums::OrderType;
use domain::value_objects::{OrderOutcome, OrderRequest};
use serde::{Deserialize, Serialize};

use crate::AppState;

const GTD_MIN_EXPIRATION_SECS: u64 = 60;

pub async fn health() -> &'static str {
    "ok"
}

#[derive(Debug, Deserialize)]
pub struct SubmitRequest {
    pub orders: Vec<OrderRequest>,
}

#[derive(Debug, Serialize)]
pub struct SubmitResponse {
    pub total: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub results: Vec<OrderOutcome>,
}

fn validate_orders(orders: &[OrderRequest]) -> Result<(), String> {
    for (idx, order) in orders.iter().enumerate() {
        if matches!(order.order_type, OrderType::Gtd) {
            match order.expiration {
                None => return Err(format!("order[{idx}]: GTD requires `expiration` (seconds)")),
                Some(secs) if secs < GTD_MIN_EXPIRATION_SECS => {
                    return Err(format!(
                        "order[{idx}]: GTD `expiration` must be >= {GTD_MIN_EXPIRATION_SECS}s (got {secs}s); the CLOB enforces a 60-second security buffer"
                    ));
                }
                _ => {}
            }
        }
    }
    Ok(())
}

pub async fn submit_orders(
    State(state): State<Arc<AppState>>,
    Json(body): Json<SubmitRequest>,
) -> impl IntoResponse {
    if body.orders.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            JsonResponse(serde_json::json!({
                "error": "`orders` must not be empty"
            })),
        )
            .into_response();
    }

    if let Err(msg) = validate_orders(&body.orders) {
        return (
            StatusCode::BAD_REQUEST,
            JsonResponse(serde_json::json!({ "error": msg })),
        )
            .into_response();
    }

    let total = body.orders.len();
    let results = state.fanout.submit_all(body.orders).await;
    let succeeded = results.iter().filter(|r| r.success).count();
    let failed = total - succeeded;

    let response = SubmitResponse {
        total,
        succeeded,
        failed,
        results,
    };
    (StatusCode::OK, JsonResponse(response)).into_response()
}
