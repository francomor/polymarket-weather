//! True-parallel order submission.
//!
//! Each `OrderRequest` is spawned as its own tokio task against the shared
//! `ClobOrderClient`. A `Semaphore` caps in-flight submissions so one big
//! request can't exhaust the CLOB's per-key rate limits.

use std::sync::Arc;

use domain::value_objects::{OrderOutcome, OrderRequest};
use infrastructure::external::ClobOrderClient;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::error;

pub struct OrderFanout {
    client: Arc<ClobOrderClient>,
    gate: Arc<Semaphore>,
}

impl OrderFanout {
    pub fn new(client: Arc<ClobOrderClient>, max_parallelism: usize) -> Self {
        let gate = Arc::new(Semaphore::new(max_parallelism.max(1)));
        Self { client, gate }
    }

    /// Fan out a batch of orders across tokio tasks. Results are returned in
    /// request order.
    pub async fn submit_all(&self, orders: Vec<OrderRequest>) -> Vec<OrderOutcome> {
        let total = orders.len();
        let mut joinset: JoinSet<(usize, OrderOutcome)> = JoinSet::new();

        for (idx, req) in orders.into_iter().enumerate() {
            let client = self.client.clone();
            let gate = self.gate.clone();
            joinset.spawn(async move {
                let token_id = req.token_id.clone();
                let outcome = match gate.acquire_owned().await {
                    Ok(_permit) => client.submit(&req).await,
                    Err(e) => OrderOutcome::failed(&token_id, format!("semaphore closed: {e}")),
                };
                (idx, outcome)
            });
        }

        let mut results: Vec<Option<OrderOutcome>> = (0..total).map(|_| None).collect();
        while let Some(res) = joinset.join_next().await {
            match res {
                Ok((idx, outcome)) => results[idx] = Some(outcome),
                Err(e) => {
                    // Panicked or cancelled; we've lost the request context, so
                    // callers can only see that *an* order was dropped.
                    error!(error = %e, "order task panicked");
                }
            }
        }

        results
            .into_iter()
            .map(|o| o.unwrap_or_else(|| OrderOutcome::failed("unknown", "task panicked")))
            .collect()
    }
}
