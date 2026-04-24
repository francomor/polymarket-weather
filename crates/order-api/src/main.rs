//! Order API — axum HTTP service that accepts a list of signed orders and
//! submits them to the Polymarket CLOB in true parallel.

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Context;
use application::OrderFanout;
use axum::routing::{get, post};
use axum::Router;
use infrastructure::external::ClobOrderClient;
use infrastructure::Settings;
use tracing::info;

mod routes;

pub(crate) struct AppState {
    pub fanout: OrderFanout,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    let settings = Settings::load().context("loading settings")?;
    shared::telemetry::init(
        "info,order_api=debug,application=debug",
        &settings.log_format,
    );

    let private_key = settings
        .require_private_key()
        .context("PRIVATE_KEY is required")?
        .to_string();

    info!(
        clob = %settings.clob_http_url,
        bind = %settings.order_api_bind,
        max_parallelism = settings.order_api_max_parallelism,
        "order-api starting"
    );

    let client = Arc::new(ClobOrderClient::new(
        private_key,
        settings.poly_funder_address.clone(),
        settings.clob_http_url.clone(),
        settings.poly_signature_type,
    ));
    client.initialize().await?;

    let fanout = OrderFanout::new(client, settings.order_api_max_parallelism);
    let state = Arc::new(AppState { fanout });

    let app = Router::new()
        .route("/health", get(routes::health))
        .route("/orders", post(routes::submit_orders))
        .with_state(state)
        .layer(tower_http::trace::TraceLayer::new_for_http());

    let addr: SocketAddr = settings.order_api_bind.parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    info!(%addr, "order-api listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            info!("ctrl+c received; draining http");
        })
        .await?;

    Ok(())
}
