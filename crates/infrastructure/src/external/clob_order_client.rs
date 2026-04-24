//! Signed CLOB order submission via the official `polymarket-client-sdk`.
//!
//! Builds, signs (EIP-712), and posts orders. The SDK manages L2 HMAC
//! authentication internally once the client is authenticated.

use std::str::FromStr;

use chrono::{Duration as ChronoDuration, Utc};
use domain::enums::{OrderType as DomainOrderType, Side as DomainSide};
use domain::value_objects::{OrderOutcome, OrderRequest};
use polymarket_client_sdk::auth::state::Authenticated;
use polymarket_client_sdk::auth::{LocalSigner, Normal, Signer};
use polymarket_client_sdk::clob::types::{OrderType as SdkOrderType, Side as SdkSide, SignatureType};
use polymarket_client_sdk::clob::{Client, Config};
use polymarket_client_sdk::types::{Address, Decimal as SdkDecimal, U256};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio::sync::OnceCell;
use tracing::{error, info, warn};

use crate::error::{InfraError, InfraResult};

type SdkSigner = LocalSigner<k256::ecdsa::SigningKey>;

struct Authed {
    client: Client<Authenticated<Normal>>,
    signer: SdkSigner,
}

/// Signed order submission client.
///
/// Thread-safe: wrap in `Arc` and submit from any number of tokio tasks —
/// `reqwest`'s connection pool multiplexes concurrent requests.
pub struct ClobOrderClient {
    private_key: String,
    funder_address: String,
    clob_url: String,
    signature_type: i32,
    authed: OnceCell<Authed>,
}

impl ClobOrderClient {
    pub fn new(
        private_key: String,
        funder_address: String,
        clob_url: String,
        signature_type: i32,
    ) -> Self {
        Self {
            private_key,
            funder_address,
            clob_url,
            signature_type,
            authed: OnceCell::new(),
        }
    }

    /// Build signer + authenticate with the SDK. Idempotent; subsequent calls
    /// are no-ops.
    pub async fn initialize(&self) -> InfraResult<()> {
        self.authed().await.map(|_| ())
    }

    async fn authed(&self) -> InfraResult<&Authed> {
        self.authed
            .get_or_try_init(|| async {
                let key = self
                    .private_key
                    .strip_prefix("0x")
                    .unwrap_or(&self.private_key);
                let signer: SdkSigner = LocalSigner::from_str(key)
                    .map_err(|e| InfraError::Signer(format!("invalid private key: {e}")))?
                    .with_chain_id(Some(137));

                let base = Client::new(&self.clob_url, Config::default())
                    .map_err(|e| InfraError::Signer(format!("failed to create CLOB client: {e}")))?;

                let mut auth = base.authentication_builder(&signer);
                match self.signature_type {
                    1 => {
                        auth = auth
                            .funder(self.parse_funder()?)
                            .signature_type(SignatureType::Proxy);
                    }
                    2 => {
                        auth = auth
                            .funder(self.parse_funder()?)
                            .signature_type(SignatureType::GnosisSafe);
                    }
                    _ => {}
                }

                let client = auth
                    .authenticate()
                    .await
                    .map_err(|e| InfraError::Signer(format!("auth failed: {e}")))?;

                info!(funder = %self.funder_address, "CLOB order client authenticated");
                Ok(Authed { client, signer })
            })
            .await
    }

    fn parse_funder(&self) -> InfraResult<Address> {
        Address::from_str(&self.funder_address)
            .map_err(|e| InfraError::Signer(format!("invalid funder address: {e}")))
    }

    /// Build, sign, and submit a single order.
    pub async fn submit(&self, req: &OrderRequest) -> OrderOutcome {
        match self.build_sign_post(req).await {
            Ok(outcome) => outcome,
            Err(e) => {
                error!(error = %e, token_id = %req.token_id, "order submission failed");
                OrderOutcome::failed(&req.token_id, e.to_string())
            }
        }
    }

    async fn build_sign_post(&self, req: &OrderRequest) -> InfraResult<OrderOutcome> {
        reject_unsupported_overrides(req)?;

        let authed = self.authed().await?;
        let token = U256::from_str(&req.token_id)
            .map_err(|e| InfraError::Parse(format!("invalid token id: {e}")))?;

        let sdk_side = match req.side {
            DomainSide::Buy => SdkSide::Buy,
            DomainSide::Sell => SdkSide::Sell,
        };
        let sdk_order_type = match req.order_type {
            DomainOrderType::Gtc => SdkOrderType::GTC,
            DomainOrderType::Fok => SdkOrderType::FOK,
            DomainOrderType::Gtd => SdkOrderType::GTD,
            DomainOrderType::Fak => SdkOrderType::FAK,
        };
        let sdk_price = SdkDecimal::from_str(&req.price.to_string())
            .map_err(|e| InfraError::Parse(format!("invalid price: {e}")))?;
        let sdk_size = SdkDecimal::from_str(&req.size.to_string())
            .map_err(|e| InfraError::Parse(format!("invalid size: {e}")))?;

        let mut builder = authed
            .client
            .limit_order()
            .token_id(token)
            .side(sdk_side)
            .price(sdk_price)
            .size(sdk_size)
            .order_type(sdk_order_type);

        if matches!(req.order_type, DomainOrderType::Gtd) {
            let seconds = req
                .expiration
                .ok_or_else(|| InfraError::Parse("GTD requires `expiration` (seconds)".into()))?;
            // CLOB enforces a 60-second security buffer on GTD expirations.
            let expiration = Utc::now() + ChronoDuration::seconds(60 + seconds as i64);
            builder = builder.expiration(expiration);
        }
        if let Some(true) = req.post_only {
            builder = builder.post_only(true);
        }

        let signable = builder
            .build()
            .await
            .map_err(|e| InfraError::Signer(format!("failed to build order: {e}")))?;

        let signed = authed
            .client
            .sign(&authed.signer, signable)
            .await
            .map_err(|e| InfraError::Signer(format!("failed to sign order: {e}")))?;

        let response = authed
            .client
            .post_order(signed)
            .await
            .map_err(|e| InfraError::Http(format!("post_order failed: {e}")))?;

        Ok(to_outcome(&req.token_id, req, &response))
    }
}

/// `builder` attribution and `neg_risk` override aren't yet wired through the
/// SDK. Failing fast is safer than silently dropping them — callers expecting
/// these fields would get wrong attribution or wrong signing domain otherwise.
fn reject_unsupported_overrides(req: &OrderRequest) -> InfraResult<()> {
    if req.builder.as_deref().is_some_and(|b| !b.is_empty()) {
        return Err(InfraError::Parse(
            "`builder` attribution is not yet supported by the underlying SDK".into(),
        ));
    }
    if let Some(explicit) = req.neg_risk {
        warn!(
            neg_risk = explicit,
            "neg_risk override ignored — the SDK auto-detects from the market"
        );
    }
    Ok(())
}

fn to_outcome(
    token_id: &str,
    req: &OrderRequest,
    response: &polymarket_client_sdk::clob::types::response::PostOrderResponse,
) -> OrderOutcome {
    let is_buy = matches!(req.side, DomainSide::Buy);
    let (filled_size, average_price) = compute_fill(
        response.success,
        is_buy,
        response.making_amount,
        response.taking_amount,
        req.size,
        req.price,
    );

    let transaction_hashes = response
        .transaction_hashes
        .iter()
        .map(|h| format!("{h:#x}"))
        .collect();

    OrderOutcome {
        token_id: token_id.to_string(),
        success: response.success,
        status: if response.success {
            response.status.to_string()
        } else {
            "failed".to_string()
        },
        order_id: Some(response.order_id.clone()),
        error: response.error_msg.clone(),
        filled_size: Some(filled_size),
        average_price,
        transaction_hashes,
        trade_ids: response.trade_ids.clone(),
    }
}

fn compute_fill(
    success: bool,
    is_buy: bool,
    making_amount: Decimal,
    taking_amount: Decimal,
    requested_size: Decimal,
    requested_price: Decimal,
) -> (Decimal, Option<Decimal>) {
    if !success {
        return (dec!(0), None);
    }
    // BUY:  making = USDC spent, taking = shares received → shares=taking, vwap=making/taking.
    // SELL: making = shares given, taking = USDC received → shares=making, vwap=taking/making.
    let (shares, usdc) = if is_buy {
        (taking_amount, making_amount)
    } else {
        (making_amount, taking_amount)
    };
    if shares > dec!(0) && usdc > dec!(0) {
        let vwap = (usdc / shares).round_dp(4);
        (shares, Some(vwap))
    } else {
        (requested_size, Some(requested_price))
    }
}
