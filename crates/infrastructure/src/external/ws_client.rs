//! Polymarket market-channel WebSocket client.
//!
//! A *shard* owns one TCP/TLS connection and subscribes to a set of CLOB
//! `asset_ids`. Shards reconnect on failure with exponential backoff, send
//! `PING` every 10s, and accept live subscribe/unsubscribe mutations.

use std::collections::HashSet;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde_json::json;
use tokio::sync::mpsc;
use tokio::time::MissedTickBehavior;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::protocol::frame::Utf8Bytes;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::error::{InfraError, InfraResult};

use super::ws_frame::{
    parse_message, BookFrame, LastTradePriceFrame, PriceChangeFrame, TickSizeChangeFrame,
    WsEventFrame,
};

const PING_INTERVAL_SECS: u64 = 10;
const MAX_BACKOFF_SECS: u64 = 30;
const EVENT_CHANNEL_CAP: usize = 1024;
const MUTATION_CHANNEL_CAP: usize = 32;
const PING_PAYLOAD: Utf8Bytes = Utf8Bytes::from_static("PING");

pub struct MarketWsClient {
    url: String,
}

#[derive(Debug)]
pub enum ShardMutation {
    Subscribe(Vec<String>),
    Unsubscribe(Vec<String>),
}

#[derive(Debug)]
pub enum WsEvent {
    Book(BookFrame),
    PriceChange(PriceChangeFrame),
    LastTradePrice(LastTradePriceFrame),
    TickSizeChange(TickSizeChangeFrame),
    /// Connection just (re)established. Consumers may use this to invalidate
    /// staleness markers; initial_dump will replay a fresh `book` event.
    Reconnected,
}

impl From<WsEventFrame> for Option<WsEvent> {
    fn from(frame: WsEventFrame) -> Self {
        Some(match frame {
            WsEventFrame::Book(b) => WsEvent::Book(b),
            WsEventFrame::PriceChange(pc) => WsEvent::PriceChange(pc),
            WsEventFrame::LastTradePrice(lt) => WsEvent::LastTradePrice(lt),
            WsEventFrame::TickSizeChange(ts) => WsEvent::TickSizeChange(ts),
            WsEventFrame::Unknown => return None,
        })
    }
}

pub struct ShardHandle {
    pub mutations: mpsc::Sender<ShardMutation>,
    pub events: mpsc::Receiver<WsEvent>,
    pub task: tokio::task::JoinHandle<()>,
}

impl MarketWsClient {
    pub fn new(url: impl Into<String>) -> Self {
        Self { url: url.into() }
    }

    pub fn spawn_shard(
        &self,
        initial_assets: Vec<String>,
        shutdown: CancellationToken,
    ) -> ShardHandle {
        let (event_tx, event_rx) = mpsc::channel(EVENT_CHANNEL_CAP);
        let (mutation_tx, mutation_rx) = mpsc::channel(MUTATION_CHANNEL_CAP);
        let url = self.url.clone();

        let task = tokio::spawn(async move {
            shard_loop(url, initial_assets, event_tx, mutation_rx, shutdown).await;
        });

        ShardHandle {
            mutations: mutation_tx,
            events: event_rx,
            task,
        }
    }
}

async fn shard_loop(
    url: String,
    initial_assets: Vec<String>,
    event_tx: mpsc::Sender<WsEvent>,
    mut mutation_rx: mpsc::Receiver<ShardMutation>,
    shutdown: CancellationToken,
) {
    let mut assets: HashSet<String> = initial_assets.into_iter().collect();
    let mut backoff = Duration::from_secs(1);
    let max_backoff = Duration::from_secs(MAX_BACKOFF_SECS);

    'outer: loop {
        if shutdown.is_cancelled() {
            return;
        }

        info!(assets = assets.len(), url = %url, "ws shard connecting");
        let ws = match connect_and_subscribe(&url, &assets).await {
            Ok(ws) => ws,
            Err(e) => {
                warn!(error = %e, backoff_secs = backoff.as_secs(), "ws connect failed");
                tokio::select! {
                    _ = tokio::time::sleep(backoff) => {}
                    _ = shutdown.cancelled() => return,
                }
                backoff = (backoff * 2).min(max_backoff);
                continue;
            }
        };
        backoff = Duration::from_secs(1);

        let (mut write, mut read) = ws.split();
        let mut ping_tick = tokio::time::interval(Duration::from_secs(PING_INTERVAL_SECS));
        ping_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        // `interval` fires its first tick immediately — consume it so the first
        // PING happens one full interval after connect, not at connect time.
        ping_tick.tick().await;

        if event_tx.send(WsEvent::Reconnected).await.is_err() {
            return;
        }

        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => break 'outer,
                cmd = mutation_rx.recv() => {
                    match cmd {
                        Some(ShardMutation::Subscribe(ids)) => {
                            for id in &ids { assets.insert(id.clone()); }
                            let msg = json!({
                                "operation": "subscribe",
                                "assets_ids": ids,
                                "type": "market"
                            }).to_string();
                            if write.send(Message::Text(msg.into())).await.is_err() {
                                break;
                            }
                        }
                        Some(ShardMutation::Unsubscribe(ids)) => {
                            for id in &ids { assets.remove(id); }
                            let msg = json!({
                                "operation": "unsubscribe",
                                "assets_ids": ids,
                                "type": "market"
                            }).to_string();
                            if write.send(Message::Text(msg.into())).await.is_err() {
                                break;
                            }
                        }
                        None => break 'outer,
                    }
                }
                _ = ping_tick.tick() => {
                    if write.send(Message::Text(PING_PAYLOAD.clone())).await.is_err() {
                        break;
                    }
                }
                msg = read.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            let s: &str = text.as_ref();
                            if s.eq_ignore_ascii_case("pong") { continue; }
                            match parse_message(s) {
                                Ok(frames) => {
                                    for frame in frames {
                                        if let Some(event) = Option::<WsEvent>::from(frame) {
                                            if event_tx.send(event).await.is_err() {
                                                return;
                                            }
                                        }
                                    }
                                }
                                Err(e) => debug!(error = %e, "ws frame parse failed"),
                            }
                        }
                        Some(Ok(Message::Ping(data))) => {
                            let _ = write.send(Message::Pong(data)).await;
                        }
                        Some(Ok(Message::Pong(_))) | Some(Ok(Message::Binary(_))) => continue,
                        Some(Ok(Message::Close(frame))) => {
                            info!(?frame, "ws closed by server");
                            break;
                        }
                        Some(Ok(_)) => continue,
                        Some(Err(e)) => {
                            warn!(error = %e, "ws read error");
                            break;
                        }
                        None => {
                            info!("ws stream ended");
                            break;
                        }
                    }
                }
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            _ = shutdown.cancelled() => return,
        }
        backoff = (backoff * 2).min(max_backoff);
    }
}

type WsStream = tokio_tungstenite::WebSocketStream<
    tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
>;

async fn connect_and_subscribe(url: &str, assets: &HashSet<String>) -> InfraResult<WsStream> {
    let (mut ws, _) = connect_async(url)
        .await
        .map_err(|e| InfraError::WebSocket(e.to_string()))?;

    if !assets.is_empty() {
        let subscribe = json!({
            "assets_ids": assets,
            "type": "market",
            "initial_dump": true
        })
        .to_string();
        ws.send(Message::Text(subscribe.into()))
            .await
            .map_err(|e| InfraError::WebSocket(e.to_string()))?;
    }
    Ok(ws)
}
