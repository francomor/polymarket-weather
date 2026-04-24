//! Pool of WebSocket shards. Each shard owns one TCP connection and up to
//! `shard_size` asset subscriptions.

use std::collections::HashSet;
use std::sync::Arc;

use dashmap::DashMap;
use infrastructure::external::{MarketWsClient, ShardHandle, ShardMutation};
use infrastructure::redis_store::BookRepository;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::apply::consume_shard;
use super::manager::MarketMeta;

pub(super) struct Shard {
    pub id: usize,
    pub assets: HashSet<String>,
    mutations: mpsc::Sender<ShardMutation>,
}

pub(super) struct ShardPool {
    ws: Arc<MarketWsClient>,
    repo: BookRepository,
    index: Arc<DashMap<String, MarketMeta>>,
    shutdown: CancellationToken,
    shard_size: usize,
    shards: Vec<Shard>,
    next_id: usize,
}

impl ShardPool {
    pub fn new(
        ws: Arc<MarketWsClient>,
        repo: BookRepository,
        index: Arc<DashMap<String, MarketMeta>>,
        shutdown: CancellationToken,
        shard_size: usize,
    ) -> Self {
        Self {
            ws,
            repo,
            index,
            shutdown,
            shard_size,
            shards: Vec::new(),
            next_id: 0,
        }
    }

    fn shard_with_capacity(&mut self) -> &mut Shard {
        let shard_size = self.shard_size;
        if let Some(idx) = self.shards.iter().position(|s| s.assets.len() < shard_size) {
            return &mut self.shards[idx];
        }
        self.spawn_new_shard();
        self.shards.last_mut().expect("just spawned a shard")
    }

    fn spawn_new_shard(&mut self) {
        let id = self.next_id;
        self.next_id += 1;
        let ShardHandle {
            mutations, events, ..
        } = self.ws.spawn_shard(Vec::new(), self.shutdown.clone());
        let repo = self.repo.clone();
        let index = self.index.clone();
        // Task is cancelled via the CancellationToken on shutdown — no need
        // to retain its JoinHandle.
        tokio::spawn(async move { consume_shard(id, events, repo, index).await });
        info!(shard = id, "ws shard spawned");
        self.shards.push(Shard {
            id,
            assets: HashSet::new(),
            mutations,
        });
    }

    pub async fn subscribe_many<I>(&mut self, ids: I) -> Vec<String>
    where
        I: IntoIterator<Item = String>,
    {
        let mut accepted = Vec::new();
        for id in ids {
            if self.is_subscribed(&id) {
                continue;
            }
            let shard = self.shard_with_capacity();
            shard.assets.insert(id.clone());
            if let Err(e) = shard
                .mutations
                .send(ShardMutation::Subscribe(vec![id.clone()]))
                .await
            {
                warn!(shard = shard.id, error = %e, "shard mutation channel closed");
                shard.assets.remove(&id);
                continue;
            }
            accepted.push(id);
        }
        accepted
    }

    pub async fn unsubscribe_many<I>(&mut self, ids: I)
    where
        I: IntoIterator<Item = String>,
    {
        for id in ids {
            for shard in &mut self.shards {
                if shard.assets.remove(&id) {
                    if let Err(e) = shard
                        .mutations
                        .send(ShardMutation::Unsubscribe(vec![id.clone()]))
                        .await
                    {
                        warn!(shard = shard.id, error = %e, "unsubscribe send failed");
                    }
                    break;
                }
            }
        }
    }

    pub fn subscribed_ids(&self) -> HashSet<String> {
        self.shards
            .iter()
            .flat_map(|s| s.assets.iter().cloned())
            .collect()
    }

    fn is_subscribed(&self, id: &str) -> bool {
        self.shards.iter().any(|s| s.assets.contains(id))
    }
}
