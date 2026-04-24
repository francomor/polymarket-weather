//! Weather-market sync service.
//!
//! Every `discovery_interval_secs`:
//! 1. Query Gamma for weather events ending in [today 00:00 UTC, tomorrow 23:59 UTC].
//! 2. Diff against in-memory index:
//!    * New assets → REST book snapshot → Redis → subscribe on a WS shard.
//!    * Removed assets → unsubscribe → Redis `DEL`.
//! 3. WS events stream into the Redis repo via per-shard consumer tasks.

mod apply;
mod manager;
mod shard_pool;

pub use manager::WeatherSyncManager;
