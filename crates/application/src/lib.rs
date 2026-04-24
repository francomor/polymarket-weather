//! Application layer — orchestration services.
//!
//! * `weather_sync` — discovery + REST snapshot + WebSocket sync to Redis.
//! * `order_fanout` — true-parallel signed-order submission.

pub mod error;
pub mod order_fanout;
pub mod weather_sync;

pub use error::{AppError, AppResult};
pub use order_fanout::OrderFanout;
pub use weather_sync::WeatherSyncManager;
