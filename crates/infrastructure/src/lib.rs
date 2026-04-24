//! Infrastructure layer — adapters to external systems.
//!
//! Gamma REST client (market discovery), CLOB REST client (book snapshot),
//! CLOB order client (signed submission via the Polymarket SDK), market
//! WebSocket client, Redis book repository, and layered config.

pub mod config;
pub mod error;
pub mod external;
pub mod redis_store;

pub use config::Settings;
pub use error::{InfraError, InfraResult};
