//! Polymarket Weather — domain layer.
//!
//! Pure value objects, enums, and errors. No I/O, no async.

pub mod enums;
pub mod error;
pub mod value_objects;

pub use enums::{OrderType, Side};
pub use error::{DomainError, DomainResult};
pub use value_objects::{
    OrderBookLevel, OrderBookSnapshot, OrderOutcome, OrderRequest, OutcomeToken, WeatherMarket,
};
