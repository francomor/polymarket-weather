//! Order book snapshot — the aggregate root of the Market Data context.
//!
//! Bids are stored descending (best bid first); asks ascending (best ask first).
//! Mutations apply WebSocket deltas in place.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::enums::Side;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderBookLevel {
    pub price: Decimal,
    pub size: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderBookSnapshot {
    pub asset_id: String,
    pub condition_id: String,
    pub outcome: String,
    pub neg_risk: bool,
    pub bids: Vec<OrderBookLevel>,
    pub asks: Vec<OrderBookLevel>,
    pub tick_size: Decimal,
    pub last_price: Option<Decimal>,
    pub hash: Option<String>,
    pub timestamp_ms: i64,
}

impl OrderBookSnapshot {
    pub fn best_bid(&self) -> Option<&OrderBookLevel> {
        self.bids.first()
    }

    pub fn best_ask(&self) -> Option<&OrderBookLevel> {
        self.asks.first()
    }

    /// Apply a single price-level delta. `size == 0` removes the level.
    ///
    /// Maintains sort order: bids descending, asks ascending.
    pub fn apply_price_change(&mut self, side: Side, price: Decimal, size: Decimal) {
        let levels = match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        };
        apply_level_delta(levels, price, size, side);
    }

    pub fn set_tick_size(&mut self, new_tick_size: Decimal) {
        self.tick_size = new_tick_size;
    }

    pub fn set_last_price(&mut self, price: Decimal) {
        self.last_price = Some(price);
    }
}

fn apply_level_delta(levels: &mut Vec<OrderBookLevel>, price: Decimal, size: Decimal, side: Side) {
    // Remove level if already present.
    if let Some(pos) = levels.iter().position(|l| l.price == price) {
        if size.is_zero() {
            levels.remove(pos);
            return;
        }
        levels[pos].size = size;
        return;
    }

    if size.is_zero() {
        return;
    }

    // Insert new level while preserving sort order.
    let new_level = OrderBookLevel { price, size };
    let insert_at = match side {
        Side::Buy => levels.iter().position(|l| l.price < price),
        Side::Sell => levels.iter().position(|l| l.price > price),
    };
    match insert_at {
        Some(idx) => levels.insert(idx, new_level),
        None => levels.push(new_level),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn snapshot() -> OrderBookSnapshot {
        OrderBookSnapshot {
            asset_id: "a".into(),
            condition_id: "c".into(),
            outcome: "Yes".into(),
            neg_risk: false,
            bids: vec![
                OrderBookLevel { price: dec!(0.54), size: dec!(200) },
                OrderBookLevel { price: dec!(0.53), size: dec!(300) },
            ],
            asks: vec![
                OrderBookLevel { price: dec!(0.55), size: dec!(150) },
                OrderBookLevel { price: dec!(0.56), size: dec!(250) },
            ],
            tick_size: dec!(0.01),
            last_price: None,
            hash: None,
            timestamp_ms: 0,
        }
    }

    #[test]
    fn price_change_updates_existing_level() {
        let mut book = snapshot();
        book.apply_price_change(Side::Buy, dec!(0.54), dec!(500));
        assert_eq!(book.bids[0].size, dec!(500));
    }

    #[test]
    fn price_change_removes_level_when_size_zero() {
        let mut book = snapshot();
        book.apply_price_change(Side::Buy, dec!(0.54), dec!(0));
        assert_eq!(book.bids.len(), 1);
        assert_eq!(book.bids[0].price, dec!(0.53));
    }

    #[test]
    fn price_change_inserts_new_bid_in_sorted_position() {
        let mut book = snapshot();
        book.apply_price_change(Side::Buy, dec!(0.535), dec!(10));
        // Bids descending: 0.54, 0.535, 0.53
        assert_eq!(book.bids[0].price, dec!(0.54));
        assert_eq!(book.bids[1].price, dec!(0.535));
        assert_eq!(book.bids[2].price, dec!(0.53));
    }

    #[test]
    fn price_change_inserts_new_ask_in_sorted_position() {
        let mut book = snapshot();
        book.apply_price_change(Side::Sell, dec!(0.555), dec!(10));
        // Asks ascending: 0.55, 0.555, 0.56
        assert_eq!(book.asks[0].price, dec!(0.55));
        assert_eq!(book.asks[1].price, dec!(0.555));
        assert_eq!(book.asks[2].price, dec!(0.56));
    }
}
