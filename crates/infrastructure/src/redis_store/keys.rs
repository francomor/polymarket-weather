//! Redis key + field name helpers for the book repository.

use domain::enums::Side;
use rust_decimal::Decimal;

const BOOK_PREFIX: &str = "pm:book:v1";

pub fn key_book(asset_id: &str) -> String {
    format!("{BOOK_PREFIX}:{asset_id}")
}

pub fn key_active_set() -> &'static str {
    "pm:book:v1:active"
}

pub fn field_bid(price: &Decimal) -> String {
    format!("bid:{}", price.normalize())
}

pub fn field_ask(price: &Decimal) -> String {
    format!("ask:{}", price.normalize())
}

pub fn side_field(side: Side, price: &Decimal) -> String {
    match side {
        Side::Buy => field_bid(price),
        Side::Sell => field_ask(price),
    }
}

pub const META_MARKET: &str = "meta:market";
pub const META_OUTCOME: &str = "meta:outcome";
pub const META_NEG_RISK: &str = "meta:neg_risk";
pub const META_HASH: &str = "meta:hash";
pub const META_TIMESTAMP: &str = "meta:timestamp";
pub const META_TICK_SIZE: &str = "meta:tick_size";
pub const META_LAST_PRICE: &str = "meta:last_price";

/// Classification of a Redis hash field.
pub enum FieldKind {
    Bid(Decimal),
    Ask(Decimal),
    Meta,
    Unknown,
}

pub fn parse_side_price_field(field: &str) -> FieldKind {
    if let Some(rest) = field.strip_prefix("bid:") {
        return rest
            .parse::<Decimal>()
            .map(FieldKind::Bid)
            .unwrap_or(FieldKind::Unknown);
    }
    if let Some(rest) = field.strip_prefix("ask:") {
        return rest
            .parse::<Decimal>()
            .map(FieldKind::Ask)
            .unwrap_or(FieldKind::Unknown);
    }
    if field.starts_with("meta:") {
        return FieldKind::Meta;
    }
    FieldKind::Unknown
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn field_name_normalization() {
        assert_eq!(field_bid(&dec!(0.540)), "bid:0.54");
        assert_eq!(field_ask(&dec!(0.5500)), "ask:0.55");
    }

    #[test]
    fn roundtrip_field_parse() {
        let f = field_bid(&dec!(0.55));
        match parse_side_price_field(&f) {
            FieldKind::Bid(p) => assert_eq!(p, dec!(0.55)),
            _ => panic!("expected Bid"),
        }
    }
}
