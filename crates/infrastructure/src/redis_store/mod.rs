//! Redis book repository.
//!
//! ## Key layout (optimized for WS-delta writes)
//!
//! One Redis Hash per asset. Field names are prefix-typed so a `price_change`
//! event on a single side is a single `HSET`/`HDEL` with no read-modify-write:
//!
//! `pm:book:v1:{asset_id}` (Hash):
//!   meta:market        = condition_id
//!   meta:outcome       = "Yes" | "No"
//!   meta:neg_risk      = "true" | "false"
//!   meta:hash          = last book hash
//!   meta:timestamp     = unix ms
//!   meta:tick_size     = decimal string
//!   meta:last_price    = decimal string (optional)
//!   bid:<price_str>    = size_str          (one field per bid level)
//!   ask:<price_str>    = size_str          (one field per ask level)
//!
//! `pm:book:v1:active` (Set): active asset ids (for enumeration).
//!
//! Full-book snapshots are written as DEL + HSET (all fields) + EXPIRE in one
//! pipeline. Delta events are a single HSET/HDEL on one field.

mod book_repo;
mod keys;

pub use book_repo::BookRepository;
pub use keys::{field_ask, field_bid, key_active_set, key_book, parse_side_price_field, FieldKind};
