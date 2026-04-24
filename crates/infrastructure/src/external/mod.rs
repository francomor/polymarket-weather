//! External API adapters: Gamma, CLOB REST, CLOB WebSocket, CLOB order submission.

pub mod clob_book_client;
pub mod clob_order_client;
pub mod gamma_client;
pub mod ws_client;
pub mod ws_frame;

pub use clob_book_client::ClobBookClient;
pub use clob_order_client::ClobOrderClient;
pub use gamma_client::GammaClient;
pub use ws_client::{MarketWsClient, ShardHandle, ShardMutation, WsEvent};
pub use ws_frame::{
    BookFrame, LastTradePriceFrame, PriceChangeFrame, PriceChangeInner, TickSizeChangeFrame,
};
