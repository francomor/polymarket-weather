from decimal import Decimal

from pydantic import BaseModel, ConfigDict

from polymarket_books.domain.order_book import OrderBook


class Asset(BaseModel):
    model_config = ConfigDict(frozen=True)

    asset_id: str
    condition_id: str
    outcome: str
    tick_size: Decimal = Decimal("0.01")
    neg_risk: bool = False
    timestamp_ms: int
    book_hash: str | None = None
    last_price: Decimal | None = None
    order_book: OrderBook


class Market(BaseModel):
    model_config = ConfigDict(frozen=True)

    condition_id: str
    neg_risk: bool
    assets: tuple[Asset, ...]
