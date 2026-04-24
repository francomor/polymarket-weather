import warnings
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field, model_validator


class OrderBookLevel(BaseModel):
    model_config = ConfigDict(frozen=True)

    price: Decimal = Field(gt=Decimal("0"), lt=Decimal("1"))
    size: Decimal = Field(gt=Decimal("0"))


class OrderBook(BaseModel):
    model_config = ConfigDict(frozen=True)

    bids: tuple[OrderBookLevel, ...] = ()
    asks: tuple[OrderBookLevel, ...] = ()

    @model_validator(mode="after")
    def _check_order(self) -> "OrderBook":
        for prev, curr in zip(self.bids, self.bids[1:]):
            if curr.price >= prev.price:
                raise ValueError("bids must be strictly descending by price")
        for prev, curr in zip(self.asks, self.asks[1:]):
            if curr.price <= prev.price:
                raise ValueError("asks must be strictly ascending by price")
        if self.bids and self.asks and self.bids[0].price >= self.asks[0].price:
            # Transient crossed book is a legitimate Redis state during deltas;
            # warn instead of raising so callers still get a usable snapshot.
            warnings.warn(
                f"crossed book: best_bid={self.bids[0].price} >= best_ask={self.asks[0].price}",
                stacklevel=2,
            )
        return self

    @property
    def best_bid(self) -> Decimal | None:
        return self.bids[0].price if self.bids else None

    @property
    def best_ask(self) -> Decimal | None:
        return self.asks[0].price if self.asks else None
