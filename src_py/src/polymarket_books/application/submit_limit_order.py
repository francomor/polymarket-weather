"""Use case: read a book from Redis, quote passively, submit via order-api.

Depends on a ``RedisBookRepository`` (read path) and an ``OrderApiClient``
(write path). Pure orchestration — no I/O of its own. Keeping the quoting
logic here (rather than in the example script) makes it reusable and
testable without spinning up an HTTP server.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Sequence

from polymarket_books.domain import (
    Asset,
    OrderOutcome,
    OrderRequest,
    OrderType,
    Side,
    SubmitResponse,
)
from polymarket_books.infrastructure import OrderApiClient, RedisBookRepository


class SubmitLimitOrderUseCase:
    def __init__(
        self,
        repo: RedisBookRepository,
        client: OrderApiClient,
    ) -> None:
        self._repo = repo
        self._client = client

    def quote_below_best_bid(
        self,
        asset: Asset,
        *,
        offset_ticks: int,
        size: Decimal,
        order_type: OrderType = OrderType.GTC,
        expiration: int | None = None,
        post_only: bool | None = None,
    ) -> OrderRequest:
        """Build a passive BUY `offset_ticks` below the best bid."""
        best_bid = asset.order_book.best_bid
        if best_bid is None:
            raise ValueError(f"asset {asset.asset_id}: empty bids, cannot quote")
        price = best_bid - (Decimal(offset_ticks) * asset.tick_size)
        # Clamp to the open interval (0, 1) — OrderRequest's own validator
        # enforces this, but we prefer a clearer error here.
        if price <= 0:
            raise ValueError(
                f"quote below best_bid={best_bid} with offset_ticks={offset_ticks} "
                f"and tick_size={asset.tick_size} produces non-positive price {price}"
            )
        return OrderRequest(
            token_id=asset.asset_id,
            side=Side.BUY,
            price=price,
            size=size,
            order_type=order_type,
            expiration=expiration,
            post_only=post_only,
        )

    def quote_above_best_ask(
        self,
        asset: Asset,
        *,
        offset_ticks: int,
        size: Decimal,
        order_type: OrderType = OrderType.GTC,
        expiration: int | None = None,
        post_only: bool | None = None,
    ) -> OrderRequest:
        """Build a passive SELL `offset_ticks` above the best ask."""
        best_ask = asset.order_book.best_ask
        if best_ask is None:
            raise ValueError(f"asset {asset.asset_id}: empty asks, cannot quote")
        price = best_ask + (Decimal(offset_ticks) * asset.tick_size)
        if price >= 1:
            raise ValueError(
                f"quote above best_ask={best_ask} with offset_ticks={offset_ticks} "
                f"and tick_size={asset.tick_size} produces price {price} >= 1"
            )
        return OrderRequest(
            token_id=asset.asset_id,
            side=Side.SELL,
            price=price,
            size=size,
            order_type=order_type,
            expiration=expiration,
            post_only=post_only,
        )

    def submit_one(self, order: OrderRequest) -> OrderOutcome:
        response = self._client.submit([order])
        return response.results[0]

    def submit_many(self, orders: Sequence[OrderRequest]) -> SubmitResponse:
        return self._client.submit(orders)
