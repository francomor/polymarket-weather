import warnings
from decimal import Decimal, InvalidOperation
from typing import Sequence

import redis

from polymarket_books.domain import Asset, OrderBook, OrderBookLevel


class RedisBookRepository:
    KEY_ACTIVE = "pm:book:v1:active"
    KEY_PREFIX = "pm:book:v1:"

    META_MARKET = "meta:market"
    META_OUTCOME = "meta:outcome"
    META_NEG_RISK = "meta:neg_risk"
    META_TICK_SIZE = "meta:tick_size"
    META_TIMESTAMP = "meta:timestamp"
    META_HASH = "meta:hash"
    META_LAST_PRICE = "meta:last_price"

    BID_PREFIX = "bid:"
    ASK_PREFIX = "ask:"

    def __init__(self, client: redis.Redis) -> None:
        self._client = client

    def list_active_asset_ids(self) -> list[str]:
        members = self._client.smembers(self.KEY_ACTIVE)
        return sorted(members)

    def load_assets(self, asset_ids: Sequence[str]) -> list[Asset]:
        if not asset_ids:
            return []

        pipe = self._client.pipeline(transaction=False)
        for asset_id in asset_ids:
            pipe.hgetall(f"{self.KEY_PREFIX}{asset_id}")
        results = pipe.execute()

        assets: list[Asset] = []
        for asset_id, fields in zip(asset_ids, results):
            if not fields:
                warnings.warn(
                    f"asset {asset_id}: empty hash (race with collector write or TTL expiry)",
                    stacklevel=2,
                )
                continue
            asset = self._parse_hash(asset_id, fields)
            if asset is not None:
                assets.append(asset)
        return assets

    @classmethod
    def _parse_hash(cls, asset_id: str, fields: dict[str, str]) -> Asset | None:
        condition_id: str | None = None
        outcome: str | None = None
        neg_risk = False
        tick_size = Decimal("0.01")
        timestamp_ms = 0
        book_hash: str | None = None
        last_price: Decimal | None = None
        bids: list[OrderBookLevel] = []
        asks: list[OrderBookLevel] = []

        for field, value in fields.items():
            if field == cls.META_MARKET:
                condition_id = value
            elif field == cls.META_OUTCOME:
                outcome = value
            elif field == cls.META_NEG_RISK:
                neg_risk = value == "true"
            elif field == cls.META_TICK_SIZE:
                tick_size = _safe_decimal(value, default=Decimal("0.01"))
            elif field == cls.META_TIMESTAMP:
                timestamp_ms = _safe_int(value, default=0)
            elif field == cls.META_HASH:
                book_hash = value or None
            elif field == cls.META_LAST_PRICE:
                last_price = _safe_decimal(value, default=None)
            elif field.startswith(cls.BID_PREFIX):
                level = _try_level(field[len(cls.BID_PREFIX) :], value)
                if level is not None:
                    bids.append(level)
            elif field.startswith(cls.ASK_PREFIX):
                level = _try_level(field[len(cls.ASK_PREFIX) :], value)
                if level is not None:
                    asks.append(level)
            # unknown fields are ignored for forward compatibility

        if condition_id is None or outcome is None:
            warnings.warn(
                f"asset {asset_id}: missing meta:market or meta:outcome; skipping",
                stacklevel=2,
            )
            return None

        bids.sort(key=lambda lvl: lvl.price, reverse=True)
        asks.sort(key=lambda lvl: lvl.price)

        order_book = OrderBook(bids=tuple(bids), asks=tuple(asks))

        return Asset(
            asset_id=asset_id,
            condition_id=condition_id,
            outcome=outcome,
            tick_size=tick_size,
            neg_risk=neg_risk,
            timestamp_ms=timestamp_ms,
            book_hash=book_hash,
            last_price=last_price,
            order_book=order_book,
        )


def _safe_decimal(raw: str, *, default):
    try:
        return Decimal(raw)
    except (InvalidOperation, ValueError):
        return default


def _safe_int(raw: str, *, default: int) -> int:
    try:
        return int(raw)
    except ValueError:
        return default


def _try_level(price_str: str, size_str: str) -> OrderBookLevel | None:
    try:
        price = Decimal(price_str)
        size = Decimal(size_str)
    except (InvalidOperation, ValueError):
        return None
    if price <= 0 or price >= 1 or size <= 0:
        return None
    return OrderBookLevel(price=price, size=size)
