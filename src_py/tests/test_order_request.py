from decimal import Decimal

import pytest

from polymarket_books.domain import (
    GTD_MIN_EXPIRATION_SECS,
    OrderRequest,
    OrderType,
    Side,
)


def _base_kwargs(**overrides):
    kwargs = dict(
        token_id="0xabc",
        side=Side.BUY,
        price=Decimal("0.42"),
        size=Decimal("10"),
    )
    kwargs.update(overrides)
    return kwargs


def test_defaults_to_gtc():
    order = OrderRequest(**_base_kwargs())
    assert order.order_type is OrderType.GTC
    assert order.expiration is None
    assert order.post_only is None


def test_rejects_price_at_boundary():
    with pytest.raises(ValueError):
        OrderRequest(**_base_kwargs(price=Decimal("0")))
    with pytest.raises(ValueError):
        OrderRequest(**_base_kwargs(price=Decimal("1")))


def test_rejects_non_positive_size():
    with pytest.raises(ValueError):
        OrderRequest(**_base_kwargs(size=Decimal("0")))


def test_gtd_requires_expiration():
    with pytest.raises(ValueError, match="GTD requires"):
        OrderRequest(**_base_kwargs(order_type=OrderType.GTD))


def test_gtd_enforces_minimum_expiration():
    with pytest.raises(ValueError, match="must be >="):
        OrderRequest(**_base_kwargs(order_type=OrderType.GTD, expiration=30))


def test_gtd_accepts_minimum_expiration():
    order = OrderRequest(
        **_base_kwargs(order_type=OrderType.GTD, expiration=GTD_MIN_EXPIRATION_SECS)
    )
    assert order.expiration == GTD_MIN_EXPIRATION_SECS


def test_json_payload_matches_rust_wire_format():
    # The Rust `OrderRequest` deserializer expects UPPERCASE enums and
    # string-encoded Decimals. model_dump(mode="json") must produce that.
    order = OrderRequest(
        **_base_kwargs(
            side=Side.SELL,
            order_type=OrderType.GTD,
            expiration=120,
            post_only=True,
        )
    )
    dumped = order.model_dump(mode="json")
    assert dumped["side"] == "SELL"
    assert dumped["order_type"] == "GTD"
    assert dumped["price"] == "0.42"
    assert dumped["size"] == "10"
    assert dumped["expiration"] == 120
    assert dumped["post_only"] is True
