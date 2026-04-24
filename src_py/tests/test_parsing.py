from decimal import Decimal

from polymarket_books.infrastructure.redis_book_repository import RedisBookRepository


def test_parse_hash_market_a_below_60():
    # Matches doc/redis-schema.md Market A, asset 71321.
    # Bids/asks are intentionally NOT pre-sorted, mimicking the delta-path
    # invariant where the Rust writer does not sort on insert.
    fields = {
        "meta:market": "0xAAA",
        "meta:outcome": "Below 60",
        "meta:neg_risk": "false",
        "meta:tick_size": "0.01",
        "meta:hash": "abc123...",
        "meta:timestamp": "1745539200000",
        "meta:last_price": "0.22",
        "bid:0.20": "1200",
        "bid:0.21": "500",
        "bid:0.19": "800",
        "ask:0.25": "1000",
        "ask:0.23": "400",
        "ask:0.26": "150",
        "ask:0.24": "600",
    }

    asset = RedisBookRepository._parse_hash("71321", fields)

    assert asset is not None
    assert asset.asset_id == "71321"
    assert asset.condition_id == "0xAAA"
    assert asset.outcome == "Below 60"
    assert asset.neg_risk is False
    assert asset.tick_size == Decimal("0.01")
    assert asset.timestamp_ms == 1745539200000
    assert asset.book_hash == "abc123..."
    assert asset.last_price == Decimal("0.22")

    bid_prices = [lvl.price for lvl in asset.order_book.bids]
    ask_prices = [lvl.price for lvl in asset.order_book.asks]
    assert bid_prices == [Decimal("0.21"), Decimal("0.20"), Decimal("0.19")]
    assert ask_prices == [Decimal("0.23"), Decimal("0.24"), Decimal("0.25"), Decimal("0.26")]

    assert asset.order_book.best_bid == Decimal("0.21")
    assert asset.order_book.best_ask == Decimal("0.23")


def test_parse_hash_defaults_and_missing_optionals():
    # Neg-risk market with no last_price, missing hash, non-default tick_size.
    fields = {
        "meta:market": "0xBBB",
        "meta:outcome": "0 in",
        "meta:neg_risk": "true",
        "meta:timestamp": "1745539200000",
        # no meta:tick_size  -> default Decimal("0.01")
        # no meta:hash       -> None
        # no meta:last_price -> None
        "bid:0.44": "3000",
        "ask:0.46": "2500",
        "unknown:field": "ignored-silently",
    }

    asset = RedisBookRepository._parse_hash("10582", fields)

    assert asset is not None
    assert asset.neg_risk is True
    assert asset.tick_size == Decimal("0.01")
    assert asset.book_hash is None
    assert asset.last_price is None
    assert len(asset.order_book.bids) == 1
    assert len(asset.order_book.asks) == 1


def test_parse_hash_skips_when_meta_market_missing():
    fields = {
        "meta:outcome": "Yes",
        "bid:0.5": "100",
    }

    asset = RedisBookRepository._parse_hash("orphan", fields)
    assert asset is None
