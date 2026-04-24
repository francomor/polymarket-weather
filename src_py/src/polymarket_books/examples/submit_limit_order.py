"""End-to-end example: read a book from Redis, compute a quote, submit it.

This is a runnable reference for downstream developers. Copy it, adapt the
quoting logic, and keep the rest of the plumbing.

    Read path  :  Redis (written by the Rust `collector` binary)
    Write path :  order-api HTTP service (owns PRIVATE_KEY, signs orders)

Prerequisites
-------------
The Rust services must be running. From the repo root::

    cp .env.example .env          # fill in PRIVATE_KEY and POLY_* secrets
    docker compose up -d --build  # starts redis, collector, order-api
    docker compose logs -f collector order-api

Then, from ``src_py/``::

    uv sync
    uv run python -m polymarket_books.examples.submit_limit_order          # dry-run
    uv run python -m polymarket_books.examples.submit_limit_order --live   # real order

Environment
-----------
- ``REDIS_URL``      (default ``redis://127.0.0.1:6379/0``)
- ``ORDER_API_URL``  (default ``http://127.0.0.1:8080``)

Safety
------
``--dry-run`` is the default. ``--live`` is the only way to actually submit
an order — the flag exists so that running the example by accident never
hits the CLOB.
"""

from __future__ import annotations

import argparse
import json
import sys
from decimal import Decimal

import httpx
import redis

from polymarket_books.application import (
    LoadActiveMarketsUseCase,
    SubmitLimitOrderUseCase,
)
from polymarket_books.config import order_api_url, redis_url
from polymarket_books.domain import Asset, OrderRequest, OrderType, Side
from polymarket_books.infrastructure import OrderApiClient, RedisBookRepository


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--live",
        action="store_true",
        help="Actually submit the order. Without this flag the script is a dry-run.",
    )
    parser.add_argument(
        "--side",
        choices=[s.value for s in Side],
        default=Side.BUY.value,
        help="BUY quotes below best bid; SELL quotes above best ask. (default: BUY)",
    )
    parser.add_argument(
        "--size",
        type=Decimal,
        default=Decimal("5"),
        help="Order size in shares. (default: 5)",
    )
    parser.add_argument(
        "--offset-ticks",
        type=int,
        default=1,
        help="How many ticks away from the top of book to quote. (default: 1)",
    )
    return parser.parse_args(argv)


def _pick_quotable_asset(use_case_loader: LoadActiveMarketsUseCase, side: Side) -> Asset | None:
    """First asset whose book has the side we need."""
    for market in use_case_loader.run():
        for asset in market.assets:
            if side is Side.BUY and asset.order_book.best_bid is not None:
                return asset
            if side is Side.SELL and asset.order_book.best_ask is not None:
                return asset
    return None


def _describe_order(order: OrderRequest) -> str:
    return json.dumps(order.model_dump(mode="json"), indent=2)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    side = Side(args.side)

    redis_client = redis.Redis.from_url(redis_url(), decode_responses=True)
    repo = RedisBookRepository(redis_client)
    loader = LoadActiveMarketsUseCase(repo)

    with httpx.Client(timeout=10.0) as http_client:
        api = OrderApiClient(order_api_url(), client=http_client)

        # Fail fast if the Rust service is not reachable — the submission
        # would fail anyway, and the health check has a much clearer error.
        if args.live and not api.health():
            print(f"order-api at {order_api_url()} is not healthy; aborting", file=sys.stderr)
            return 1

        asset = _pick_quotable_asset(loader, side)
        if asset is None:
            print(
                "No quotable asset found in Redis. Is the collector running and "
                "are there markets in the current window?",
                file=sys.stderr,
            )
            return 1

        use_case = SubmitLimitOrderUseCase(repo, api)
        if side is Side.BUY:
            order = use_case.quote_below_best_bid(
                asset,
                offset_ticks=args.offset_ticks,
                size=args.size,
                order_type=OrderType.GTC,
            )
        else:
            order = use_case.quote_above_best_ask(
                asset,
                offset_ticks=args.offset_ticks,
                size=args.size,
                order_type=OrderType.GTC,
            )

        print(f"asset    : {asset.asset_id}")
        print(f"outcome  : {asset.outcome} (market {asset.condition_id})")
        print(f"best_bid : {asset.order_book.best_bid}")
        print(f"best_ask : {asset.order_book.best_ask}")
        print(f"tick_size: {asset.tick_size}")
        print("order    :")
        print(_describe_order(order))

        if not args.live:
            print("\n[dry-run] pass --live to submit this order to order-api.")
            return 0

        outcome = use_case.submit_one(order)
        print("\nresponse :")
        print(json.dumps(outcome.model_dump(mode="json"), indent=2))
        return 0 if outcome.success else 1


if __name__ == "__main__":
    sys.exit(main())
