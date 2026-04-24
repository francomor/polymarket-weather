"""End-to-end example: read books from Redis, compute quotes, submit a batch.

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
    uv run python -m polymarket_books.examples.submit_limit_order          # dry-run, batch=2
    uv run python -m polymarket_books.examples.submit_limit_order --live   # real orders

Environment
-----------
- ``REDIS_URL``      (default ``redis://127.0.0.1:6379/0``)
- ``ORDER_API_URL``  (default ``http://127.0.0.1:8080``)

Safety
------
``--dry-run`` is the default. ``--live`` is the only way to actually submit
orders — the flag exists so that running the example by accident never hits
the CLOB.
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
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--live",
        action="store_true",
        help="Actually submit the orders. Without this flag the script is a dry-run.",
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
        help="Order size in shares, applied to every quote in the batch. (default: 5)",
    )
    parser.add_argument(
        "--offset-ticks",
        type=int,
        default=1,
        help="How many ticks away from the top of book to quote. (default: 1)",
    )
    parser.add_argument(
        "--batch",
        type=int,
        default=2,
        help=(
            "How many orders to build across the first N quotable assets. "
            "Exercises the order-api batch path. (default: 2)"
        ),
    )
    return parser.parse_args(argv)


def _pick_quotable_assets(
    loader: LoadActiveMarketsUseCase, side: Side, n: int
) -> list[Asset]:
    """First N distinct assets whose book has the side we need."""
    picked: list[Asset] = []
    for market in loader.run():
        for asset in market.assets:
            if side is Side.BUY and asset.order_book.best_bid is None:
                continue
            if side is Side.SELL and asset.order_book.best_ask is None:
                continue
            picked.append(asset)
            if len(picked) >= n:
                return picked
    return picked


def _build_order(
    use_case: SubmitLimitOrderUseCase,
    asset: Asset,
    side: Side,
    offset_ticks: int,
    size: Decimal,
) -> OrderRequest:
    if side is Side.BUY:
        return use_case.quote_below_best_bid(
            asset,
            offset_ticks=offset_ticks,
            size=size,
            order_type=OrderType.GTC,
        )
    return use_case.quote_above_best_ask(
        asset,
        offset_ticks=offset_ticks,
        size=size,
        order_type=OrderType.GTC,
    )


def _print_asset_context(asset: Asset, order: OrderRequest, index: int) -> None:
    print(f"--- order[{index}] ---")
    print(f"  asset    : {asset.asset_id}")
    print(f"  outcome  : {asset.outcome} (market {asset.condition_id})")
    print(f"  best_bid : {asset.order_book.best_bid}")
    print(f"  best_ask : {asset.order_book.best_ask}")
    print(f"  tick_size: {asset.tick_size}")
    print("  order    :")
    print(json.dumps(order.model_dump(mode="json"), indent=2))


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    side = Side(args.side)

    if args.batch < 1:
        print("--batch must be >= 1", file=sys.stderr)
        return 2

    redis_client = redis.Redis.from_url(redis_url(), decode_responses=True)
    repo = RedisBookRepository(redis_client)
    loader = LoadActiveMarketsUseCase(repo)

    with httpx.Client(timeout=10.0) as http_client:
        api = OrderApiClient(order_api_url(), client=http_client)

        # Fail fast if the Rust service is not reachable — the submission
        # would fail anyway, and the health check has a much clearer error.
        if args.live and not api.health():
            print(
                f"order-api at {order_api_url()} is not healthy; aborting",
                file=sys.stderr,
            )
            return 1

        assets = _pick_quotable_assets(loader, side, args.batch)
        if len(assets) < args.batch:
            print(
                f"Only found {len(assets)} quotable asset(s) with side={side.value}, "
                f"needed {args.batch}. Is the collector running and are there markets "
                f"in the current window?",
                file=sys.stderr,
            )
            return 1

        use_case = SubmitLimitOrderUseCase(repo, api)
        orders = [
            _build_order(use_case, asset, side, args.offset_ticks, args.size)
            for asset in assets
        ]

        for i, (asset, order) in enumerate(zip(assets, orders)):
            _print_asset_context(asset, order, i)

        if not args.live:
            print(
                f"\n[dry-run] pass --live to submit these {len(orders)} order(s) to order-api."
            )
            return 0

        response = use_case.submit_many(orders)
        print(
            f"\nresponse : total={response.total} "
            f"succeeded={response.succeeded} failed={response.failed}"
        )
        # OrderFanout preserves request order — results[i] matches orders[i].
        for i, outcome in enumerate(response.results):
            print(f"--- result[{i}] ---")
            print(json.dumps(outcome.model_dump(mode="json"), indent=2))
        return 0 if response.failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
