# src_py — Python consumer of the Redis book schema

Python front-end for the Rust backbone. Two entry points:

1. **Read-only consumer** (`python -m polymarket_books`) — enumerates the
   active-assets set, reconstructs each order book (sorting on read — bids
   desc, asks asc), groups assets by market (`condition_id`), and prints
   the result.
2. **Order submission example**
   (`python -m polymarket_books.examples.submit_limit_order`) — reads a
   book, computes a passive quote, and POSTs it to the Rust `order-api`
   service. See [Submitting orders](#submitting-orders--example) below.

Python never signs orders: the Rust `order-api` owns `PRIVATE_KEY` and
performs EIP-712 signing + parallel fan-out to the CLOB.

The canonical schema lives in
[`../doc/redis-schema.md`](../doc/redis-schema.md). Invariants the
collector preserves are documented in [`../CLAUDE.md`](../CLAUDE.md). The
order-api architecture is in [`../doc/order-api.md`](../doc/order-api.md).

## Layout

```
src_py/
  src/polymarket_books/
    domain/            value objects + entities (pydantic v2, frozen)
                       Asset, Market, OrderBook, OrderRequest,
                       OrderOutcome, Side, OrderType
    infrastructure/    RedisBookRepository (reads pm:book:v1:*)
                       OrderApiClient      (POSTs to order-api)
    application/       LoadActiveMarketsUseCase
                       SubmitLimitOrderUseCase
    presentation/      human-readable printer
    examples/          runnable example scripts
    config.py          REDIS_URL, ORDER_API_URL resolution
    __main__.py        read-only entry point
  tests/               parsing + order tests
  pyproject.toml
```

`domain` has no I/O. `infrastructure` depends on `domain`. `application`
depends on both. `presentation` depends only on `domain`. These are the
same directionality rules the Rust side follows.

## Requirements

- Python 3.12 (`.python-version` pins it)
- [`uv`](https://docs.astral.sh/uv/) to manage the virtualenv and deps
- A running Redis with data written by the `collector` binary

## Run

```bash
cd src_py
uv sync
uv run python -m polymarket_books
```

Set a different Redis URL with `REDIS_URL` (default
`redis://127.0.0.1:6379/0`).

Exit code is `1` when the `pm:book:v1:active` set is empty — either the
collector isn't running or there are no weather markets in the current
window.

## Tests

```bash
uv run pytest
```

The parsing test uses a fixture hash shaped like the examples in
`doc/redis-schema.md` — no live Redis needed.

## Cross-check against Redis

```bash
redis-cli SMEMBERS pm:book:v1:active | head -1
redis-cli HGETALL pm:book:v1:<that_asset_id>
```

The bids and asks printed by this script must match the raw hash after
sorting (bids descending, asks ascending).

## Submitting orders — example

```bash
# Dry-run (default): prints the OrderRequest JSON, does not submit.
uv run python -m polymarket_books.examples.submit_limit_order

# Actually submit the order to the CLOB via order-api:
uv run python -m polymarket_books.examples.submit_limit_order --live

# Full set of flags:
uv run python -m polymarket_books.examples.submit_limit_order \
    --side SELL --size 10 --offset-ticks 2 --live
```

The script reads a book from Redis, builds a passive quote
(`best_bid - offset_ticks * tick_size` for BUY, symmetric for SELL), and
POSTs it to the order-api service. `--live` is required because dry-run is
the default safety rail — running the example by accident never hits the
CLOB.

Env:
- `ORDER_API_URL` — default `http://127.0.0.1:8080`.
- `REDIS_URL` — same default as the read-only consumer.

The Rust `order-api` must already be running and healthy. It owns the
CLOB credentials: `PRIVATE_KEY`, `POLY_API_KEY`, `POLY_PASSPHRASE`,
`POLY_API_SECRET`, optionally `POLY_FUNDER_ADDRESS` and
`POLY_SIGNATURE_TYPE`. Set those via `.env` (see `../.env.example`) and
start the stack with `docker compose up -d --build` from the repo root.

## Extending

This is a starting point. Likely next steps for downstream code:
- Add a `--json` flag that serializes `Market` via `model_dump(mode="json")`.
- Swap the sync `redis.Redis` and `httpx.Client` for their async
  counterparts if this gets called from an async service.
- Add a `Protocol` in `domain/` if you need to mock `RedisBookRepository`
  or `OrderApiClient` for tests at a higher level than unit tests.
- Build a real quoting strategy in `application/` that replaces the
  passive-quote helpers in `SubmitLimitOrderUseCase`.
