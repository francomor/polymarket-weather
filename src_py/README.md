# src_py — Python consumer of the Redis book schema

Read-only reference consumer of the order books that the Rust `collector`
process writes into Redis. Enumerates the active-assets set, reconstructs
each order book (sorting on read — bids desc, asks asc), groups the assets
by market (`condition_id`), and prints the result.

The canonical schema lives in
[`../doc/redis-schema.md`](../doc/redis-schema.md). Invariants the
collector preserves are documented in [`../CLAUDE.md`](../CLAUDE.md).

## Layout

```
src_py/
  src/polymarket_books/
    domain/            value objects + entities (pydantic v2, frozen)
    infrastructure/    RedisBookRepository (reads pm:book:v1:*)
    application/       LoadActiveMarketsUseCase
    presentation/      human-readable printer
    config.py          REDIS_URL resolution
    __main__.py        entry point
  tests/               parsing tests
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

## Extending

This is a starting point. Likely next steps for downstream code:
- Add a `--json` flag that serializes `Market` via `model_dump(mode="json")`.
- Swap the sync `redis.Redis` for `redis.asyncio.Redis` if it gets called
  from an async service.
- Add a `Protocol` in `domain/` if you need to mock `RedisBookRepository`
  for tests at a higher level than `_parse_hash`.
