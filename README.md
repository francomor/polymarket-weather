# polymarket-weather

Two Rust processes for Polymarket's weather markets.

- **`collector`** — keeps a local Redis in sync with the live CLOB order book
  for every weather market ending today or tomorrow (UTC). Initial REST
  snapshot, then WebSocket deltas. Rediscovers markets every 5 minutes.
- **`order-api`** — axum HTTP service. `POST /orders` takes a batch and
  submits them to the CLOB in true parallel.

## Run

```bash
cp .env.example .env        # fill in PRIVATE_KEY and POLY_* credentials
docker compose up -d --build
docker compose logs -f collector order-api
```

Local dev without Docker:

```bash
docker compose up -d redis
cargo run -p collector
cargo run -p order-api
```

## API

```bash
curl -X POST localhost:8080/orders \
  -H 'content-type: application/json' \
  -d '{"orders":[{"token_id":"…","side":"BUY","price":"0.55","size":"10","order_type":"GTC"}]}'
```

Order fields: `token_id`, `side` (`BUY`/`SELL`), `price`, `size`, `order_type`
(`GTC`/`FOK`/`GTD`/`FAK`), optional `expiration` (seconds, required for GTD)
and `post_only`.

## Docs

- [`doc/collector.md`](doc/collector.md) — architecture + trade-offs
- [`doc/order-api.md`](doc/order-api.md) — architecture + trade-offs
- [`doc/redis-schema.md`](doc/redis-schema.md) — Redis key/hash layout
- [`src_py/README.md`](src_py/README.md) — Python reference consumer that reads the Redis schema
- [`CLAUDE.md`](CLAUDE.md) — invariants to know before editing
