# Collector — Architecture

The collector is a long-running process whose sole job is to keep a local Redis
cache in sync with the live CLOB order book for every Polymarket weather market
ending **today or tomorrow (UTC)**. 

## Responsibility boundary

The collector owns exactly three things:

1. **Discovery** — deciding which CLOB token IDs matter right now.
2. **Snapshot persistence** — writing an authoritative order-book snapshot
   into Redis the first time we see a token.
3. **Delta synchronisation** — keeping each snapshot current from the
   Polymarket market-channel WebSocket until the market leaves the window.

It does not read Redis.

## Data flow

```
Gamma /events?tag_slug=weather (every 5 min)
        │
        ▼
  SyncCycle::run_once — diff wanted vs. subscribed
        │          │
     added      removed
        │          │
        ▼          ▼
  REST /book    WS unsubscribe
  prefetch      + Redis DEL
  (x10 par)
        │
        ▼
  Redis upsert_snapshot
        │
        ▼
  WS subscribe on shard with capacity
        │
        ▼
  Per-shard consumer: book / price_change / last_trade_price / tick_size_change
        │
        ▼
  Redis delta writes
```

## Discovery: why 5 minutes and why Gamma

5 minutes is long enough that Gamma's rate budget is trivially safe and short
enough that a new market appears before its `end_date`. Nothing at this layer
is latency-critical — the WebSocket layer handles live updates.

`/events?tag_slug=weather` is preferred over `/markets` because the latter
accepts only a numeric `tag_id` that changes under us. `/events` accepts the
stable human-readable slug and returns events with child markets pre-joined.

The window is `[today 00:00 UTC, tomorrow 23:59:59 UTC]`, passed as
`end_date_min` / `end_date_max`. Weather markets are daily, so this always
captures live and imminent markets and excludes next-week noise.

## REST snapshot before WebSocket subscribe

For each new token we `GET /book?token_id=…` and write the result into Redis
*before* subscribing on the WebSocket. Two reasons:

1. **Cold-start coverage.** Any consumer reading Redis between "we decided to
   track this market" and "first WS frame arrived" gets a sane snapshot
   instead of an empty key.
2. **Simpler invariants.** Code that reads Redis can rely on "if a key
   exists, it has been seeded by a full snapshot." Deltas are never applied
   to an empty key.

The WebSocket is subscribed with `initial_dump: true`, which also pushes a
full `book` event on subscribe. That event overwrites our REST snapshot — one
extra `DEL + HSET` per new market per cycle.

## WebSocket sharding

One TCP/TLS connection per ~50 asset subscriptions (`WS_SHARD_SIZE`). Three
designs were considered:

| Design | Problem |
|---|---|
| One global connection for all assets | Reconnect re-opens *every* subscription at once — thundering herd + single point of failure. |
| One connection per asset | Hundreds of TCP/TLS handshakes on startup, hundreds of PING tasks, fd pressure, rate-limit rejection at the gateway. |
| **Sharded pool (~50 assets/conn)** | Reconnect blast radius bounded; subscribe frame fits one message; dynamic-resubscribe rebalances shards each cycle. |

Each shard task owns its socket and selects over four channels:
`shutdown`, mutation mpsc (subscribe/unsubscribe), `ping_tick` (10s interval
sending a hoisted `Utf8Bytes::from_static("PING")`), and `read.next()`.
Reconnect uses exponential backoff capped at 30 seconds and resubscribes with
the *current* asset set. Every successful reconnect emits
`WsEvent::Reconnected` to the consumer.

## Redis layout

Biased for write speed under deltas: **one Redis Hash per asset** with
prefix-typed fields, so a `price_change` on one side of one level is a single
`HSET`/`HDEL` with no read-modify-write.

```
pm:book:v1:{asset_id}  (Hash)
  meta:market          = condition_id
  meta:outcome         = "Yes" | "No"
  meta:neg_risk        = "true" | "false"
  meta:hash            = server's integrity tag
  meta:timestamp       = unix ms of the last mutation
  meta:tick_size       = decimal string
  meta:last_price      = decimal string (optional)
  bid:{price}          = size_str
  ask:{price}          = size_str

pm:book:v1:active       (Set of asset ids — enumeration index)
```

TTL is refreshed on every write (default 600s). If the collector dies, stale
books self-evict; consumers should treat a missing key as "market is outside
the window" and a key with a stale `meta:timestamp` as "collector is behind".

Levels are stored in price-keyed fields, so the delta path does not sort.
`load_snapshot` materialises a sorted `OrderBookSnapshot` (bids descending,
asks ascending) — the only place a sort needs to happen.

### Shapes considered and rejected

| Shape | Trade-off |
|---|---|
| Single `SET` + JSON blob | Every `price_change` becomes GET + parse + mutate + SET. Two round trips and two allocations per event. |
| Separate sorted sets or per-side hashes + `:meta` hash | Genuinely faster writes, but three keys per market fragments TTL refresh and breaks one-key-per-market. |

## Concurrency model

- **Main task** — discovery loop, owns `SyncCycle`, sends shard mutations.
- **Per-shard WS task** — owns socket, PING, reconnect, mutations.
- **Per-shard consumer task** — applies parsed events to Redis.
- **Signal task** — SIGINT → flip the `CancellationToken`.

## Consumer context: the market index

`price_change`, `last_trade_price`, and `tick_size_change` frames carry only
an `asset_id`. The collector owns a `DashMap<asset_id, MarketMeta>`
populated by discovery *before* any subscribe is issued. This ordering is
load-bearing: subscribing first would leave early events without context.
The index is the only in-memory state of note; it rebuilds cheaply on
restart from the next discovery cycle, so persistence is unnecessary.

## Failure handling

- **Gamma slow/unreachable.** Cycle errors are logged and skipped; Redis
  stays as it was; the next tick retries.
- **Redis unreachable at startup.** `BookRepository::ping()` fails and the
  process exits with a non-zero status — loudly. Running without Redis
  would silently lose every event.
- **Redis unreachable mid-run.** Writes fail and are logged; the
  `ConnectionManager` auto-reconnects; events during the gap are lost, but
  the next full `book` event after recovery re-hydrates the key.
- **WebSocket disconnect.** Exponential backoff (1s → 30s capped), automatic
  resubscribe, `initial_dump=true` replays a fresh `book` per asset.
