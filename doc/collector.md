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
*before* subscribing on the WebSocket via `upsert_snapshot` — the full-hash
initialization write (levels + meta: market / outcome / neg_risk / tick_size
/ hash / timestamp). Two reasons:

1. **Cold-start coverage.** Any consumer reading Redis between "we decided to
   track this market" and "first WS frame arrived" gets a sane snapshot
   instead of an empty key.
2. **Single source of truth for tick_size.** `tick_size` is not on Gamma and
   is not on WS `Book` frames — CLOB `/book` is the only place it appears.
   Writing it once here, on discovery, means the rest of the system can
   treat Redis as authoritative.

The WebSocket is subscribed with `initial_dump: true`, which pushes a full
`book` event on subscribe. That event goes through `replace_book_levels`,
not `upsert_snapshot`: it replaces only the `bid:*`/`ask:*` fields and
touches `meta:timestamp` / `meta:hash`. It does **not** rewrite
`meta:tick_size` or the other static meta — those survive untouched across
every WS full-book dump and every reconnect.

`tick_size` updates mid-session flow through `WsEvent::TickSizeChange`
→ `apply_tick_size_change`, which writes just `meta:tick_size` +
`meta:timestamp`. No in-memory cache is kept, so there is nothing to get
stale.

### `/book` 404s on discovery are expected

Gamma's weather tag is broader than "has a live order book right now." A
cycle that discovers 1764 tokens will typically see a subset return 404
from CLOB `/book` — those are tokens whose markets are listed but not yet
funded, resolved, or otherwise inactive on the CLOB side.

`ClobBookClient::get_book` treats any non-200 as "no snapshot available":
it logs a `warn!` and returns `Ok(None)`. `SyncCycle::run_once` then skips
the Redis upsert for that token but still inserts it into the index and
subscribes it on the WebSocket. If the book becomes active later, the
first WS `book` frame populates Redis via `replace_book_levels` and the
token is indistinguishable from one that had a snapshot on day one.

The warning is informational, not an error. The noise scales with the
fraction of the weather tag that is dormant on any given day.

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

The subscription intentionally does **not** set `custom_feature_enabled`, so
the server never emits `best_bid_ask`, `new_market`, or `market_resolved`
frames to us. `best_bid_ask` is derivable from `Book` + `price_change`;
market discovery is Gamma-driven (`/events?tag_slug=weather`), not WS-driven,
so `new_market` is irrelevant; and `market_resolved` does not affect the
Redis book hash. If a future consumer needs any of these, opt in via the
subscribe payload and add the variants to `WsEventFrame`.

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
Sorting is a reader concern — the collector writes unsorted; consumers (see
`src_py/` for the reference implementation) materialise bids descending and
asks ascending when they need a sorted view.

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

WS frames carry only an `asset_id`, so the consumer needs a way to decide
whether to apply or drop them. The collector owns a `DashSet<String>` of
subscribed asset_ids — pure membership, no metadata. Discovery inserts into
the set *before* issuing the subscribe; without that order, early frames
could land before the acceptance check is populated and get dropped.

Why a set and not a map? All per-asset book metadata (condition_id, outcome,
neg_risk, tick_size) lives in Redis — seeded once by the REST prefetch, and
updated in place by `tick_size_change` frames. The WS `Book` handler uses
`replace_book_levels`, which never overwrites those fields, so there is no
"current tick_size" to cache in memory and no sync bug to guard against. The
index is the only in-memory state of note; it rebuilds cheaply on restart
from the next discovery cycle, so persistence is unnecessary.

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
