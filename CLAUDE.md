# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
cargo check --workspace
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

cargo test -p <crate> <test_name>        # single test
```

Running the binaries: see `README.md`.

## Architecture

Two binary processes sharing a domain core. Deep design notes and trade-offs
live in `doc/collector.md` and `doc/order-api.md` — read those before
changing anything load-bearing.

```
shared        ← time/window helpers, tracing init
domain        ← pure value objects & enums (no I/O, no async)
infrastructure ← adapters: Gamma REST, CLOB REST, CLOB WS, Redis, SDK signer
application   ← orchestration: WeatherSyncManager, OrderFanout
collector     ← bin
order-api     ← bin
```

Dependencies flow downward only. `domain` never imports `infrastructure`;
`infrastructure` never imports `application`.

## Invariants to preserve

Each item names a specific file — the full rationale is in `doc/*.md`.

- **Insert the asset_id into the index *before* subscribing on the WebSocket.**
  `SyncCycle::run_once` in `crates/application/src/weather_sync/manager.rs`.
  The index is a `DashSet<String>` of subscribed asset_ids — pure membership,
  no metadata. Subscribing first would race the first incoming frame past the
  acceptance check in `apply.rs`.
- **Book metadata lives only in Redis.** `tick_size`, `condition_id`,
  `outcome`, `neg_risk` are written by `upsert_snapshot` (REST prefetch
  initialization) or by targeted setters (`apply_tick_size_change`,
  `apply_last_trade`). The WS `Book`-frame path uses
  `book_repo::replace_book_levels`, which replaces only `bid:*`/`ask:*`
  fields and touches `meta:timestamp` / `meta:hash` — it **never** rewrites
  the static meta. There is no in-memory cache of these fields to keep in
  sync.
- **The Redis delta path does not sort.** `book_repo::apply_price_change`
  writes one price-keyed hash field (`bid:{price}` / `ask:{price}`). Sorting
  is the reader's responsibility — see `src_py/` for the reference consumer.
  Schema lives in `crates/infrastructure/src/redis_store/keys.rs`.
- **WebSocket is sharded (~50 assets per connection), not per-asset.**
  `ShardPool` mutates subscriptions over mpsc and reconnects with the
  *current* asset set.
- **`ClobOrderClient` initializes once.** `tokio::sync::OnceCell<Authed>`;
  `initialize()` is called before the TCP listener binds in
  `crates/order-api/src/main.rs` so bad credentials crash on boot.
- **`OrderFanout` preserves request order.** `Vec<Option<OrderOutcome>>`
  indexed by request position; panics produce a placeholder so response
  length always matches request length.
- **Secrets come from env only** (`PRIVATE_KEY`, `POLY_*`). Non-secret
  config layers on top of `config/default.toml`. `Settings::load()`.
- **Tokio `JoinHandle`s are not retained.** Tasks are driven by the
  `CancellationToken` from main; detached on spawn. Holding the handle
  without awaiting or aborting does nothing.

## Discovery

Weather-market discovery uses Gamma `/events?tag_slug=weather` filtered by
`end_date_min/max`. Edit the window via
`shared::today_and_tomorrow_window` — callers do not compute dates directly.
