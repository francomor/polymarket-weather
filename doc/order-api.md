# Order API — Architecture

A thin axum HTTP service that accepts a batch of order requests and submits
them to the Polymarket CLOB **in true parallel**. 

## Responsibility boundary

1. **Authentication** — one signed, EIP-712-compliant CLOB client built at
   startup from the private key and signature type.
2. **Fanout** — N orders across N tokio tasks against a single shared
   client, bounded by a semaphore.
3. **Result shaping** — per-order outcomes in request order, no silent drops.

It does not store orders, poll for fills, manage inventory, or implement
retry policies.

## Request shape

```
POST /orders
{
  "orders": [
    {
      "token_id": "0x…",
      "side": "BUY" | "SELL",
      "price": "0.54",
      "size": "100",
      "order_type": "GTC" | "FOK" | "GTD" | "FAK",
      "expiration": 60,              // seconds, required for GTD
      "neg_risk": true,              // override (see below)
      "post_only": false,            // optional
      "builder": "0x0000…"           // optional attribution
    }
  ]
}
```

The response preserves **request order** — three orders in, three results
out at the same indices. Clients correlate by position, not by token_id.

## Authentication — one-shot at startup

The `polymarket-client-sdk` handles EIP-712 + L2 HMAC internally. The order
API calls `authentication_builder → authenticate` once at startup and stores
the result in a `tokio::sync::OnceCell<Authed>`. Two consequences:

- **Fail fast on bad credentials.** `client.initialize().await?` runs
  *before* the HTTP listener binds. A mis-typed private key crashes the
  process at startup, never at runtime.
- **No per-request auth overhead.** Every `/orders` request hits a hot
  client; the `OnceCell` load is a single atomic read after boot.

## True parallel fanout

- One `Arc<ClobOrderClient>` shared across all tasks; `reqwest`'s internal
  connection pool multiplexes concurrent requests.
- One `tokio::task::JoinSet` per `/orders` request.
- Each task acquires a permit from a shared `Arc<Semaphore>` before
  `submit`. The permit bounds in-flight requests to
  `ORDER_API_MAX_PARALLELISM` (default 64) **across the whole service**,
  not per request. One big batch can't starve another, and neither can
  exhaust the CLOB's per-key rate limit.
- Tasks return `(usize, OrderOutcome)` so results are placed back in
  request order.

### Designs considered and rejected

| Design | Problem |
|---|---|
| Sequential loop | Defeats the purpose; wastes the SDK's per-connection throughput. |
| Per-order `ClobOrderClient` | Breaks connection reuse; pays the TLS handshake N times. |
| `futures::stream::iter(...).buffer_unordered(N)` | Returns results out of order; preserving per-slot error context is harder than with `JoinSet` + indexed slots. (The collector uses `buffer_unordered` for REST prefetch — ordering doesn't matter there.) |

## Panic isolation and error shaping

One panicking task must not destroy the rest of a batch.

- Results land in a `Vec<Option<OrderOutcome>>` indexed by request position;
  a completed task fills its slot, a panicked task leaves it `None`.
- A final pass replaces any remaining `None` with `OrderOutcome::failed
  ("unknown", "task panicked")` so the response length always equals the
  request length.

Business failures (invalid token, malformed price, CLOB rejection) complete
normally with `success: false` and a human-readable `error` — not panics.

## `builder` attribution and `neg_risk` override

- **`builder`.** The SDK's current `limit_order()` builder exposes no
  `.builder(B256)` method. A non-empty `builder` on the request returns
  `InfraError::Parse("builder attribution is not yet supported by the
  underlying SDK")`. Silently dropping would look like success and lose
  real revenue for the attributor.
- **`neg_risk`.** The SDK auto-detects neg-risk from the market's
  `condition_id`. An explicit override is warn-logged once per request but
  not acted on. If the SDK picks the wrong domain for a specific market,
  that's an SDK bug, not a layer to paper over here.

Both fields stay in the DTO so the wire contract doesn't break when the SDK
catches up — only the handler flips from rejecting/warning to forwarding.

## Rate limiting

The shared semaphore is the rate limiter. `ORDER_API_MAX_PARALLELISM=64`
sits well under Polymarket's published `/order` burst limit, and because
the semaphore is shared across requests, bursty callers queue behind each
other instead of hammering the gateway.

An explicit token bucket (`governor`) was considered and rejected: the
semaphore is simpler, sufficient, and doesn't need calibration against a
moving rate limit.

## Stateless by design

No request is persisted, no fill is polled, no retry is scheduled.
Idempotency is the caller's problem — the CLOB dedupes on the signed order,
but two back-to-back `/orders` calls with the same payload produce two
distinct submissions (the SDK generates a fresh salt each time). Crashes
mid-submit surface as connection errors; callers reconcile via CLOB
`GET /orders?maker=…`. Backpressure is the request waiting on a semaphore
permit.

## Why separate from the collector

The collector is a pull process (long-running consumer of Gamma + CLOB
state); the order API is a push process (request-driven producer). They
share types and adapters through the workspace but run as independent
processes with independent failure blast radii. A crash in order submission
doesn't stop price collection; a Gamma outage doesn't stop order routing.
