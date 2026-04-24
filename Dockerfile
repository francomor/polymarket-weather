# ── Stage 1: Planner ─────────────────────────────────────────────────
FROM lukemathwalker/cargo-chef:latest-rust-1-slim-bookworm AS planner

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/

RUN cargo chef prepare --recipe-path recipe.json

# ── Stage 2: Builder ─────────────────────────────────────────────────
FROM lukemathwalker/cargo-chef:latest-rust-1-slim-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    clang \
    lld \
    libssl-dev \
    pkg-config \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

ENV CARGO_INCREMENTAL=0
ENV RUSTFLAGS="-C linker=clang -C link-arg=-fuse-ld=lld"

WORKDIR /app

# Build dependencies (cached unless Cargo.toml/Cargo.lock change)
COPY --from=planner /app/recipe.json recipe.json
RUN cargo chef cook --release --recipe-path recipe.json

# Build workspace code — both binaries in one cargo invocation so they
# share the dependency graph work.
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY config/ config/

RUN cargo build --release --bin collector --bin order-api

# ── Stage 3: Runtime base ────────────────────────────────────────────
FROM debian:bookworm-slim AS runtime-base

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    libssl3 \
    && rm -rf /var/lib/apt/lists/*

RUN useradd --no-create-home --shell /bin/false runner

WORKDIR /app
COPY --from=builder /app/config /app/config

ENV RUST_LOG=info

# ── Stage 4a: Collector (WS sync → Redis) ────────────────────────────
FROM runtime-base AS collector

COPY --from=builder /app/target/release/collector /app/collector
USER runner
ENTRYPOINT ["/app/collector"]

# ── Stage 4b: Order API (HTTP fanout) ────────────────────────────────
FROM runtime-base AS order-api

COPY --from=builder /app/target/release/order-api /app/order-api
USER runner
EXPOSE 8080
ENTRYPOINT ["/app/order-api"]
