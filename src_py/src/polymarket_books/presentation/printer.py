from datetime import datetime, timezone
from decimal import Decimal
from typing import Iterable

from polymarket_books.domain import Asset, Market, OrderBookLevel

TOP_N = 5

PRICE_W = 5
SIZE_W = 7
CELL_W = PRICE_W + len(" x ") + SIZE_W  # "{price} x {size}"
GAP = "    "
LADDER_INDENT = " " * 9
ASSET_ID_KEEP = 40
MARKET_FIRST_LINE_W = 41
MARKET_CONT_INDENT = 8


def render_human(markets: Iterable[Market]) -> str:
    markets = list(markets)
    lines: list[str] = []
    total_assets = 0

    for market in markets:
        lines.extend(_render_market_header(market))
        for asset in market.assets:
            total_assets += 1
            lines.extend(_render_asset(asset))
        lines.append("")

    lines.append(f"Total: {len(markets)} market(s), {total_assets} asset(s)")
    lines.append("")
    lines.append("Hint: resolve a condition id (the 0x... after 'Market') to name + token ids:")
    lines.append(
        "  curl -s 'https://gamma-api.polymarket.com/markets"
        "?condition_ids=<0x...>' \\"
    )
    lines.append("    | jq '.[0] | {question, slug, outcomes, clobTokenIds}'")
    return "\n".join(lines)


def _render_market_header(market: Market) -> list[str]:
    out = _wrap_id(
        "Market ",
        market.condition_id,
        cont_indent=MARKET_CONT_INDENT,
        first_line_width=MARKET_FIRST_LINE_W,
    )
    out.append(
        f"  neg_risk={'true' if market.neg_risk else 'false'}"
        f"  {len(market.assets)} asset(s)"
    )
    return out


def _render_asset(asset: Asset) -> list[str]:
    last_price = _fmt_decimal(asset.last_price) if asset.last_price is not None else "-"
    hash_short = (asset.book_hash[:8] + "..") if asset.book_hash else "-"
    ts_iso = _short_iso(asset.timestamp_ms)
    asset_id_short = _short_id(asset.asset_id, ASSET_ID_KEEP)

    out: list[str] = [
        f"  - {asset.outcome}  tick={_fmt_decimal(asset.tick_size)}  last={last_price}",
        f"    asset: {asset_id_short}",
        f"    ts: {ts_iso}  hash: {hash_short}",
    ]

    top_bids = list(asset.order_book.bids[:TOP_N])
    top_asks = list(asset.order_book.asks[:TOP_N])
    rows = max(len(top_bids), len(top_asks))

    out.append(_ladder_row("BIDS", "ASKS"))
    if rows == 0:
        out.append(_ladder_row("(empty)", "(empty)"))
        return out

    for i in range(rows):
        bid_cell = _fmt_level(top_bids[i]) if i < len(top_bids) else ""
        ask_cell = _fmt_level(top_asks[i]) if i < len(top_asks) else ""
        out.append(_ladder_row(bid_cell, ask_cell))
    return out


def _ladder_row(left: str, right: str) -> str:
    return f"{LADDER_INDENT}{left:<{CELL_W}}{GAP}{right}".rstrip()


def _fmt_level(level: OrderBookLevel) -> str:
    return f"{_fmt_decimal(level.price):>{PRICE_W}} x {_fmt_decimal(level.size):>{SIZE_W}}"


def _fmt_decimal(value: Decimal) -> str:
    s = format(value.normalize(), "f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s or "0"


def _short_iso(ms: int) -> str:
    dt = datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _short_id(s: str, keep: int) -> str:
    return s if len(s) <= keep else s[:keep] + "..."


def _wrap_id(prefix: str, value: str, cont_indent: int, first_line_width: int) -> list[str]:
    if len(prefix) + len(value) <= first_line_width:
        return [prefix + value]
    take = first_line_width - len(prefix)
    lines = [prefix + value[:take]]
    indent = " " * cont_indent
    step = max(1, first_line_width - cont_indent)
    for start in range(take, len(value), step):
        lines.append(indent + value[start:start + step])
    return lines
