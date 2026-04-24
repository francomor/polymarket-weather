from datetime import datetime, timezone
from decimal import Decimal
from typing import Iterable

from polymarket_books.domain import Asset, Market, OrderBookLevel

TOP_N = 5


def render_human(markets: Iterable[Market]) -> str:
    markets = list(markets)
    lines: list[str] = []
    total_assets = 0

    for market in markets:
        lines.append(
            f"Market {market.condition_id}  "
            f"(neg_risk={'true' if market.neg_risk else 'false'})  "
            f"{len(market.assets)} asset(s)"
        )
        for asset in market.assets:
            total_assets += 1
            lines.extend(_render_asset(asset))
        lines.append("")

    lines.append(f"Total: {len(markets)} market(s), {total_assets} asset(s)")
    return "\n".join(lines)


def _render_asset(asset: Asset) -> list[str]:
    ts_iso = datetime.fromtimestamp(asset.timestamp_ms / 1000, tz=timezone.utc).isoformat()
    hash_short = (asset.book_hash[:8] + "..") if asset.book_hash else "-"
    last_price = _fmt_decimal(asset.last_price) if asset.last_price is not None else "-"

    out: list[str] = []
    out.append(
        f"  - {asset.outcome}  [asset {asset.asset_id}]  "
        f"last={last_price}  tick={_fmt_decimal(asset.tick_size)}  "
        f"ts={ts_iso}  hash={hash_short}"
    )
    out.append(f"      {'BIDS':<24}  {'ASKS':<24}")

    top_bids = list(asset.order_book.bids[:TOP_N])
    top_asks = list(asset.order_book.asks[:TOP_N])
    rows = max(len(top_bids), len(top_asks))
    if rows == 0:
        out.append(f"      {'(empty)':<24}  {'(empty)':<24}")
        return out

    for i in range(rows):
        bid_cell = _fmt_level(top_bids[i]) if i < len(top_bids) else ""
        ask_cell = _fmt_level(top_asks[i]) if i < len(top_asks) else ""
        out.append(f"      {bid_cell:<24}  {ask_cell:<24}")
    return out


def _fmt_level(level: OrderBookLevel) -> str:
    return f"{_fmt_decimal(level.price):>6}  x  {_fmt_decimal(level.size):>10}"


def _fmt_decimal(value: Decimal) -> str:
    s = format(value.normalize(), "f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s or "0"
