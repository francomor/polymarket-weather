from collections import defaultdict

from polymarket_books.domain import Asset, Market
from polymarket_books.infrastructure import RedisBookRepository


class LoadActiveMarketsUseCase:
    def __init__(self, repo: RedisBookRepository) -> None:
        self._repo = repo

    def run(self) -> list[Market]:
        asset_ids = self._repo.list_active_asset_ids()
        assets = self._repo.load_assets(asset_ids)

        by_cond: dict[str, list[Asset]] = defaultdict(list)
        for asset in assets:
            by_cond[asset.condition_id].append(asset)

        markets = [
            Market(
                condition_id=cid,
                neg_risk=group[0].neg_risk,
                assets=tuple(sorted(group, key=lambda a: a.outcome)),
            )
            for cid, group in by_cond.items()
        ]
        markets.sort(key=lambda m: m.condition_id)
        return markets
