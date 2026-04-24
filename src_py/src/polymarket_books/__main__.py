import sys

import redis

from polymarket_books.application import LoadActiveMarketsUseCase
from polymarket_books.config import redis_url
from polymarket_books.infrastructure import RedisBookRepository
from polymarket_books.presentation import render_human


def main() -> int:
    client = redis.Redis.from_url(redis_url(), decode_responses=True)
    repo = RedisBookRepository(client)
    use_case = LoadActiveMarketsUseCase(repo)

    markets = use_case.run()
    if not markets:
        print("No active markets found in Redis (collector not running, or no markets in window).")
        return 1

    print(render_human(markets))
    return 0


if __name__ == "__main__":
    sys.exit(main())
