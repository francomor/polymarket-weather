import os

DEFAULT_REDIS_URL = "redis://127.0.0.1:6379/0"
DEFAULT_ORDER_API_URL = "http://127.0.0.1:8080"


def redis_url() -> str:
    return os.environ.get("REDIS_URL", DEFAULT_REDIS_URL)


def order_api_url() -> str:
    return os.environ.get("ORDER_API_URL", DEFAULT_ORDER_API_URL)
