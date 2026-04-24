import json
from decimal import Decimal

import httpx
import pytest

from polymarket_books.domain import OrderRequest, OrderType, Side
from polymarket_books.infrastructure import OrderApiClient, OrderApiError


def _order(**overrides):
    kwargs = dict(
        token_id="0xtoken",
        side=Side.BUY,
        price=Decimal("0.33"),
        size=Decimal("7"),
        order_type=OrderType.GTC,
    )
    kwargs.update(overrides)
    return OrderRequest(**kwargs)


def _make_client(handler):
    transport = httpx.MockTransport(handler)
    http = httpx.Client(transport=transport)
    return OrderApiClient("http://order-api.test", client=http), http


def test_health_ok():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert request.url.path == "/health"
        return httpx.Response(200, text="ok")

    client, http = _make_client(handler)
    try:
        assert client.health() is True
    finally:
        http.close()


def test_submit_serializes_orders_and_parses_response():
    captured = {}

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.path == "/orders"
        captured["body"] = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "total": 1,
                "succeeded": 1,
                "failed": 0,
                "results": [
                    {
                        "token_id": "0xtoken",
                        "success": True,
                        "status": "matched",
                        "order_id": "0xdeadbeef",
                        "filled_size": "7",
                        "average_price": "0.33",
                        "transaction_hashes": ["0xhash"],
                        "trade_ids": ["trade-1"],
                    }
                ],
            },
        )

    client, http = _make_client(handler)
    try:
        response = client.submit([_order()])
    finally:
        http.close()

    body = captured["body"]
    assert body == {
        "orders": [
            {
                "token_id": "0xtoken",
                "side": "BUY",
                "price": "0.33",
                "size": "7",
                "order_type": "GTC",
                "expiration": None,
                "post_only": None,
            }
        ]
    }
    assert response.total == 1
    assert response.succeeded == 1
    assert response.failed == 0
    assert response.results[0].order_id == "0xdeadbeef"
    assert response.results[0].filled_size == Decimal("7")


def test_submit_preserves_request_order():
    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        # Echo the order-api contract: results[i] corresponds to orders[i].
        results = [
            {
                "token_id": o["token_id"],
                "success": True,
                "status": "live",
            }
            for o in body["orders"]
        ]
        return httpx.Response(
            200,
            json={
                "total": len(results),
                "succeeded": len(results),
                "failed": 0,
                "results": results,
            },
        )

    client, http = _make_client(handler)
    try:
        response = client.submit(
            [
                _order(token_id="A"),
                _order(token_id="B"),
                _order(token_id="C"),
            ]
        )
    finally:
        http.close()

    assert [r.token_id for r in response.results] == ["A", "B", "C"]


def test_submit_raises_on_non_2xx():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, json={"error": "`orders` must not be empty"})

    client, http = _make_client(handler)
    try:
        with pytest.raises(OrderApiError) as excinfo:
            client.submit([_order()])
    finally:
        http.close()

    assert excinfo.value.status_code == 400
    assert "orders" in excinfo.value.body


def test_submit_rejects_empty_batch():
    client, http = _make_client(lambda r: httpx.Response(200))
    try:
        with pytest.raises(ValueError, match="orders must not be empty"):
            client.submit([])
    finally:
        http.close()
