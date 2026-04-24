"""HTTP adapter for the Rust ``order-api`` service.

The order-api is the single point of contact between Python and the
Polymarket CLOB: Python assembles ``OrderRequest`` payloads, POSTs them to
``/orders``, and the Rust service does EIP-712 signing, rate-limit handling,
and the parallel fan-out. See ``doc/order-api.md`` for the architecture.
"""

from __future__ import annotations

from typing import Sequence

import httpx

from polymarket_books.domain import OrderRequest, SubmitResponse


class OrderApiError(RuntimeError):
    """Raised when order-api returns a non-2xx response."""

    def __init__(self, status_code: int, body: str) -> None:
        super().__init__(f"order-api returned {status_code}: {body}")
        self.status_code = status_code
        self.body = body


class OrderApiClient:
    """Sync HTTP client for the order-api service.

    Usage::

        with OrderApiClient("http://127.0.0.1:8080") as client:
            response = client.submit([order_a, order_b])

    The caller owns the lifetime of the underlying ``httpx.Client`` when one
    is injected; otherwise the context manager closes it on exit.
    """

    def __init__(
        self,
        base_url: str,
        *,
        client: httpx.Client | None = None,
        timeout: float = 10.0,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._owns_client = client is None
        self._client = client or httpx.Client(timeout=timeout)

    def __enter__(self) -> "OrderApiClient":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def health(self) -> bool:
        """``GET /health`` — returns True when the service answers ``"ok"``."""
        response = self._client.get(f"{self._base_url}/health")
        return response.status_code == 200 and response.text.strip() == "ok"

    def submit(self, orders: Sequence[OrderRequest]) -> SubmitResponse:
        """``POST /orders`` — submit a batch of limit orders.

        Results are returned in the same order as ``orders`` — this is the
        invariant ``OrderFanout`` preserves on the Rust side.
        """
        if not orders:
            raise ValueError("orders must not be empty")

        # mode="json" turns Decimals into strings and enums into their
        # ``.value`` (UPPERCASE) — matching the serde format that the Rust
        # ``OrderRequest`` deserializes.
        payload = {"orders": [o.model_dump(mode="json") for o in orders]}

        response = self._client.post(f"{self._base_url}/orders", json=payload)
        if response.status_code != 200:
            raise OrderApiError(response.status_code, response.text)

        return SubmitResponse.model_validate(response.json())
