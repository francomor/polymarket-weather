"""Order value objects that mirror the Rust wire format.

The field names, enum casing, and Decimal-as-string serialization here must
stay in lockstep with:
  - crates/domain/src/value_objects/order_request.rs
  - crates/domain/src/value_objects/order_result.rs
  - crates/domain/src/enums.rs
  - crates/order-api/src/routes.rs  (SubmitRequest / SubmitResponse)

These are pure value objects: no I/O, no async, no dependencies on
infrastructure. Pydantic v2 ``frozen=True`` gives us hashable, immutable
records that are safe to share across layers.
"""

from __future__ import annotations

from decimal import Decimal
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field, model_validator

# The CLOB rejects GTD orders with less than a 60-second security buffer.
# order-api enforces the same bound in routes.rs:15.
GTD_MIN_EXPIRATION_SECS = 60


class Side(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


class OrderType(str, Enum):
    GTC = "GTC"  # Good-Till-Cancelled (default limit order)
    FOK = "FOK"  # Fill-Or-Kill
    GTD = "GTD"  # Good-Till-Date (requires `expiration`)
    FAK = "FAK"  # Fill-And-Kill


class OrderRequest(BaseModel):
    """Input to `POST /orders`. One instance = one signed order on the CLOB."""

    model_config = ConfigDict(frozen=True, use_enum_values=False)

    token_id: str = Field(min_length=1)
    side: Side
    price: Decimal = Field(gt=Decimal("0"), lt=Decimal("1"))
    size: Decimal = Field(gt=Decimal("0"))
    order_type: OrderType = OrderType.GTC
    expiration: int | None = None
    post_only: bool | None = None

    @model_validator(mode="after")
    def _check_gtd_expiration(self) -> "OrderRequest":
        if self.order_type is OrderType.GTD:
            if self.expiration is None:
                raise ValueError("GTD requires `expiration` (seconds)")
            if self.expiration < GTD_MIN_EXPIRATION_SECS:
                raise ValueError(
                    f"GTD `expiration` must be >= {GTD_MIN_EXPIRATION_SECS}s "
                    f"(got {self.expiration}s)"
                )
        return self


class OrderOutcome(BaseModel):
    """Result of submitting a single order. Mirrors ``OrderOutcome`` in Rust."""

    model_config = ConfigDict(frozen=True)

    token_id: str
    success: bool
    status: str
    order_id: str | None = None
    error: str | None = None
    filled_size: Decimal | None = None
    average_price: Decimal | None = None
    transaction_hashes: tuple[str, ...] = ()
    trade_ids: tuple[str, ...] = ()


class SubmitResponse(BaseModel):
    """Response body from ``POST /orders``.

    ``results`` is index-aligned with the request ``orders`` list — this is
    the invariant OrderFanout preserves (see doc/order-api.md).
    """

    model_config = ConfigDict(frozen=True)

    total: int
    succeeded: int
    failed: int
    results: tuple[OrderOutcome, ...]
