"""Strict C3 validation at the HTTP boundary, preserving JSON wire values."""
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

BigInt = Annotated[int, Field(ge=-9223372036854775808, le=9223372036854775807)]
Timestamp = Annotated[str, Field(pattern=r"^\d{4}-\d{2}-\d{2}[Tt]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:[Zz]|[+-]\d{2}:\d{2})$")]


class Event(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", allow_inf_nan=False)

    event_time: Timestamp
    event_type: Literal["view", "cart", "purchase"]
    product_id: BigInt
    category_id: BigInt
    category_code: str | None
    brand: str | None
    price: Annotated[float, Field(ge=0)]
    user_id: BigInt
    user_session: str | None
    event_id: Annotated[str, Field(min_length=1)]
    source_file: Annotated[str, Field(min_length=1)]
    produced_at: Timestamp

    @field_validator("event_time", "produced_at")
    @classmethod
    def valid_timestamp(cls, value):
        parsed = datetime.fromisoformat(value.upper().replace("Z", "+00:00"))
        if parsed.utcoffset() is None:
            raise ValueError("timestamp must include a timezone")
        return value

    @field_validator("user_session")
    @classmethod
    def valid_uuid(cls, value):
        if value is not None and str(UUID(value)) != value.lower():
            raise ValueError("user_session must be a hyphenated UUID")
        return value

    @field_validator("price", mode="before")
    @classmethod
    def nonnegative_decimal_price(cls, value):
        # Preserve the original sign before a tiny negative decimal rounds to -0.0.
        if isinstance(value, Decimal):
            if not value.is_finite() or value < 0:
                raise ValueError("price must be finite and non-negative")
            return float(value)
        return value

    @field_validator("*")
    @classmethod
    def valid_utf8(cls, value):
        if isinstance(value, str):
            try:
                value.encode("utf-8")
            except UnicodeEncodeError as error:
                raise ValueError("String must be encodable as UTF-8") from error
        return value
