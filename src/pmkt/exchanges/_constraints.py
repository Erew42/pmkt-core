"""Numeric decoding for normalized REST constraint fields."""

from __future__ import annotations

from decimal import Decimal, InvalidOperation


def finite_decimal(value: object) -> Decimal | None:
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        return None
    try:
        parsed = Decimal(str(value))
    except InvalidOperation:
        return None
    return parsed if parsed.is_finite() else None
