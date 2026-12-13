"""Strict DECIMAL(18,4) quantization and zero-float guards (POP_B_180)."""

from __future__ import annotations

from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation

DECIMAL_QUANT = Decimal("0.0001")
MAX_ABS_DECIMAL_18_4 = Decimal("99999999999999.9999")


class FloatForbiddenError(TypeError):
    """Raised when an IEEE 754 binary float or bool is passed into a financial path."""


class DecimalPrecisionError(ValueError):
    """Raised when a value cannot be quantized cleanly into DECIMAL(18,4)."""


def parse_decimal_18_4(value: object) -> Decimal:
    """Convert int, str, or Decimal into quantized DECIMAL(18,4) using ROUND_HALF_EVEN."""
    if isinstance(value, bool):
        raise FloatForbiddenError("Boolean values are forbidden in DECIMAL(18,4) fields.")
    if isinstance(value, float):
        raise FloatForbiddenError(
            f"IEEE 754 float '{value!r}' is forbidden; use str or Decimal instead."
        )
    if not isinstance(value, (Decimal, int, str)):
        raise DecimalPrecisionError(f"Unsupported type for DECIMAL(18,4): {type(value).__name__}")

    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value).strip())
    except InvalidOperation as exc:
        raise DecimalPrecisionError(f"Invalid decimal literal: {value!r}") from exc

    if not dec.is_finite():
        raise DecimalPrecisionError(f"Non-finite decimal value is forbidden: {value!r}")

    try:
        quantized = dec.quantize(DECIMAL_QUANT, rounding=ROUND_HALF_EVEN)
    except InvalidOperation as exc:
        raise DecimalPrecisionError(f"Decimal overflow during quantization: {value!r}") from exc

    if abs(quantized) > MAX_ABS_DECIMAL_18_4:
        raise DecimalPrecisionError(
            f"Value {quantized} exceeds DECIMAL(18,4) bounds (+/-{MAX_ABS_DECIMAL_18_4})."
        )
    return quantized


def reject_nested_floats(payload: object, *, path: str = "root") -> None:
    """Recursively reject any float value inside dicts, lists, or tuples."""
    if isinstance(payload, float):
        raise FloatForbiddenError(f"Forbidden float detected at '{path}': {payload!r}")
    if isinstance(payload, dict):
        for key, val in payload.items():
            reject_nested_floats(val, path=f"{path}.{key}")
    elif isinstance(payload, (list, tuple)):
        for idx, item in enumerate(payload):
            reject_nested_floats(item, path=f"{path}[{idx}]")
