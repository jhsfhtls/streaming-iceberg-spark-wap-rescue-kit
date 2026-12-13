"""Adversarial tests enforcing POP_T_048 low-cardinality metric labels and zero-float."""

from __future__ import annotations

import pytest

from sis_kit.observability import (
    FORBIDDEN_HIGH_CARDINALITY_LABELS,
    HighCardinalityLabelError,
    LowCardinalityMetricsRegistry,
)
from sis_kit.shield import FloatForbiddenError


@pytest.mark.parametrize("bad_label", sorted(FORBIDDEN_HIGH_CARDINALITY_LABELS))
def test_high_cardinality_labels_are_strictly_rejected(bad_label: str) -> None:
    registry = LowCardinalityMetricsRegistry()
    with pytest.raises(HighCardinalityLabelError):
        registry.inc_counter("sis_bad_metric", 1, labels={"table": "silver", bad_label: "val"})


def test_arbitrary_unknown_and_empty_labels_rejected() -> None:
    registry = LowCardinalityMetricsRegistry()
    with pytest.raises(HighCardinalityLabelError):
        registry.set_gauge("sis_bad_unknown", 1, labels={"custom_user_id": "u123"})
    with pytest.raises(HighCardinalityLabelError):
        registry.set_gauge("sis_bad_empty", 1, labels={"table": "   "})


def test_float_metric_values_are_rejected() -> None:
    registry = LowCardinalityMetricsRegistry()
    with pytest.raises(FloatForbiddenError):
        registry.set_gauge("sis_bad_float", 1.5, labels={"table": "silver"})  # type: ignore[arg-type]
