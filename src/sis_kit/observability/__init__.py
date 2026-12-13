"""Low-cardinality OpenTelemetry metrics and W3C TraceContext logging (POP_T_048)."""

from sis_kit.observability.telemetry import (
    ALLOWED_METRIC_LABELS,
    FORBIDDEN_HIGH_CARDINALITY_LABELS,
    HighCardinalityLabelError,
    LowCardinalityMetricsRegistry,
    MetricSample,
    StructuredTraceLogger,
    validate_low_cardinality_labels,
)

__all__ = [
    "ALLOWED_METRIC_LABELS",
    "FORBIDDEN_HIGH_CARDINALITY_LABELS",
    "HighCardinalityLabelError",
    "LowCardinalityMetricsRegistry",
    "MetricSample",
    "StructuredTraceLogger",
    "validate_low_cardinality_labels",
]
