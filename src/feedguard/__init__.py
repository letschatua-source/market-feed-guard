"""Hostile market feed stress-testing and circuit-breaker harness."""

from feedguard.faults import (
    SCENARIOS,
    CorruptValueFault,
    DuplicateSeqFault,
    FeedFault,
    FlashSpikeFault,
    NegativeSpreadFault,
    StaleFeedFault,
    TimestampRegressionFault,
    generate_synthetic_stream,
    inject_scenario,
)
from feedguard.guard import FeedGuard, GuardConfig, GuardSummary
from feedguard.models import (
    AnomalyKind,
    AnomalyRecord,
    CircuitState,
    GuardDecision,
    Tick,
    TickValidationError,
    Verdict,
)

__all__ = [
    "AnomalyKind",
    "AnomalyRecord",
    "CircuitState",
    "CorruptValueFault",
    "DuplicateSeqFault",
    "FeedFault",
    "FeedGuard",
    "FlashSpikeFault",
    "GuardConfig",
    "GuardDecision",
    "GuardSummary",
    "NegativeSpreadFault",
    "SCENARIOS",
    "StaleFeedFault",
    "Tick",
    "TickValidationError",
    "TimestampRegressionFault",
    "Verdict",
    "generate_synthetic_stream",
    "inject_scenario",
]
