"""Core domain models and strict tick validation for feedguard."""

from __future__ import annotations

import math
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from enum import Enum

NumberLike = Decimal | int | float | str


class TickValidationError(ValueError):
    """Raised when a market tick fails strict schema or sanity checks."""


def to_decimal(value: NumberLike) -> Decimal:
    """Convert a numeric input into a Decimal without binary float drift."""
    if isinstance(value, bool):
        raise TypeError("boolean values cannot be converted to Decimal")
    if isinstance(value, Decimal):
        return value
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        if math.isnan(value):
            return Decimal("NaN")
        if math.isinf(value):
            return Decimal("Infinity") if value > 0 else Decimal("-Infinity")
        return Decimal(str(value))
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            raise TickValidationError("empty numeric string")
        try:
            return Decimal(stripped)
        except InvalidOperation as exc:
            raise TickValidationError(f"invalid decimal literal: {value!r}") from exc
    raise TypeError(f"unsupported numeric type: {type(value).__name__}")


class AnomalyKind(str, Enum):
    """Classified market feed anomaly categories."""

    CORRUPT_VALUE = "corrupt_value"
    NEGATIVE_SPREAD = "negative_spread"
    WIDE_SPREAD = "wide_spread"
    DUPLICATE_SEQ = "duplicate_seq"
    SEQ_GAP = "seq_gap"
    TIMESTAMP_REGRESSION = "timestamp_regression"
    STALE_FEED = "stale_feed"
    FLASH_SPIKE = "flash_spike"


class CircuitState(str, Enum):
    """Circuit breaker lifecycle states."""

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class Verdict(str, Enum):
    """Action taken by FeedGuard on a single tick."""

    ACCEPT = "accept"
    REJECT = "reject"
    HALT = "halt"


@dataclass(frozen=True, slots=True)
class Tick:
    """Immutable L1 quote message.

    Raw construction permits hostile or corrupted numeric values (such as NaN,
    Infinity, or crossed spreads) so stress-test injectors can replay bad frames
    through FeedGuard. Call ``validate()`` or ``Tick.validated(...)`` to enforce
    strict tick invariants upfront.
    """

    symbol: str
    seq: int
    ts_ms: int
    bid: Decimal
    ask: Decimal
    size: Decimal = Decimal("0")

    def __post_init__(self) -> None:
        if not isinstance(self.bid, Decimal):
            object.__setattr__(self, "bid", to_decimal(self.bid))
        if not isinstance(self.ask, Decimal):
            object.__setattr__(self, "ask", to_decimal(self.ask))
        if not isinstance(self.size, Decimal):
            object.__setattr__(self, "size", to_decimal(self.size))

    @property
    def is_finite_prices(self) -> bool:
        """Return True when bid, ask, and size are all finite Decimals."""
        return (
            self.bid.is_finite()
            and self.ask.is_finite()
            and self.size.is_finite()
        )

    @property
    def mid(self) -> Decimal:
        """Return midpoint price, or raise TickValidationError if non-finite."""
        if not (self.bid.is_finite() and self.ask.is_finite()):
            raise TickValidationError(
                f"cannot compute mid for non-finite quote ({self.bid}, {self.ask})"
            )
        return (self.bid + self.ask) / Decimal(2)

    @property
    def spread(self) -> Decimal:
        """Return ask - bid, or raise TickValidationError if non-finite."""
        if not (self.bid.is_finite() and self.ask.is_finite()):
            raise TickValidationError(
                f"cannot compute spread for non-finite quote ({self.bid}, {self.ask})"
            )
        return self.ask - self.bid

    @property
    def spread_bps(self) -> Decimal:
        """Return bid-ask spread in basis points relative to mid."""
        mid = self.mid
        if mid <= Decimal(0):
            raise TickValidationError(f"cannot compute spread_bps for mid={mid}")
        return (self.spread / mid) * Decimal(10_000)

    def validate(self) -> list[str]:
        """Return a list of schema/domain errors; empty means valid."""
        errors: list[str] = []

        if not isinstance(self.symbol, str) or not self.symbol.strip():
            errors.append("symbol must be a non-empty string")
        if isinstance(self.seq, bool) or not isinstance(self.seq, int) or self.seq < 0:
            errors.append(f"seq must be a non-negative int (got {self.seq!r})")
        if isinstance(self.ts_ms, bool) or not isinstance(self.ts_ms, int) or self.ts_ms <= 0:
            errors.append(f"ts_ms must be a positive int (got {self.ts_ms!r})")

        for label, value in (("bid", self.bid), ("ask", self.ask)):
            if not value.is_finite():
                errors.append(f"{label} is non-finite ({value})")
            elif value <= Decimal(0):
                errors.append(f"{label} must be positive ({value})")

        if not self.size.is_finite():
            errors.append(f"size is non-finite ({self.size})")
        elif self.size < Decimal(0):
            errors.append(f"size must be non-negative ({self.size})")

        if (
            self.bid.is_finite()
            and self.ask.is_finite()
            and self.bid > Decimal(0)
            and self.ask > Decimal(0)
            and self.ask < self.bid
        ):
            errors.append(f"negative spread (bid={self.bid} > ask={self.ask})")

        return errors

    def ensure_valid(self) -> Tick:
        """Raise TickValidationError if this tick violates any domain invariant."""
        errors = self.validate()
        if errors:
            raise TickValidationError("; ".join(errors))
        return self

    @classmethod
    def validated(
        cls,
        *,
        symbol: str,
        seq: int,
        ts_ms: int,
        bid: NumberLike,
        ask: NumberLike,
        size: NumberLike = Decimal("0"),
    ) -> Tick:
        """Construct a Tick and immediately enforce strict validation."""
        return cls(
            symbol=symbol,
            seq=seq,
            ts_ms=ts_ms,
            bid=to_decimal(bid),
            ask=to_decimal(ask),
            size=to_decimal(size),
        ).ensure_valid()


@dataclass(frozen=True, slots=True)
class AnomalyRecord:
    """Single anomaly recorded in the FeedGuard audit ledger."""

    index: int
    symbol: str
    seq: int
    ts_ms: int
    kind: AnomalyKind
    detail: str
    verdict: Verdict


@dataclass(frozen=True, slots=True)
class GuardDecision:
    """Result returned by FeedGuard.process for a single tick."""

    tick: Tick
    verdict: Verdict
    state: CircuitState
    anomalies: tuple[AnomalyKind, ...]
    reasons: tuple[str, ...]

    @property
    def accepted(self) -> bool:
        """Return True only when the tick cleared all checks."""
        return self.verdict is Verdict.ACCEPT
