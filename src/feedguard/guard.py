"""Stateful circuit breaker and anomaly ledger for hostile market feeds."""

from __future__ import annotations

from collections import Counter, deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from feedguard.models import (
    AnomalyKind,
    AnomalyRecord,
    CircuitState,
    GuardDecision,
    NumberLike,
    Tick,
    Verdict,
    to_decimal,
)


@dataclass(frozen=True, slots=True)
class GuardConfig:
    """Configuration thresholds for FeedGuard's rejection and halt policy."""

    max_jump_pct: Decimal = Decimal("0.10")
    max_spread_bps: Decimal | None = Decimal("500")
    max_staleness_ms: int = 5_000
    max_frozen_ticks: int = 4
    max_consecutive_faults: int = 3
    fault_window_size: int = 50
    max_window_faults: int | None = 5
    max_total_faults: int | None = None
    cooldown_ticks: int | None = None
    half_open_probe_ticks: int = 3
    allow_seq_gaps: bool = True
    halt_on_corrupt: bool = False

    def __post_init__(self) -> None:
        jump = to_decimal(self.max_jump_pct)
        object.__setattr__(self, "max_jump_pct", jump)
        if not jump.is_finite() or jump <= Decimal(0):
            raise ValueError("max_jump_pct must be finite and > 0")

        if self.max_spread_bps is not None:
            spread = to_decimal(self.max_spread_bps)
            object.__setattr__(self, "max_spread_bps", spread)
            if not spread.is_finite() or spread <= Decimal(0):
                raise ValueError("max_spread_bps must be finite and > 0")

        if self.max_staleness_ms <= 0:
            raise ValueError("max_staleness_ms must be > 0")
        if self.max_frozen_ticks < 2:
            raise ValueError("max_frozen_ticks must be >= 2")
        if self.max_consecutive_faults < 1:
            raise ValueError("max_consecutive_faults must be >= 1")
        if self.fault_window_size < 1:
            raise ValueError("fault_window_size must be >= 1")
        if self.max_window_faults is not None and self.max_window_faults < 1:
            raise ValueError("max_window_faults must be >= 1 when set")
        if self.max_total_faults is not None and self.max_total_faults < 1:
            raise ValueError("max_total_faults must be >= 1 when set")
        if self.cooldown_ticks is not None and self.cooldown_ticks < 1:
            raise ValueError("cooldown_ticks must be >= 1 when set")
        if self.half_open_probe_ticks < 1:
            raise ValueError("half_open_probe_ticks must be >= 1")

    @classmethod
    def from_raw(
        cls,
        *,
        max_jump_pct: NumberLike = Decimal("0.10"),
        max_spread_bps: NumberLike | None = Decimal("500"),
        max_staleness_ms: int = 5_000,
        max_frozen_ticks: int = 4,
        max_consecutive_faults: int = 3,
        fault_window_size: int = 50,
        max_window_faults: int | None = 5,
        max_total_faults: int | None = None,
        cooldown_ticks: int | None = None,
        half_open_probe_ticks: int = 3,
        allow_seq_gaps: bool = True,
        halt_on_corrupt: bool = False,
    ) -> GuardConfig:
        """Build a GuardConfig from strings, floats, or Decimals."""
        return cls(
            max_jump_pct=to_decimal(max_jump_pct),
            max_spread_bps=(
                to_decimal(max_spread_bps) if max_spread_bps is not None else None
            ),
            max_staleness_ms=max_staleness_ms,
            max_frozen_ticks=max_frozen_ticks,
            max_consecutive_faults=max_consecutive_faults,
            fault_window_size=fault_window_size,
            max_window_faults=max_window_faults,
            max_total_faults=max_total_faults,
            cooldown_ticks=cooldown_ticks,
            half_open_probe_ticks=half_open_probe_ticks,
            allow_seq_gaps=allow_seq_gaps,
            halt_on_corrupt=halt_on_corrupt,
        )


@dataclass(slots=True)
class _SymbolState:
    last_accepted_mid: Decimal | None = None
    last_ts_ms: int | None = None
    last_valid_seq: int | None = None
    identical_ts_count: int = 0


@dataclass(frozen=True, slots=True)
class GuardSummary:
    """Structured summary produced after evaluating a tick stream."""

    final_state: CircuitState
    total_ticks: int
    accepted_ticks: int
    rejected_ticks: int
    halted_ticks: int
    trip_count: int
    first_halt_index: int | None
    counts_by_kind: dict[AnomalyKind, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize summary to plain JSON-safe primitives."""
        return {
            "final_state": self.final_state.value,
            "total_ticks": self.total_ticks,
            "accepted_ticks": self.accepted_ticks,
            "rejected_ticks": self.rejected_ticks,
            "halted_ticks": self.halted_ticks,
            "trip_count": self.trip_count,
            "first_halt_index": self.first_halt_index,
            "counts_by_kind": {k.value: v for k, v in self.counts_by_kind.items()},
        }


class FeedGuard:
    """Stateful market-data validator and circuit breaker.

    Every tick receives an explicit verdict:
    - ``ACCEPT``: safe for downstream consumers; updates baseline price/clock state.
    - ``REJECT``: anomalous tick filtered out; breaker remains ``CLOSED``.
    - ``HALT``: breaker tripped ``OPEN`` (or is currently ``OPEN``); stop consuming.
    """

    def __init__(self, config: GuardConfig | None = None) -> None:
        self._config = config or GuardConfig()
        self._state = CircuitState.CLOSED
        self._symbols: dict[str, _SymbolState] = {}
        self._ledger: list[AnomalyRecord] = []
        self._recent_outcomes: deque[int] = deque(
            maxlen=self._config.fault_window_size
        )
        self._total_ticks = 0
        self._accepted_ticks = 0
        self._rejected_ticks = 0
        self._halted_ticks = 0
        self._consecutive_faults = 0
        self._total_faults = 0
        self._trip_count = 0
        self._open_ticks_elapsed = 0
        self._half_open_successes = 0
        self._first_halt_index: int | None = None

    @property
    def config(self) -> GuardConfig:
        return self._config

    @property
    def state(self) -> CircuitState:
        return self._state

    @property
    def anomalies(self) -> tuple[AnomalyRecord, ...]:
        return tuple(self._ledger)

    @property
    def total_ticks(self) -> int:
        return self._total_ticks

    @property
    def accepted_ticks(self) -> int:
        return self._accepted_ticks

    @property
    def rejected_ticks(self) -> int:
        return self._rejected_ticks

    @property
    def halted_ticks(self) -> int:
        return self._halted_ticks

    @property
    def trip_count(self) -> int:
        return self._trip_count

    def reset(self, *, clear_ledger: bool = False) -> None:
        """Reset circuit breaker back to CLOSED and clear fault counters."""
        self._state = CircuitState.CLOSED
        self._consecutive_faults = 0
        self._total_faults = 0
        self._open_ticks_elapsed = 0
        self._half_open_successes = 0
        self._recent_outcomes.clear()
        for sym in self._symbols.values():
            sym.identical_ts_count = 0
            sym.last_ts_ms = None
        if clear_ledger:
            self._ledger.clear()

    def process(self, tick: Tick, *, now_ms: int | None = None) -> GuardDecision:
        """Evaluate a single tick through validation and circuit-breaker policy."""
        idx = self._total_ticks
        self._total_ticks += 1

        if self._state is CircuitState.OPEN:
            cooldown = self._config.cooldown_ticks
            if cooldown is not None and self._open_ticks_elapsed >= cooldown:
                self._enter_half_open()
            else:
                self._halted_ticks += 1
                self._open_ticks_elapsed += 1
                return GuardDecision(
                    tick=tick,
                    verdict=Verdict.HALT,
                    state=self._state,
                    anomalies=(),
                    reasons=("circuit breaker is OPEN",),
                )

        findings, mid, symbol_state, seq_ok, ts_ok = self._inspect_tick(
            tick, now_ms=now_ms
        )
        anomaly_kinds = tuple(dict.fromkeys(kind for kind, _ in findings))
        reasons = tuple(detail for _, detail in findings)

        if anomaly_kinds:
            verdict = self._handle_faults(idx, anomaly_kinds)
        else:
            verdict = self._handle_clean_tick()

        self._update_symbol_state(
            tick=tick,
            sym=symbol_state,
            anomalies=anomaly_kinds,
            mid=mid,
            seq_ok=seq_ok,
            ts_ok=ts_ok,
            accepted=(verdict is Verdict.ACCEPT),
        )

        for kind, detail in findings:
            self._ledger.append(
                AnomalyRecord(
                    index=idx,
                    symbol=tick.symbol,
                    seq=tick.seq,
                    ts_ms=tick.ts_ms,
                    kind=kind,
                    detail=detail,
                    verdict=verdict,
                )
            )

        return GuardDecision(
            tick=tick,
            verdict=verdict,
            state=self._state,
            anomalies=anomaly_kinds,
            reasons=reasons,
        )

    def process_stream(
        self,
        ticks: Iterable[Tick],
        *,
        now_ms_fn: Callable[[Tick], int] | None = None,
    ) -> list[GuardDecision]:
        """Process an iterable of ticks in order and return all decisions."""
        decisions: list[GuardDecision] = []
        for tick in ticks:
            now_ms = now_ms_fn(tick) if now_ms_fn is not None else None
            decisions.append(self.process(tick, now_ms=now_ms))
        return decisions

    def counts_by_kind(self) -> dict[AnomalyKind, int]:
        """Count recorded anomalies grouped by AnomalyKind."""
        counter = Counter(record.kind for record in self._ledger)
        return dict(counter)

    def summary(self) -> GuardSummary:
        """Build an immutable GuardSummary snapshot of the session."""
        return GuardSummary(
            final_state=self._state,
            total_ticks=self._total_ticks,
            accepted_ticks=self._accepted_ticks,
            rejected_ticks=self._rejected_ticks,
            halted_ticks=self._halted_ticks,
            trip_count=self._trip_count,
            first_halt_index=self._first_halt_index,
            counts_by_kind=self.counts_by_kind(),
        )

    def _enter_half_open(self) -> None:
        self._state = CircuitState.HALF_OPEN
        self._half_open_successes = 0
        # Clear cached clock state on probe entry so an outage gap that triggered
        # OPEN does not immediately re-trip the first recovery probe, while
        # retaining last_accepted_mid to guard against recovery price spikes.
        for sym in self._symbols.values():
            sym.last_ts_ms = None
            sym.identical_ts_count = 0

    def _handle_clean_tick(self) -> Verdict:
        self._consecutive_faults = 0
        self._recent_outcomes.append(0)
        self._accepted_ticks += 1

        if self._state is CircuitState.HALF_OPEN:
            self._half_open_successes += 1
            if self._half_open_successes >= self._config.half_open_probe_ticks:
                self._state = CircuitState.CLOSED
                self._half_open_successes = 0

        return Verdict.ACCEPT

    def _handle_faults(
        self, idx: int, anomaly_kinds: tuple[AnomalyKind, ...]
    ) -> Verdict:
        if self._state is CircuitState.HALF_OPEN:
            self._trip_open(idx)
            return Verdict.HALT

        self._consecutive_faults += 1
        self._total_faults += 1
        self._recent_outcomes.append(1)

        if self._should_trip(anomaly_kinds):
            self._trip_open(idx)
            return Verdict.HALT

        self._rejected_ticks += 1
        return Verdict.REJECT

    def _should_trip(self, anomaly_kinds: tuple[AnomalyKind, ...]) -> bool:
        if self._consecutive_faults >= self._config.max_consecutive_faults:
            return True
        if (
            self._config.max_window_faults is not None
            and sum(self._recent_outcomes) >= self._config.max_window_faults
        ):
            return True
        if (
            self._config.max_total_faults is not None
            and self._total_faults >= self._config.max_total_faults
        ):
            return True
        if self._config.halt_on_corrupt and AnomalyKind.CORRUPT_VALUE in anomaly_kinds:
            return True
        return False

    def _trip_open(self, idx: int) -> None:
        self._state = CircuitState.OPEN
        self._trip_count += 1
        self._open_ticks_elapsed = 0
        self._half_open_successes = 0
        self._halted_ticks += 1
        if self._first_halt_index is None:
            self._first_halt_index = idx

    def _inspect_tick(
        self, tick: Tick, *, now_ms: int | None
    ) -> tuple[list[tuple[AnomalyKind, str]], Decimal | None, _SymbolState | None, bool, bool]:
        findings: list[tuple[AnomalyKind, str]] = []

        symbol_ok = isinstance(tick.symbol, str) and bool(tick.symbol.strip())
        if not symbol_ok:
            findings.append((AnomalyKind.CORRUPT_VALUE, "blank symbol"))

        seq_ok = (
            not isinstance(tick.seq, bool)
            and isinstance(tick.seq, int)
            and tick.seq >= 0
        )
        if not seq_ok:
            findings.append(
                (AnomalyKind.CORRUPT_VALUE, f"invalid seq ({tick.seq!r})")
            )

        ts_ok = (
            not isinstance(tick.ts_ms, bool)
            and isinstance(tick.ts_ms, int)
            and tick.ts_ms > 0
        )
        if not ts_ok:
            findings.append(
                (AnomalyKind.CORRUPT_VALUE, f"invalid ts_ms ({tick.ts_ms!r})")
            )

        # Always check is_finite() BEFORE comparing Decimals, because comparisons
        # against Decimal("NaN") raise decimal.InvalidOperation in Python.
        bid_ok = tick.bid.is_finite() and tick.bid > Decimal(0)
        ask_ok = tick.ask.is_finite() and tick.ask > Decimal(0)
        if not tick.bid.is_finite():
            findings.append(
                (AnomalyKind.CORRUPT_VALUE, f"non-finite bid ({tick.bid})")
            )
        elif tick.bid <= Decimal(0):
            findings.append(
                (AnomalyKind.CORRUPT_VALUE, f"non-positive bid ({tick.bid})")
            )

        if not tick.ask.is_finite():
            findings.append(
                (AnomalyKind.CORRUPT_VALUE, f"non-finite ask ({tick.ask})")
            )
        elif tick.ask <= Decimal(0):
            findings.append(
                (AnomalyKind.CORRUPT_VALUE, f"non-positive ask ({tick.ask})")
            )

        if not tick.size.is_finite():
            findings.append(
                (AnomalyKind.CORRUPT_VALUE, f"non-finite size ({tick.size})")
            )
        elif tick.size < Decimal(0):
            findings.append(
                (AnomalyKind.CORRUPT_VALUE, f"negative size ({tick.size})")
            )

        mid: Decimal | None = None
        has_negative_spread = False
        if bid_ok and ask_ok:
            if tick.ask < tick.bid:
                has_negative_spread = True
                findings.append(
                    (
                        AnomalyKind.NEGATIVE_SPREAD,
                        f"crossed quote (bid={tick.bid} > ask={tick.ask})",
                    )
                )
            else:
                mid = (tick.bid + tick.ask) / Decimal(2)
                if self._config.max_spread_bps is not None:
                    spread_bps = ((tick.ask - tick.bid) / mid) * Decimal(10_000)
                    if spread_bps > self._config.max_spread_bps:
                        findings.append(
                            (
                                AnomalyKind.WIDE_SPREAD,
                                f"spread {spread_bps:.2f} bps exceeds {self._config.max_spread_bps} bps",
                            )
                        )

        sym: _SymbolState | None = None
        if symbol_ok:
            sym = self._symbols.setdefault(tick.symbol.strip(), _SymbolState())
            if seq_ok and sym.last_valid_seq is not None:
                if tick.seq <= sym.last_valid_seq:
                    findings.append(
                        (
                            AnomalyKind.DUPLICATE_SEQ,
                            f"seq={tick.seq} <= last_seq={sym.last_valid_seq}",
                        )
                    )
                elif (
                    not self._config.allow_seq_gaps
                    and tick.seq > sym.last_valid_seq + 1
                ):
                    findings.append(
                        (
                            AnomalyKind.SEQ_GAP,
                            f"seq={tick.seq} jumped from {sym.last_valid_seq}",
                        )
                    )

            if ts_ok:
                if (
                    now_ms is not None
                    and now_ms - tick.ts_ms > self._config.max_staleness_ms
                ):
                    lag = now_ms - tick.ts_ms
                    findings.append(
                        (
                            AnomalyKind.STALE_FEED,
                            f"consumer lag {lag} ms > {self._config.max_staleness_ms} ms",
                        )
                    )

                if sym.last_ts_ms is not None:
                    if tick.ts_ms < sym.last_ts_ms:
                        findings.append(
                            (
                                AnomalyKind.TIMESTAMP_REGRESSION,
                                f"ts_ms={tick.ts_ms} < last_ts={sym.last_ts_ms}",
                            )
                        )
                    else:
                        gap = tick.ts_ms - sym.last_ts_ms
                        if gap > self._config.max_staleness_ms:
                            findings.append(
                                (
                                    AnomalyKind.STALE_FEED,
                                    f"silence gap {gap} ms > {self._config.max_staleness_ms} ms",
                                )
                            )
                        if (
                            tick.ts_ms == sym.last_ts_ms
                            and sym.identical_ts_count + 1 >= self._config.max_frozen_ticks
                        ):
                            findings.append(
                                (
                                    AnomalyKind.STALE_FEED,
                                    f"timestamp frozen at {tick.ts_ms} for {sym.identical_ts_count + 1} ticks",
                                )
                            )

            if (
                mid is not None
                and not has_negative_spread
                and sym.last_accepted_mid is not None
            ):
                rel_jump = abs(mid - sym.last_accepted_mid) / sym.last_accepted_mid
                if rel_jump > self._config.max_jump_pct:
                    pct_display = (rel_jump * Decimal(100)).quantize(Decimal("0.01"))
                    findings.append(
                        (
                            AnomalyKind.FLASH_SPIKE,
                            f"mid jump {pct_display}% ({sym.last_accepted_mid} -> {mid})",
                        )
                    )

        return findings, mid, sym, seq_ok, ts_ok

    @staticmethod
    def _update_symbol_state(
        *,
        tick: Tick,
        sym: _SymbolState | None,
        anomalies: tuple[AnomalyKind, ...],
        mid: Decimal | None,
        seq_ok: bool,
        ts_ok: bool,
        accepted: bool,
    ) -> None:
        if sym is None:
            return

        has_corrupt = AnomalyKind.CORRUPT_VALUE in anomalies
        if not has_corrupt and seq_ok:
            if sym.last_valid_seq is None or tick.seq > sym.last_valid_seq:
                sym.last_valid_seq = tick.seq

        if not has_corrupt and ts_ok and AnomalyKind.TIMESTAMP_REGRESSION not in anomalies:
            if sym.last_ts_ms is None or tick.ts_ms > sym.last_ts_ms:
                sym.last_ts_ms = tick.ts_ms
                sym.identical_ts_count = 1
            elif tick.ts_ms == sym.last_ts_ms:
                sym.identical_ts_count += 1

        # Never update the reference price from a rejected or halted tick, or a
        # single flash spike will poison the baseline for every valid tick after it.
        if accepted and mid is not None:
            sym.last_accepted_mid = mid
