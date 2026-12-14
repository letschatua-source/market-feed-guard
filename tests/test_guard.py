"""Tests for FeedGuard validation, circuit-breaker state machine, and regressions."""

from __future__ import annotations

from dataclasses import replace
from decimal import Decimal

import pytest

from feedguard.faults import generate_synthetic_stream
from feedguard.guard import FeedGuard, GuardConfig
from feedguard.models import (
    AnomalyKind,
    CircuitState,
    Tick,
    TickValidationError,
    Verdict,
    to_decimal,
)


def _tick(
    *,
    symbol: str = "BTC-USD",
    seq: int = 1,
    ts_ms: int = 1_700_000_000_000,
    bid: str | Decimal | float = "50000.00",
    ask: str | Decimal | float = "50005.00",
    size: str | Decimal | float = "1.0",
) -> Tick:
    return Tick(
        symbol=symbol,
        seq=seq,
        ts_ms=ts_ms,
        bid=to_decimal(bid),
        ask=to_decimal(ask),
        size=to_decimal(size),
    )


def test_to_decimal_and_tick_validation_edge_cases() -> None:
    with pytest.raises(TypeError):
        to_decimal(True)
    with pytest.raises(TickValidationError):
        to_decimal("not-a-number")
    with pytest.raises(TickValidationError):
        Tick.validated(
            symbol="BTC-USD",
            seq=1,
            ts_ms=1000,
            bid=float("nan"),
            ask="100.0",
        )


def test_guard_accepts_clean_stream() -> None:
    stream = generate_synthetic_stream(count=80, seed=42)
    guard = FeedGuard()
    decisions = guard.process_stream(stream)

    assert len(decisions) == 80
    assert all(d.accepted for d in decisions)
    assert guard.state is CircuitState.CLOSED
    assert guard.accepted_ticks == 80
    assert guard.rejected_ticks == 0
    assert guard.halted_ticks == 0
    assert guard.anomalies == ()


@pytest.mark.parametrize(
    "bad_bid",
    [
        Decimal("NaN"),
        Decimal("sNaN"),
        Decimal("Infinity"),
        Decimal("-Infinity"),
        float("nan"),
        float("inf"),
    ],
)
def test_non_finite_decimals_never_raise_invalid_operation(
    bad_bid: Decimal | float,
) -> None:
    """Regression: comparing Decimal('NaN') < 0 raises InvalidOperation if unchecked."""
    guard = FeedGuard()
    assert guard.process(_tick(seq=1, ts_ms=1_000, bid="100.00", ask="100.10")).accepted

    bad_decision = guard.process(_tick(seq=2, ts_ms=1_250, bid=bad_bid, ask="100.10"))
    assert bad_decision.verdict is Verdict.REJECT
    assert AnomalyKind.CORRUPT_VALUE in bad_decision.anomalies

    # Subsequent healthy tick is still processed cleanly.
    recovery = guard.process(_tick(seq=3, ts_ms=1_500, bid="100.02", ask="100.12"))
    assert recovery.accepted


def test_flash_spike_does_not_poison_baseline_price() -> None:
    """Regression: rejected spike ticks must never update last_accepted_mid."""
    guard = FeedGuard(GuardConfig(max_jump_pct=Decimal("0.10")))

    assert guard.process(_tick(seq=1, ts_ms=1_000, bid="100.00", ask="100.10")).accepted

    # +40% upward flash spike -> rejected.
    spike_up = guard.process(_tick(seq=2, ts_ms=1_250, bid="140.00", ask="140.10"))
    assert spike_up.verdict is Verdict.REJECT
    assert spike_up.anomalies == (AnomalyKind.FLASH_SPIKE,)

    # Next normal tick near 100.05 must be accepted, NOT compared against 140.05.
    next_normal = guard.process(_tick(seq=3, ts_ms=1_500, bid="100.02", ask="100.12"))
    assert next_normal.accepted

    # -40% flash crash -> rejected, followed by normal acceptance.
    spike_down = guard.process(_tick(seq=4, ts_ms=1_750, bid="60.00", ask="60.10"))
    assert spike_down.verdict is Verdict.REJECT
    assert spike_down.anomalies == (AnomalyKind.FLASH_SPIKE,)

    after_crash = guard.process(_tick(seq=5, ts_ms=2_000, bid="99.95", ask="100.05"))
    assert after_crash.accepted


def test_timestamp_regression_does_not_poison_clock() -> None:
    """Regression: regressed tick must not move last_ts_ms backward."""
    guard = FeedGuard(GuardConfig(max_staleness_ms=5_000))

    assert guard.process(_tick(seq=1, ts_ms=10_000)).accepted

    # Regresses back to 1_000 ms (9s gap relative to next tick if poisoned!).
    regressed = guard.process(_tick(seq=2, ts_ms=1_000))
    assert regressed.verdict is Verdict.REJECT
    assert regressed.anomalies == (AnomalyKind.TIMESTAMP_REGRESSION,)

    # Normal tick at 10_250 ms should pass without triggering false STALE_FEED.
    resumed = guard.process(_tick(seq=3, ts_ms=10_250))
    assert resumed.accepted


def test_corrupt_tick_with_huge_seq_does_not_poison_seq_watermark() -> None:
    """Regression: a corrupt tick's bogus seq must not block future legitimate seqs."""
    guard = FeedGuard()

    assert guard.process(_tick(seq=5, ts_ms=1_000)).accepted
    corrupt = guard.process(_tick(seq=999_999, ts_ms=1_250, bid=Decimal("NaN")))
    assert corrupt.verdict is Verdict.REJECT
    assert AnomalyKind.CORRUPT_VALUE in corrupt.anomalies

    next_legit = guard.process(_tick(seq=6, ts_ms=1_500))
    assert next_legit.accepted


def test_same_millisecond_burst_vs_frozen_clock() -> None:
    guard = FeedGuard(GuardConfig(max_frozen_ticks=4, max_consecutive_faults=5))

    # Up to 3 ticks sharing one millisecond is normal micro-burst traffic.
    assert guard.process(_tick(seq=1, ts_ms=5_000)).accepted
    assert guard.process(_tick(seq=2, ts_ms=5_000)).accepted
    assert guard.process(_tick(seq=3, ts_ms=5_000)).accepted

    # 4th consecutive identical timestamp trips STALE_FEED.
    stale = guard.process(_tick(seq=4, ts_ms=5_000))
    assert stale.verdict is Verdict.REJECT
    assert stale.anomalies == (AnomalyKind.STALE_FEED,)

    # Advancing the clock clears the frozen counter.
    assert guard.process(_tick(seq=5, ts_ms=5_250)).accepted


def test_multi_symbol_isolation() -> None:
    guard = FeedGuard(GuardConfig(max_jump_pct=Decimal("0.05")))

    stream = [
        _tick(symbol="BTC-USD", seq=1, ts_ms=1_000, bid="50000.00", ask="50005.00"),
        _tick(symbol="ETH-USD", seq=1, ts_ms=1_050, bid="3000.00", ask="3001.00"),
        _tick(symbol="BTC-USD", seq=2, ts_ms=1_250, bid="50010.00", ask="50015.00"),
        _tick(symbol="ETH-USD", seq=2, ts_ms=1_300, bid="3001.00", ask="3002.00"),
    ]
    decisions = guard.process_stream(stream)
    assert all(d.accepted for d in decisions)


def test_circuit_breaker_trips_on_consecutive_faults_and_latches() -> None:
    guard = FeedGuard(GuardConfig(max_consecutive_faults=3, cooldown_ticks=None))

    assert guard.process(_tick(seq=1, ts_ms=1_000)).accepted
    d1 = guard.process(_tick(seq=2, ts_ms=1_250, bid="50010.00", ask="50000.00"))
    d2 = guard.process(_tick(seq=3, ts_ms=1_500, bid="50010.00", ask="50000.00"))
    d3 = guard.process(_tick(seq=4, ts_ms=1_750, bid="50010.00", ask="50000.00"))

    assert d1.verdict is Verdict.REJECT
    assert d2.verdict is Verdict.REJECT
    assert d3.verdict is Verdict.HALT
    assert guard.state is CircuitState.OPEN
    assert guard.trip_count == 1

    # Valid ticks stay halted while latched OPEN.
    latched = guard.process(_tick(seq=5, ts_ms=2_000))
    assert latched.verdict is Verdict.HALT
    assert latched.state is CircuitState.OPEN

    # Operator reset restores CLOSED operation.
    guard.reset()
    assert guard.state is CircuitState.CLOSED
    resumed = guard.process(_tick(seq=6, ts_ms=2_250))
    assert resumed.accepted


def test_circuit_breaker_trips_on_rolling_window_faults() -> None:
    guard = FeedGuard(
        GuardConfig(
            max_consecutive_faults=10,
            fault_window_size=6,
            max_window_faults=3,
        )
    )
    seq = 1
    ts = 1_000
    verdicts: list[Verdict] = []
    for step in range(6):
        is_bad = step in (1, 3, 5)
        tick = _tick(
            seq=seq,
            ts_ms=ts,
            bid="50010.00" if is_bad else "50000.00",
            ask="50000.00" if is_bad else "50005.00",
        )
        verdicts.append(guard.process(tick).verdict)
        seq += 1
        ts += 250

    assert verdicts == [
        Verdict.ACCEPT,
        Verdict.REJECT,
        Verdict.ACCEPT,
        Verdict.REJECT,
        Verdict.ACCEPT,
        Verdict.HALT,
    ]
    assert guard.state is CircuitState.OPEN


def test_cooldown_half_open_relapse_and_recovery() -> None:
    guard = FeedGuard(
        GuardConfig(
            max_consecutive_faults=2,
            cooldown_ticks=2,
            half_open_probe_ticks=2,
        )
    )

    # Trip OPEN on 2 consecutive negative spreads.
    assert guard.process(_tick(seq=1, ts_ms=1_000)).accepted
    assert guard.process(_tick(seq=2, ts_ms=1_250, bid="50010", ask="50000")).verdict is Verdict.REJECT
    trip = guard.process(_tick(seq=3, ts_ms=1_500, bid="50010", ask="50000"))
    assert trip.verdict is Verdict.HALT
    assert guard.state is CircuitState.OPEN

    # Cooldown = 2 halted ticks.
    assert guard.process(_tick(seq=4, ts_ms=1_750)).verdict is Verdict.HALT
    assert guard.process(_tick(seq=5, ts_ms=2_000)).verdict is Verdict.HALT
    assert guard.state is CircuitState.OPEN

    # Next tick enters HALF_OPEN; if it fails, immediately re-trips OPEN.
    bad_probe = guard.process(_tick(seq=6, ts_ms=2_250, bid="50010", ask="50000"))
    assert bad_probe.verdict is Verdict.HALT
    assert bad_probe.state is CircuitState.OPEN
    assert guard.trip_count == 2

    # Wait out cooldown again (2 halted ticks).
    assert guard.process(_tick(seq=7, ts_ms=2_500)).verdict is Verdict.HALT
    assert guard.process(_tick(seq=8, ts_ms=2_750)).verdict is Verdict.HALT

    # Two healthy probes transition HALF_OPEN -> CLOSED.
    probe_1 = guard.process(_tick(seq=9, ts_ms=3_000))
    assert probe_1.accepted
    assert probe_1.state is CircuitState.HALF_OPEN

    probe_2 = guard.process(_tick(seq=10, ts_ms=3_250))
    assert probe_2.accepted
    assert probe_2.state is CircuitState.CLOSED


def test_wide_spread_seq_gap_halt_on_corrupt_and_consumer_lag() -> None:
    guard = FeedGuard(
        GuardConfig(
            max_spread_bps=Decimal("50"),
            allow_seq_gaps=False,
            max_staleness_ms=5_000,
            halt_on_corrupt=True,
            max_consecutive_faults=10,
        )
    )
    assert guard.process(_tick(seq=1, ts_ms=1_000), now_ms=1_100).accepted

    wide = guard.process(_tick(seq=2, ts_ms=1_250, bid="50000.00", ask="50500.00"))
    assert wide.verdict is Verdict.REJECT
    assert AnomalyKind.WIDE_SPREAD in wide.anomalies

    gap = guard.process(_tick(seq=4, ts_ms=1_500))
    assert gap.verdict is Verdict.REJECT
    assert AnomalyKind.SEQ_GAP in gap.anomalies

    lag = guard.process(_tick(seq=5, ts_ms=1_750), now_ms=9_000)
    assert lag.verdict is Verdict.REJECT
    assert AnomalyKind.STALE_FEED in lag.anomalies

    corrupt = guard.process(replace(_tick(seq=6, ts_ms=2_000), size=Decimal("-1")))
    assert corrupt.verdict is Verdict.HALT
    assert AnomalyKind.CORRUPT_VALUE in corrupt.anomalies
    assert guard.state is CircuitState.OPEN


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_jump_pct": "0"},
        {"max_jump_pct": "nan"},
        {"max_spread_bps": "0"},
        {"max_staleness_ms": 0},
        {"max_frozen_ticks": 1},
        {"max_consecutive_faults": 0},
        {"fault_window_size": 0},
        {"max_window_faults": 0},
        {"max_total_faults": 0},
        {"cooldown_ticks": 0},
        {"half_open_probe_ticks": 0},
    ],
)
def test_guard_config_rejects_invalid_thresholds(kwargs: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        GuardConfig(**kwargs)  # type: ignore[arg-type]
