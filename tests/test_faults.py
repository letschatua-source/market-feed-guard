"""Tests for deterministic stream generation and hostile fault injectors."""

from __future__ import annotations

import random
from decimal import Decimal

import pytest

from feedguard.faults import (
    CorruptValueFault,
    DuplicateSeqFault,
    FlashSpikeFault,
    NegativeSpreadFault,
    StaleFeedFault,
    TimestampRegressionFault,
    generate_synthetic_stream,
    inject_scenario,
)
from feedguard.guard import FeedGuard
from feedguard.models import AnomalyKind, Tick


def test_generate_synthetic_stream_is_deterministic_and_valid() -> None:
    stream_a = generate_synthetic_stream(symbol="BTC-USD", count=50, seed=123)
    stream_b = generate_synthetic_stream(symbol="BTC-USD", count=50, seed=123)
    stream_c = generate_synthetic_stream(symbol="BTC-USD", count=50, seed=999)

    assert stream_a == stream_b
    assert stream_a != stream_c
    assert len(stream_a) == 50

    for idx, tick in enumerate(stream_a):
        tick.ensure_valid()
        assert tick.symbol == "BTC-USD"
        assert tick.seq == idx + 1
        assert tick.ask > tick.bid
        if idx > 0:
            assert tick.ts_ms > stream_a[idx - 1].ts_ms


@pytest.mark.parametrize(
    "kwargs",
    [
        {"count": 0},
        {"symbol": "   "},
        {"start_seq": -1},
        {"start_ts_ms": 0},
        {"step_ms": 0},
        {"start_price": "0"},
        {"tick_size": "-0.01"},
    ],
)
def test_generate_synthetic_stream_rejects_invalid_args(kwargs: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        generate_synthetic_stream(**kwargs)  # type: ignore[arg-type]


def test_fault_injectors_do_not_mutate_input_stream() -> None:
    base = generate_synthetic_stream(count=30, seed=7)
    snapshot = list(base)
    injectors = [
        StaleFeedFault(at_index=10),
        NegativeSpreadFault(at_index=10),
        TimestampRegressionFault(at_index=10),
        FlashSpikeFault(at_index=10),
        DuplicateSeqFault(at_index=10),
        CorruptValueFault(kind="nan", at_index=10),
    ]
    for fault in injectors:
        mutated = fault.apply(base, random.Random(7))
        assert base == snapshot
        assert mutated != snapshot


def test_stale_feed_fault_freezes_and_shifts_timestamps() -> None:
    base = generate_synthetic_stream(count=20, seed=42)
    faulted = StaleFeedFault(stall_ms=10_000, frozen_ticks=4, at_index=6).apply(
        base, random.Random(42)
    )

    anchor = base[5]
    for pos in range(6, 10):
        assert faulted[pos].ts_ms == anchor.ts_ms
        assert faulted[pos].bid == anchor.bid
        assert faulted[pos].ask == anchor.ask
        assert faulted[pos].seq == base[pos].seq

    # Post-outage ticks resume with +10_000 ms offset.
    assert faulted[10].ts_ms == base[10].ts_ms + 10_000


def test_negative_spread_fault_preserves_fx_and_crypto_precision() -> None:
    fx_stream = generate_synthetic_stream(
        symbol="EURUSD",
        count=10,
        start_price="1.08500",
        tick_size="0.00001",
        seed=11,
    )
    fx_faulted = NegativeSpreadFault(inversion_bps=20, at_index=4).apply(
        fx_stream, random.Random(11)
    )
    bad = fx_faulted[4]
    assert bad.bid > bad.ask > Decimal("0")
    assert bad.bid < Decimal("1.10")
    assert "negative spread" in bad.validate()[0]


def test_timestamp_regression_fault_clamps_to_positive_ms() -> None:
    tiny_ts_stream = [
        Tick.validated(
            symbol="TEST",
            seq=i,
            ts_ms=100 + i * 50,
            bid="10.00",
            ask="10.01",
        )
        for i in range(5)
    ]
    faulted = TimestampRegressionFault(regression_ms=5_000, at_index=2).apply(
        tiny_ts_stream, random.Random(1)
    )
    assert faulted[2].ts_ms == 1
    assert faulted[2].ts_ms < faulted[1].ts_ms


@pytest.mark.parametrize(
    ("direction", "expected_higher"),
    [("up", True), ("down", False)],
)
def test_flash_spike_fault_up_and_down(direction: str, expected_higher: bool) -> None:
    base = generate_synthetic_stream(count=15, seed=3)
    faulted = FlashSpikeFault(
        spike_pct="0.30",
        direction=direction,  # type: ignore[arg-type]
        at_index=7,
    ).apply(base, random.Random(3))

    if expected_higher:
        assert faulted[7].mid > base[7].mid * Decimal("1.29")
    else:
        assert faulted[7].mid < base[7].mid * Decimal("0.71")
    assert faulted[7].ask > faulted[7].bid > Decimal("0")


def test_duplicate_seq_fault_inserts_without_timestamp_regression() -> None:
    base = generate_synthetic_stream(count=12, seed=5)
    faulted = DuplicateSeqFault(count=2, ts_offset_ms=5, at_index=6).apply(
        base, random.Random(5)
    )
    assert len(faulted) == 14
    assert faulted[5].seq == faulted[6].seq == faulted[7].seq
    assert faulted[5].ts_ms <= faulted[6].ts_ms <= faulted[7].ts_ms <= faulted[8].ts_ms


@pytest.mark.parametrize(
    "kind",
    ["nan", "inf", "neg_inf", "negative_price", "zero_price", "bad_seq", "bad_ts"],
)
def test_corrupt_value_fault_kinds(kind: str) -> None:
    base = generate_synthetic_stream(count=8, seed=9)
    faulted = CorruptValueFault(kind=kind, at_index=3).apply(base, random.Random(9))  # type: ignore[arg-type]
    assert faulted[3].validate()


def test_chaos_scenario_exercises_all_six_fault_classes() -> None:
    base = generate_synthetic_stream(count=120, seed=42)
    hostile = inject_scenario(base, "chaos", seed=42)

    guard = FeedGuard()
    guard.process_stream(hostile)
    counts = guard.counts_by_kind()

    expected_kinds = {
        AnomalyKind.CORRUPT_VALUE,
        AnomalyKind.DUPLICATE_SEQ,
        AnomalyKind.NEGATIVE_SPREAD,
        AnomalyKind.TIMESTAMP_REGRESSION,
        AnomalyKind.FLASH_SPIKE,
        AnomalyKind.STALE_FEED,
    }
    assert expected_kinds.issubset(counts.keys())
