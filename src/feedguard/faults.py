"""Deterministic synthetic stream generator and hostile fault injectors."""

from __future__ import annotations

import random
from abc import ABC, abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import ClassVar, Literal

from feedguard.models import NumberLike, Tick, to_decimal

SCENARIOS: tuple[str, ...] = (
    "clean",
    "stale",
    "negative-spread",
    "timestamp-regression",
    "flash-spike",
    "duplicate-seq",
    "corrupt-value",
    "chaos",
)


def _infer_quantum(tick: Tick) -> Decimal:
    """Infer a sensible decimal quantization step from bid/ask precision."""
    exponents = [
        exp
        for val in (tick.bid, tick.ask)
        if val.is_finite() and isinstance((exp := val.as_tuple().exponent), int)
    ]
    min_exp = min(exponents) if exponents else -2
    return Decimal(10) ** min(min_exp, -2)


def generate_synthetic_stream(
    *,
    symbol: str = "BTC-USD",
    count: int = 120,
    start_price: NumberLike = Decimal("50000.00"),
    start_ts_ms: int = 1_700_000_000_000,
    start_seq: int = 1,
    step_ms: int = 250,
    tick_size: NumberLike = Decimal("0.01"),
    seed: int = 42,
) -> list[Tick]:
    """Generate a deterministic, schema-valid L1 quote stream."""
    if not symbol.strip():
        raise ValueError("symbol must be non-empty")
    if count < 1:
        raise ValueError("count must be >= 1")
    if start_seq < 0:
        raise ValueError("start_seq must be >= 0")
    if start_ts_ms <= 0:
        raise ValueError("start_ts_ms must be > 0")
    if step_ms < 1:
        raise ValueError("step_ms must be >= 1")

    price = to_decimal(start_price)
    quantum = to_decimal(tick_size)
    if not price.is_finite() or price <= Decimal(0):
        raise ValueError("start_price must be finite and positive")
    if not quantum.is_finite() or quantum <= Decimal(0):
        raise ValueError("tick_size must be finite and positive")

    rng = random.Random(seed)
    ticks: list[Tick] = []
    ts_ms = start_ts_ms
    min_step = max(1, step_ms // 2)
    max_step = max(min_step, step_ms + step_ms // 2)

    for offset in range(count):
        if offset > 0:
            ts_ms += rng.randint(min_step, max_step)
            bps_move = Decimal(str(round(rng.uniform(-4.0, 4.0), 3)))
            candidate = (price * (Decimal(1) + bps_move / Decimal(10_000))).quantize(
                quantum
            )
            price = max(quantum * Decimal(10), candidate)

        half_spread_bps = Decimal(str(round(rng.uniform(1.0, 3.0), 2)))
        half_spread = max(
            quantum,
            (price * half_spread_bps / Decimal(10_000)).quantize(quantum),
        )
        bid = max(quantum, (price - half_spread).quantize(quantum))
        ask = max(bid + quantum, (price + half_spread).quantize(quantum))
        size = Decimal(str(round(rng.uniform(0.05, 3.5), 4)))

        ticks.append(
            Tick.validated(
                symbol=symbol,
                seq=start_seq + offset,
                ts_ms=ts_ms,
                bid=bid,
                ask=ask,
                size=size,
            )
        )

    return ticks


class FeedFault(ABC):
    """Base interface for deterministic market-feed fault injectors."""

    name: ClassVar[str]

    @abstractmethod
    def apply(self, ticks: Sequence[Tick], rng: random.Random) -> list[Tick]:
        """Return a new tick list with this fault injected."""

    @staticmethod
    def _resolve_index(
        ticks_len: int,
        at_index: int | None,
        rng: random.Random,
        *,
        min_index: int = 1,
        reserve_tail: int = 0,
    ) -> int:
        if ticks_len <= min_index:
            raise ValueError(
                f"stream length {ticks_len} is too short for {min_index=}"
            )
        if at_index is not None:
            if not (min_index <= at_index < ticks_len):
                raise ValueError(
                    f"at_index={at_index} out of bounds [{min_index}, {ticks_len - 1}]"
                )
            return at_index

        max_index = max(min_index, ticks_len - 1 - reserve_tail)
        return rng.randint(min_index, max_index)


@dataclass(frozen=True, slots=True)
class StaleFeedFault(FeedFault):
    """Freeze timestamps/quotes and/or inject a silent feed blackout gap."""

    name: ClassVar[str] = "stale"
    stall_ms: int = 12_000
    frozen_ticks: int = 5
    at_index: int | None = None

    def __post_init__(self) -> None:
        if self.stall_ms < 0:
            raise ValueError("stall_ms must be >= 0")
        if self.frozen_ticks < 0:
            raise ValueError("frozen_ticks must be >= 0")
        if self.stall_ms == 0 and self.frozen_ticks < 2:
            raise ValueError("StaleFeedFault requires stall_ms > 0 or frozen_ticks >= 2")

    def apply(self, ticks: Sequence[Tick], rng: random.Random) -> list[Tick]:
        out = list(ticks)
        idx = self._resolve_index(
            len(out),
            self.at_index,
            rng,
            min_index=1,
            reserve_tail=max(0, self.frozen_ticks),
        )
        anchor = out[idx - 1]
        frozen_end = min(len(out), idx + self.frozen_ticks)

        for pos in range(idx, frozen_end):
            out[pos] = replace(
                out[pos],
                ts_ms=anchor.ts_ms,
                bid=anchor.bid,
                ask=anchor.ask,
            )

        if self.stall_ms > 0:
            resume_start = frozen_end if self.frozen_ticks > 0 else idx
            for pos in range(resume_start, len(out)):
                out[pos] = replace(out[pos], ts_ms=out[pos].ts_ms + self.stall_ms)

        return out


@dataclass(frozen=True, slots=True)
class NegativeSpreadFault(FeedFault):
    """Cross the order book so bid > ask while keeping prices positive."""

    name: ClassVar[str] = "negative-spread"
    inversion_bps: int = 30
    at_index: int | None = None

    def __post_init__(self) -> None:
        if self.inversion_bps <= 0:
            raise ValueError("inversion_bps must be > 0")

    def apply(self, ticks: Sequence[Tick], rng: random.Random) -> list[Tick]:
        out = list(ticks)
        idx = self._resolve_index(len(out), self.at_index, rng, min_index=0)
        target = out[idx]
        quantum = _infer_quantum(target)
        mid = target.mid
        half_inv = max(
            quantum,
            (mid * Decimal(self.inversion_bps) / Decimal(20_000)).quantize(quantum),
        )
        new_ask = max(quantum, (mid - half_inv).quantize(quantum))
        new_bid = max(new_ask + quantum, (mid + half_inv).quantize(quantum))
        out[idx] = replace(target, bid=new_bid, ask=new_ask)
        return out


@dataclass(frozen=True, slots=True)
class TimestampRegressionFault(FeedFault):
    """Deliver a tick whose timestamp jumps backward relative to prior tick."""

    name: ClassVar[str] = "timestamp-regression"
    regression_ms: int = 3_000
    at_index: int | None = None

    def __post_init__(self) -> None:
        if self.regression_ms <= 0:
            raise ValueError("regression_ms must be > 0")

    def apply(self, ticks: Sequence[Tick], rng: random.Random) -> list[Tick]:
        out = list(ticks)
        idx = self._resolve_index(len(out), self.at_index, rng, min_index=1)
        prev_ts = out[idx - 1].ts_ms
        if prev_ts <= 1:
            raise ValueError("cannot regress timestamp below 1 ms")
        regressed = max(1, prev_ts - self.regression_ms)
        out[idx] = replace(out[idx], ts_ms=regressed)
        return out


@dataclass(frozen=True, slots=True)
class FlashSpikeFault(FeedFault):
    """Inject a single-tick unphysical price jump."""

    name: ClassVar[str] = "flash-spike"
    spike_pct: NumberLike = Decimal("0.25")
    direction: Literal["up", "down", "random"] = "up"
    at_index: int | None = None

    def __post_init__(self) -> None:
        pct = to_decimal(self.spike_pct)
        object.__setattr__(self, "spike_pct", pct)
        if not pct.is_finite() or pct <= Decimal(0):
            raise ValueError("spike_pct must be finite and > 0")
        if self.direction in ("down", "random") and pct >= Decimal(1):
            raise ValueError("spike_pct must be < 1.0 when downward spikes are enabled")

    def apply(self, ticks: Sequence[Tick], rng: random.Random) -> list[Tick]:
        out = list(ticks)
        idx = self._resolve_index(len(out), self.at_index, rng, min_index=1)
        target = out[idx]
        quantum = _infer_quantum(target)
        pct = to_decimal(self.spike_pct)

        direction = self.direction
        if direction == "random":
            direction = rng.choice(["up", "down"])

        factor = Decimal(1) + pct if direction == "up" else Decimal(1) - pct
        new_bid = max(quantum, (target.bid * factor).quantize(quantum))
        new_ask = max(new_bid + quantum, (target.ask * factor).quantize(quantum))
        out[idx] = replace(target, bid=new_bid, ask=new_ask)
        return out


@dataclass(frozen=True, slots=True)
class DuplicateSeqFault(FeedFault):
    """Replay a previously emitted sequence number into the stream."""

    name: ClassVar[str] = "duplicate-seq"
    count: int = 1
    ts_offset_ms: int = 0
    at_index: int | None = None

    def __post_init__(self) -> None:
        if self.count < 1:
            raise ValueError("count must be >= 1")
        if self.ts_offset_ms < 0:
            raise ValueError("ts_offset_ms must be >= 0")

    def apply(self, ticks: Sequence[Tick], rng: random.Random) -> list[Tick]:
        out = list(ticks)
        idx = self._resolve_index(len(out), self.at_index, rng, min_index=1)
        prev = out[idx - 1]
        next_ts = out[idx].ts_ms
        dup_ts = min(prev.ts_ms + self.ts_offset_ms, next_ts)
        duplicates = [replace(prev, ts_ms=dup_ts) for _ in range(self.count)]
        return [*out[:idx], *duplicates, *out[idx:]]


CorruptKind = Literal[
    "nan",
    "inf",
    "neg_inf",
    "negative_price",
    "zero_price",
    "bad_seq",
    "bad_ts",
    "random",
]

_RANDOM_CORRUPT_KINDS: tuple[CorruptKind, ...] = (
    "nan",
    "inf",
    "neg_inf",
    "negative_price",
    "zero_price",
)


@dataclass(frozen=True, slots=True)
class CorruptValueFault(FeedFault):
    """Corrupt numeric or structural fields (NaN, Inf, negative price, bad metadata)."""

    name: ClassVar[str] = "corrupt-value"
    kind: CorruptKind = "random"
    at_index: int | None = None

    def apply(self, ticks: Sequence[Tick], rng: random.Random) -> list[Tick]:
        out = list(ticks)
        idx = self._resolve_index(len(out), self.at_index, rng, min_index=0)
        target = out[idx]
        chosen = self.kind
        if chosen == "random":
            chosen = rng.choice(_RANDOM_CORRUPT_KINDS)

        if chosen == "nan":
            mutated = replace(target, bid=Decimal("NaN"))
        elif chosen == "inf":
            mutated = replace(target, ask=Decimal("Infinity"))
        elif chosen == "neg_inf":
            mutated = replace(target, bid=Decimal("-Infinity"))
        elif chosen == "negative_price":
            mutated = replace(target, bid=Decimal("-1.00"))
        elif chosen == "zero_price":
            mutated = replace(target, bid=Decimal("0"), ask=Decimal("0"))
        elif chosen == "bad_seq":
            mutated = replace(target, seq=-1)
        elif chosen == "bad_ts":
            mutated = replace(target, ts_ms=0)
        else:
            raise ValueError(f"unknown corrupt kind: {chosen!r}")

        out[idx] = mutated
        return out


def _spaced_indices(stream_len: int, count: int, *, min_index: int = 1) -> list[int]:
    """Pick evenly spaced fault indices that leave healthy ticks between faults."""
    usable = stream_len - min_index
    if count < 1:
        raise ValueError("fault_count must be >= 1")
    if usable < count:
        raise ValueError(
            f"stream length {stream_len} too short for {count} non-overlapping faults"
        )
    step = usable / (count + 1)
    indices: list[int] = []
    for k in range(1, count + 1):
        idx = min(stream_len - 1, max(min_index, int(round(min_index + k * step))))
        if indices and idx <= indices[-1]:
            idx = min(stream_len - 1, indices[-1] + 1)
        indices.append(idx)
    return indices


def inject_scenario(
    ticks: Sequence[Tick],
    scenario: str,
    *,
    seed: int = 42,
    fault_count: int = 1,
) -> list[Tick]:
    """Apply a named single-fault scenario or full chaos suite deterministically."""
    if scenario not in SCENARIOS:
        raise ValueError(f"unknown scenario {scenario!r}; expected one of {SCENARIOS}")

    rng = random.Random(seed)
    out = list(ticks)
    if scenario == "clean":
        return out

    if scenario == "chaos":
        n = len(out)
        if n < 24:
            raise ValueError("chaos scenario requires at least 24 ticks")
        # Ordered chronologically, then applied in descending index order so
        # sequence insertions never shift downstream injection offsets.
        plan: list[tuple[int, FeedFault]] = [
            (max(2, int(n * 0.12)), CorruptValueFault(kind="nan")),
            (max(4, int(n * 0.26)), DuplicateSeqFault(count=1)),
            (max(6, int(n * 0.40)), NegativeSpreadFault()),
            (max(8, int(n * 0.54)), TimestampRegressionFault()),
            (max(10, int(n * 0.68)), FlashSpikeFault(direction="up")),
            (min(n - 6, int(n * 0.82)), StaleFeedFault(stall_ms=12_000, frozen_ticks=5)),
        ]
        for idx, fault in reversed(plan):
            out = replace(fault, at_index=idx).apply(out, rng)
        return out

    factory_map: dict[str, type[FeedFault]] = {
        "stale": StaleFeedFault,
        "negative-spread": NegativeSpreadFault,
        "timestamp-regression": TimestampRegressionFault,
        "flash-spike": FlashSpikeFault,
        "duplicate-seq": DuplicateSeqFault,
        "corrupt-value": CorruptValueFault,
    }
    fault_cls = factory_map[scenario]
    if fault_count == 1:
        return fault_cls().apply(out, rng)

    reserve = 5 if scenario == "stale" else 0
    usable_len = max(2, len(out) - reserve)
    indices = _spaced_indices(usable_len, fault_count, min_index=1)
    for idx in reversed(indices):
        out = fault_cls(at_index=idx).apply(out, rng)
    return out
