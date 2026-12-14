# feedguard

Market data consumers pass unit tests on clean CSVs and break the first time a live feed sends a `NaN` bid, a crossed book, or a clock that jumps backward.

`feedguard` is a zero-dependency Python 3.11+ package that injects deterministic market-feed failures into synthetic L1 quote streams and runs a stateful circuit breaker in front of downstream consumers.

## Fault Classes and Policy Guards

| Fault injector | Anomaly emitted | What breaks in naive pipelines |
|---|---|---|
| `StaleFeedFault` | `stale_feed` | Frozen quotes or silent outages look like valid flat prices. |
| `NegativeSpreadFault` | `negative_spread` | Crossed books (`bid > ask`) corrupt mid-price and execution checks. |
| `TimestampRegressionFault` | `timestamp_regression` | Out-of-order timestamps break rolling windows and bar builders. |
| `FlashSpikeFault` | `flash_spike` | Single-tick +25% dislocations trigger stops or poison moving baselines. |
| `DuplicateSeqFault` | `duplicate_seq` | Replayed sequence IDs double-count volume or trigger duplicate orders. |
| `CorruptValueFault` | `corrupt_value` | `NaN`, `Infinity`, negative prices, or `seq < 0` crash downstream math. |

`FeedGuard` tracks sequence watermarks, monotonic clocks, and reference prices per symbol, so interleaving `BTC-USD` and `ETH-USD` through one instance does not trigger false spike alerts. Two optional policies (`max_spread_bps` -> `wide_spread` and `allow_seq_gaps=False` -> `seq_gap`) are also built into `GuardConfig`.

## Quickstart

Requires Python 3.11+ (`pytest>=8.0` for tests). Runtime dependencies: none.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install ".[dev]"
pytest -v
```

Run the default chaos suite from the CLI:

```bash
python3 -m feedguard --scenario chaos
```

Or run single-fault scenarios, JSON output, and auto-recovery cooldown:

```bash
python3 -m feedguard --scenario clean --ticks 60
python3 -m feedguard --scenario flash-spike --ticks 60 --seed 7
python3 -m feedguard --scenario stale --ticks 60 --seed 7
python3 -m feedguard --scenario chaos --cooldown-ticks 4
python3 -m feedguard --scenario flash-spike --ticks 60 --seed 7 --json
```

Exit codes follow pipeline automation conventions:

- `0`: clean stream, breaker stayed `CLOSED`
- `1`: anomalies filtered (`REJECT`), breaker stayed `CLOSED`
- `2`: breaker tripped `OPEN` or halted ticks (`HALT`), or invalid CLI arguments

## Real CLI Output

Captured verbatim from `VERIFIED_OUTPUT.txt` on Python 3.13.5 (`62 passed in 0.16s`):

```text
$ python3 -m feedguard --scenario chaos
feedguard :: scenario=chaos symbol=BTC-USD ticks=121 seed=42
------------------------------------------------------------------------
Verdict Summary
  Final State    : OPEN (trips=1, first_halt_index=103)
  Processed      : 121
  Accepted       : 96
  Rejected       : 7
  Halted         : 18

Anomalies by Kind
  corrupt_value        : 1
  duplicate_seq        : 1
  negative_spread      : 1
  timestamp_regression : 1
  flash_spike          : 1
  stale_feed           : 3

Anomaly Ledger (8 events)
  [ 14] seq=15   ts=1700000003298 corrupt_value         -> REJECT (non-finite bid (NaN))
  [ 31] seq=31   ts=1700000007100 duplicate_seq         -> REJECT (seq=31 <= last_seq=31)
  [ 49] seq=49   ts=1700000011564 negative_spread       -> REJECT (crossed quote (bid=50087.27 > ask=49937.23))
  [ 65] seq=65   ts=1700000012541 timestamp_regression  -> REJECT (ts_ms=1700000012541 < last_ts=1700000015541)
  [ 82] seq=82   ts=1700000019162 flash_spike           -> REJECT (mid jump 25.04% (49919.44 -> 62419.675))
  [101] seq=101  ts=1700000023543 stale_feed            -> REJECT (timestamp frozen at 1700000023543 for 4 ticks)
  [102] seq=102  ts=1700000023543 stale_feed            -> REJECT (timestamp frozen at 1700000023543 for 5 ticks)
  [103] seq=103  ts=1700000023543 stale_feed            -> HALT   (timestamp frozen at 1700000023543 for 6 ticks)
```

With `--cooldown-ticks 4`, the breaker halts 5 ticks (`103..107`), probes in `HALF_OPEN` after the feed resumes advancing timestamps, and returns to `CLOSED` (`Accepted: 109`, `Rejected: 7`, `Halted: 5`).

## Python API

```python
from decimal import Decimal
from feedguard import (
    FeedGuard,
    GuardConfig,
    Verdict,
    generate_synthetic_stream,
    inject_scenario,
)

stream = generate_synthetic_stream(symbol="BTC-USD", count=120, seed=42)
hostile = inject_scenario(stream, "chaos", seed=42)

guard = FeedGuard(
    GuardConfig(
        max_jump_pct=Decimal("0.10"),
        max_staleness_ms=5_000,
        max_consecutive_faults=3,
        cooldown_ticks=None,  # latch OPEN until operator reset()
    )
)

for tick in hostile:
    decision = guard.process(tick)
    if decision.verdict is Verdict.HALT:
        break

print(guard.summary().to_dict())
```

## Two Traps Worth Knowing

1. **`Decimal("NaN") <= 0` crashes Python.** Unlike IEEE-754 floats (where `float("nan") <= 0` quietly evaluates to `False`), comparing `Decimal("NaN")` or `Decimal("sNaN")` raises `decimal.InvalidOperation`. `FeedGuard` and `Tick.validate()` always guard on `.is_finite()` before touching ordering operators.
2. **Rejected ticks must not move state watermarks.** If tick 10 spikes +40% and you reject it *after* storing its mid-price, tick 11 at the real market price looks like a -28% crash and keeps getting rejected forever. The same happens if a regressed timestamp pulls `last_ts_ms` backward or a corrupt frame leaves `seq=999999` in your sequence filter. `FeedGuard` advances `last_accepted_mid` only on `ACCEPT` verdicts, never lets regressed timestamps rewind the clock, and ignores metadata on `corrupt_value` ticks.

## Docker

The included `Dockerfile` uses `python:3.12-slim`, installs the package with `pytest`, runs `pytest -v` during image build, and defaults to `feedguard --scenario chaos`:

```bash
docker build -t feedguard .
docker run --rm feedguard --scenario chaos
docker run --rm feedguard --scenario flash-spike --ticks 60 --seed 7 --json
```
