"""Command-line interface for running deterministic feedguard stress scenarios."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence

from feedguard.faults import SCENARIOS, generate_synthetic_stream, inject_scenario
from feedguard.guard import FeedGuard, GuardConfig, GuardSummary
from feedguard.models import AnomalyRecord, CircuitState


def build_parser() -> argparse.ArgumentParser:
    """Construct the CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="feedguard",
        description=(
            "Stress-test market data pipelines against hostile feed anomalies "
            "with a deterministic circuit breaker."
        ),
    )
    parser.add_argument(
        "-s",
        "--scenario",
        choices=SCENARIOS,
        default="chaos",
        help="Fault scenario to inject into the synthetic stream (default: chaos).",
    )
    parser.add_argument(
        "--symbol",
        default="BTC-USD",
        help="Ticker symbol for the synthetic stream (default: BTC-USD).",
    )
    parser.add_argument(
        "-n",
        "--ticks",
        type=int,
        default=120,
        help="Base number of synthetic ticks to generate (default: 120).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="PRNG seed for deterministic stream & fault generation (default: 42).",
    )
    parser.add_argument(
        "--fault-count",
        type=int,
        default=1,
        help="Number of fault injections for single-fault scenarios (default: 1).",
    )
    parser.add_argument(
        "--max-jump-pct",
        default="0.10",
        help="Max allowed fractional mid-price jump per tick (default: 0.10).",
    )
    parser.add_argument(
        "--max-staleness-ms",
        type=int,
        default=5_000,
        help="Max allowed silence gap or consumer lag in ms (default: 5000).",
    )
    parser.add_argument(
        "--max-frozen-ticks",
        type=int,
        default=4,
        help="Consecutive identical timestamps considered stale (default: 4).",
    )
    parser.add_argument(
        "--max-consecutive",
        type=int,
        default=3,
        help="Consecutive anomalous ticks before tripping OPEN (default: 3).",
    )
    parser.add_argument(
        "--max-window-faults",
        type=int,
        default=5,
        help="Anomalous ticks within rolling window before tripping OPEN (default: 5).",
    )
    parser.add_argument(
        "--cooldown-ticks",
        type=int,
        default=0,
        help="Halted ticks in OPEN before probing HALF_OPEN; 0 stays latched (default: 0).",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Print structured JSON summary + anomaly ledger.",
    )
    return parser


def format_report(
    *,
    scenario: str,
    symbol: str,
    seed: int,
    summary: GuardSummary,
    ledger: tuple[AnomalyRecord, ...],
) -> str:
    """Format a human-readable diagnostic report."""
    halt_info = (
        f", first_halt_index={summary.first_halt_index}"
        if summary.first_halt_index is not None
        else ""
    )
    lines = [
        f"feedguard :: scenario={scenario} symbol={symbol} ticks={summary.total_ticks} seed={seed}",
        "-" * 72,
        "Verdict Summary",
        f"  Final State    : {summary.final_state.value.upper()} (trips={summary.trip_count}{halt_info})",
        f"  Processed      : {summary.total_ticks}",
        f"  Accepted       : {summary.accepted_ticks}",
        f"  Rejected       : {summary.rejected_ticks}",
        f"  Halted         : {summary.halted_ticks}",
        "",
        "Anomalies by Kind",
    ]
    if summary.counts_by_kind:
        for kind, count in summary.counts_by_kind.items():
            lines.append(f"  {kind.value:<21}: {count}")
    else:
        lines.append("  none")

    lines.append("")
    noun = "event" if len(ledger) == 1 else "events"
    lines.append(f"Anomaly Ledger ({len(ledger)} {noun})")
    if ledger:
        for rec in ledger:
            lines.append(
                f"  [{rec.index:>3}] seq={rec.seq:<4} ts={rec.ts_ms} "
                f"{rec.kind.value:<21} -> {rec.verdict.value.upper():<6} ({rec.detail})"
            )
    else:
        lines.append("  none")

    return "\n".join(lines)


def resolve_exit_code(summary: GuardSummary) -> int:
    """Return 0 if clean, 1 if anomalies filtered while CLOSED, 2 if tripped/halted."""
    if (
        summary.final_state is not CircuitState.CLOSED
        or summary.trip_count > 0
        or summary.halted_ticks > 0
    ):
        return 2
    if summary.rejected_ticks > 0 or summary.counts_by_kind:
        return 1
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point returning process exit code."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    try:
        base_stream = generate_synthetic_stream(
            symbol=args.symbol,
            count=args.ticks,
            seed=args.seed,
        )
        hostile_stream = inject_scenario(
            base_stream,
            args.scenario,
            seed=args.seed,
            fault_count=args.fault_count,
        )
        config = GuardConfig.from_raw(
            max_jump_pct=args.max_jump_pct,
            max_staleness_ms=args.max_staleness_ms,
            max_frozen_ticks=args.max_frozen_ticks,
            max_consecutive_faults=args.max_consecutive,
            max_window_faults=args.max_window_faults,
            cooldown_ticks=args.cooldown_ticks if args.cooldown_ticks > 0 else None,
        )
    except ValueError as exc:
        print(f"feedguard error: {exc}", file=sys.stderr)
        return 2

    guard = FeedGuard(config)
    guard.process_stream(hostile_stream)
    summary = guard.summary()
    ledger = guard.anomalies

    if args.as_json:
        payload = {
            "scenario": args.scenario,
            "symbol": args.symbol,
            "seed": args.seed,
            "summary": summary.to_dict(),
            "ledger": [
                {
                    "index": rec.index,
                    "symbol": rec.symbol,
                    "seq": rec.seq,
                    "ts_ms": rec.ts_ms,
                    "kind": rec.kind.value,
                    "detail": rec.detail,
                    "verdict": rec.verdict.value,
                }
                for rec in ledger
            ],
        }
        print(json.dumps(payload, indent=2))
    else:
        print(
            format_report(
                scenario=args.scenario,
                symbol=args.symbol,
                seed=args.seed,
                summary=summary,
                ledger=ledger,
            )
        )

    return resolve_exit_code(summary)
