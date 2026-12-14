"""Tests for the feedguard CLI and python -m feedguard entrypoint."""

from __future__ import annotations

import json
import subprocess
import sys

import pytest

from feedguard.cli import main


def test_cli_clean_scenario_exits_zero(capsys: pytest.CaptureFixture[str]) -> None:
    code = main(["--scenario", "clean", "--ticks", "30", "--seed", "7"])
    out = capsys.readouterr().out

    assert code == 0
    assert "Final State    : CLOSED" in out
    assert "Accepted       : 30" in out
    assert "Rejected       : 0" in out
    assert "Halted         : 0" in out


@pytest.mark.parametrize(
    ("scenario", "expected_label"),
    [
        ("negative-spread", "negative_spread"),
        ("timestamp-regression", "timestamp_regression"),
        ("flash-spike", "flash_spike"),
        ("duplicate-seq", "duplicate_seq"),
        ("corrupt-value", "corrupt_value"),
    ],
)
def test_cli_single_fault_scenarios_exit_one(
    scenario: str,
    expected_label: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = main(["--scenario", scenario, "--ticks", "40", "--seed", "42"])
    out = capsys.readouterr().out

    assert code == 1
    assert "Final State    : CLOSED" in out
    assert "Rejected       : 1" in out
    assert "Anomaly Ledger (1 event)" in out
    assert expected_label in out


def test_cli_stale_scenario_trips_open(capsys: pytest.CaptureFixture[str]) -> None:
    code = main(["--scenario", "stale", "--ticks", "60", "--seed", "7"])
    out = capsys.readouterr().out

    assert code == 2
    assert "Final State    : OPEN" in out
    assert "stale_feed" in out


def test_cli_chaos_scenario_is_deterministic_and_trips_open(
    capsys: pytest.CaptureFixture[str],
) -> None:
    code_a = main(["--scenario", "chaos", "--ticks", "120", "--seed", "42"])
    out_a = capsys.readouterr().out

    code_b = main(["--scenario", "chaos", "--ticks", "120", "--seed", "42"])
    out_b = capsys.readouterr().out

    assert code_a == 2
    assert code_b == 2
    assert out_a == out_b
    assert "Final State    : OPEN" in out_a


def test_cli_json_output_is_structured(capsys: pytest.CaptureFixture[str]) -> None:
    code = main(["--scenario", "chaos", "--ticks", "120", "--seed", "42", "--json"])
    out = capsys.readouterr().out
    payload = json.loads(out)

    assert code == 2
    assert payload["scenario"] == "chaos"
    assert payload["summary"]["final_state"] == "open"
    assert payload["summary"]["trip_count"] >= 1
    assert len(payload["ledger"]) >= 6


def test_cli_cooldown_ticks_and_invalid_arguments(
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = main(
        [
            "--scenario",
            "chaos",
            "--ticks",
            "120",
            "--seed",
            "42",
            "--cooldown-ticks",
            "3",
        ]
    )
    out = capsys.readouterr().out
    assert code == 2
    assert "Final State    : CLOSED" in out or "Final State    : OPEN" in out
    assert "trips=1" in out

    bad_code = main(["--scenario", "clean", "--ticks", "0"])
    err = capsys.readouterr().err
    assert bad_code == 2
    assert "feedguard error:" in err


def test_python_module_entrypoint_executes() -> None:
    proc = subprocess.run(
        [sys.executable, "-m", "feedguard", "--scenario", "clean", "--ticks", "20"],
        check=False,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0
    assert "Accepted       : 20" in proc.stdout
