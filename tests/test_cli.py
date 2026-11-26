from __future__ import annotations

import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from latebridge.cli import app
from latebridge.pipeline import Paths

runner = CliRunner()


@pytest.fixture(scope="module")
def prepared(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, Path]:
    root = tmp_path_factory.mktemp("cli")
    data, work = root / "data", root / "work"
    result = runner.invoke(app, ["generate", "--out", str(data), "--preset", "small"])
    assert result.exit_code == 0, result.output
    result = runner.invoke(
        app, ["produce", "--data", str(data), "--work", str(work), "--segment-records", "500"]
    )
    assert result.exit_code == 0, result.output
    return data, work


def test_generate_writes_events_and_truth(prepared: tuple[Path, Path]) -> None:
    data, _ = prepared
    truth = json.loads((data / "truth.json").read_text())
    lines = (data / "events.jsonl").read_text().splitlines()
    assert len(lines) == truth["events"]
    assert set(json.loads(lines[0])) == {
        "viewer_id", "device_type", "event_ts", "title", "ingest_ms"
    }  # fmt: skip


def test_run_with_a_restart_then_verify_succeeds_and_tampering_is_caught(
    prepared: tuple[Path, Path],
) -> None:
    data, work = prepared
    run = runner.invoke(
        app,
        ["run", "--work", str(work), "--policy", "eager", "--restart-from-truth",
         "--data", str(data), "--checkpoint-every", "500"],
    )  # fmt: skip
    assert run.exit_code == 0, run.output
    assert "killed after record" in run.output and "resumed at record" in run.output
    ok = runner.invoke(app, ["verify", "--work", str(work), "--data", str(data)])
    assert ok.exit_code == 0 and "verify OK" in ok.output and "oracle mismatches 0" in ok.output
    assert "matches truth" in ok.output

    sinks = json.loads(Paths(work).sinks.read_text())
    victim = next(iter(sinks["materialiser"]["sessions"]))
    del sinks["materialiser"]["sessions"][victim]
    Paths(work).sinks.write_text(json.dumps(sinks))
    bad = runner.invoke(app, ["verify", "--work", str(work), "--data", str(data)])
    assert bad.exit_code == 1 and "verify FAILED" in bad.output


def test_compare_policies_prints_the_table(prepared: tuple[Path, Path], tmp_path: Path) -> None:
    data, _ = prepared
    result = runner.invoke(app, ["compare-policies", "--data", str(data), "--work", str(tmp_path)])
    assert result.exit_code == 0, result.output
    for text in ("eager", "on_watermark", "retractions", "median delay", "p95 delay"):
        assert text in result.output
    assert result.output.count("verify OK") == 2


def test_unknown_policy_is_rejected(prepared: tuple[Path, Path]) -> None:
    _, work = prepared
    result = runner.invoke(app, ["run", "--work", str(work), "--policy", "sometimes"])
    assert result.exit_code != 0
