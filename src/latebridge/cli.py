"""Command line interface: generate, produce, run, verify, compare-policies."""

from __future__ import annotations

import shutil
from dataclasses import replace
from pathlib import Path
from typing import Annotated

import typer
from rich.console import Console
from rich.table import Table

from .pipeline import Pipeline, PipelineConfig, load_config, load_sinks, produce, save_config
from .policies import policy_metrics, read_changelog
from .session_operator import POLICIES
from .synth import SynthConfig, generate, load_truth, write_dataset
from .verify import verify_run

app = typer.Typer(
    help="Sessionization with retractions over a segment-file log.", no_args_is_help=True
)
console = Console(width=110)

DataOpt = Annotated[
    Path, typer.Option("--data", help="Directory with events.jsonl and truth.json.")
]
WorkOpt = Annotated[Path, typer.Option("--work", help="Working directory for logs and state.")]


@app.command("generate")
def generate_cmd(
    out: Annotated[Path, typer.Option("--out", help="Output directory.")] = Path("data"),
    seed: Annotated[int, typer.Option()] = 7,
    preset: Annotated[str, typer.Option(help="full (400 viewers, 2 days) or small.")] = "full",
) -> None:
    """Generate the synthetic heartbeats and the truth file."""
    if preset not in ("full", "small"):
        raise typer.BadParameter("preset must be 'full' or 'small'")
    cfg = SynthConfig.small(seed) if preset == "small" else SynthConfig(seed=seed)
    events, truth = generate(cfg)
    write_dataset(events, truth, out)
    console.print(
        f"wrote {len(events):,} heartbeats for {truth['keys']} keys "
        f"({len(truth['sessions']):,} planned sessions, {truth['two_way']} two-way and "
        f"{truth['three_way']} three-way offline episodes, {len(truth['late_dropped'])} "
        f"beyond-lateness heartbeats) to {out}"
    )


@app.command("produce")
def produce_cmd(
    data: DataOpt = Path("data"),
    work: WorkOpt = Path("work"),
    segment_records: Annotated[int, typer.Option(help="Records per log segment.")] = 5000,
) -> None:
    """Write the heartbeats into the segment-file log, partitioned by hash(viewer_id)."""
    cfg = replace(load_config(work), segment_records=segment_records)
    n = produce(data / "events.jsonl", work, cfg)
    console.print(
        f"produced {n:,} records into {work / 'log' / 'heartbeats'} ({cfg.partitions} partitions)"
    )


@app.command("run")
def run_cmd(
    work: WorkOpt = Path("work"),
    policy: Annotated[str, typer.Option(help="eager or on_watermark.")] = "eager",
    checkpoint_every: Annotated[int, typer.Option(help="Checkpoint every K records.")] = 2500,
    restart_at: Annotated[
        int | None, typer.Option(help="Kill the job after this many records, then resume.")
    ] = None,
    data: Annotated[Path | None, typer.Option(help="With --restart-from-truth.")] = None,
    restart_from_truth: Annotated[
        bool, typer.Option(help="Restart at the record position recorded in truth.json.")
    ] = False,
    fresh: Annotated[bool, typer.Option(help="Discard any checkpoint first.")] = False,
) -> None:
    """Run the session operator over the log and materialise the changelog."""
    if policy not in POLICIES:
        raise typer.BadParameter(f"policy must be one of {', '.join(POLICIES)}")
    if restart_from_truth:
        if data is None:
            raise typer.BadParameter("--restart-from-truth needs --data")
        restart_at = load_truth(data)["restart_after_record"]
    if fresh:
        for sub in ("checkpoint", "materialised"):
            shutil.rmtree(work / sub, ignore_errors=True)
    cfg = replace(load_config(work), policy=policy, checkpoint_every=checkpoint_every)
    save_config(work, cfg)
    try:
        first = Pipeline(work, cfg).run(stop_after=restart_at)
        result = first
        if first.killed:
            console.print(f"killed after record {first.consumed:,}; resuming from the checkpoint")
            result = Pipeline(work, cfg).run()
    except ValueError as exc:
        console.print(f"error: {exc} (use --fresh to start over)")
        raise typer.Exit(2) from exc
    if first.killed:
        console.print(
            f"resumed at record {result.resumed_from:,}; the materialiser had applied "
            f"{result.replay_window:,} changelog records past that checkpoint"
        )
    console.print(
        f"policy {policy}: consumed {result.consumed:,} records, "
        f"{result.output_position:,} changelog records, stats {result.stats}"
    )


@app.command("verify")
def verify_cmd(
    work: WorkOpt = Path("work"),
    data: Annotated[Path | None, typer.Option(help="Directory with truth.json.")] = None,
) -> None:
    """Compare the materialised state with the Polars batch oracle."""
    report = verify_run(work, load_truth(data) if data else None)
    console.print(report.line(), highlight=False)
    table = Table(title="Sessions per device and day")
    for col in ("device", "day", "oracle", "retraction-aware", "append-only", "overcount"):
        table.add_column(col, justify="left" if col in ("device", "day") else "right")
    for key, want, aware, stale in report.per_day:
        device, day = key.split("|")
        table.add_row(device, day, f"{want:,}", f"{aware:,}", f"{stale:,}", f"{stale - want:+,}")
    console.print(table)
    if not report.ok:
        raise typer.Exit(1)


@app.command("compare-policies")
def compare_policies_cmd(
    data: DataOpt = Path("data"),
    work: WorkOpt = Path("work"),
) -> None:
    """Run both emission policies on the same input and compare what they emit."""
    truth = load_truth(data)
    metrics = []
    finals = {}
    for policy in POLICIES:
        sub = work / policy
        shutil.rmtree(sub, ignore_errors=True)
        cfg = PipelineConfig(policy=policy)
        produce(data / "events.jsonl", sub, cfg)
        Pipeline(sub, cfg).run()
        metrics.append(policy_metrics(policy, read_changelog(sub)))
        report = verify_run(sub, truth)
        console.print(f"{policy}: {report.line()}", highlight=False)
        finals[policy] = load_sinks(sub)[0].sessions
    table = Table(title="Emission policies on the same input")
    for col in ("policy", "output records", "retractions", "median delay", "p95 delay", "flushed"):
        table.add_column(col, justify="left" if col == "policy" else "right")
    for m in metrics:
        table.add_row(
            m.policy,
            f"{m.output_records:,}",
            f"{m.retractions:,}",
            f"{m.median_delay / 60:.1f} min",
            f"{m.p95_delay / 60:.1f} min",
            f"{m.flushed_at_end:,}",
        )
    console.print(table)
    console.print(
        "delay = event-time lag between a session's newest heartbeat and the newest heartbeat "
        "seen, when the session is first emitted; flushed = first emitted by the end-of-input flush"
    )
    first, second = finals.values()
    if first != second:
        console.print("the two policies did not converge to the same sessions")
        raise typer.Exit(1)
    console.print("both policies converge to the same final sessions")


if __name__ == "__main__":
    app()
