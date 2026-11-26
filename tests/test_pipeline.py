from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path

from latebridge.changelog import DELETE
from latebridge.log import OffsetStore, Topic
from latebridge.pipeline import (
    INPUT_TOPIC,
    LATE_TOPIC,
    MATERIALISER_GROUP,
    OPERATOR_GROUP,
    OUTPUT_TOPIC,
    Paths,
    Pipeline,
    PipelineConfig,
    load_config,
    load_sinks,
)
from latebridge.policies import (
    first_emissions_after_close,
    merge_groups,
    policy_metrics,
    read_changelog,
)
from latebridge.synth import load_truth
from latebridge.verify import verify_run

from .conftest import SMALL_CFG, build_input

RunSmall = Callable[..., Path]


def test_final_sessions_equal_the_oracle_and_the_planned_sessions(
    small_data: Path, run_small: RunSmall
) -> None:
    work = run_small("eager")
    report = verify_run(work, load_truth(small_data))
    assert report.comparison.mismatches == 0
    assert report.sessions == report.oracle_sessions
    assert report.sessions_match_truth is True
    assert report.ok


def test_sessions_removed_by_merges_equal_the_truth_under_eager(
    small_data: Path, run_small: RunSmall
) -> None:
    truth = load_truth(small_data)
    records = read_changelog(run_small("eager"))
    merge_deletes = [r for r in records if r["op"] == DELETE and r["reason"] == "merge"]
    assert len(merge_deletes) == truth["merge_removals"] == 12 + 2 * 3
    assert merge_groups(records) == (12, 3, 0)


def test_device_day_aggregates_from_the_changelog_equal_the_oracle(
    small_data: Path, run_small: RunSmall
) -> None:
    from latebridge.oracle import run_oracle

    work = run_small("eager")
    cfg = load_config(work)
    inp = Topic(Paths(work).log, INPUT_TOPIC, cfg.partitions, cfg.segment_records)
    oracle = run_oracle(inp)
    inp.close()
    table, _ = load_sinks(work)
    assert table.nonzero_by_device_day() == oracle.by_device_day
    assert table.nonzero_histogram() == oracle.histogram
    assert sum(c for c, _ in oracle.by_device_day.values()) == oracle.sessions.height


def test_append_only_materialiser_overcounts_by_the_number_of_deletes(
    run_small: RunSmall,
) -> None:
    work = run_small("eager")
    table, append_only = load_sinks(work)
    deletes = sum(1 for r in read_changelog(work) if r["op"] == DELETE)
    assert deletes > 0
    assert append_only.session_count() == table.session_count() + deletes
    day_counts = sum(c for c, _ in table.nonzero_by_device_day().values())
    stale_counts = sum(c for c, _ in append_only.by_device_day().values())
    assert stale_counts - day_counts == deletes


def test_late_dropped_is_exactly_the_generators_beyond_lateness_heartbeats(
    small_data: Path, run_small: RunSmall
) -> None:
    work = run_small("eager")
    report = verify_run(work, load_truth(small_data))
    assert report.late_dropped == 8
    assert report.late_matches_truth is True and report.late_matches_oracle is True
    cfg = load_config(work)
    late = Topic(Paths(work).log, LATE_TOPIC, 1, cfg.segment_records)
    try:
        recs = [r["v"] for r in late.partition(0).iter_from(0)]
    finally:
        late.close()
    assert all(r["watermark"] - r["event_ts"] > 6 * 3600 for r in recs)


def test_on_watermark_emits_fewer_retractions_and_converges_to_the_same_sessions(
    run_small: RunSmall,
) -> None:
    eager_work, lazy_work = run_small("eager"), run_small("on_watermark")
    eager = policy_metrics("eager", read_changelog(eager_work))
    lazy = policy_metrics("on_watermark", read_changelog(lazy_work))
    assert lazy.retractions < eager.retractions
    assert lazy.output_records < eager.output_records
    assert lazy.median_delay > eager.median_delay + 30 * 60  # waits for the watermark
    assert eager.median_delay < 5 * 60
    a, _ = load_sinks(eager_work)
    b, _ = load_sinks(lazy_work)
    assert a.sessions.keys() == b.sessions.keys()
    assert {k: v for k, v in a.sessions.items()} == {k: v for k, v in b.sessions.items()}
    assert a.nonzero_by_device_day() == b.nonzero_by_device_day()


def test_every_first_emission_under_on_watermark_follows_end_plus_gap(run_small: RunSmall) -> None:
    records = read_changelog(run_small("on_watermark"))
    assert first_emissions_after_close(records, 30 * 60) == 0
    # under eager the first emission is immediate, so the same check fails for most sessions
    eager = read_changelog(run_small("eager"))
    assert first_emissions_after_close(eager, 30 * 60) > 100


def test_restart_from_checkpoint_does_not_change_a_single_output_row(
    small_data: Path, run_small: RunSmall
) -> None:
    clean = run_small("eager")
    killed = run_small("eager", kill_at=1234)
    assert read_changelog(killed) == read_changelog(clean)
    a, a_ao = load_sinks(clean)
    b, b_ao = load_sinks(killed)
    assert a.sessions == b.sessions
    assert a.nonzero_by_device_day() == b.nonzero_by_device_day()
    assert a.nonzero_histogram() == b.nonzero_histogram()
    assert a_ao.sessions == b_ao.sessions
    assert verify_run(killed, load_truth(small_data)).ok


def test_materialiser_ignores_every_replayed_session_version_after_a_restart(
    tmp_path: Path, small_data: Path
) -> None:
    cfg = PipelineConfig(policy="eager", **SMALL_CFG)
    build_input(small_data, tmp_path, cfg)
    first = Pipeline(tmp_path, cfg).run(stop_after=1234)
    assert first.killed and first.consumed == 1234
    cp = json.loads(Paths(tmp_path).checkpoint.read_text())
    assert cp["consumed"] == 1000 and not cp["finished"]
    # the output topic is ahead of the checkpoint when the job dies
    assert first.output_position > cp["output_position"]
    sink = json.loads(Paths(tmp_path).sinks.read_text())
    assert (
        sink["offset"] > cp["output_position"]
    )  # materialiser applied records past the checkpoint

    second = Pipeline(tmp_path, cfg).run()
    assert second.finished and second.resumed_from == 1000
    assert second.replay_window == sink["offset"] - cp["output_position"] > 0
    table, _ = load_sinks(tmp_path)
    assert table.ignored == second.replay_window
    summary = json.loads(Paths(tmp_path).summary.read_text())
    assert summary["replays_ignored"] == second.replay_window


def test_checkpoint_commits_offsets_and_state_is_purged_at_the_end(
    run_small: RunSmall,
) -> None:
    work = run_small("eager")
    paths = Paths(work)
    cp = json.loads(paths.checkpoint.read_text())
    assert cp["finished"] and cp["operator"]["keys"] == []
    cfg = load_config(work)
    inp = Topic(paths.log, INPUT_TOPIC, cfg.partitions, cfg.segment_records)
    ends = inp.end_offsets()
    inp.close()
    store = OffsetStore(paths.offsets)
    assert store.fetch(OPERATOR_GROUP, INPUT_TOPIC) == ends == cp["offsets"]
    out_end = json.loads(paths.summary.read_text())["output_records"]
    assert store.fetch(MATERIALISER_GROUP, OUTPUT_TOPIC) == [out_end]
    summary = json.loads(paths.summary.read_text())
    assert summary["state_after_finish"] == 0
    assert summary["operator"]["purged"] == len(load_sinks(work)[0].sessions)


def test_rerunning_a_finished_job_is_a_no_op(run_small: RunSmall) -> None:
    work = run_small("eager")
    before = read_changelog(work)
    result = Pipeline(work, load_config(work)).run()
    assert result.finished and result.consumed > 0
    assert read_changelog(work) == before


def test_state_stays_bounded_while_the_job_runs(small_data: Path, tmp_path: Path) -> None:
    cfg = PipelineConfig(policy="eager", **SMALL_CFG)
    build_input(small_data, tmp_path, cfg)
    Pipeline(tmp_path, cfg).run(stop_after=3000)
    cp = json.loads(Paths(tmp_path).checkpoint.read_text())
    held = sum(len(rows) for _v, _d, rows in cp["operator"]["keys"])
    assert 0 < held < len(json.loads(Paths(tmp_path).sinks.read_text())["materialiser"]["sessions"])


def test_full_size_run_with_a_mid_run_restart_matches_every_truth_count(
    full_run: tuple[Path, Path],
) -> None:
    data, work = full_run
    truth = load_truth(data)
    report = verify_run(work, truth)
    assert report.ok and report.comparison.mismatches == 0
    assert report.late_dropped == 40
    records = read_changelog(work)
    merge_deletes = sum(1 for r in records if r["op"] == DELETE and r["reason"] == "merge")
    assert merge_deletes == truth["merge_removals"] == 120 + 2 * 15 == 150
    assert (report.two_way, report.three_way) == (120, 15)
    assert report.append_only_sessions - report.sessions == report.delete_records
    summary = json.loads(Paths(work).summary.read_text())
    assert summary["resumed_from"] is not None and summary["replays_ignored"] > 0
