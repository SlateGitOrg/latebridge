"""End-to-end verification of a finished run against the Polars oracle (and the truth file)."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .log import Topic
from .oracle import Comparison, compare, run_oracle
from .pipeline import INPUT_TOPIC, LATE_TOPIC, Paths, load_config, load_sinks
from .policies import merge_groups, read_changelog
from .session_operator import EAGER


@dataclass
class VerifyReport:
    policy: str
    sessions: int
    oracle_sessions: int
    comparison: Comparison
    late_dropped: int
    late_matches_oracle: bool
    late_matches_truth: bool | None
    two_way: int | None  # recovered from the changelog (eager only)
    three_way: int | None
    truth_two_way: int | None
    truth_three_way: int | None
    delete_records: int
    append_only_sessions: int
    sessions_match_truth: bool | None
    per_day: list[tuple[str, int, int, int]]  # "device|day", oracle, retraction-aware, append-only

    @property
    def ok(self) -> bool:
        checks = [self.comparison.ok, self.late_matches_oracle]
        checks += [c for c in (self.late_matches_truth, self.sessions_match_truth) if c is not None]
        return all(checks)

    def line(self) -> str:
        merges = "merges n/a (policy is not eager)"
        if self.two_way is not None:
            merges = f"merges {self.two_way} two-way, {self.three_way} three-way"
            if self.truth_two_way is not None:
                merges += f" (truth {self.truth_two_way}/{self.truth_three_way})"
        late = f"late_dropped {self.late_dropped}"
        if self.late_matches_truth is not None:
            late += " (matches truth)" if self.late_matches_truth else " (DIFFERS from truth)"
        status = "OK" if self.ok else "FAILED"
        return (
            f"verify {status}: {self.sessions:,} sessions | {merges} | {late} | "
            f"oracle mismatches {self.comparison.mismatches}"
        )


def verify_run(work: Path, truth: dict[str, Any] | None = None) -> VerifyReport:
    cfg = load_config(work)
    paths = Paths(work)
    inp = Topic(paths.log, INPUT_TOPIC, cfg.partitions, cfg.segment_records)
    oracle = run_oracle(inp, cfg.gap, cfg.lateness, cfg.out_of_orderness)
    inp.close()
    table, append_only = load_sinks(work)
    comparison = compare(
        list(table.sessions.values()),
        table.nonzero_by_device_day(),
        table.nonzero_histogram(),
        oracle,
    )

    late_topic = Topic(paths.log, LATE_TOPIC, 1, cfg.segment_records)
    late_events = {
        (r["v"]["viewer_id"], r["v"]["device_type"], r["v"]["event_ts"], r["v"]["title"])
        for r in late_topic.partition(0).iter_from(0)
    }
    late_topic.close()
    records = read_changelog(work)

    two = three = None
    if cfg.policy == EAGER:
        two, three, _ = merge_groups(records)

    late_truth = None
    planned_ok = None
    truth_two = truth_three = None
    if truth is not None:
        late_truth = late_events == {
            (d["viewer_id"], d["device_type"], d["event_ts"], d["title"])
            for d in truth["late_dropped"]
        }
        planned = sorted(
            (s["viewer_id"], s["device_type"], s["start"], s["end"], s["heartbeats"])
            for s in truth["sessions"]
        )
        planned_ok = planned == sorted(
            (r["viewer_id"], r["device_type"], r["start"], r["end"], r["heartbeats"])
            for r in table.sessions.values()
        )
        truth_two, truth_three = truth["two_way"], truth["three_way"]

    aware = table.nonzero_by_device_day()
    stale = append_only.by_device_day()
    per_day = [
        (k, oracle.by_device_day[k][0], aware.get(k, [0])[0], stale.get(k, [0])[0])
        for k in sorted(oracle.by_device_day)
    ]
    return VerifyReport(
        policy=cfg.policy,
        sessions=table.session_count(),
        oracle_sessions=oracle.sessions.height,
        comparison=comparison,
        late_dropped=len(late_events),
        late_matches_oracle=late_events == set(oracle.dropped),
        late_matches_truth=late_truth,
        two_way=two,
        three_way=three,
        truth_two_way=truth_two,
        truth_three_way=truth_three,
        delete_records=sum(1 for r in records if r["op"] == "-D"),
        append_only_sessions=append_only.session_count(),
        sessions_match_truth=planned_ok,
        per_day=per_day,
    )
