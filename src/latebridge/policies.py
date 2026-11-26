"""Changelog analytics: emission policy metrics and merge-group recovery."""

from __future__ import annotations

import math
import statistics
from dataclasses import dataclass
from pathlib import Path

from .changelog import DELETE, INSERT, REASON_MERGE, REASON_REKEY, RETRACTIONS, Change
from .common import END_OF_STREAM
from .log import Topic
from .pipeline import OUTPUT_TOPIC, Paths, load_config


def read_changelog(work: Path) -> list[Change]:
    cfg = load_config(work)
    topic = Topic(Paths(work).log, OUTPUT_TOPIC, 1, cfg.segment_records)
    records = [rec["v"] for rec in topic.partition(0).iter_from(0)]
    topic.close()
    return records


def percentile(values: list[int], q: float) -> float:
    """Nearest-rank percentile."""
    ordered = sorted(values)
    return float(ordered[max(math.ceil(q * len(ordered)) - 1, 0)])


@dataclass
class PolicyMetrics:
    policy: str
    output_records: int
    retractions: int
    deletes: int
    median_delay: float
    p95_delay: float
    first_emissions: int
    flushed_at_end: int


def policy_metrics(policy: str, records: list[Change]) -> PolicyMetrics:
    """Emission delay is the event-time lag between a session's newest heartbeat and the newest
    heartbeat seen anywhere, at the moment the session is first emitted. Sessions first emitted by
    the end-of-input flush have no meaningful delay and are counted separately."""
    delays: list[int] = []
    flushed = 0
    for r in records:
        if r["op"] == INSERT and r["version"] == 1:
            if r["wm"] == END_OF_STREAM:
                flushed += 1
            else:
                delays.append(r["frontier"] - r["end"])
    return PolicyMetrics(
        policy=policy,
        output_records=len(records),
        retractions=sum(1 for r in records if r["op"] in RETRACTIONS),
        deletes=sum(1 for r in records if r["op"] == DELETE),
        median_delay=float(statistics.median(delays)) if delays else 0.0,
        p95_delay=percentile(delays, 0.95) if delays else 0.0,
        first_emissions=len(delays) + flushed,
        flushed_at_end=flushed,
    )


def first_emissions_after_close(records: list[Change], gap: int) -> int:
    """Number of first emissions that happened before the watermark passed end + gap."""
    return sum(
        1
        for r in records
        if r["op"] == INSERT
        and r["version"] == 1
        and not (r["wm"] is not None and r["wm"] > r["end"] + gap)
    )


def merge_groups(records: list[Change]) -> tuple[int, int, int]:
    """Count merge groups recovered from the changelog: (two_way, three_way, larger).

    A group is a set of session ids joined by merge deletions (and by the re-keys of survivors).
    Only meaningful for the eager policy, where every deleted session was emitted first.
    """
    parent: dict[str, str] = {}

    def find(x: str) -> str:
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    merges: list[str] = []
    for r in records:
        if r["op"] == DELETE and r["reason"] in (REASON_MERGE, REASON_REKEY):
            parent[find(r["session_id"])] = find(r["related"])
            if r["reason"] == REASON_MERGE:
                merges.append(r["session_id"])
    per_group: dict[str, int] = {}
    for sid in merges:
        root = find(sid)
        per_group[root] = per_group.get(root, 0) + 1
    two = sum(1 for n in per_group.values() if n == 1)
    three = sum(1 for n in per_group.values() if n == 2)
    return two, three, len(per_group) - two - three
