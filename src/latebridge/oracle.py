"""The batch oracle: what the sessions and aggregates must be.

It never touches the operator. It reads the input log in the order the job consumed it, replays the
watermark rule on its own to find the events that fell beyond allowed lateness, and sessionises the
remaining events in Polars: sort by key and event time, start a new session when the gap to the
previous event exceeds G.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import polars as pl

from .common import (
    GAP_SECONDS,
    HEARTBEAT_SECONDS,
    LATENESS_SECONDS,
    LENGTH_EDGES,
    LENGTH_LABELS,
    OUT_OF_ORDERNESS_SECONDS,
    PARTITIONS,
    day_from_number,
)
from .log import Topic, merged_records

EventRow = tuple[str, str, int, str]  # viewer_id, device_type, event_ts, title

KEYS = ["viewer_id", "device_type"]


def read_consumed_events(topic: Topic) -> list[tuple[int, EventRow]]:
    """(partition, event) for every input record, in consumption order."""
    out = []
    for p, _offset, rec in merged_records(topic):
        v = rec["v"]
        out.append((p, (v["viewer_id"], v["device_type"], v["event_ts"], v["title"])))
    return out


def replay_watermark(
    consumed: list[tuple[int, EventRow]],
    partitions: int = PARTITIONS,
    lateness: int = LATENESS_SECONDS,
    out_of_orderness: int = OUT_OF_ORDERNESS_SECONDS,
) -> tuple[list[EventRow], list[EventRow]]:
    """Split events into (accepted, dropped) by replaying the watermark rule."""
    pmax: list[int | None] = [None] * partitions
    watermark: int | None = None
    accepted: list[EventRow] = []
    dropped: list[EventRow] = []
    for p, event in consumed:
        ts = event[2]
        if watermark is not None and ts < watermark - lateness:
            dropped.append(event)
            continue
        accepted.append(event)
        pmax[p] = ts if pmax[p] is None else max(pmax[p], ts)
        if all(m is not None for m in pmax):
            candidate = min(m for m in pmax if m is not None) - out_of_orderness
            watermark = candidate if watermark is None else max(watermark, candidate)
    return accepted, dropped


def sessionise(events: list[EventRow], gap: int = GAP_SECONDS) -> pl.DataFrame:
    """Batch sessionisation: a new session starts when the gap to the previous event exceeds G."""
    schema = {
        "viewer_id": pl.String,
        "device_type": pl.String,
        "event_ts": pl.Int64,
        "title": pl.String,
    }
    df = pl.DataFrame(events, schema=schema, orient="row")
    df = df.sort([*KEYS, "event_ts"])
    previous = pl.col("event_ts").shift(1).over(KEYS)
    new_session = (pl.col("event_ts") - previous).is_null() | (
        (pl.col("event_ts") - previous) > gap
    )
    df = df.with_columns(new_session.cast(pl.Int64).cum_sum().over(KEYS).alias("session_no"))
    return (
        df.group_by([*KEYS, "session_no"])
        .agg(
            pl.col("event_ts").min().alias("start"),
            pl.col("event_ts").max().alias("end"),
            pl.len().cast(pl.Int64).alias("heartbeats"),
            pl.col("title").unique().sort().alias("titles"),
        )
        .with_columns((pl.col("heartbeats") * HEARTBEAT_SECONDS).alias("watched_seconds"))
        .drop("session_no")
        .sort([*KEYS, "start"])
    )


def aggregate(sessions: pl.DataFrame) -> tuple[dict[str, list[int]], dict[str, int]]:
    """sessions_by_device_day and session_length_histogram, computed in Polars."""
    by_day = (
        sessions.with_columns((pl.col("start") // 86400).alias("day"))
        .group_by(["device_type", "day"])
        .agg(pl.len().alias("count"), pl.col("watched_seconds").sum().alias("watched"))
        .sort(["device_type", "day"])
    )
    by_device_day = {
        f"{row['device_type']}|{day_from_number(row['day'])}": [row["count"], row["watched"]]
        for row in by_day.iter_rows(named=True)
    }
    bucket = pl.lit(len(LENGTH_EDGES))
    for i in reversed(range(len(LENGTH_EDGES))):
        bucket = pl.when(pl.col("heartbeats") < LENGTH_EDGES[i]).then(pl.lit(i)).otherwise(bucket)
    hist_rows = sessions.select(bucket.alias("bucket")).group_by("bucket").len().sort("bucket")
    histogram = {
        LENGTH_LABELS[row["bucket"]]: row["len"] for row in hist_rows.iter_rows(named=True)
    }
    return by_device_day, histogram


@dataclass
class OracleResult:
    sessions: pl.DataFrame
    by_device_day: dict[str, list[int]]
    histogram: dict[str, int]
    dropped: list[EventRow]
    accepted_count: int


def run_oracle(
    topic: Topic,
    gap: int = GAP_SECONDS,
    lateness: int = LATENESS_SECONDS,
    out_of_orderness: int = OUT_OF_ORDERNESS_SECONDS,
) -> OracleResult:
    consumed = read_consumed_events(topic)
    accepted, dropped = replay_watermark(consumed, topic.partitions, lateness, out_of_orderness)
    sessions = sessionise(accepted, gap)
    by_device_day, histogram = aggregate(sessions)
    return OracleResult(sessions, by_device_day, histogram, dropped, len(accepted))


# --------------------------------------------------------------------- comparison

SessionTuple = tuple[str, str, int, int, int, int, tuple[str, ...]]


def oracle_tuples(sessions: pl.DataFrame) -> list[SessionTuple]:
    return [
        (
            r["viewer_id"],
            r["device_type"],
            r["start"],
            r["end"],
            r["heartbeats"],
            r["watched_seconds"],
            tuple(r["titles"]),
        )
        for r in sessions.iter_rows(named=True)
    ]


def table_tuples(rows: list[dict[str, Any]]) -> list[SessionTuple]:
    return sorted(
        (
            r["viewer_id"],
            r["device_type"],
            r["start"],
            r["end"],
            r["heartbeats"],
            r["watched_seconds"],
            tuple(sorted(r["titles"])),
        )
        for r in rows
    )


@dataclass
class Comparison:
    missing: int  # sessions the oracle has and the table lacks
    extra: int  # sessions the table has and the oracle lacks
    aggregate_cells: int  # differing cells in sessions_by_device_day and the histogram

    @property
    def mismatches(self) -> int:
        return self.missing + self.extra + self.aggregate_cells

    @property
    def ok(self) -> bool:
        return self.mismatches == 0


def compare(
    table_rows: list[dict[str, Any]],
    by_device_day: dict[str, list[int]],
    histogram: dict[str, int],
    oracle: OracleResult,
) -> Comparison:
    want = set(oracle_tuples(oracle.sessions))
    have = set(table_tuples(table_rows))
    cells = 0
    for have_map, want_map in (
        (by_device_day, oracle.by_device_day),
        (histogram, oracle.histogram),
    ):
        for k in set(have_map) | set(want_map):
            if have_map.get(k) != want_map.get(k):
                cells += 1
    return Comparison(len(want - have), len(have - want), cells)
