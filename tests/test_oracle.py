from __future__ import annotations

from latebridge.common import day_label
from latebridge.oracle import (
    EventRow,
    aggregate,
    compare,
    oracle_tuples,
    replay_watermark,
    sessionise,
)

MIN = 60
HOUR = 3600


def ev(minute: int, viewer: str = "v1", device: str = "tv", title: str = "a") -> EventRow:
    return (viewer, device, minute * MIN, title)


def test_sessionise_splits_on_gaps_above_g_and_not_at_g() -> None:
    df = sessionise([ev(0), ev(10), ev(40), ev(71), ev(101), ev(131)])
    rows = list(df.iter_rows(named=True))
    assert [(r["start"] // MIN, r["end"] // MIN, r["heartbeats"]) for r in rows] == [
        (0, 40, 3),  # 10 -> 40 is exactly G, so it joins
        (71, 131, 3),  # 40 -> 71 is G + 1 minute, so it splits
    ]
    assert rows[0]["watched_seconds"] == 180


def test_sessionise_is_per_key_and_collects_sorted_unique_titles() -> None:
    events = [ev(0, "v1", "tv", "b"), ev(1, "v1", "tv", "a"), ev(2, "v1", "tv", "b")]
    events += [ev(0, "v1", "web", "z"), ev(5, "v2", "tv", "c")]
    rows = {(r["viewer_id"], r["device_type"]): r for r in sessionise(events).iter_rows(named=True)}
    assert len(rows) == 3
    assert rows[("v1", "tv")]["titles"] == ["a", "b"] and rows[("v1", "tv")]["heartbeats"] == 3


def test_sessionise_handles_out_of_order_input() -> None:
    df = sessionise([ev(50), ev(0), ev(30), ev(10)])
    assert [(r["start"] // MIN, r["end"] // MIN) for r in df.iter_rows(named=True)] == [(0, 50)]


def test_replay_watermark_drops_events_older_than_watermark_minus_lateness() -> None:
    consumed = [(0, ev(0)), (0, ev(7 * 60)), (0, ev(30)), (0, ev(60 - 2))]
    accepted, dropped = replay_watermark(consumed, partitions=1)
    assert dropped == [ev(30)]
    assert ev(58) in accepted  # exactly on watermark - lateness: accepted


def test_replay_watermark_waits_for_every_partition() -> None:
    consumed = [(0, ev(0)), (0, ev(10 * 60)), (0, ev(1)), (1, ev(2, "v2"))]
    accepted, dropped = replay_watermark(consumed, partitions=2)
    assert dropped == [] and len(accepted) == 4  # no watermark until partition 1 reports


def test_aggregate_computes_device_day_and_length_histogram() -> None:
    events = [ev(i) for i in range(10)] + [ev(200 + i) for i in range(40)] + [ev(500, device="web")]
    sessions = sessionise(events)
    by_day, hist = aggregate(sessions)
    assert by_day == {f"tv|{day_label(0)}": [2, 50 * 60], f"web|{day_label(0)}": [1, 60]}
    assert hist == {"0-5": 1, "5-15": 1, "30-60": 1}


def test_compare_counts_missing_extra_and_aggregate_differences() -> None:
    from latebridge.oracle import OracleResult

    sessions = sessionise([ev(0), ev(10), ev(100)])
    by_day, hist = aggregate(sessions)
    oracle = OracleResult(sessions, by_day, hist, [], 3)
    rows = [
        {
            "viewer_id": t[0], "device_type": t[1], "start": t[2], "end": t[3],
            "heartbeats": t[4], "watched_seconds": t[5], "titles": list(t[6]),
        }
        for t in oracle_tuples(sessions)
    ]  # fmt: skip
    assert compare(rows, by_day, hist, oracle).ok
    broken = compare(rows[:1], by_day, hist, oracle)
    assert (broken.missing, broken.extra, broken.aggregate_cells) == (1, 0, 0)
    bad_hist = dict(hist, **{"0-5": hist["0-5"] + 1})
    assert compare(rows, by_day, bad_hist, oracle).aggregate_cells == 1
