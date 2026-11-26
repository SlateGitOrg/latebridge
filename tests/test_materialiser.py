from __future__ import annotations

from latebridge.changelog import Change, record_rank
from latebridge.common import day_label, length_label
from latebridge.materialiser import AppendOnlyMaterialiser, Materialiser, aggregate_rows
from latebridge.session_operator import EAGER, SessionOperator

MIN = 60


def bridge_changelog() -> list[Change]:
    op = SessionOperator(EAGER, partitions=1)
    out: list[Change] = []
    for m in (0, 10, 50, 30):  # the last event bridges the two sessions
        out += op.process(0, "v1", "mobile", m * MIN, "t").changes
    return out


def test_rank_orders_one_sessions_records() -> None:
    log = bridge_changelog()
    s1 = [c for c in log if c["session_id"] == log[0]["session_id"]]
    assert [c["op"] for c in s1] == ["+I", "-U", "+U", "-U", "+U"]
    ranks = [record_rank(c) for c in s1]
    assert ranks == sorted(ranks) and len(set(ranks)) == len(ranks)


def test_applying_the_changelog_leaves_exactly_the_final_sessions() -> None:
    m = Materialiser()
    for c in bridge_changelog():
        m.apply(c)
    assert m.session_count() == 1
    row = next(iter(m.sessions.values()))
    assert (row["start"], row["end"], row["heartbeats"]) == (0, 50 * MIN, 4)
    day = day_label(0)
    assert m.nonzero_by_device_day() == {f"mobile|{day}": [1, 4 * 60]}
    assert m.nonzero_histogram() == {"0-5": 1}


def test_replayed_records_are_ignored_by_session_id_and_version() -> None:
    log = bridge_changelog()
    once = Materialiser()
    for c in log:
        once.apply(c)
    twice = Materialiser()
    for c in log:
        twice.apply(c)
    before = twice.snapshot()
    ignored_before = twice.ignored
    for c in log[3:]:  # a restart replays the tail of the changelog
        assert twice.apply(c) is False
    assert twice.ignored == ignored_before + len(log) - 3
    after = twice.snapshot()
    assert {k: v for k, v in after.items() if k != "ignored"} == {
        k: v for k, v in before.items() if k != "ignored"
    }
    assert twice.sessions == once.sessions
    assert twice.nonzero_by_device_day() == once.nonzero_by_device_day()


def test_aggregates_go_back_to_zero_when_a_session_is_retracted() -> None:
    log = bridge_changelog()
    m = Materialiser()
    for c in log[:4]:  # +I s1, -U, +U, +I s2: two sessions
        m.apply(c)
    assert m.session_count() == 2 and m.nonzero_by_device_day()[f"mobile|{day_label(0)}"][0] == 2
    for c in log[4:]:
        m.apply(c)
    assert m.by_device_day[f"mobile|{day_label(0)}"][0] == 1
    assert m.histogram["0-5"] == 1


def test_append_only_overcounts_by_exactly_the_delete_records() -> None:
    log = bridge_changelog()
    retraction_aware = Materialiser()
    append_only = AppendOnlyMaterialiser()
    for c in log:
        retraction_aware.apply(c)
        append_only.apply(c)
    deletes = sum(1 for c in log if c["op"] == "-D")
    assert deletes == 1
    assert append_only.session_count() - retraction_aware.session_count() == deletes
    # the stale merged-away session still counts in its aggregates
    stale = append_only.by_device_day()[f"mobile|{day_label(0)}"]
    assert stale == [2, 4 * 60 + 60]  # 4 heartbeats in s1 plus the stale 1-heartbeat s2


def test_snapshot_roundtrip_preserves_state_and_idempotency() -> None:
    log = bridge_changelog()
    m = Materialiser()
    for c in log:
        m.apply(c)
    restored = Materialiser.from_snapshot(m.snapshot())
    assert restored.sessions == m.sessions
    assert restored.apply(log[0]) is False and restored.apply(log[-1]) is False


def test_length_buckets_and_recomputed_aggregates() -> None:
    assert [length_label(n) for n in (1, 4, 5, 14, 15, 29, 30, 59, 60, 239, 240, 999)] == [
        "0-5", "0-5", "5-15", "5-15", "15-30", "15-30", "30-60", "30-60",
        "60-120", "120-240", "240+", "240+",
    ]  # fmt: skip
    rows = [
        {"device_type": "tv", "start": 0, "watched_seconds": 600, "heartbeats": 10},
        {"device_type": "tv", "start": 100, "watched_seconds": 60, "heartbeats": 1},
    ]
    by_day, hist = aggregate_rows(rows)
    assert by_day == {f"tv|{day_label(0)}": [2, 660]} and hist == {"5-15": 1, "0-5": 1}
