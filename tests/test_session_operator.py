from __future__ import annotations

import random

import pytest

from latebridge.changelog import Change
from latebridge.common import END_OF_STREAM, session_id
from latebridge.materialiser import Materialiser
from latebridge.oracle import sessionise
from latebridge.session_operator import EAGER, ON_WATERMARK, SessionOperator

KEY = ("v1", "mobile")
MIN = 60
HOUR = 3600


def sid(minute: int) -> str:
    return session_id(KEY, minute * MIN)


def feed(
    op: SessionOperator, minutes: list[int], partition: int = 0, title: str = "t1"
) -> list[Change]:
    out: list[Change] = []
    for m in minutes:
        out.extend(op.process(partition, KEY[0], KEY[1], m * MIN, title).changes)
    return out


def shape(changes: list[Change]) -> list[tuple[str, str, int, int, int, int]]:
    """(op, session id, version, start minute, end minute, heartbeats)"""
    return [
        (
            c["op"],
            c["session_id"],
            c["version"],
            c["start"] // MIN,
            c["end"] // MIN,
            c["heartbeats"],
        )
        for c in changes
    ]


def test_two_way_bridge_changelog_is_exact_under_eager() -> None:
    op = SessionOperator(EAGER, partitions=1)
    first = feed(op, [0, 10, 50])
    assert shape(first) == [
        ("+I", sid(0), 1, 0, 0, 1),
        ("-U", sid(0), 1, 0, 0, 1),
        ("+U", sid(0), 2, 0, 10, 2),
        ("+I", sid(50), 1, 50, 50, 1),
    ]
    late = feed(op, [30])
    assert shape(late) == [
        ("-D", sid(50), 1, 50, 50, 1),
        ("-U", sid(0), 2, 0, 10, 2),
        ("+U", sid(0), 3, 0, 50, 4),
    ]
    assert late[0]["reason"] == "merge" and late[0]["related"] == sid(0)
    assert late[2]["watched_seconds"] == 4 * 60
    assert op.stats.merges == 1


def test_three_way_merge_sums_heartbeats_and_emits_two_deletes() -> None:
    op = SessionOperator(EAGER, partitions=1)
    feed(op, [0, 40, 80])
    deletes = []
    deletes += [c for c in feed(op, [20]) if c["op"] == "-D"]
    final = feed(op, [60])
    deletes += [c for c in final if c["op"] == "-D"]
    assert [d["session_id"] for d in deletes] == [sid(40), sid(80)]
    survivor = final[-1]
    assert survivor["op"] == "+U" and survivor["session_id"] == sid(0)
    assert (survivor["start"], survivor["end"]) == (0, 80 * MIN)
    assert survivor["heartbeats"] == 5 and survivor["watched_seconds"] == 300
    assert op.stats.merges == 2


def test_backward_extension_rekeys_the_session() -> None:
    op = SessionOperator(EAGER, partitions=1)
    feed(op, [50])
    changes = feed(op, [30])
    assert shape(changes) == [
        ("-D", sid(50), 1, 50, 50, 1),
        ("+I", sid(30), 1, 30, 50, 2),
    ]
    assert changes[0]["reason"] == "rekey" and changes[0]["related"] == sid(30)
    assert sid(30) != sid(50)
    assert op.stats.rekeys == 1 and op.state_size() == 1


def test_event_beyond_allowed_lateness_goes_to_the_side_output() -> None:
    op = SessionOperator(EAGER, partitions=1)
    feed(op, [0, 7 * 60])  # watermark = 7h - 2min, cutoff = 1h - 2min
    step = op.process(0, KEY[0], KEY[1], 30 * MIN, "late")
    assert step.changes == [] and step.late is not None
    assert step.late["event_ts"] == 30 * MIN and step.late["watermark"] == 7 * HOUR - 2 * MIN
    assert op.stats.late_dropped == 1
    # exactly on the cutoff is still accepted
    cutoff = 7 * HOUR - 2 * MIN - 6 * HOUR
    step = op.process(0, KEY[0], KEY[1], cutoff, "edge")
    assert step.late is None and step.changes
    step = op.process(0, KEY[0], KEY[1], cutoff - 1, "edge")
    assert step.late is not None


@pytest.mark.parametrize(("seconds", "sessions"), [(1800, 1), (1801, 2)])
def test_gap_of_exactly_g_joins_and_one_second_more_splits(seconds: int, sessions: int) -> None:
    op = SessionOperator(EAGER, partitions=1)
    op.process(0, KEY[0], KEY[1], 0, "t")
    op.process(0, KEY[0], KEY[1], seconds, "t")
    assert op.state_size() == sessions


def test_global_watermark_is_the_minimum_over_partitions() -> None:
    op = SessionOperator(EAGER, partitions=2)
    op.process(0, "a", "tv", 10 * HOUR, "t")
    assert op.watermark is None  # partition 1 has produced nothing yet
    op.process(1, "b", "tv", 2 * HOUR, "t")
    assert op.watermark == 2 * HOUR - 2 * MIN
    step = op.process(0, "a", "tv", 2 * HOUR - 6 * HOUR - 2 * MIN - 1, "t")
    assert step.late is not None
    step = op.process(0, "a", "tv", 2 * HOUR - 6 * HOUR - 2 * MIN, "t")
    assert step.late is None


def test_on_watermark_emits_first_after_the_watermark_passes_end_plus_gap() -> None:
    op = SessionOperator(ON_WATERMARK, partitions=1)
    assert feed(op, [0, 10]) == []  # nothing is visible while the session can still grow
    assert feed(op, [41]) == []  # new session; watermark 39 min is below 10 + 30 = 40
    emitted = feed(op, [43])  # watermark 41 min passes 40
    assert [(c["op"], c["session_id"], c["heartbeats"]) for c in emitted] == [("+I", sid(0), 2)]
    assert emitted[0]["wm"] == 41 * MIN and emitted[0]["wm"] > emitted[0]["end"] + 30 * MIN


def test_on_watermark_late_bridge_retracts_only_what_was_emitted() -> None:
    op = SessionOperator(ON_WATERMARK, partitions=1)
    out = feed(op, [0, 10, 50, 100])
    assert shape(out) == [("+I", sid(0), 1, 0, 10, 2), ("+I", sid(50), 1, 50, 50, 1)]
    late = feed(op, [30])  # bridges two emitted sessions: a full retraction sequence
    assert shape(late) == [
        ("-D", sid(50), 1, 50, 50, 1),
        ("-U", sid(0), 1, 0, 10, 2),
        ("+U", sid(0), 2, 0, 50, 4),
    ]


def test_on_watermark_bridge_with_a_session_not_yet_emitted_is_quiet_about_it() -> None:
    op = SessionOperator(ON_WATERMARK, partitions=1)
    out = feed(op, [0, 10, 50, 81])  # watermark 79: session 0 emitted, session 50 (ends 80) not
    assert shape(out) == [("+I", sid(0), 1, 0, 10, 2)]
    late = feed(op, [30])
    assert shape(late) == [("-U", sid(0), 1, 0, 10, 2), ("+U", sid(0), 2, 0, 50, 4)]


def test_on_watermark_session_created_behind_the_watermark_is_emitted_at_once() -> None:
    op = SessionOperator(ON_WATERMARK, partitions=1)
    feed(op, [0, 300])  # watermark at 5h - 2min
    changes = feed(op, [120])  # a brand new session, already past end + G
    assert [(c["op"], c["session_id"]) for c in changes] == [("+I", sid(120))]


def test_state_is_purged_once_no_acceptable_event_can_touch_a_session() -> None:
    op = SessionOperator(EAGER, partitions=1)
    feed(op, [0, 1])  # the session ends at minute 1; purge needs watermark > 1 + 30 + 360
    feed(op, [393])  # watermark 391: not strictly past the threshold
    assert op.state_size() == 2 and op.stats.purged == 0
    feed(op, [394])  # watermark 392
    assert op.state_size() == 1 and op.stats.purged == 1
    # and indeed nothing acceptable can touch the purged session any more
    step = op.process(0, KEY[0], KEY[1], 2 * MIN, "t")
    assert step.late is not None
    op.finish()
    assert op.state_size() == 0 and op.keys == {} and op.watermark == END_OF_STREAM


def test_finish_flushes_pending_sessions_under_on_watermark() -> None:
    op = SessionOperator(ON_WATERMARK, partitions=1)
    assert feed(op, [0, 5]) == []
    flushed = op.finish()
    assert [(c["op"], c["heartbeats"], c["wm"]) for c in flushed] == [("+I", 2, END_OF_STREAM)]
    assert op.state_size() == 0


def test_snapshot_restore_continues_with_identical_output() -> None:
    rng = random.Random(3)
    events = [(rng.randrange(0, 20 * HOUR), rng.randrange(3)) for _ in range(600)]
    events.sort(key=lambda e: e[0] + rng.randrange(0, 90))

    def run(split: int | None) -> list[Change]:
        op = SessionOperator(ON_WATERMARK, partitions=3)
        out: list[Change] = []
        for i, (ts, p) in enumerate(events):
            if i == split:
                snap = op.snapshot()
                op = SessionOperator(ON_WATERMARK, partitions=3)
                op.restore(snap)
            out += op.process(p, f"v{p}", "tv", ts, "t").changes
        out += op.finish()
        return out

    assert run(None) == run(250)


def test_restore_rejects_a_snapshot_from_another_policy() -> None:
    snap = SessionOperator(EAGER).snapshot()
    with pytest.raises(ValueError, match="different emission policy"):
        SessionOperator(ON_WATERMARK).restore(snap)


@pytest.mark.parametrize("policy", [EAGER, ON_WATERMARK])
@pytest.mark.parametrize("seed", range(8))
def test_changelog_materialises_to_the_batch_sessionisation(policy: str, seed: int) -> None:
    """Random late, out-of-order, bridging input: the changelog must equal a batch recompute."""
    rng = random.Random(seed)
    viewers = [(f"v{i}", d) for i in range(6) for d in ("tv", "mobile")]
    events: list[tuple[int, int, str, str, str]] = []
    for viewer, device in viewers:
        t = rng.randrange(0, 3 * HOUR)
        for _ in range(rng.randrange(3, 9)):
            for _ in range(rng.randrange(1, 40)):
                delay = rng.choice([0, 0, 0, 30, 90, rng.randrange(HOUR, 5 * HOUR)])
                events.append((t + delay, t, viewer, device, "t"))
                t += 60
            t += rng.randrange(20 * MIN, 3 * HOUR)
    events.sort()
    op = SessionOperator(policy, partitions=1)
    table = Materialiser()
    accepted = []
    for _, ts, viewer, device, title in events:
        step = op.process(0, viewer, device, ts, title)
        for c in step.changes:
            table.apply(c)
        if step.late is None:
            accepted.append((viewer, device, ts, title))
    for c in op.finish():
        table.apply(c)
    oracle = sessionise(accepted)
    want = {
        (r["viewer_id"], r["device_type"], r["start"], r["end"], r["heartbeats"])
        for r in oracle.iter_rows(named=True)
    }
    have = {
        (r["viewer_id"], r["device_type"], r["start"], r["end"], r["heartbeats"])
        for r in table.sessions.values()
    }
    assert have == want
    assert op.state_size() == 0
