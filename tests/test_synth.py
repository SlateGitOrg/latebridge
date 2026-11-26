from __future__ import annotations

from collections import defaultdict

from latebridge.common import GAP_SECONDS, LATENESS_SECONDS, OUT_OF_ORDERNESS_SECONDS
from latebridge.synth import MIN_SEPARATION, SynthConfig, generate


def test_generation_is_deterministic_per_seed() -> None:
    a_events, a_truth = generate(SynthConfig.small(seed=11))
    b_events, b_truth = generate(SynthConfig.small(seed=11))
    c_events, _ = generate(SynthConfig.small(seed=12))
    assert a_events == b_events and a_truth == b_truth
    assert a_events != c_events


def test_small_config_records_the_injected_patterns() -> None:
    events, truth = generate(SynthConfig.small())
    assert truth["two_way"] == 12 and truth["three_way"] == 3
    assert truth["merge_removals"] == 12 + 2 * 3
    assert len(truth["late_dropped"]) == 8
    assert truth["events"] == len(events) > 4000
    assert {e["device_type"] for e in events} == {"tv", "web", "mobile"}
    assert len({e["viewer_id"] for e in events}) <= 80
    assert 0 < truth["restart_after_record"] < len(events)


def test_default_config_matches_the_documented_scale() -> None:
    events, truth = generate(SynthConfig())
    assert (truth["two_way"], truth["three_way"], len(truth["late_dropped"])) == (120, 15, 40)
    assert truth["merge_removals"] == 150
    assert 55_000 <= len(events) <= 65_000
    assert 2_300 <= len(truth["sessions"]) <= 2_700
    assert len({e["viewer_id"] for e in events}) == 400


def test_offline_episodes_are_on_mobile_with_35_minute_to_5_hour_outages() -> None:
    _, truth = generate(SynthConfig())
    for ep in truth["episodes"]:
        assert ep["device_type"] == "mobile"
        assert len(ep["offline"]) == (1 if ep["kind"] == "two_way" else 2)
        for a, b in ep["offline"]:
            minutes = (b - a) / 60 + 1
            assert 35 <= minutes <= 300
    three = [ep for ep in truth["episodes"] if ep["kind"] == "three_way"]
    assert len(three) == 15


def test_only_the_injected_merges_exist_between_planned_sessions() -> None:
    _, truth = generate(SynthConfig())
    by_key = defaultdict(list)
    for s in truth["sessions"]:
        by_key[(s["viewer_id"], s["device_type"])].append(s)
    bound = GAP_SECONDS + OUT_OF_ORDERNESS_SECONDS
    for sessions in by_key.values():
        for prev, nxt in zip(sessions, sessions[1:], strict=False):
            assert nxt["start"] - prev["end"] >= MIN_SEPARATION > bound


def test_buffered_heartbeats_arrive_after_the_reconnect_and_bridge_the_gap() -> None:
    events, truth = generate(SynthConfig.small())
    ingest = {(e["viewer_id"], e["device_type"], e["event_ts"]): e["ingest_ms"] for e in events}
    for ep in truth["episodes"]:
        key = (ep["viewer_id"], ep["device_type"])
        a, b = ep["offline"][0]
        last_live_before = ingest[(*key, a - 60)]
        buffered_first = ingest[(*key, a)]
        reconnect = b + 60  # first live heartbeat after the first outage
        assert buffered_first > ingest[(*key, reconnect)]
        assert buffered_first > last_live_before
        # viewed live, the heartbeats around the outage are more than G apart
        assert reconnect - (a - 60) > GAP_SECONDS


def test_stray_heartbeats_are_isolated_and_delivered_beyond_allowed_lateness() -> None:
    events, truth = generate(SynthConfig())
    by_id = {(e["viewer_id"], e["device_type"], e["event_ts"], e["title"]): e for e in events}
    times = defaultdict(list)
    for e in events:
        times[(e["viewer_id"], e["device_type"])].append(e["event_ts"])
    for d in truth["late_dropped"]:
        e = by_id[(d["viewer_id"], d["device_type"], d["event_ts"], d["title"])]
        assert e["ingest_ms"] / 1000 - e["event_ts"] > LATENESS_SECONDS + 3600
        others = [t for t in times[(d["viewer_id"], d["device_type"])] if t != d["event_ts"]]
        assert all(abs(t - d["event_ts"]) > GAP_SECONDS + OUT_OF_ORDERNESS_SECONDS for t in others)


def test_ordinary_heartbeats_are_delivered_within_the_out_of_orderness_bound() -> None:
    events, truth = generate(SynthConfig.small())
    stray = {(d["viewer_id"], d["event_ts"]) for d in truth["late_dropped"]}
    buffered = {
        (ep["viewer_id"], t)
        for ep in truth["episodes"]
        for a, b in ep["offline"]
        for t in range(a, b + 1, 60)
    }
    for e in events:
        k = (e["viewer_id"], e["event_ts"])
        if k in stray or k in buffered:
            continue
        assert 0 <= e["ingest_ms"] / 1000 - e["event_ts"] < OUT_OF_ORDERNESS_SECONDS
