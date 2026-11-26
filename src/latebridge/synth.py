"""Seeded generator for synthetic player heartbeats, with late-data patterns injected on purpose.

Every viewer uses one to three devices (tv, web, mobile). A (viewer, device) pair is one session
key. A viewing session is a run of heartbeats, one per 60 s, with a diurnal start time and a
log-normal length. Consecutive sessions of a key are at least 45 minutes apart, which is more than
the 30-minute gap plus the 2-minute out-of-orderness bound plus the delivery jitter, so the only
merges in the data are the ones injected here:

* offline episodes on mobile: the player keeps watching with no connection for 35 minutes to 5
  hours and buffers its heartbeats. The heartbeats before the outage and after the reconnect are
  delivered live; the buffer is delivered in order just after the first heartbeats that follow the
  reconnect. Viewed live, the two sessions are more than G apart; the buffer bridges them. A
  *three-way* episode has two outages, with a short live stretch between them, and both buffers
  are flushed together at the final reconnect.
* stray heartbeats delivered more than the allowed lateness (6 h) after their event time, on
  isolated viewing, so they must end up in ``late_dropped``.
* all other heartbeats are delivered with a jitter of 0 to 100 s, so neighbours swap order, but
  stay inside the 2-minute out-of-orderness bound.

``truth.json`` records the injected episodes, the stray heartbeats, the planned final sessions, and
the record position at which the consumer restart should happen.
"""

from __future__ import annotations

import json
import math
import random
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from .common import (
    EPOCH,
    GAP_SECONDS,
    HEARTBEAT_SECONDS,
    LATENESS_SECONDS,
    OUT_OF_ORDERNESS_SECONDS,
    Key,
)

DEVICES = (("tv", 0.55), ("web", 0.45), ("mobile", 0.80))
MIN_SEPARATION = 45 * 60
JITTER_MS = 100_000
FLUSH_DELAY_MS = 170_000
TAIL_MARGIN = 30 * 60
TITLES = 120

HOUR_WEIGHTS = (
    1.0, 0.6, 0.4, 0.3, 0.3, 0.4, 0.8, 1.2, 1.5, 1.5, 1.5, 1.8,
    2.2, 2.2, 2.0, 1.8, 2.0, 2.5, 3.2, 4.2, 5.0, 5.0, 4.0, 2.5,
)  # fmt: skip


@dataclass(frozen=True)
class SynthConfig:
    seed: int = 7
    viewers: int = 400
    days: int = 2
    two_way: int = 120
    three_way: int = 15
    late_events: int = 40
    sessions_per_key_day: float = 1.75

    @classmethod
    def small(cls, seed: int = 7) -> SynthConfig:
        """The tests-size configuration: 80 viewers over one day."""
        return cls(seed=seed, viewers=80, days=1, two_way=12, three_way=3, late_events=8)


@dataclass
class _Block:
    kind: str  # plain | two_way | three_way
    key: Key
    segments: list[tuple[str, int]]  # ("live" | "offline", heartbeat count)
    start: int = 0

    @property
    def beats(self) -> int:
        return sum(n for _, n in self.segments)

    @property
    def span(self) -> int:
        return self.beats * HEARTBEAT_SECONDS


def _poisson(rng: random.Random, lam: float) -> int:
    limit = math.exp(-lam)
    k, p = 0, 1.0
    while True:
        p *= rng.random()
        if p <= limit:
            return k
        k += 1


def _plain_length(rng: random.Random) -> int:
    return min(max(round(rng.lognormvariate(math.log(11), 0.9)), 1), 120)


def _title_picker(rng: random.Random) -> Any:
    weights = [1.0 / (i + 1) ** 0.8 for i in range(TITLES)]
    names = [f"title-{i + 1:03d}" for i in range(TITLES)]
    return lambda: rng.choices(names, weights)[0]


def _start_time(rng: random.Random, days: int) -> int:
    day = rng.randrange(days)
    hour = rng.choices(range(24), HOUR_WEIGHTS)[0]
    return EPOCH + day * 86400 + hour * 3600 + rng.randrange(3600)


def _fits(start: int, span: int, taken: list[tuple[int, int]], horizon: int) -> bool:
    end = start + span
    if end > horizon:
        return False
    return all(start >= e + MIN_SEPARATION or end + MIN_SEPARATION <= s for s, e in taken)


def generate(config: SynthConfig) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Return (events in delivery order, truth)."""
    rng = random.Random(config.seed)
    pick_title = _title_picker(rng)
    horizon = EPOCH + config.days * 86400 - TAIL_MARGIN

    keys: list[Key] = []
    for v in range(config.viewers):
        owned = [d for d, p in DEVICES if rng.random() < p] or ["mobile"]
        keys.extend((f"v{v + 1:04d}", d) for d in owned)
    keys.sort()
    mobile = [k for k in keys if k[1] == "mobile"]
    if config.two_way + config.three_way > len(mobile):
        raise ValueError("not enough mobile keys for the requested offline episodes")
    host_keys = rng.sample(mobile, config.two_way + config.three_way)
    episode_of: dict[Key, str] = {}
    for i, k in enumerate(host_keys):
        episode_of[k] = "two_way" if i < config.two_way else "three_way"

    # ---- plan blocks per key
    blocks: list[_Block] = []
    for key in keys:
        taken: list[tuple[int, int]] = []
        kind = episode_of.get(key)
        if kind == "two_way":
            m = 35 + int(265 * rng.random() ** 2)
            segs = [("live", rng.randint(6, 30)), ("offline", m), ("live", rng.randint(6, 30))]
        elif kind == "three_way":
            m1, m2 = (35 + int(85 * rng.random() ** 1.5) for _ in range(2))
            segs = [
                ("live", rng.randint(6, 30)),
                ("offline", m1),
                ("live", rng.randint(3, 10)),
                ("offline", m2),
                ("live", rng.randint(6, 30)),
            ]
        if kind:
            block = _Block(kind, key, segs)
            while True:
                block.start = _start_time(rng, config.days)
                if _fits(block.start, block.span, taken, horizon):
                    break
            taken.append((block.start, block.start + block.span))
            blocks.append(block)
        for _ in range(_poisson(rng, config.sessions_per_key_day * config.days)):
            block = _Block("plain", key, [("live", _plain_length(rng))])
            block.start = _start_time(rng, config.days)
            if _fits(block.start, block.span, taken, horizon):
                taken.append((block.start, block.start + block.span))
                blocks.append(block)

    # every viewer watches at least once, so the population is exactly `viewers` strong
    seen = {b.key[0] for b in blocks}
    for key in keys:
        if key[0] not in seen:
            seen.add(key[0])
            block = _Block("plain", key, [("live", _plain_length(rng))])
            while True:
                block.start = _start_time(rng, config.days)
                if block.start + block.span <= horizon:
                    break
            blocks.append(block)

    # ---- heartbeats for every block
    events: list[dict[str, Any]] = []
    planned: list[dict[str, Any]] = []
    episodes: list[dict[str, Any]] = []
    for block in blocks:
        viewer, device = block.key
        titles = [pick_title()]
        if block.beats >= 30 and rng.random() < 0.25:
            titles.append(pick_title())
        switch = rng.randrange(block.beats) if len(titles) > 1 else block.beats
        t = block.start
        index = 0
        live_starts: list[int] = []
        buffered: list[tuple[int, str]] = []
        offline_spans: list[list[int]] = []
        for seg_kind, n in block.segments:
            if seg_kind == "live":
                live_starts.append(t)
            else:
                offline_spans.append([t, t + (n - 1) * HEARTBEAT_SECONDS])
            for _ in range(n):
                title = titles[1] if index >= switch else titles[0]
                if seg_kind == "live":
                    ingest = t * 1000 + rng.randrange(JITTER_MS)
                    events.append(_event(viewer, device, t, title, ingest))
                else:
                    buffered.append((t, title))
                t += HEARTBEAT_SECONDS
                index += 1
        flush_base = live_starts[-1] * 1000 + FLUSH_DELAY_MS
        for k, (ts, title) in enumerate(buffered):
            events.append(_event(viewer, device, ts, title, flush_base + k * 10))
        end = block.start + (block.beats - 1) * HEARTBEAT_SECONDS
        used = sorted({e["title"] for e in events[-block.beats :]})
        planned.append(
            {
                "viewer_id": viewer,
                "device_type": device,
                "start": block.start,
                "end": end,
                "heartbeats": block.beats,
                "titles": used,
            }
        )
        if block.kind != "plain":
            episodes.append(
                {
                    "kind": block.kind,
                    "viewer_id": viewer,
                    "device_type": device,
                    "start": block.start,
                    "end": end,
                    "offline": offline_spans,
                    "heartbeats": block.beats,
                }
            )

    # ---- stray heartbeats beyond allowed lateness, on isolated viewing
    event_times: dict[Key, list[int]] = {}
    for e in events:
        event_times.setdefault((e["viewer_id"], e["device_type"]), []).append(e["event_ts"])
    strays: list[dict[str, Any]] = []
    low = EPOCH + 3600
    high = EPOCH + config.days * 86400 - LATENESS_SECONDS - 7200
    isolation = GAP_SECONDS + OUT_OF_ORDERNESS_SECONDS + 1800
    while len(strays) < config.late_events:
        key = rng.choice(keys)
        ts = rng.randrange(low, high)
        near = event_times.get(key, [])
        if any(abs(ts - other) < isolation for other in near):
            continue
        ingest = (ts + LATENESS_SECONDS + rng.randint(3600, 7200)) * 1000 + rng.randrange(1000)
        stray = _event(key[0], key[1], ts, pick_title(), ingest)
        strays.append(stray)
        event_times.setdefault(key, []).append(ts)
    events.extend(strays)

    events.sort(key=lambda e: (e["ingest_ms"], e["viewer_id"], e["device_type"], e["event_ts"]))
    planned.sort(key=lambda s: (s["viewer_id"], s["device_type"], s["start"]))
    truth: dict[str, Any] = {
        "config": asdict(config),
        "events": len(events),
        "keys": len(keys),
        "sessions": planned,
        "episodes": episodes,
        "two_way": sum(1 for e in episodes if e["kind"] == "two_way"),
        "three_way": sum(1 for e in episodes if e["kind"] == "three_way"),
        "late_dropped": [
            {k: s[k] for k in ("viewer_id", "device_type", "event_ts", "title")} for s in strays
        ],
        "restart_after_record": int(len(events) * 0.45) + 37,
    }
    truth["merge_removals"] = truth["two_way"] + 2 * truth["three_way"]
    return events, truth


def _event(viewer: str, device: str, ts: int, title: str, ingest_ms: int) -> dict[str, Any]:
    return {
        "viewer_id": viewer,
        "device_type": device,
        "event_ts": ts,
        "title": title,
        "ingest_ms": ingest_ms,
    }


def write_dataset(events: list[dict[str, Any]], truth: dict[str, Any], out: Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    with open(out / "events.jsonl", "w", encoding="utf-8") as fh:
        for e in events:
            fh.write(json.dumps(e, separators=(",", ":")) + "\n")
    with open(out / "truth.json", "w", encoding="utf-8") as fh:
        json.dump(truth, fh, separators=(",", ":"))


def load_truth(data: Path) -> dict[str, Any]:
    with open(data / "truth.json", encoding="utf-8") as fh:
        return json.load(fh)
