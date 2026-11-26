"""The session operator: event-time sessions with a merging window, a watermark, allowed lateness
and a signed changelog.

State is one sorted list of sessions per key (viewer_id, device_type). An event ``t`` touches a
session when it lies within the gap G of the session's ``[start, end]``. That is at most two
sessions: it either opens a new session, extends one, moves a session's start earlier (which
re-keys it, because the id is a hash of the start), or bridges two sessions and merges them. The
earliest-starting session survives a merge and the others are deleted.

Watermark: per-partition maximum event time minus the out-of-orderness bound, global watermark is
the minimum over partitions. An event older than ``watermark - lateness`` is dropped to a side
output. A session is purged once ``watermark - lateness`` passes ``end + G``, since no acceptable
event can touch it any more.

Emission policies:
  eager         every change to a session is emitted.
  on_watermark  a session is first emitted when the watermark passes ``end + G``; changes made
                before that are silent, and afterwards every change (all caused by events that
                arrive behind the watermark) is emitted.
"""

from __future__ import annotations

import heapq
from bisect import bisect_left, bisect_right
from dataclasses import asdict, dataclass, field
from typing import Any

from .changelog import (
    DELETE,
    INSERT,
    REASON_MERGE,
    REASON_REKEY,
    UPDATE_AFTER,
    UPDATE_BEFORE,
    Change,
)
from .common import (
    END_OF_STREAM,
    GAP_SECONDS,
    HEARTBEAT_SECONDS,
    LATENESS_SECONDS,
    OUT_OF_ORDERNESS_SECONDS,
    PARTITIONS,
    Key,
    session_id,
)

EAGER = "eager"
ON_WATERMARK = "on_watermark"
POLICIES = (EAGER, ON_WATERMARK)


@dataclass(slots=True)
class Session:
    start: int
    end: int
    heartbeats: int
    titles: set[str]
    version: int = 0  # last emitted version; 0 means the session was never emitted


@dataclass(slots=True)
class KeyState:
    starts: list[int] = field(default_factory=list)
    sessions: list[Session] = field(default_factory=list)


@dataclass
class Stats:
    accepted: int = 0
    late_dropped: int = 0
    merges: int = 0  # sessions absorbed into an earlier session
    rekeys: int = 0  # sessions whose start moved earlier
    purged: int = 0

    def as_dict(self) -> dict[str, int]:
        return asdict(self)


@dataclass
class StepResult:
    changes: list[Change]
    late: dict[str, Any] | None = None


_Snap = tuple[int, int, int, tuple[str, ...]]


def _snap(s: Session) -> _Snap:
    return (s.start, s.end, s.heartbeats, tuple(sorted(s.titles)))


class SessionOperator:
    def __init__(
        self,
        policy: str = EAGER,
        gap: int = GAP_SECONDS,
        lateness: int = LATENESS_SECONDS,
        out_of_orderness: int = OUT_OF_ORDERNESS_SECONDS,
        partitions: int = PARTITIONS,
    ) -> None:
        if policy not in POLICIES:
            raise ValueError(f"unknown policy {policy!r}")
        self.policy = policy
        self.gap = gap
        self.lateness = lateness
        self.out_of_orderness = out_of_orderness
        self.partitions = partitions
        self.keys: dict[Key, KeyState] = {}
        self.partition_max: list[int | None] = [None] * partitions
        self.watermark: int | None = None
        self.frontier = 0  # newest event time accepted anywhere
        self.stats = Stats()
        self._close_heap: list[tuple[int, str, str, int, int]] = []
        self._purge_heap: list[tuple[int, str, str, int, int]] = []

    # ------------------------------------------------------------------ input

    def process(
        self, partition: int, viewer_id: str, device_type: str, ts: int, title: str
    ) -> StepResult:
        wm = self.watermark
        if wm is not None and ts < wm - self.lateness:
            self.stats.late_dropped += 1
            return StepResult(
                [],
                {
                    "viewer_id": viewer_id,
                    "device_type": device_type,
                    "event_ts": ts,
                    "title": title,
                    "watermark": wm,
                },
            )
        changes: list[Change] = []
        self.stats.accepted += 1
        self.frontier = max(self.frontier, ts)
        self._apply((viewer_id, device_type), ts, title, wm, changes)
        current = self.partition_max[partition]
        self.partition_max[partition] = ts if current is None else max(current, ts)
        if all(m is not None for m in self.partition_max):
            new_wm = min(m for m in self.partition_max if m is not None) - self.out_of_orderness
            if wm is None or new_wm > wm:
                self.watermark = new_wm
                self._advance(changes)
        return StepResult(changes)

    def finish(self) -> list[Change]:
        """End of input: the watermark jumps to infinity, closing and purging everything."""
        changes: list[Change] = []
        self.watermark = END_OF_STREAM
        self._advance(changes)
        return changes

    # -------------------------------------------------------------- the window

    def _apply(self, key: Key, ts: int, title: str, wm: int | None, changes: list[Change]) -> None:
        ks = self.keys.setdefault(key, KeyState())
        i = bisect_right(ks.starts, ts)
        left = ks.sessions[i - 1] if i > 0 else None
        if left is not None and ts > left.end + self.gap:
            left = None
        right = ks.sessions[i] if i < len(ks.sessions) else None
        if right is not None and right.start - ts > self.gap:
            right = None

        if left is not None and right is not None:  # bridge: merge right into left
            if right.version:
                self._emit(changes, DELETE, key, _snap(right), right.version, wm)
                changes[-1].update(reason=REASON_MERGE, related=session_id(key, left.start))
            old = _snap(left)
            left.end = right.end
            left.heartbeats += right.heartbeats + 1
            left.titles |= right.titles
            left.titles.add(title)
            del ks.sessions[i]
            del ks.starts[i]
            self.stats.merges += 1
            self._publish(changes, key, left, old, wm)
        elif left is not None:  # join / extend
            old = _snap(left)
            left.end = max(left.end, ts)
            left.heartbeats += 1
            left.titles.add(title)
            self._publish(changes, key, left, old, wm)
        elif right is not None:  # an earlier start re-keys the session
            moved = Session(ts, right.end, right.heartbeats + 1, right.titles | {title})
            if right.version:
                self._emit(changes, DELETE, key, _snap(right), right.version, wm)
                changes[-1].update(reason=REASON_REKEY, related=session_id(key, ts))
            ks.sessions[i] = moved
            ks.starts[i] = ts
            self.stats.rekeys += 1
            self._publish(changes, key, moved, None, wm)
        else:  # a new session
            fresh = Session(ts, ts, 1, {title})
            ks.starts.insert(i, ts)
            ks.sessions.insert(i, fresh)
            self._publish(changes, key, fresh, None, wm)

    def _publish(
        self,
        changes: list[Change],
        key: Key,
        s: Session,
        old: _Snap | None,
        wm: int | None,
    ) -> None:
        """Apply the emission policy to a session that has just changed."""
        grew = old is None or old[1] != s.end
        if grew:
            heapq.heappush(
                self._purge_heap, (s.end + self.gap + self.lateness, key[0], key[1], s.start, s.end)
            )
        if s.version and old is not None:
            self._emit(changes, UPDATE_BEFORE, key, old, s.version, wm)
            s.version += 1
            self._emit(changes, UPDATE_AFTER, key, _snap(s), s.version, wm)
        elif self.policy == EAGER or (wm is not None and wm > s.end + self.gap):
            s.version = 1
            self._emit(changes, INSERT, key, _snap(s), 1, wm)
        elif grew:
            heapq.heappush(self._close_heap, (s.end + self.gap, key[0], key[1], s.start, s.end))

    def _emit(
        self,
        changes: list[Change],
        op: str,
        key: Key,
        snap: _Snap,
        version: int,
        wm: int | None,
    ) -> None:
        start, end, heartbeats, titles = snap
        changes.append(
            {
                "op": op,
                "session_id": session_id(key, start),
                "version": version,
                "key": [key[0], key[1]],
                "start": start,
                "end": end,
                "heartbeats": heartbeats,
                "watched_seconds": heartbeats * HEARTBEAT_SECONDS,
                "titles": list(titles),
                "reason": None,
                "related": None,
                "wm": wm,
                "frontier": self.frontier,
            }
        )

    # --------------------------------------------------------------- watermark

    def _lookup(self, key: Key, start: int) -> Session | None:
        ks = self.keys.get(key)
        if ks is None:
            return None
        i = bisect_left(ks.starts, start)
        if i < len(ks.starts) and ks.starts[i] == start:
            return ks.sessions[i]
        return None

    def _advance(self, changes: list[Change]) -> None:
        wm = self.watermark
        assert wm is not None
        while self._close_heap and self._close_heap[0][0] < wm:
            _, viewer, device, start, end = heapq.heappop(self._close_heap)
            key = (viewer, device)
            s = self._lookup(key, start)
            if s is not None and s.end == end and not s.version:
                s.version = 1
                self._emit(changes, INSERT, key, _snap(s), 1, wm)
        while self._purge_heap and self._purge_heap[0][0] < wm:
            _, viewer, device, start, end = heapq.heappop(self._purge_heap)
            key = (viewer, device)
            s = self._lookup(key, start)
            if s is None or s.end != end:
                continue  # stale heap entry: the session grew or was merged away
            ks = self.keys[key]
            i = bisect_left(ks.starts, start)
            del ks.sessions[i]
            del ks.starts[i]
            self.stats.purged += 1
            if not ks.sessions:
                del self.keys[key]

    # -------------------------------------------------------------- inspection

    def state_size(self) -> int:
        """Number of sessions currently held in state."""
        return sum(len(ks.sessions) for ks in self.keys.values())

    # ------------------------------------------------------------- checkpoints

    def snapshot(self) -> dict[str, Any]:
        keys = []
        for key in sorted(self.keys):
            ks = self.keys[key]
            rows = [
                [s.start, s.end, s.heartbeats, sorted(s.titles), s.version] for s in ks.sessions
            ]
            keys.append([key[0], key[1], rows])
        return {
            "policy": self.policy,
            "partition_max": self.partition_max,
            "watermark": self.watermark,
            "frontier": self.frontier,
            "stats": self.stats.as_dict(),
            "keys": keys,
        }

    def restore(self, snap: dict[str, Any]) -> None:
        if snap["policy"] != self.policy:
            raise ValueError("checkpoint was written under a different emission policy")
        self.partition_max = list(snap["partition_max"])
        self.watermark = snap["watermark"]
        self.frontier = snap["frontier"]
        self.stats = Stats(**snap["stats"])
        self.keys = {}
        self._close_heap = []
        self._purge_heap = []
        for viewer, device, rows in snap["keys"]:
            ks = KeyState()
            for start, end, heartbeats, titles, version in rows:
                s = Session(start, end, heartbeats, set(titles), version)
                ks.starts.append(start)
                ks.sessions.append(s)
                heapq.heappush(
                    self._purge_heap, (end + self.gap + self.lateness, viewer, device, start, end)
                )
                if not version:
                    heapq.heappush(self._close_heap, (end + self.gap, viewer, device, start, end))
            self.keys[(viewer, device)] = ks
