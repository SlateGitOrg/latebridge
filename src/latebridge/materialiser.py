"""Materialisers: apply the changelog to a ``sessions`` table and to signed aggregates.

``Materialiser`` is retraction-aware and idempotent. Every record of one session id has a rank
(see ``changelog.record_rank``); a record whose rank is not above the last applied rank for that id
is a replay and changes nothing. That makes a restart safe: after the operator rewinds to its
checkpoint it re-emits the same records, and the consumer ignores each (session_id, version) it
has already applied.

Aggregates are maintained by signs: an addition adds its session's contribution and a retraction
subtracts exactly what the matching addition added.

``AppendOnlyMaterialiser`` is the baseline that ignores ``-U`` and ``-D``. It upserts by session id,
so a session that was merged away stays in its table forever.
"""

from __future__ import annotations

from typing import Any

from .changelog import ADDITIONS, Change, record_rank, sign
from .common import LENGTH_LABELS, day_label, length_label

Row = dict[str, Any]


def _row(rec: Change) -> Row:
    return {
        "session_id": rec["session_id"],
        "viewer_id": rec["key"][0],
        "device_type": rec["key"][1],
        "start": rec["start"],
        "end": rec["end"],
        "heartbeats": rec["heartbeats"],
        "watched_seconds": rec["watched_seconds"],
        "titles": list(rec["titles"]),
    }


def aggregate_rows(rows: list[Row]) -> tuple[dict[str, list[int]], dict[str, int]]:
    """Recompute both aggregates from a list of session rows (used by the append-only baseline)."""
    by_day: dict[str, list[int]] = {}
    hist: dict[str, int] = {}
    for r in rows:
        cell = by_day.setdefault(f"{r['device_type']}|{day_label(r['start'])}", [0, 0])
        cell[0] += 1
        cell[1] += r["watched_seconds"]
        label = length_label(r["heartbeats"])
        hist[label] = hist.get(label, 0) + 1
    return by_day, hist


class Materialiser:
    def __init__(self) -> None:
        self.sessions: dict[str, Row] = {}
        self.last_rank: dict[str, int] = {}
        self.by_device_day: dict[str, list[int]] = {}  # "device|day" -> [count, watched_seconds]
        self.histogram: dict[str, int] = {}
        self.applied = 0
        self.ignored = 0

    def apply(self, rec: Change) -> bool:
        """Apply one changelog record; returns False when it is a replay."""
        sid = rec["session_id"]
        rank = record_rank(rec)
        if rank <= self.last_rank.get(sid, 0):
            self.ignored += 1
            return False
        self.last_rank[sid] = rank
        s = sign(rec["op"])
        if rec["op"] in ADDITIONS:
            self.sessions[sid] = _row(rec)
        else:
            self.sessions.pop(sid, None)
        cell = self.by_device_day.setdefault(f"{rec['key'][1]}|{day_label(rec['start'])}", [0, 0])
        cell[0] += s
        cell[1] += s * rec["watched_seconds"]
        label = length_label(rec["heartbeats"])
        self.histogram[label] = self.histogram.get(label, 0) + s
        self.applied += 1
        return True

    # --------------------------------------------------------------- reporting

    def nonzero_by_device_day(self) -> dict[str, list[int]]:
        return {k: list(v) for k, v in sorted(self.by_device_day.items()) if v != [0, 0]}

    def nonzero_histogram(self) -> dict[str, int]:
        order = {label: i for i, label in enumerate(LENGTH_LABELS)}
        return {k: v for k, v in sorted(self.histogram.items(), key=lambda kv: order[kv[0]]) if v}

    def session_count(self) -> int:
        return len(self.sessions)

    # ------------------------------------------------------------ persistence

    def snapshot(self) -> dict[str, Any]:
        return {
            "sessions": self.sessions,
            "last_rank": self.last_rank,
            "by_device_day": self.by_device_day,
            "histogram": self.histogram,
            "applied": self.applied,
            "ignored": self.ignored,
        }

    @classmethod
    def from_snapshot(cls, snap: dict[str, Any]) -> Materialiser:
        m = cls()
        m.sessions = snap["sessions"]
        m.last_rank = snap["last_rank"]
        m.by_device_day = snap["by_device_day"]
        m.histogram = snap["histogram"]
        m.applied = snap["applied"]
        m.ignored = snap["ignored"]
        return m


class AppendOnlyMaterialiser:
    """The comparison baseline: keeps +I and +U, ignores -U and -D."""

    def __init__(self) -> None:
        self.sessions: dict[str, Row] = {}

    def apply(self, rec: Change) -> bool:
        if rec["op"] not in ADDITIONS:
            return False
        self.sessions[rec["session_id"]] = _row(rec)
        return True

    def session_count(self) -> int:
        return len(self.sessions)

    def by_device_day(self) -> dict[str, list[int]]:
        return aggregate_rows(list(self.sessions.values()))[0]

    def snapshot(self) -> dict[str, Any]:
        return {"sessions": self.sessions}

    @classmethod
    def from_snapshot(cls, snap: dict[str, Any]) -> AppendOnlyMaterialiser:
        m = cls()
        m.sessions = snap["sessions"]
        return m
