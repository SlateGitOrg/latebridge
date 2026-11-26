"""Changelog record vocabulary.

``+I`` inserts a session, ``-U``/``+U`` retract the old version of a session and emit the new one,
``-D`` deletes a session (absorbed by a merge, or re-keyed because an earlier event moved its
start). Every record carries the full session content, so a consumer can apply its sign without
looking anything up.
"""

from __future__ import annotations

from typing import Any

INSERT = "+I"
UPDATE_BEFORE = "-U"
UPDATE_AFTER = "+U"
DELETE = "-D"

ADDITIONS = frozenset({INSERT, UPDATE_AFTER})
RETRACTIONS = frozenset({UPDATE_BEFORE, DELETE})

REASON_MERGE = "merge"
REASON_REKEY = "rekey"

Change = dict[str, Any]


def sign(op: str) -> int:
    return 1 if op in ADDITIONS else -1


def record_rank(record: Change) -> int:
    """Total order of one session id's records: +I v1 < -U v1 < +U v2 < -U v2 < ... < -D vN.

    A replayed record has a rank the consumer has already seen, which is how it is recognised.
    """
    v = record["version"]
    return 2 * v - 1 if record["op"] in ADDITIONS else 2 * v
