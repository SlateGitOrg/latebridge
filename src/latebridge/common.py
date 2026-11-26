"""Constants and small pure helpers shared by every module."""

from __future__ import annotations

import hashlib
import zlib
from datetime import UTC, datetime, timedelta

HEARTBEAT_SECONDS = 60
GAP_SECONDS = 30 * 60
LATENESS_SECONDS = 6 * 3600
OUT_OF_ORDERNESS_SECONDS = 2 * 60
PARTITIONS = 3

# Watermark value used once the input has ended: it passes every possible session.
END_OF_STREAM = 2**62

# Session length is bucketed by minutes watched (one heartbeat is one minute).
LENGTH_EDGES = (5, 15, 30, 60, 120, 240)
LENGTH_LABELS = ("0-5", "5-15", "15-30", "30-60", "60-120", "120-240", "240+")

EPOCH = int(datetime(2026, 3, 1, tzinfo=UTC).timestamp())

Key = tuple[str, str]


def partition_for(key: str, partitions: int = PARTITIONS) -> int:
    """Stable partitioner: Python's built-in hash is salted per process, crc32 is not."""
    return zlib.crc32(key.encode()) % partitions


def session_id(key: Key, start: int) -> str:
    """Session identity is a hash of the key and the session's start time."""
    raw = f"{key[0]}|{key[1]}|{start}".encode()
    return hashlib.blake2b(raw, digest_size=6).hexdigest()


def day_label(ts: int) -> str:
    return day_from_number(ts // 86400)


def day_from_number(day: int) -> str:
    return (datetime(1970, 1, 1, tzinfo=UTC) + timedelta(days=day)).date().isoformat()


def length_label(heartbeats: int) -> str:
    """Bucket label for a session that watched `heartbeats` minutes."""
    for edge, label in zip(LENGTH_EDGES, LENGTH_LABELS, strict=False):
        if heartbeats < edge:
            return label
    return LENGTH_LABELS[-1]
