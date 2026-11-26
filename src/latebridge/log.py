"""Append-only segment-file log, with no broker.

Layout: ``<root>/<topic>/<partition>/<base_offset>.jsonl`` where the file name is the offset of the
first record in the segment. A segment is rolled after ``segment_records`` records. Next to each
segment a sparse index ``<base_offset>.index`` holds one ``offset byte_position`` line for every
record whose offset is a multiple of ``index_interval`` (100), so a read from an arbitrary offset
seeks to the nearest indexed byte position and scans forward at most 99 records.

Each line is one JSON object: ``{"o": offset, "ts": append_time_ms, "k": key, "v": value}``.
Consumer-group offsets live in a small JSON file that is replaced atomically.
"""

from __future__ import annotations

import bisect
import heapq
import json
import os
import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from .common import partition_for
from .fsutil import read_json, write_json_atomic

SEGMENT_DIGITS = 20
INDEX_INTERVAL = 100

Record = dict[str, Any]


def _dumps(obj: Any) -> bytes:
    return (json.dumps(obj, separators=(",", ":")) + "\n").encode()


class PartitionLog:
    """One partition: a directory of rolling segment files."""

    def __init__(
        self,
        directory: Path,
        segment_records: int = 10_000,
        index_interval: int = INDEX_INTERVAL,
    ) -> None:
        if segment_records < 1:
            raise ValueError("segment_records must be positive")
        self.directory = directory
        self.directory.mkdir(parents=True, exist_ok=True)
        self.segment_records = segment_records
        self.index_interval = index_interval
        self._bases: list[int] = sorted(int(p.stem) for p in directory.glob("*.jsonl"))
        self._fh: Any = None
        self._index_fh: Any = None
        self._active_count = 0
        self._active_pos = 0
        self._next_offset = 0
        self._recover()

    # ------------------------------------------------------------------ paths

    def _segment_path(self, base: int) -> Path:
        return self.directory / f"{base:0{SEGMENT_DIGITS}d}.jsonl"

    def _index_path(self, base: int) -> Path:
        return self.directory / f"{base:0{SEGMENT_DIGITS}d}.index"

    # --------------------------------------------------------------- recovery

    def _scan_segment(self, base: int) -> tuple[int, int, list[tuple[int, int]]]:
        """Return (record_count, valid_byte_length, index_entries) for a segment on disk."""
        count = 0
        pos = 0
        entries: list[tuple[int, int]] = []
        with open(self._segment_path(base), "rb") as fh:
            for line in fh:
                if not line.endswith(b"\n"):
                    break  # torn final write: ignore it
                offset = base + count
                if offset % self.index_interval == 0:
                    entries.append((offset, pos))
                pos += len(line)
                count += 1
        return count, pos, entries

    def _recover(self) -> None:
        if not self._bases:
            return
        base = self._bases[-1]
        count, valid, entries = self._scan_segment(base)
        path = self._segment_path(base)
        if path.stat().st_size != valid:
            with open(path, "r+b") as fh:
                fh.truncate(valid)
        self._rewrite_index(base, entries)
        self._active_count = count
        self._active_pos = valid
        self._next_offset = base + count

    def _rewrite_index(self, base: int, entries: list[tuple[int, int]]) -> None:
        with open(self._index_path(base), "w", encoding="ascii") as fh:
            fh.writelines(f"{o} {p}\n" for o, p in entries)

    # ------------------------------------------------------------------ write

    @property
    def end_offset(self) -> int:
        """The offset the next appended record will get."""
        return self._next_offset

    @property
    def segment_bases(self) -> list[int]:
        return list(self._bases)

    def _open_active(self) -> None:
        if self._bases and self._active_count < self.segment_records:
            base = self._bases[-1]
        else:
            base = self._next_offset
            self._bases.append(base)
            self._active_count = 0
            self._active_pos = 0
        self._fh = open(self._segment_path(base), "ab")
        self._index_fh = open(self._index_path(base), "a", encoding="ascii")

    def _close_active(self) -> None:
        for fh in (self._fh, self._index_fh):
            if fh is not None:
                fh.close()
        self._fh = None
        self._index_fh = None

    def append(self, key: str, value: Any, ts: int = 0) -> int:
        if self._fh is not None and self._active_count >= self.segment_records:
            self._close_active()
        if self._fh is None:
            self._open_active()
        offset = self._next_offset
        data = _dumps({"o": offset, "ts": ts, "k": key, "v": value})
        if offset % self.index_interval == 0:
            self._index_fh.write(f"{offset} {self._active_pos}\n")
        self._fh.write(data)
        self._active_pos += len(data)
        self._active_count += 1
        self._next_offset += 1
        return offset

    def flush(self, sync: bool = False) -> None:
        for fh in (self._fh, self._index_fh):
            if fh is not None:
                fh.flush()
        if sync and self._fh is not None:
            os.fsync(self._fh.fileno())

    def close(self) -> None:
        self._close_active()

    # ------------------------------------------------------------------- read

    def _index_entries(self, base: int) -> list[tuple[int, int]]:
        path = self._index_path(base)
        if not path.exists():
            return []
        out = []
        with open(path, encoding="ascii") as fh:
            for line in fh:
                o, p = line.split()
                out.append((int(o), int(p)))
        return out

    def _seek_position(self, base: int, offset: int) -> int:
        """Byte position at which to start scanning for `offset` in segment `base`."""
        best = 0
        for o, p in self._index_entries(base):
            if o <= offset:
                best = p
            else:
                break
        return best

    def iter_from(self, offset: int) -> Iterator[Record]:
        """Yield records with offset >= `offset`, in order, across segments."""
        self.flush()
        if offset >= self._next_offset or not self._bases:
            return
        i = max(bisect.bisect_right(self._bases, offset) - 1, 0)
        for base in self._bases[i:]:
            with open(self._segment_path(base), "rb") as fh:
                if base <= offset:
                    fh.seek(self._seek_position(base, offset))
                for line in fh:
                    if not line.endswith(b"\n"):
                        return
                    rec = json.loads(line)
                    if rec["o"] >= offset:
                        yield rec

    def read(self, offset: int, limit: int | None = None) -> list[Record]:
        out: list[Record] = []
        for rec in self.iter_from(offset):
            if limit is not None and len(out) >= limit:
                break
            out.append(rec)
        return out

    # --------------------------------------------------------------- truncate

    def truncate(self, to_offset: int) -> None:
        """Drop every record at or after `to_offset`."""
        if to_offset >= self._next_offset:
            return
        self.flush()
        self._close_active()
        for base in [b for b in self._bases if b >= to_offset]:
            self._segment_path(base).unlink()
            self._index_path(base).unlink(missing_ok=True)
        self._bases = [b for b in self._bases if b < to_offset]
        if self._bases:
            base = self._bases[-1]
            pos = self._byte_position_of(base, to_offset)
            with open(self._segment_path(base), "r+b") as fh:
                fh.truncate(pos)
            entries = [(o, p) for o, p in self._index_entries(base) if o < to_offset]
            self._rewrite_index(base, entries)
            self._active_count = to_offset - base
            self._active_pos = pos
        else:
            self._active_count = 0
            self._active_pos = 0
        self._next_offset = to_offset

    def _byte_position_of(self, base: int, offset: int) -> int:
        """Byte position of the first record with offset >= `offset` (or end of segment)."""
        pos = self._seek_position(base, offset)
        with open(self._segment_path(base), "rb") as fh:
            fh.seek(pos)
            for line in fh:
                if json.loads(line)["o"] >= offset:
                    break
                pos += len(line)
        return pos


class Topic:
    """A named set of partitions under ``<root>/<topic>``."""

    def __init__(
        self, root: Path, name: str, partitions: int = 1, segment_records: int = 10_000
    ) -> None:
        self.name = name
        self.partitions = partitions
        self._logs = [
            PartitionLog(root / name / str(p), segment_records=segment_records)
            for p in range(partitions)
        ]

    def partition(self, index: int) -> PartitionLog:
        return self._logs[index]

    def append(self, key: str, value: Any, ts: int = 0) -> tuple[int, int]:
        """Append by key hash; returns (partition, offset)."""
        p = partition_for(key, self.partitions)
        return p, self._logs[p].append(key, value, ts)

    def end_offsets(self) -> list[int]:
        return [log.end_offset for log in self._logs]

    def flush(self, sync: bool = False) -> None:
        for log in self._logs:
            log.flush(sync)

    def close(self) -> None:
        for log in self._logs:
            log.close()

    def truncate_all(self, offsets: list[int]) -> None:
        for log, off in zip(self._logs, offsets, strict=True):
            log.truncate(off)

    def reset(self) -> None:
        """Delete every record of every partition."""
        for log in self._logs:
            log.close()
            shutil.rmtree(log.directory)
        root = self._logs[0].directory.parent
        self._logs = [
            PartitionLog(root / str(p), segment_records=self._logs[0].segment_records)
            for p in range(self.partitions)
        ]


def merged_records(
    topic: Topic, offsets: list[int] | None = None
) -> Iterator[tuple[int, int, Record]]:
    """The consumption order: a k-way merge of the partitions by append time.

    Ties on append time go to the lower partition. Each partition's append times are
    non-decreasing, so the merge order is a pure function of the log content, and resuming from a
    vector of per-partition offsets continues exactly where an earlier run stopped.
    """
    offsets = list(offsets) if offsets else [0] * topic.partitions

    def stream(p: int, start: int) -> Iterator[tuple[int, int, int, Record]]:
        for rec in topic.partition(p).iter_from(start):
            yield rec["ts"], p, rec["o"], rec

    streams = [stream(p, offsets[p]) for p in range(topic.partitions)]
    for _ts, p, offset, rec in heapq.merge(*streams, key=lambda t: (t[0], t[1], t[2])):
        yield p, offset, rec


class OffsetStore:
    """Consumer-group offsets in one small JSON file, replaced atomically on every commit."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def _load(self) -> dict[str, Any]:
        return read_json(self.path) if self.path.exists() else {}

    def commit(self, group: str, topic: str, offsets: list[int]) -> None:
        data = self._load()
        data.setdefault(group, {})[topic] = offsets
        write_json_atomic(self.path, data)

    def fetch(self, group: str, topic: str) -> list[int] | None:
        return self._load().get(group, {}).get(topic)
