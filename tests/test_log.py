from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

from latebridge.common import partition_for
from latebridge.log import OffsetStore, PartitionLog, Topic, merged_records


def fill(log: PartitionLog, n: int) -> None:
    for i in range(n):
        log.append(f"k{i}", {"i": i}, ts=i)


def test_segments_roll_every_n_records(tmp_path: Path, opened: Callable[[Any], Any]) -> None:
    log = opened(PartitionLog(tmp_path / "p", segment_records=100))
    fill(log, 250)
    log.flush()
    assert log.segment_bases == [0, 100, 200]
    files = sorted(p.name for p in (tmp_path / "p").glob("*.jsonl"))
    assert files == [f"{b:020d}.jsonl" for b in (0, 100, 200)]
    counts = [len((tmp_path / "p" / f).read_text().splitlines()) for f in files]
    assert counts == [100, 100, 50]


def test_sparse_index_has_one_entry_per_100_records(
    tmp_path: Path, opened: Callable[[Any], Any]
) -> None:
    log = opened(PartitionLog(tmp_path / "p", segment_records=250))
    fill(log, 600)
    log.flush()
    entries = []
    for base in (0, 250, 500):
        lines = (tmp_path / "p" / f"{base:020d}.index").read_text().split("\n")
        entries.append([tuple(map(int, ln.split())) for ln in lines if ln])
    assert [[o for o, _ in e] for e in entries] == [[0, 100, 200], [300, 400], [500]]
    # byte positions are real: seeking there lands on the indexed record
    for base, rows in zip((0, 250, 500), entries, strict=True):
        with open(tmp_path / "p" / f"{base:020d}.jsonl", "rb") as fh:
            for offset, pos in rows:
                fh.seek(pos)
                assert json.loads(fh.readline())["o"] == offset


def test_read_from_any_offset_returns_the_right_record(
    tmp_path: Path, opened: Callable[[Any], Any]
) -> None:
    log = opened(PartitionLog(tmp_path / "p", segment_records=250))
    fill(log, 600)
    for offset in (0, 1, 99, 100, 101, 249, 250, 251, 399, 400, 599):
        first = log.read(offset, limit=1)[0]
        assert first["o"] == offset and first["v"] == {"i": offset}
    assert log.read(600) == []
    tail = log.read(590)
    assert [r["o"] for r in tail] == list(range(590, 600))


def test_seek_uses_the_index_not_a_scan_from_the_start(
    tmp_path: Path, opened: Callable[[Any], Any]
) -> None:
    log = opened(PartitionLog(tmp_path / "p", segment_records=1000))
    fill(log, 500)
    log.flush()
    assert log._seek_position(0, 50) == 0
    pos_100 = log._seek_position(0, 150)
    assert pos_100 > 0
    assert pos_100 == log._seek_position(0, 199)
    assert log._seek_position(0, 250) > pos_100


def test_offsets_are_contiguous_per_partition(tmp_path: Path, opened: Callable[[Any], Any]) -> None:
    topic = opened(Topic(tmp_path, "heartbeats", partitions=3, segment_records=40))
    for i in range(500):
        topic.append(f"v{i % 37:04d}", {"i": i}, ts=i)
    topic.flush()
    assert sum(topic.end_offsets()) == 500
    for p in range(3):
        offsets = [r["o"] for r in topic.partition(p).iter_from(0)]
        assert offsets == list(range(topic.partition(p).end_offset))


def test_partitioner_is_stable_and_keeps_a_viewer_on_one_partition() -> None:
    assert partition_for("v0001") == partition_for("v0001")
    assert {partition_for(f"v{i:04d}") for i in range(200)} == {0, 1, 2}
    assert partition_for("v0001") == 2  # crc32 based, so identical in every process


def test_truncate_then_append_keeps_offsets_contiguous(
    tmp_path: Path, opened: Callable[[Any], Any]
) -> None:
    log = opened(PartitionLog(tmp_path / "p", segment_records=100))
    fill(log, 350)
    log.truncate(230)
    assert log.end_offset == 230
    assert log.segment_bases == [0, 100, 200]
    assert [r["o"] for r in log.read(225)] == [225, 226, 227, 228, 229]
    log.append("x", {"new": True})
    assert log.read(229)[1]["o"] == 230 and log.read(230)[0]["v"] == {"new": True}
    log.truncate(100)  # exactly on a segment boundary
    assert log.segment_bases == [0] and log.end_offset == 100
    log.append("y", {})
    assert log.segment_bases == [0, 100]
    log.truncate(0)
    assert log.end_offset == 0 and log.read(0) == []


def test_reopen_recovers_end_offset_and_drops_a_torn_write(
    tmp_path: Path, opened: Callable[[Any], Any]
) -> None:
    log = opened(PartitionLog(tmp_path / "p", segment_records=100))
    fill(log, 130)
    log.close()
    last = tmp_path / "p" / f"{100:020d}.jsonl"
    with open(last, "ab") as fh:
        fh.write(b'{"o":130,"ts":0,"k":"torn"')  # crash mid-write, no newline
    again = opened(PartitionLog(tmp_path / "p", segment_records=100))
    assert again.end_offset == 130
    assert again.append("k", {"ok": 1}) == 130
    assert [r["o"] for r in again.read(125)] == [125, 126, 127, 128, 129, 130]


def test_merged_records_orders_by_append_time_and_resumes(
    tmp_path: Path, opened: Callable[[Any], Any]
) -> None:
    topic = opened(Topic(tmp_path, "t", partitions=3, segment_records=50))
    for i in range(300):
        topic.append(f"v{i % 11:04d}", {"i": i}, ts=i // 2)  # ties across partitions
    full = [(p, o) for p, o, _ in merged_records(topic)]
    stamps = [rec["ts"] for _p, _o, rec in merged_records(topic)]
    assert stamps == sorted(stamps) and len(full) == 300
    cut = 120
    seen = [0, 0, 0]
    for p, o in full[:cut]:
        seen[p] = o + 1
    assert [(p, o) for p, o, _ in merged_records(topic, seen)] == full[cut:]


def test_offset_store_commits_atomically(tmp_path: Path) -> None:
    store = OffsetStore(tmp_path / "offsets.json")
    assert store.fetch("g", "t") is None
    store.commit("g", "t", [3, 4, 5])
    store.commit("g", "u", [7])
    store.commit("g", "t", [6, 7, 8])
    assert store.fetch("g", "t") == [6, 7, 8] and store.fetch("g", "u") == [7]
    assert sorted(p.name for p in tmp_path.iterdir()) == ["offsets.json"]  # no temp file left
