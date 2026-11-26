"""The streaming job: consume the input log, run the session operator, write the changelog,
feed the materialisers, checkpoint, and recover.

Everything lives under one working directory::

    <work>/log/heartbeats/<partition>/...       input topic (3 partitions)
    <work>/log/sessions-changelog/0/...         output topic (the signed changelog)
    <work>/log/late_dropped/0/...               side output for events beyond allowed lateness
    <work>/log/consumer_offsets.json            consumer-group offsets (atomic JSON)
    <work>/checkpoint/checkpoint.json           operator state + offsets + output positions
    <work>/materialised/sinks.json              both materialisers and their output offset

Recovery: a restart reads the checkpoint, truncates the output and late topics back to the
checkpointed positions and replays the input from the checkpointed offsets. The operator is
deterministic, so the replay re-emits byte-identical records; the materialiser, whose state may be
ahead of the checkpoint, ignores each (session_id, version) it has already applied.
"""

from __future__ import annotations

import json
import shutil
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from .common import (
    GAP_SECONDS,
    LATENESS_SECONDS,
    OUT_OF_ORDERNESS_SECONDS,
    PARTITIONS,
)
from .fsutil import read_json, write_json_atomic
from .log import OffsetStore, Topic, merged_records
from .materialiser import AppendOnlyMaterialiser, Materialiser
from .session_operator import EAGER, SessionOperator

INPUT_TOPIC = "heartbeats"
OUTPUT_TOPIC = "sessions-changelog"
LATE_TOPIC = "late_dropped"
OPERATOR_GROUP = "session-operator"
MATERIALISER_GROUP = "materialiser"


@dataclass
class PipelineConfig:
    policy: str = EAGER
    partitions: int = PARTITIONS
    gap: int = GAP_SECONDS
    lateness: int = LATENESS_SECONDS
    out_of_orderness: int = OUT_OF_ORDERNESS_SECONDS
    checkpoint_every: int = 2500
    sink_every: int = 1000
    segment_records: int = 5000


@dataclass
class RunResult:
    consumed: int = 0
    killed: bool = False
    finished: bool = False
    resumed_from: int | None = None
    replay_window: int = 0  # output records the materialiser had applied beyond the checkpoint
    output_position: int = 0
    stats: dict[str, int] = field(default_factory=dict)


class Paths:
    def __init__(self, work: Path) -> None:
        self.work = work
        self.log = work / "log"
        self.offsets = self.log / "consumer_offsets.json"
        self.checkpoint = work / "checkpoint" / "checkpoint.json"
        self.sinks = work / "materialised" / "sinks.json"
        self.summary = work / "summary.json"
        self.config = work / "config.json"


def save_config(work: Path, config: PipelineConfig) -> None:
    write_json_atomic(Paths(work).config, asdict(config))


def load_config(work: Path) -> PipelineConfig:
    path = Paths(work).config
    return PipelineConfig(**read_json(path)) if path.exists() else PipelineConfig()


def produce(events_path: Path, work: Path, config: PipelineConfig | None = None) -> int:
    """Write generated heartbeats into the input topic, partitioned by hash(viewer_id).

    Resets everything downstream of the input (outputs, checkpoint, materialised state).
    """
    config = config or load_config(work)
    paths = Paths(work)
    for stale in (paths.log, paths.checkpoint.parent, paths.sinks.parent):
        if stale.exists():
            shutil.rmtree(stale)
    if paths.summary.exists():
        paths.summary.unlink()
    topic = Topic(paths.log, INPUT_TOPIC, config.partitions, config.segment_records)
    n = 0
    with open(events_path, encoding="utf-8") as fh:
        for line in fh:
            e = json.loads(line)
            value = {
                "viewer_id": e["viewer_id"],
                "device_type": e["device_type"],
                "event_ts": e["event_ts"],
                "title": e["title"],
            }
            topic.append(e["viewer_id"], value, ts=e["ingest_ms"])
            n += 1
    topic.flush(sync=True)
    topic.close()
    save_config(work, config)
    return n


class Pipeline:
    def __init__(self, work: Path, config: PipelineConfig | None = None) -> None:
        self.paths = Paths(work)
        self.config = config or load_config(work)
        save_config(work, self.config)

    # ------------------------------------------------------------------- run

    def run(self, stop_after: int | None = None) -> RunResult:
        """Run (or resume) the job. `stop_after` simulates a kill after that many records."""
        cfg = self.config
        paths = self.paths
        inp = Topic(paths.log, INPUT_TOPIC, cfg.partitions, cfg.segment_records)
        out = Topic(paths.log, OUTPUT_TOPIC, 1, cfg.segment_records)
        late = Topic(paths.log, LATE_TOPIC, 1, cfg.segment_records)
        try:
            return self._run(inp, out, late, stop_after)
        finally:
            for topic in (inp, out, late):
                topic.close()

    def _run(self, inp: Topic, out: Topic, late: Topic, stop_after: int | None) -> RunResult:
        cfg = self.config
        paths = self.paths
        store = OffsetStore(paths.offsets)
        op = SessionOperator(
            cfg.policy, cfg.gap, cfg.lateness, cfg.out_of_orderness, cfg.partitions
        )
        result = RunResult()

        cp = read_json(paths.checkpoint) if paths.checkpoint.exists() else None
        if cp is not None and cp["policy"] != cfg.policy:
            raise ValueError("work directory holds a checkpoint from another emission policy")
        if cp is not None and cp["finished"]:
            result.consumed = cp["consumed"]
            result.finished = True
            result.output_position = cp["output_position"]
            result.stats = cp["operator"]["stats"]
            return result

        if cp is not None:
            op.restore(cp["operator"])
            offsets = list(cp["offsets"])
            consumed = cp["consumed"]
            out.truncate_all([cp["output_position"]])
            late.truncate_all([cp["late_position"]])
            sinks, sink_offset = self._load_sinks()
            result.resumed_from = consumed
            result.replay_window = max(sink_offset - cp["output_position"], 0)
            sink_offset = min(sink_offset, cp["output_position"])
        else:
            out.reset()
            late.reset()
            offsets = [0] * cfg.partitions
            consumed = 0
            sinks, sink_offset = (Materialiser(), AppendOnlyMaterialiser()), 0

        out_log = out.partition(0)
        late_log = late.partition(0)

        def drain_sink() -> None:
            nonlocal sink_offset
            for rec in out_log.read(sink_offset):
                sinks[0].apply(rec["v"])
                sinks[1].apply(rec["v"])
            sink_offset = out_log.end_offset
            write_json_atomic(
                paths.sinks,
                {
                    "offset": sink_offset,
                    "materialiser": sinks[0].snapshot(),
                    "append_only": sinks[1].snapshot(),
                },
            )
            store.commit(MATERIALISER_GROUP, OUTPUT_TOPIC, [sink_offset])

        def checkpoint(finished: bool) -> None:
            out.flush(sync=True)
            late.flush(sync=True)
            write_json_atomic(
                paths.checkpoint,
                {
                    "version": 1,
                    "policy": cfg.policy,
                    "consumed": consumed,
                    "offsets": offsets,
                    "output_position": out_log.end_offset,
                    "late_position": late_log.end_offset,
                    "operator": op.snapshot(),
                    "finished": finished,
                },
            )
            store.commit(OPERATOR_GROUP, INPUT_TOPIC, offsets)

        for p, offset, rec in merged_records(inp, offsets):
            v = rec["v"]
            step = op.process(p, v["viewer_id"], v["device_type"], v["event_ts"], v["title"])
            offsets[p] = offset + 1
            consumed += 1
            for change in step.changes:
                out_log.append(change["session_id"], change, ts=rec["ts"])
            if step.late is not None:
                late_log.append(v["viewer_id"], {**step.late, "partition": p, "offset": offset})
            if consumed % cfg.sink_every == 0:
                drain_sink()
            if consumed % cfg.checkpoint_every == 0:
                checkpoint(finished=False)
            if stop_after is not None and consumed >= stop_after:
                out.flush()
                late.flush()
                result.consumed = consumed
                result.killed = True
                result.output_position = out_log.end_offset
                result.stats = op.stats.as_dict()
                return result

        for change in op.finish():
            out_log.append(change["session_id"], change, ts=0)
        drain_sink()
        checkpoint(finished=True)
        result.consumed = consumed
        result.finished = True
        result.output_position = out_log.end_offset
        result.stats = op.stats.as_dict()
        write_json_atomic(
            paths.summary,
            {
                "policy": cfg.policy,
                "consumed": consumed,
                "output_records": out_log.end_offset,
                "late_dropped": late_log.end_offset,
                "operator": result.stats,
                "state_after_finish": op.state_size(),
                "resumed_from": result.resumed_from,
                "replay_window": result.replay_window,
                "replays_ignored": sinks[0].ignored,
            },
        )
        return result

    # ----------------------------------------------------------------- sinks

    def _load_sinks(self) -> tuple[tuple[Materialiser, AppendOnlyMaterialiser], int]:
        if not self.paths.sinks.exists():
            return (Materialiser(), AppendOnlyMaterialiser()), 0
        data = read_json(self.paths.sinks)
        return (
            Materialiser.from_snapshot(data["materialiser"]),
            AppendOnlyMaterialiser.from_snapshot(data["append_only"]),
        ), data["offset"]


def load_sinks(work: Path) -> tuple[Materialiser, AppendOnlyMaterialiser]:
    """Read the materialised state a finished (or interrupted) run left on disk."""
    data: dict[str, Any] = read_json(Paths(work).sinks)
    return (
        Materialiser.from_snapshot(data["materialiser"]),
        AppendOnlyMaterialiser.from_snapshot(data["append_only"]),
    )
