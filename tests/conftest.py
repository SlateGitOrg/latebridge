from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from latebridge.pipeline import Pipeline, PipelineConfig, produce
from latebridge.session_operator import EAGER, ON_WATERMARK
from latebridge.synth import SynthConfig, generate, write_dataset


@pytest.fixture
def opened() -> Iterator[Callable[[Any], Any]]:
    """Register a log or topic so its file handles are closed at the end of the test."""
    items: list[Any] = []

    def register(item: Any) -> Any:
        items.append(item)
        return item

    yield register
    for item in items:
        item.close()


SMALL_CFG = dict(checkpoint_every=250, sink_every=100, segment_records=500)


def build_input(data_dir: Path, work: Path, config: PipelineConfig) -> None:
    produce(data_dir / "events.jsonl", work, config)


@pytest.fixture(scope="session")
def small_data(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("small-data")
    events, truth = generate(SynthConfig.small())
    write_dataset(events, truth, path)
    return path


@pytest.fixture(scope="session")
def run_small(small_data: Path, tmp_path_factory: pytest.TempPathFactory) -> Callable[..., Path]:
    """Factory: run the small dataset under a policy, optionally killed and resumed."""
    cache: dict[tuple[str, int | None], Path] = {}

    def run(policy: str = EAGER, kill_at: int | None = None) -> Path:
        key = (policy, kill_at)
        if key not in cache:
            work = tmp_path_factory.mktemp(f"small-{policy}-{kill_at}")
            cfg = PipelineConfig(policy=policy, **SMALL_CFG)
            build_input(small_data, work, cfg)
            first = Pipeline(work, cfg).run(stop_after=kill_at)
            if first.killed:
                Pipeline(work, cfg).run()
            cache[key] = work
        return cache[key]

    return run


@pytest.fixture(scope="session")
def full_run(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, Path]:
    """The default-size dataset (about 59,000 heartbeats) run eagerly with a mid-run restart."""
    data = tmp_path_factory.mktemp("full-data")
    events, truth = generate(SynthConfig())
    write_dataset(events, truth, data)
    work = tmp_path_factory.mktemp("full-work")
    cfg = PipelineConfig(policy=EAGER)
    build_input(data, work, cfg)
    Pipeline(work, cfg).run(stop_after=truth["restart_after_record"])
    Pipeline(work, cfg).run()
    return data, work


__all__ = ["EAGER", "ON_WATERMARK"]
