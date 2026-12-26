"""CI runs on a pinned runner image, never on one that moves under it."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml

WORKFLOWS = sorted((Path(__file__).parents[1] / ".github" / "workflows").glob("*.y*ml"))


def _strings(node: Any) -> Iterator[str]:
    if isinstance(node, dict):
        node = node.values()
    if isinstance(node, str):
        yield node
    elif hasattr(node, "__iter__"):
        for child in node:
            yield from _strings(child)


def _moving_runners(workflow: str) -> list[str]:
    jobs = yaml.safe_load(workflow)["jobs"].values()
    named = _strings([[job.get("runs-on"), job.get("strategy")] for job in jobs])
    return [name for name in named if name.endswith("-latest")]


def test_no_workflow_runs_on_a_moving_runner() -> None:
    assert WORKFLOWS
    assert {path.name: _moving_runners(path.read_text()) for path in WORKFLOWS} == {
        path.name: [] for path in WORKFLOWS
    }


@pytest.mark.parametrize(
    "job",
    [
        "{runs-on: ubuntu-latest}",
        "{runs-on: [self-hosted, macos-latest]}",
        "{runs-on: '${{ matrix.os }}', strategy: {matrix: {os: [ubuntu-24.04, windows-latest]}}}",
    ],
)
def test_a_moving_runner_is_caught_however_it_is_named(job: str) -> None:
    assert len(_moving_runners(f"jobs: {{test: {job}}}")) == 1
