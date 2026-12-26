"""The README's first example runs as printed and produces the output shown under it."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

README = Path(__file__).parents[1] / "README.md"


def _first_block(language: str) -> str:
    return README.read_text(encoding="utf-8").split(f"```{language}\n", 1)[1].split("```", 1)[0]


def test_the_first_example_prints_the_documented_output() -> None:
    demo = subprocess.run(
        [sys.executable, "-c", _first_block("python")], capture_output=True, text=True, timeout=30
    )

    assert demo.stderr == ""
    assert demo.stdout == _first_block("text")
