# SPDX-License-Identifier: Apache-2.0
"""The quickstart step of scripts/smoke_dist.py: the README programs are run by the interpreter of
a clean environment against the one-node fake ring, and a program that fails or prints something
else is named. Here the interpreter is the one running the tests, pointed at the sources; the real
thing, with the built wheel installed into an empty environment, is ``python scripts/smoke_dist.py
--build``."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

import smoke_dist
from readmekit import ROOT

SOURCES = {"PYTHONPATH": str(ROOT / "src")}


def readme_with(tmp_path: Path, replace: dict[str, str]) -> Path:
    text = (ROOT / "README.md").read_text(encoding="utf-8")
    for old, new in replace.items():
        assert old in text, old
        text = text.replace(old, new)
    path = tmp_path / "README.md"
    path.write_text(text, encoding="utf-8")
    return path


def test_the_readme_quickstarts_pass_when_they_run_as_written(tmp_path: Path) -> None:
    problems = smoke_dist.check_quickstart(
        sys.executable, tmp_path / "scratch", ROOT / "README.md", SOURCES
    )
    assert problems == []


def test_a_quickstart_that_prints_something_else_is_named(tmp_path: Path) -> None:
    readme = readme_with(
        tmp_path, {"print(f\"{profile['Name']} bought {bought['item']}\")": 'print("hello")'}
    )
    problems = smoke_dist.check_quickstart(sys.executable, tmp_path / "scratch", readme, SOURCES)
    assert len(problems) == 2, "both forms print it"
    assert all("Ada bought coffee" in problem and "hello" in problem for problem in problems)


def test_a_quickstart_that_crashes_is_named_with_what_it_said(tmp_path: Path) -> None:
    readme = readme_with(
        tmp_path, {"await client.create_database(": "await client.create_databse("}
    )
    problems = smoke_dist.check_quickstart(sys.executable, tmp_path / "scratch", readme, SOURCES)
    assert len(problems) == 1
    assert "asyncio" in problems[0] and "create_databse" in problems[0]


def test_a_readme_with_no_quickstart_is_named(tmp_path: Path) -> None:
    path = tmp_path / "README.md"
    path.write_text("# nothing here\n", encoding="utf-8")
    problems = smoke_dist.check_quickstart(sys.executable, tmp_path / "scratch", path, SOURCES)
    assert len(problems) == 2
    assert all("no python block" in problem for problem in problems)


@pytest.mark.parametrize("label", ["asyncio", "blocking"])
def test_the_step_names_the_form_that_failed(tmp_path: Path, label: str) -> None:
    broken = {
        "blocking": "\n    ada.upsert(",
        "asyncio": "\n        await ada.upsert(",
    }[label]
    readme = readme_with(tmp_path, {broken: broken.replace("upsert", "upsrt")})
    problems = smoke_dist.check_quickstart(sys.executable, tmp_path / "scratch", readme, SOURCES)
    assert any(label in problem for problem in problems)
