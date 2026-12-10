# SPDX-License-Identifier: Apache-2.0
"""Runs a program the way the README says to: a file in a project folder, run by a Python that can
import ``hoarddb``, with the environment variables of the quickstart, against the one-node rig. The
unit test points Python at the sources; scripts/smoke_dist.py points it at the interpreter of a
clean environment the built wheel was installed into. Node's quickstart-run."""

from __future__ import annotations

import asyncio
import os
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path

from quickstartrig import quickstart_rig


@dataclass(frozen=True)
class Run:
    code: int | None
    stdout: str
    stderr: str
    # The requests the rig saw, in order.
    seen: list[str]


def fenced_blocks(markdown: str) -> list[tuple[str, str]]:
    """The fenced blocks of a markdown file: the language word and the text."""
    return [
        (match["lang"], match["text"])
        for match in re.finditer(r"^```(?P<lang>[a-z]*)\n(?P<text>.*?)^```$", markdown, re.S | re.M)
    ]


def quickstart_of(markdown: str, marker: str = "RingClient.dial") -> str:
    """The README block that holds a quickstart program: the first python block that calls
    ``marker``."""
    for lang, text in fenced_blocks(markdown):
        if lang == "python" and marker in text:
            return text
    raise LookupError(f"the README has no python block that calls {marker}")


async def run_quickstart(
    source: str,
    project: Path,
    python: str,
    *,
    extra_environment: dict[str, str] | None = None,
    timeout: float = 60.0,
    password: str = "choose-a-long-password",
) -> Run:
    """Writes ``source`` as first.py in ``project`` and runs it against a fresh rig."""
    async with quickstart_rig(password) as rig:
        (project / "first.py").write_text(source, encoding="utf-8")
        environment = {
            key: value for key, value in os.environ.items() if not key.startswith("HOARDDB_")
        }
        environment.update(rig.environment(project))
        environment.update(extra_environment or {})
        # A thread, not asyncio's subprocess: the loop must stay free to serve the rig, and the
        # pipes of a subprocess transport are not released before the loop ends.
        done = await asyncio.to_thread(
            subprocess.run,
            [python, "first.py"],
            cwd=project,
            env=environment,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        return Run(done.returncode, done.stdout, done.stderr, list(rig.seen))
