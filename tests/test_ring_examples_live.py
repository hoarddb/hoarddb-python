# SPDX-License-Identifier: Apache-2.0
"""The shipped ring examples against a real ring: each runs to the end in a subprocess and exits 0,
so an example that drifts from the server (a refused word, an undeclared aggregate, an expand of a
field that names no bucket) fails here. documents.py and keyed_stores.py run twice, because an
example that cannot run again is a trap for the next reader; admin.py runs once, because it
creates databases that a second run finds already there (a known gap: there is no drop database to
reset them).

Skipped, with the way to run it, when HOARDDB_LIVE_ADDRS is unset, like test_ring_live.py. The first
address is dialled; HOARDDB_LIVE_PASSWORD and HOARDDB_LIVE_FINGERPRINT (the dialled node's
SHA256:... pin) are needed too. HOARDDB_NODE_ID is cleared so admin.py does not call the
membership verbs.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

LIVE = os.environ.get("HOARDDB_LIVE_ADDRS", "").strip()
FINGERPRINT = os.environ.get("HOARDDB_LIVE_FINGERPRINT", "").strip()

pytestmark = pytest.mark.skipif(
    not LIVE or not FINGERPRINT,
    reason=(
        "HOARDDB_LIVE_ADDRS or HOARDDB_LIVE_FINGERPRINT is not set: start a ring with "
        "scripts/live-ring.sh and set both, with HOARDDB_LIVE_PASSWORD"
    ),
)

ROOT = Path(__file__).resolve().parent.parent
EXAMPLES = ROOT / "examples" / "ring"


def run_example(name: str) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    env.pop("HOARDDB_NODE_ID", None)
    env["HOARDDB_ADDR"] = LIVE.split(",")[0].strip()
    env["HOARDDB_FINGERPRINT"] = FINGERPRINT
    env["HOARDDB_ROOT_PASSWORD"] = os.environ.get("HOARDDB_LIVE_PASSWORD", "")
    env["PYTHONPATH"] = os.pathsep.join([str(ROOT / "src"), env.get("PYTHONPATH", "")])
    return subprocess.run(
        [sys.executable, str(EXAMPLES / name)],
        cwd=EXAMPLES,
        env=env,
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )


@pytest.mark.parametrize("name", ["documents.py", "keyed_stores.py"])
def test_the_example_runs_to_the_end_twice(name: str) -> None:
    for attempt in (1, 2):
        done = run_example(name)
        assert done.returncode == 0, (
            f"{name} run {attempt} exited {done.returncode}:\n{done.stderr}"
        )


def test_the_admin_example_runs_to_the_end() -> None:
    done = run_example("admin.py")
    assert done.returncode == 0, f"admin.py exited {done.returncode}:\n{done.stderr}"
