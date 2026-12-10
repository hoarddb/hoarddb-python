# SPDX-License-Identifier: Apache-2.0
"""The five-minute test (unit 13): the README quickstart runs as written, in both of its forms,
every public method of the ring clients appears in a README block or an example, and the examples
only import names the package exports. The built-wheel variant of the first test is
scripts/smoke_dist.py. Node's ring-readme tests."""

from __future__ import annotations

import ast
import importlib
import re
import sys
from pathlib import Path

from aiokit import aio
from quickstartrun import fenced_blocks, quickstart_of, run_quickstart
from readmekit import README, ROOT
from ringsurface import public_methods

README_TEXT = README.read_text(encoding="utf-8")
EXAMPLES = ROOT / "examples" / "ring"
BLOCKING = "BlockingClient.dial"
EXPECTED = [
    "admin.py",
    "blocking.py",
    "cluster.py",
    "documents.py",
    "keyed_stores.py",
    "queues.py",
    "quickstart.py",
    "quickstart_blocking.py",
    "ringenv.py",
]
SEEN = [
    "create_database app",
    "create_bucket User",
    "upsert",
    "push Purchases",
    "get",
    "pop Purchases",
]


def example_files() -> list[Path]:
    return sorted(EXAMPLES.glob("*.py"))


def without_header(source: str) -> str:
    """The program after the licence and the comment above it."""
    lines = source.split("\n")
    at = 0
    while at < len(lines) and lines[at].startswith("#"):
        at += 1
    return "\n".join(lines[at:]).lstrip("\n")


def sources_environment() -> dict[str, str]:
    return {"PYTHONPATH": str(ROOT / "src")}


@aio
async def test_the_readme_quickstart_runs_as_written_against_a_one_node_fake_ring(
    tmp_path: Path,
) -> None:
    run = await run_quickstart(
        quickstart_of(README_TEXT),
        tmp_path,
        sys.executable,
        extra_environment=sources_environment(),
    )
    assert run.code == 0, f"exit {run.code}\n{run.stderr}"
    assert run.stdout == "Ada bought coffee\n"
    assert run.seen == SEEN
    assert "It prints `Ada bought coffee`" in README_TEXT, "the README says the same output"


@aio
async def test_the_blocking_quickstart_of_the_readme_runs_as_written_too(tmp_path: Path) -> None:
    run = await run_quickstart(
        quickstart_of(README_TEXT, BLOCKING),
        tmp_path,
        sys.executable,
        extra_environment=sources_environment(),
    )
    assert run.code == 0, f"exit {run.code}\n{run.stderr}"
    assert run.stdout == "Ada bought coffee\n"
    assert run.seen == SEEN


def test_the_quickstarts_in_the_readme_are_the_example_files() -> None:
    quickstart = (EXAMPLES / "quickstart.py").read_text(encoding="utf-8")
    blocking = (EXAMPLES / "quickstart_blocking.py").read_text(encoding="utf-8")
    assert quickstart_of(README_TEXT) == without_header(quickstart)
    assert quickstart_of(README_TEXT, BLOCKING) == without_header(blocking)


def test_the_readme_says_python_3_11_and_shows_every_command_the_quickstart_needs() -> None:
    start = README_TEXT.index("## Quickstart (ring cluster)")
    quick = README_TEXT[start : README_TEXT.index("### The calls")]
    assert len(quick) > 500, "the section exists"
    assert README_TEXT.index("## Quickstart (ring cluster)") < README_TEXT.index("### The calls")
    assert "Python 3.11" in quick
    commands = [text.strip() for lang, text in fenced_blocks(quick) if lang == "bash"]
    assert any("pip install" in text and ".whl" in text for text in commands), "install the wheel"
    assert any("hoarddb-server" in text for text in commands), "start a server"
    assert any("HOARDDB_FINGERPRINT" in text for text in commands), "the fingerprint"
    assert any("HOARDDB_ROOT_PASSWORD" in text for text in commands), "the password"
    assert "python first.py" in commands, "run it"
    assert "7433" in quick, "the port"
    assert "admin" in quick, "the user"


def test_a_second_run_of_the_quickstart_is_a_second_run_of_the_same_program() -> None:
    for code in (quickstart_of(README_TEXT), quickstart_of(README_TEXT, BLOCKING)):
        assert "if_not_exists=True" in code
        assert ".upsert(" in code, "an insert would fail the second time"
        assert ".insert(" not in code


def python_text() -> str:
    blocks = [text for lang, text in fenced_blocks(README_TEXT) if lang == "python"]
    return "\n".join([*blocks, *(path.read_text(encoding="utf-8") for path in example_files())])


def test_every_public_method_appears_in_a_readme_block_or_an_example() -> None:
    text = python_text()
    missing: list[str] = []
    for module, names in (
        ("hoarddb.ring", ("RingClient", "RingBucket", "RingEntity", "RingStore")),
        (
            "hoarddb.ring.blocking",
            ("BlockingClient", "BlockingBucket", "BlockingEntity", "BlockingStore"),
        ),
    ):
        namespace = importlib.import_module(module)
        for name in names:
            methods = public_methods(getattr(namespace, name))
            assert len(methods) >= 2, f"{name} was read: {sorted(methods)}"
            missing += [
                f"{name}.{method}"
                for method in methods
                if re.search(rf"[.\s]{method}\(", text) is None
            ]
    assert missing == [], "add a line that calls each of these to an example or the quickstart"
    assert re.search(r'\w+\["\w+"\]', text), 'the one sugar, users["ada"], is shown'


def test_every_example_parses_and_imports_only_names_the_package_exports() -> None:
    assert [path.name for path in example_files()] == EXPECTED
    for path in example_files():
        source = path.read_text(encoding="utf-8")
        assert source.startswith("# SPDX-License-Identifier: Apache-2.0"), path.name
        tree = ast.parse(source, str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("hoarddb"):
                module = importlib.import_module(node.module or "")
                for alias in node.names:
                    assert hasattr(module, alias.name), (
                        f"{path.name} imports {alias.name}, which {node.module} does not export"
                    )
