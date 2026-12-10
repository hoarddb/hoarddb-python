# SPDX-License-Identifier: Apache-2.0
"""Loaders for the frozen vector files. Read-only: nothing here ever writes to the corpus.

The corpus is ``clients/testdata/`` in the monorepo and ``testdata/`` at the repository root in the
exported repository, where ``clients/python`` is the root (``scripts/export/python.manifest``
copies the four vector folders there). :func:`vector_directory` finds either.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent


def vector_directory(folder: str) -> Path:
    """The shared vector folder ``folder``: the package's own ``testdata/`` first, then the
    ``testdata/`` beside it.

    The exported repository carries the corpus in its own tree, and the monorepo's package does
    not (the original is ``clients/testdata/``). A missing folder names both places it looked.
    """
    package_tree = ROOT / "testdata" / folder
    shared_tree = ROOT.parent / "testdata" / folder
    for candidate in (package_tree, shared_tree):
        if candidate.is_dir():
            return candidate
    raise FileNotFoundError(
        f"vector folder {folder!r} not found: looked in {package_tree} and {shared_tree}"
    )


DRIVER_VECTORS = vector_directory("driver-vectors") / "v1.json"
URI_VECTORS = vector_directory("uri-vectors") / "v1.json"
BSON_CORPUS = vector_directory("bson-vectors") / "v1.json"

Vector = dict[str, Any]


def driver_vectors(kind: str | None = None, group: str | None = None) -> list[Vector]:
    data = json.loads(DRIVER_VECTORS.read_text(encoding="utf-8"))
    out: list[Vector] = data["vectors"]
    if kind is not None:
        out = [v for v in out if v["kind"] == kind]
    if group is not None:
        out = [v for v in out if v["group"] == group]
    return out


def uri_vectors() -> dict[str, Any]:
    data: dict[str, Any] = json.loads(URI_VECTORS.read_text(encoding="utf-8"))
    return data
