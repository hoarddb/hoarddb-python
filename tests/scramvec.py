# SPDX-License-Identifier: Apache-2.0
"""scram-argon2id.json of the shared corpus's driver-vectors/: the known answers of the login
exchange. Read-only, like the other loaders."""

from __future__ import annotations

import json
from typing import Any

import vectors

FILE = vectors.vector_directory("driver-vectors")


def load_scram() -> dict[str, Any]:
    data: dict[str, Any] = json.loads((FILE / "scram-argon2id.json").read_text(encoding="utf-8"))
    return data
