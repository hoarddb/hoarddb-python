# SPDX-License-Identifier: Apache-2.0
"""The ring files of the shared corpus's driver-vectors/: ring-constants.json (what the wire
module generates from its own source) and ring-inputs.json (a structured input beside the bytes
of each ring request row). Read-only. Python reads a 64-bit number exactly, so no loader trick is
needed (the Node loader turns a long number into a bigint for that reason)."""

from __future__ import annotations

import json
from typing import Any

import vectors

DIRECTORY = vectors.DRIVER_VECTORS.parent
CONSTANTS_FILE = DIRECTORY / "ring-constants.json"
INPUTS_FILE = DIRECTORY / "ring-inputs.json"


def load_ring_constants() -> dict[str, Any]:
    data: dict[str, Any] = json.loads(CONSTANTS_FILE.read_text(encoding="utf-8"))
    return data


def load_ring_inputs() -> dict[str, Any]:
    data: dict[str, Any] = json.loads(INPUTS_FILE.read_text(encoding="utf-8"))
    return data


ROUTING_FILE = DIRECTORY / "ring-routing.json"


def load_ring_routing() -> dict[str, Any]:
    """ring-routing.json: the placements and plans the server generated with its own placement
    code."""
    data: dict[str, Any] = json.loads(ROUTING_FILE.read_text(encoding="utf-8"))
    return data
