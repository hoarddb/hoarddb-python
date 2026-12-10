# SPDX-License-Identifier: Apache-2.0
"""The bytes a ring read hands back (a document, an element of a store) as a dict, so a program
need not carry a codec of its own to look at them."""

from __future__ import annotations

from typing import Any

from hoarddb._bson import deserialize


def read_document(data: bytes) -> dict[str, Any]:
    """Reads the BSON bytes of a document or an element, as ``get``, ``pop``, ``take`` and
    ``get_many`` return them, into a dict. A 64-bit integer is an ``int``."""
    return deserialize(data)
