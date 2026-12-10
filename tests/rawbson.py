# SPDX-License-Identifier: Apache-2.0
"""Raw BSON by hand, for documents the driver refuses to write and so cannot be made with it: a
reply with a member the table does not know, out of order or widened. Elements are byte strings,
documents are built from them."""

from __future__ import annotations

import struct


def int32(value: int) -> bytes:
    return struct.pack("<i", value)


def cstring(text: str) -> bytes:
    return text.encode("utf-8") + b"\x00"


def document(*elements: bytes) -> bytes:
    """A document from already-encoded elements."""
    body = b"".join(elements) + b"\x00"
    return int32(len(body) + 4) + body


def element(kind: int, name: str, value: bytes) -> bytes:
    return bytes([kind]) + cstring(name) + value


def string(text: str) -> bytes:
    return int32(len(text.encode("utf-8")) + 1) + cstring(text)


def string_element(name: str, text: str) -> bytes:
    return element(0x02, name, string(text))
