# SPDX-License-Identifier: Apache-2.0
"""The header of every bucket the client has described, by database and name.

This is the one per-bucket cost the client holds: bytes per declaration (tested under 2.5 KiB), no
per-bucket metric, and storing, reading and forgetting one header are each one dict operation
however many are cached; nothing here walks or copies the cache. A stored header is never changed,
only replaced, so a reader may keep the one it got. One event loop needs no lock. The Go driver
shards its map over 16 locks for its goroutines.
"""

from __future__ import annotations

from hoarddb.ring._describe import RingBucketInfo


class HeaderCache:
    """The declarations the client has learned."""

    def __init__(self) -> None:
        # A tuple key cannot run two names into each other, whatever characters they hold.
        self._headers: dict[tuple[str, str], RingBucketInfo] = {}

    @property
    def size(self) -> int:
        """How many headers are held."""
        return len(self._headers)

    def store(self, info: RingBucketInfo) -> None:
        """Keeps ``info`` for its database and name, replacing an earlier header."""
        self._headers[(info.database, info.name)] = info

    def load(self, database: str, bucket: str) -> RingBucketInfo | None:
        """The held header, or None when the bucket has not been described."""
        return self._headers.get((database, bucket))

    def forget(self, database: str, bucket: str) -> None:
        """Drops the held header; the next use describes the bucket again."""
        self._headers.pop((database, bucket), None)
