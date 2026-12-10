# SPDX-License-Identifier: Apache-2.0
"""The two options a dial shares: a server's key and the TLS policy that decides to trust it."""

from __future__ import annotations

import os
from collections.abc import Callable, Sequence
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ServerKey:
    """A server's ed25519 key as presented in the handshake (passed to ``on_unknown_server``)."""

    host: str
    port: int
    fingerprint: str
    key: bytes


@dataclass(frozen=True, slots=True)
class TlsOptions:
    fingerprints: Sequence[str] = ()  # "SHA256:<64 hex>", positional per host; one applies to all
    known_servers_path: str | os.PathLike[str] | None = None  # None: ~/.hoarddb/known_servers
    use_known_servers: bool = True  # False: neither read nor write the file
    on_unknown_server: Callable[[ServerKey], bool] | None = None  # sync, or awaitable when async
    insecure_reason: str | None = None  # verification off; the reason is required and logged
