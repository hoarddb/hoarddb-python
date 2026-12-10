# SPDX-License-Identifier: Apache-2.0
#
# The connection the other examples of this folder share, read from the environment:
#   HOARDDB_ROOT_PASSWORD  the password the server was started with
#   HOARDDB_FINGERPRINT    the SHA256:... line the server logs at start
#   HOARDDB_ADDR           host:port of any node; localhost:7433 when unset
# RingClient.dial takes the same keywords; BlockingClient.dial is the same call for a script that
# does not use asyncio.
import os

from hoarddb.ring import RingClient
from hoarddb.ring.blocking import BlockingClient


async def connect_from_env() -> RingClient:
    return await RingClient.dial(
        address=os.environ.get("HOARDDB_ADDR", "localhost:7433"),
        user=os.environ.get("HOARDDB_ROOT_USER", "admin"),
        password=os.environ.get("HOARDDB_ROOT_PASSWORD"),
        fingerprint=os.environ.get("HOARDDB_FINGERPRINT"),
    )


def connect_blocking_from_env() -> BlockingClient:
    return BlockingClient.dial(
        address=os.environ.get("HOARDDB_ADDR", "localhost:7433"),
        user=os.environ.get("HOARDDB_ROOT_USER", "admin"),
        password=os.environ.get("HOARDDB_ROOT_PASSWORD"),
        fingerprint=os.environ.get("HOARDDB_FINGERPRINT"),
    )
