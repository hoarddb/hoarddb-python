# SPDX-License-Identifier: Apache-2.0
#
# The cluster and retries: the members the client knows, a bucket's declaration, a get_many across
# buckets, and what to do when a write's outcome is unknown. A write that ends with
# UnknownOutcomeError may or may not have been applied: run it again under the id the error names
# and the owner answers from its record instead of applying twice.
import asyncio

from hoarddb.ring import CallOptions, GetManyKey, RingFieldDecl
from ringenv import connect_from_env


async def main() -> None:
    client = await connect_from_env()
    try:
        view = await client.topology()
        print(f"{len(view.members)} member(s), epoch {view.epoch}")

        await client.create_database("example_cluster", if_not_exists=True)
        await client.create_bucket("example_cluster", "Counter", [RingFieldDecl("Hits", "int")])
        counters = client.bucket("example_cluster", "Counter")
        print(len((await client.describe_bucket("example_cluster", "Counter")).fields), "fields")

        request_id = client.next_request_id()  # keep it: it is the write's name
        await counters.upsert("home", {"Hits": 1}, CallOptions(request_id=request_id, timeout=5.0))
        # The same write again under the same id: the owner applies it once.
        await counters.upsert("home", {"Hits": 1}, CallOptions(request_id=request_id))

        print(await client.get_many([GetManyKey(counters, "home")]))
    finally:
        await client.aclose()


asyncio.run(main())
