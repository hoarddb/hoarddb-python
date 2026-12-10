# SPDX-License-Identifier: Apache-2.0
#
# A user's own queue (fifoStore): push, push_many, pop, pop_n, peek and count, and the lease verbs
# claim, lease_get, extend, release and ack. A lifoStore is the same calls and hands out the newest
# first.
import asyncio

from hoarddb.ring import RingFieldDecl, read_document
from ringenv import connect_from_env


async def main() -> None:
    client = await connect_from_env()
    try:
        await client.create_database("example_queue", if_not_exists=True)
        await client.create_bucket(
            "example_queue",
            "User",
            [RingFieldDecl("Name", "string"), RingFieldDecl("Purchases", "fifoStore")],
        )
        ada = client.bucket("example_queue", "User")["ada"]
        await ada.upsert({"Name": "Ada"})

        # field(id, field) is entity(id).store(field) in one call.
        purchases = client.bucket("example_queue", "User").field("ada", "Purchases")
        # 1 to 1000 elements in one write, all of them or none.
        await purchases.push_many([{"item": "coffee"}, {"item": "tea"}, {"item": "cake"}])
        print(read_document((await purchases.peek(1))[0])["item"])  # coffee, without removing it
        print(await purchases.count())  # 3
        print(read_document(await purchases.pop())["item"])  # coffee, the oldest
        rest = await purchases.pop_n(5)  # up to 5; an empty store gives an empty list
        print(", ".join(read_document(element)["item"] for element in rest))

        # A lease holds messages without removing them: ack when handled, release to put them back.
        for item in ("pie", "jam"):
            await purchases.push({"item": item})
        lease = await purchases.claim(1)  # pie, leased for the server's default time
        held = await purchases.lease_get(lease.id)  # what a lost claim reply can recover
        print(read_document(held.elements[0])["item"], held.found)  # pie True
        await purchases.extend(lease.id, 60_000)  # one more minute from now
        await purchases.release(lease.id)  # pie goes back to the store
        lease = await purchases.claim(2)  # pie, jam
        await purchases.ack(lease.id)  # both are gone for good
    finally:
        await client.aclose()


asyncio.run(main())
