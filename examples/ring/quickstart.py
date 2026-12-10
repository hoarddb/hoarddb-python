# SPDX-License-Identifier: Apache-2.0
#
# The five-minute path: connect, create a bucket with a store field, write, read, and use the store.
# The README quickstart is this file.
import asyncio
import os

from hoarddb.ring import RingClient, RingFieldDecl, read_document


async def main() -> None:
    client = await RingClient.dial(
        address=os.environ.get("HOARDDB_ADDR", "localhost:7433"),
        user="admin",
        password=os.environ.get("HOARDDB_ROOT_PASSWORD"),
        fingerprint=os.environ.get("HOARDDB_FINGERPRINT"),
    )
    try:
        await client.create_database("app", if_not_exists=True)
        await client.create_bucket(
            "app",
            "User",
            [
                RingFieldDecl("Name", "string"),
                RingFieldDecl("Purchases", "fifoStore"),  # each user's own queue
            ],
        )

        users = client.bucket("app", "User")
        ada = users["ada"]
        await ada.upsert({"Name": "Ada"})
        purchases = ada.store("Purchases")
        await purchases.push({"item": "coffee"})

        profile = read_document(await ada.get())
        bought = read_document(await purchases.pop())
        print(f"{profile['Name']} bought {bought['item']}")
    finally:
        await client.aclose()


asyncio.run(main())
