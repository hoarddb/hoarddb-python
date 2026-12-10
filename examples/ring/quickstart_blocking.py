# SPDX-License-Identifier: Apache-2.0
#
# The same program with no asyncio: the blocking client runs the calls on a helper thread.
# The README's blocking quickstart is this file.
import os

from hoarddb.ring import RingFieldDecl, read_document
from hoarddb.ring.blocking import BlockingClient

client = BlockingClient.dial(
    address=os.environ.get("HOARDDB_ADDR", "localhost:7433"),
    user="admin",
    password=os.environ.get("HOARDDB_ROOT_PASSWORD"),
    fingerprint=os.environ.get("HOARDDB_FINGERPRINT"),
)
try:
    client.create_database("app", if_not_exists=True)
    client.create_bucket(
        "app",
        "User",
        [
            RingFieldDecl("Name", "string"),
            RingFieldDecl("Purchases", "fifoStore"),  # each user's own queue
        ],
    )

    users = client.bucket("app", "User")
    ada = users["ada"]
    ada.upsert({"Name": "Ada"})
    purchases = ada.store("Purchases")
    purchases.push({"item": "coffee"})

    profile = read_document(ada.get())
    bought = read_document(purchases.pop())
    print(f"{profile['Name']} bought {bought['item']}")
finally:
    client.close()
