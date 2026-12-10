# SPDX-License-Identifier: Apache-2.0
#
# The blocking client end to end: the calls of the other examples as plain functions, for a script
# or a notebook. One client may be shared by threads.
from hoarddb.ring import GetManyKey, RingFieldDecl, read_document
from ringenv import connect_blocking_from_env

client = connect_blocking_from_env()
try:
    client.create_database("example_blocking", if_not_exists=True)
    client.create_bucket(
        "example_blocking",
        "User",
        [RingFieldDecl("Name", "string"), RingFieldDecl("Purchases", "fifoStore")],
    )
    users = client.bucket("example_blocking", "User")
    users["ada"].upsert({"Name": "Ada"})
    users.insert("bob", {"Name": "Bob"})  # an id that exists is an error
    users["cy"].insert({"Name": "Cy"})
    users.entity("ada").store("Purchases").push({"item": "coffee"})

    print(read_document(users.get("ada"))["Name"])
    print(client.get_many([GetManyKey(users.async_bucket, "ada")]))
    print(len(client.topology().members), "member(s)")
    users.delete("bob")  # so the next run can insert them again
    users["cy"].delete()
finally:
    client.close()
