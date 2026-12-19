# SPDX-License-Identifier: Apache-2.0
#
# Documents: insert, upsert, update, get, get_fields, get_expanded, get_many and delete, on the
# bucket and on an entity handle, and a batch of writes on several documents in one call.
# users["ada"] is bucket.entity("ada"); a handle sends the frame the bucket call sends, with the id
# already filled in.
import asyncio
import contextlib

from hoarddb import NotFoundError
from hoarddb.ring import (
    GetManyFound,
    RingExpandSpec,
    RingFieldDecl,
    RingUpdate,
    read_document,
)
from ringenv import connect_from_env


async def main() -> None:
    client = await connect_from_env()
    people = client.bucket("example_documents", "Person")  # no round trip: it only names the bucket
    try:
        await client.create_database("example_documents", if_not_exists=True)
        await client.create_bucket(
            "example_documents",
            "Person",
            # Friend holds another Person's id, which get_expanded can follow in the same call.
            [
                RingFieldDecl("Name", "string"),
                RingFieldDecl("Age", "int"),
                RingFieldDecl("Friend", "string"),
            ],
        )

        await people.insert(
            "ada", {"Name": "Ada", "Age": 36, "Friend": "grace"}
        )  # an id that exists is an error
        await people["grace"].insert({"Name": "Grace", "Age": 85})
        await people.upsert(
            "ada", {"Name": "Ada", "Age": 36, "Friend": "grace"}
        )  # creates it, or replaces its fields
        await people["ada"].update(RingUpdate(inc={"Age": 1}))  # people.update("ada", ...) too

        ada = read_document(await people.get("ada"))
        print(ada["Name"], ada["Age"])
        # Only the named scalars, and then the documents they point at, each in one round trip.
        print(read_document(await people.get_fields("ada", ["Name"])))
        print(read_document(await people["ada"].get_fields(["Name"])))
        # Friend names another Person, so the far document is read in the same round trip.
        far = RingExpandSpec(
            field="Friend", database="example_documents", bucket="Person", fields=["Name"]
        )
        expanded = await people.get_expanded("ada", ["Name", "Friend"], [far], False)
        print(read_document(expanded.document), expanded.expanded)

        for result in await people.get_many(["ada", "grace", "nobody"]):
            if isinstance(result, GetManyFound):
                print(read_document(result.document)["Name"])
            else:
                print("not there, or refused:", result)

        # A batch queues writes on handles made with in_(batch) and sends them as one frame, or
        # frames of 255, in one call. A queued write answers nothing: its answer is in the result.
        batch = client.new_batch()
        queued = people.in_(batch)
        await queued.update("ada", RingUpdate(inc={"Age": 1}))
        await queued.upsert("bob", {"Name": "Bob", "Age": 41})
        print(batch.len())  # 2
        batch_result = await batch.send()
        print(batch_result.outcome, [answer.write.outcome for answer in batch_result.answers])
        await people.delete("grace", guard={"Name": "Grace"})  # only while the guard holds
        print([item.name for item in (await people.info()).fields])
    finally:
        # Whatever the run left behind goes, so the next run can insert them again.
        for leftover in ("ada", "grace", "bob"):
            with contextlib.suppress(NotFoundError):
                await people.delete(leftover)
        await client.aclose()


asyncio.run(main())
