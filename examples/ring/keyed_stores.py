# SPDX-License-Identifier: Apache-2.0
#
# The stores that hold elements by key: a hashStore or btreeStore (put, put_many, inc, inc_after,
# take, get, list, count) and a heapStore (push_heap and push_heap_many, which hand out the
# highest priority first). A maintained aggregate (sum, sum_by, count_by) answers in one round trip;
# describe_store says what a field keeps.
import asyncio

from hoarddb.ring import (
    HeapEntry,
    KeyedEntry,
    RingAggregateDecl,
    RingExpandSpec,
    RingFieldDecl,
    read_document,
)
from ringenv import connect_from_env


async def main() -> None:
    client = await connect_from_env()
    try:
        # Its own database, so it does not meet the Node example's differently declared Shop bucket.
        await client.create_database("example_keyed_python", if_not_exists=True)
        await client.create_bucket(
            "example_keyed_python",
            "Shop",
            [
                RingFieldDecl("Name", "string"),
                RingFieldDecl(
                    "Totals",
                    "hashStore",
                    aggregates=(
                        RingAggregateDecl("sum", field="sold"),
                        RingAggregateDecl("sum by", field="sold", by="kind"),
                        RingAggregateDecl("count by", by="kind"),
                    ),
                ),
                RingFieldDecl("Jobs", "heapStore"),
            ],
        )
        shops = client.bucket("example_keyed_python", "Shop")
        shop = shops["oslo"]
        await shop.upsert({"Name": "Oslo"})

        totals = shop.store("Totals")
        await totals.put("coffee", {"sold": 0, "kind": "drink"})
        # One call, all or none: each element under its key.
        await totals.put_many(
            [
                KeyedEntry("tea", {"sold": 0, "kind": "drink"}),
                KeyedEntry("cake", {"sold": 0, "kind": "food"}),
            ]
        )
        # One write at the owner: two callers never lose an add.
        await totals.inc("coffee", {"sold": 3})
        after = await totals.inc_after("coffee", {"sold": 2})
        assert after.element is not None
        print(read_document(after.element)["sold"])  # 5

        print(read_document(await totals.get("coffee"))["sold"])  # 5, without removing it
        # The same reads on the bucket, with the id and the field named: field(id, field) is the
        # handle, and the store_* calls are the store handle's get, list, count and describe.
        print(read_document(await shops.store_get("oslo", "Totals", "coffee"))["sold"])
        one_page = await shops.store_list("oslo", "Totals", 2)
        print(await shops.store_count("oslo", "Totals"))
        print(one_page.keys)
        page = await totals.list(2)  # two keys at most; page with page.cursor while page.more
        print(page.keys, page.more)
        print(await totals.count())  # 3
        print(await totals.sum("sold"))  # the maintained sum: 5
        print(
            read_document((await totals.sum_by("sold", "kind")).document)
        )  # per kind, in kind order
        print(read_document((await totals.count_by("kind")).document))
        print(await totals.describe())  # every aggregate the field keeps
        print(await shops.describe_store("oslo", "Totals"))  # the same on the bucket
        # A page of keys with the far documents they name, in one round trip.
        expanded = await shops.store_list_expanded(
            "oslo", "Totals", 2, None, [RingExpandSpec(bucket="Shop", fields=["Name"])]
        )
        print(expanded.expanded)
        print((await totals.list_expanded(2, None, [RingExpandSpec(bucket="Shop")])).more)
        print(read_document(await totals.take("coffee"))["sold"])  # removes it

        jobs = shop.store("Jobs")
        await jobs.push_heap("restock", 10, {"task": "order beans"})
        await jobs.push_heap_many(
            [  # all of them or none
                HeapEntry("count", 5, {"task": "count the shelves"}),
                HeapEntry("clean", 3, {"task": "clean the machine"}),
            ]
        )
        print((await jobs.peek_keyed(2)).keys)  # the highest priority first, without removing
    finally:
        await client.aclose()


asyncio.run(main())
