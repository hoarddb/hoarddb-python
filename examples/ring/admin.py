# SPDX-License-Identifier: Apache-2.0
#
# Administration: the databases, buckets, accounts and cluster state an operator reads and changes.
# Every call here is on the client; the blocking client has the same names (BlockingClient), so the
# same program without `await` and without asyncio works on it.
#
# The membership verbs change who the cluster is, so this example only calls them when
# HOARDDB_NODE_ID names the node they act on:
#
#   export HOARDDB_NODE_ID=node-b
#   python examples/ring/admin.py
import asyncio
import os

from hoarddb.ring import (
    RingAlterChange,
    RingClient,
    RingError,
    RingFieldDecl,
    RingPageRequest,
    RingSeedingQuery,
    RingUserChange,
    RingUserGrant,
)
from ringenv import connect_from_env


async def databases_and_buckets(client: RingClient) -> None:
    # A buffered database answers a write before its log is fsynced; sync_database makes
    # everything acknowledged so far durable, and alter_database_durable turns the mode off.
    await client.create_database_buffered("example_admin", 1, "")
    await client.sync_database("example_admin")
    await client.alter_database_durable("example_admin")

    # A database can be created with a storage word. "disk" is the default; "memory" is refused by
    # this server build (memory databases are not available yet), so this example does not use it.
    await client.create_database_with_storage("example_disk", 1, "disk")

    # alter_database changes the replication factor. A factor of 2 needs three voters, so on a
    # one-node ring the server refuses it and changes nothing; that is the answer to expect here.
    try:
        await client.alter_database("example_disk", 2)
    except RingError as refused:
        if refused.code != "RF_UNSUPPORTED":
            raise
        print(f"alter_database to rf 2 is refused on this ring: {refused.code}")

    # An expiring bucket: documents expire at Expires, and each session's own queue expires its
    # elements at their At path.
    await client.create_bucket_expiring(
        "example_admin",
        "Session",
        "Expires",
        [
            RingFieldDecl("Expires", "datetime"),
            RingFieldDecl("Readings", "fifoStore", expire_path="At"),
        ],
    )
    await client.alter_bucket(
        "example_admin",
        "Session",
        RingAlterChange(add=(RingFieldDecl("Device", "string"),), drop=("Readings",)),
    )

    page = await client.show_buckets("example_admin", RingPageRequest(limit=10))
    print(f"example_admin holds {len(page.buckets)} bucket(s), more: {page.more}")
    for summary in page.buckets:
        print(f"  {summary.name} is {summary.state}")

    described = await client.describe_database("example_admin", RingPageRequest(limit=10))
    print(
        f"example_admin: rf {described.rf}, {described.storage}, durability "
        f"{described.durability or 'durable'}, {described.copies_ready} of "
        f"{described.copies_total} copies ready"
    )
    for database in (await client.show_databases()).databases:
        print(f"  database {database.name} (rf {database.rf})")

    # A drop reads its target from one place: pass the name twice, or the id a describe answered.
    await client.create_bucket("example_admin", "Scratch", [])
    await client.drop_bucket("example_admin", "Scratch", "Scratch")
    await client.drop_bucket_expecting(
        "example_admin", "Session", "Session", described.buckets[0].id
    )


async def users(client: RingClient) -> None:
    listing = await client.show_users()
    print(f"{len(listing.users)} account(s) at revision {listing.revision}")

    # The shortest password the server accepts, as it said at login; 0 when it said none. The
    # server never sees a password, only the credential derived from it, so check the length here.
    print(f"the server takes passwords of {client.password_min_length} characters or more")

    # expect_drop_seq is the drop_seq a show or a describe answered: a create that races a drop is
    # refused instead of bringing the dropped account back.
    await client.create_user(
        "example-reader",
        "correct horse battery",
        [RingUserGrant("reader", "example_admin")],
        listing.drop_seq,
    )
    await client.grant_role("example-reader", RingUserGrant("writer", "example_admin"))
    await client.revoke_role("example-reader", RingUserGrant("writer", "example_admin"))
    await client.alter_user(
        "example-reader",
        RingUserChange(roles=(RingUserGrant("reader", "example_admin"),)),
    )
    account = await client.describe_user("example-reader")
    print(f"{account.user.name}: enabled {account.user.enabled}, {len(account.user.roles)} role(s)")
    await client.drop_user("example-reader", account.user.revision)


async def cluster(client: RingClient) -> None:
    node = await client.describe_node()
    print(
        f"{node.node_id} runs {node.version}, {node.members} member(s), {node.voters} voter(s), "
        f"serving {node.serving}"
    )
    if node.catch_up is not None and not node.catch_up.caught_up():
        print(f"still catching up: {node.catch_up.pairs_behind} pair(s) behind")

    # What every member can run. finalize cannot be undone, so read the report first and pass the
    # version it says every member can run.
    report = await client.upgrade_status()
    print(
        f"cluster version {report.cluster_version}, next {report.next_version}, "
        f"{report.ready} of {report.total} member(s) ready"
    )

    seeding = await client.seeding_status(RingSeedingQuery(limit=10))
    for row in seeding.rows:
        print(f"  slot {row.slot} of {row.database}: {row.state}, {row.entries} entries")
    if seeding.rows:
        first = seeding.rows[0]
        await client.seeding_retry(first.database, first.slot)
        await client.seeding_forget(first.database, first.slot, anyway=False)

    # The membership verbs change who the cluster is, so they run only when the node they act on
    # is named. promote needs a free voter slot; leave starts an orderly departure; remove_node
    # and replace_node need a member that is down.
    node_id = os.environ.get("HOARDDB_NODE_ID", "")
    if not node_id:
        print("set HOARDDB_NODE_ID to try join, promote, leave, remove_node and replace_node")
        return
    address = f"{node_id}.example:4433"
    print(node_id, await client.promote(node_id))
    print(node_id, await client.leave(node_id))
    print(node_id, await client.join_with_key(node_id, address, "", witness=False))
    print(node_id, await client.join(node_id, address))
    print(node_id, await client.remove_node(node_id, accept_loss=False))
    print(node_id, await client.replace_node(node_id, address))
    print(
        node_id,
        await client.replace_node_with_key(node_id, address, "", accept_loss=True),
    )
    if report.next_version:
        print(await client.finalize(report.next_version))


async def main() -> None:
    client = await connect_from_env()
    try:
        await databases_and_buckets(client)
        await users(client)
        await cluster(client)
    finally:
        await client.aclose()


asyncio.run(main())
