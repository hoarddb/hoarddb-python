# SPDX-License-Identifier: Apache-2.0
"""The contract step file of unit 14: one row per public method of the ring clients, in the order
a live run takes them, each calling the method once against a real three-node ring. A step builds
on what the earlier ones wrote, as the Go driver's TestRingEveryMethodAgainstAServer does, so a
step that fails stops the run: the ones after it would read what it left.

The rows are written once, against the asyncio surface, and run twice: once with a ``RingClient``
and once with a ``BlockingClient``. ``Facade`` turns the handle of the leg in hand into a surface
whose methods are all awaitable, so ``await users.insert(...)`` is the asyncio call on one leg and
the blocking call of the same name on the other. A row named ``RingBucket.insert`` therefore calls
``BlockingBucket.insert`` on the blocking leg, which is why the surface test maps the names by
their class.

The calls are the developer's calls: no private attribute is touched, and every argument is one the
README and the examples teach. What each step asserts is what the call promises in its docstring
(the value it wrote reads back, the lease it claimed is live, the delete it asked for is applied),
so a live run in which the server does nothing fails.
"""

from __future__ import annotations

import asyncio
import inspect
import re
import secrets
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final, TypeVar

from hoarddb import errors
from hoarddb.ring import (
    GetManyFound,
    GetManyKey,
    HeapEntry,
    KeyedEntry,
    RingAggregateDecl,
    RingAlterChange,
    RingBatch,
    RingBatchResult,
    RingBucket,
    RingBucketInfo,
    RingClient,
    RingEntity,
    RingExpandSpec,
    RingFieldDecl,
    RingLease,
    RingNodeDescription,
    RingSeedingQuery,
    RingStore,
    RingTopology,
    RingUpdate,
    RingUpgradeReport,
    RingUserChange,
    RingUserGrant,
    read_document,
)
from hoarddb.ring._errors import NotOwnerError
from hoarddb.ring._members import RingMember
from hoarddb.ring.blocking import (
    BlockingBucket,
    BlockingClient,
    BlockingEntity,
    BlockingStore,
)

# How many owners a statement may be moved to: the declaration slot and the document slot of one
# bucket are two different owners, so one move is not always enough.
MOVES_TO_THE_OWNER: Final = 4

ASYNCIO: Final = "asyncio"
BLOCKING: Final = "blocking"
LEGS: Final = (ASYNCIO, BLOCKING)

# The bucket every step writes: two scalars and the six store types, each store on the document the
# step that uses it writes (rule 11: the entity carries its own stores).
USER_FIELDS: Final = (
    RingFieldDecl("Name", "string"),
    RingFieldDecl("Nick", "string"),
    RingFieldDecl("Age", "int"),
    RingFieldDecl("Purchases", "fifoStore"),
    RingFieldDecl("Photos", "lifoStore"),
    RingFieldDecl("Tags", "hashStore"),
    RingFieldDecl("Scores", "btreeStore"),
    RingFieldDecl("Inbox", "heapStore"),
    RingFieldDecl("Profile", "blobStore"),
    # The aggregates the sum, sum by and count by rows read. A field declares them when the bucket
    # is declared; a read of one the field does not declare is refused, so they live here.
    RingFieldDecl(
        "Orders",
        "hashStore",
        aggregates=(
            RingAggregateDecl("sum", "Amount"),
            RingAggregateDecl("sum by", "Amount", "Kind"),
            RingAggregateDecl("count by", by="Kind"),
        ),
    ),
)

_HANDLES: Final = (
    RingBucket,
    RingEntity,
    RingStore,
    BlockingBucket,
    BlockingEntity,
    BlockingStore,
)

T = TypeVar("T")


def must(value: T | None) -> T:
    """The value a step needs, which an earlier step set; a step run out of order fails here."""
    assert value is not None
    return value


async def settle(answer: T | Awaitable[T]) -> T:
    """The answer of a call the two legs spell differently: the asyncio leg hands back a coroutine
    and the blocking leg has already run it, so one body awaits only what is awaitable."""
    if inspect.isawaitable(answer):
        return await answer
    return answer


async def attempt(
    call: Callable[[], Awaitable[T]],
) -> tuple[T | None, errors.HoardDBError | None]:
    """The answer of a call and, when it failed, the failure: a step that accepts either answer to
    prove the call was made reads both here, and asserts on them outside the except. A change the
    server answers UNAVAILABLE for arrives as the driver's declared unknown outcome, so the
    failure is the driver's base error, not only a refusal frame."""
    try:
        return await call(), None
    except errors.HoardDBError as failure:
        return None, failure


class Facade:
    """The handle of the leg in hand, with every callable attribute awaitable: the asyncio client's
    own coroutine is returned as it is, and a blocking client's call runs where it is and hands its
    answer back, wrapped when the answer is another handle. One scenario body then serves both
    surfaces: the blocking client is a forwarding twin, so its live coverage is the asyncio run's,
    method for method."""

    def __init__(self, handle: object) -> None:
        self.handle = handle

    def __getattr__(self, name: str) -> Any:
        member = getattr(self.handle, name)
        if not callable(member):
            return member
        if inspect.iscoroutinefunction(member):
            return member

        async def call(*args: Any, **kwargs: Any) -> Any:
            return wrap(member(*args, **kwargs))

        return call


def wrap(answer: object) -> Any:
    """A handle the call made is wrapped for the next step; anything else is the answer itself."""
    return Facade(answer) if isinstance(answer, _HANDLES) else answer


@dataclass(frozen=True)
class Live:
    """What a live leg dials: the ring the rig started and the key material it printed."""

    address: str
    user: str
    password: str
    fingerprint: str | None = None
    known_servers: Path | None = None

    def dial_options(self, address: str | None = None) -> dict[str, Any]:
        return {
            "address": self.address if address is None else address,
            "user": self.user,
            "password": self.password,
            "fingerprint": self.fingerprint,
            "known_servers_path": None if self.known_servers is None else str(self.known_servers),
        }


@dataclass
class Scene:
    """What the steps of one leg share: the client, the handles the earlier steps made, and what an
    earlier step left for a later one."""

    leg: str
    live: Live
    database: str = "unit14"
    client: Facade | None = None
    raw_client: object | None = None
    users: Facade | None = None
    eve: Facade | None = None
    key_bucket: RingBucket | None = None
    topology: RingTopology | None = None
    document: bytes | None = None
    lease: RingLease | None = None
    batch: RingBatch | None = None
    node: RingNodeDescription | None = None
    upgrade: RingUpgradeReport | None = None
    dialled_owner: str | None = None
    disk_database: str | None = None
    buffered_database: str | None = None
    session_bucket: str | None = None
    session_info: RingBucketInfo | None = None
    user_name: str | None = None
    ran: list[str] = field(default_factory=list[str])
    # A suffix per leg, so a second run against the same ring (a re-run, or the other leg) inserts
    # its own documents instead of meeting the ones the first run left.
    suffix: str = field(default_factory=lambda: secrets.token_hex(4))

    def doc_id(self, name: str) -> str:
        return f"{name}-{self.suffix}"


# ---- the connection ------------------------------------------------------------------------------


class _AsyncioLeg:
    name: Final = ASYNCIO

    async def dial(self, scene: Scene, address: str | None = None) -> object:
        return await RingClient.dial(**scene.live.dial_options(address))

    async def stop(self, raw: object | None) -> None:
        if isinstance(raw, RingClient):
            await raw.aclose()


class _BlockingLeg:
    name: Final = BLOCKING

    async def dial(self, scene: Scene, address: str | None = None) -> object:
        return BlockingClient.dial(**scene.live.dial_options(address))

    async def stop(self, raw: object | None) -> None:
        # close ends the helper thread and is safe to call twice, so a run that already closed
        # its client leaves nothing behind.
        if isinstance(raw, BlockingClient):
            raw.close()


_LEGS: Final[dict[str, _AsyncioLeg | _BlockingLeg]] = {
    ASYNCIO: _AsyncioLeg(),
    BLOCKING: _BlockingLeg(),
}


async def _dial(scene: Scene) -> None:
    raw = await _LEGS[scene.leg].dial(scene)
    scene.raw_client = raw
    scene.client = Facade(raw)


async def _move_to_owner(scene: Scene, refusal: NotOwnerError) -> None:
    """Follows a NOT_OWNER refusal to the node that owns the statement. The driver sends an admin
    command to the node it dialled, and the ring refuses it anywhere else, naming the owner and its
    driver address in the refusal's detail; the scenario moves there and runs the statement again,
    which is what the refusal's own text tells a developer to do."""
    detail = refusal.detail
    address = None if detail is None else detail.owner_addr
    owner = None
    if not address:
        # A declaration refusal names the owner by node id in its text instead of carrying its
        # driver address; the topology says which member that is, so the move follows the id.
        topology = await must(scene.client).topology()
        for member in [*topology.members, *topology.witnesses]:
            if re.search(rf"\b{re.escape(member.id)}\b", refusal.message):
                owner, address = member.id, member.client_addr or None
                break
    assert address, (
        f"the ring refused the statement as NOT_OWNER without naming the owner in the topology: "
        f"{refusal}"
    )
    await _LEGS[scene.leg].stop(scene.raw_client)
    raw = await _LEGS[scene.leg].dial(scene, address)
    scene.raw_client = raw
    scene.client = Facade(raw)
    scene.dialled_owner = address
    if owner is not None:
        node = await must(scene.client).describe_node()
        assert node.node_id == owner, (
            f"the topology says {owner} publishes the driver address {address}, and the node "
            f"answering there is {node.node_id}"
        )


async def _on_the_owner(scene: Scene, call: Callable[[Facade], Awaitable[T]]) -> T:
    """An admin statement, run where it is accepted: on the owner the ring names if it refuses the
    node the client dialled."""
    refusal: NotOwnerError | None = None
    for _ in range(MOVES_TO_THE_OWNER):
        try:
            return await call(must(scene.client))
        except NotOwnerError as refused:
            refusal = refused
            await _move_to_owner(scene, refused)
    node = await must(scene.client).describe_node()
    raise AssertionError(
        f"after {MOVES_TO_THE_OWNER} moves, the node at {scene.dialled_owner} is {node.node_id} "
        f"and still refused the statement: {None if refusal is None else refusal.message!r}"
    )


async def _topology(scene: Scene) -> None:
    client = must(scene.client)
    topology = await client.topology()
    scene.topology = topology
    assert topology.members, "the ring lists no member, so nothing below can be owned"
    # A client asks again with the numbers of the view it holds: the node answers whether they are
    # still current, and a cluster that changed since answers the whole view.
    again = await client.topology(have=topology)
    assert again.epoch >= topology.epoch


async def _next_request_id(scene: Scene) -> None:
    request_id = await must(scene.client).next_request_id()
    assert isinstance(request_id, bytes) and len(request_id) == 16


async def _create_database(scene: Scene) -> None:
    created = await _on_the_owner(
        scene,
        lambda client: client.create_database(scene.database, rf=2, if_not_exists=True),
    )
    # None means the database was already there, from an earlier run against this ring.
    assert created is None or created.rf == 2
    # BUG-1125: a keyed call routed with a view that does not list the database yet goes to the
    # dialled node, which refuses a claim NOT_OWNER. Until the driver fix lands, wait until the
    # cluster's own view lists the database, so the first routed call below sees it too.
    for _ in range(40):
        view = await must(scene.client).topology()
        if any(row.name == scene.database for row in view.databases):
            return
        await asyncio.sleep(0.25)
    raise AssertionError(f"the cluster's view never listed database {scene.database}")


async def _create_bucket(scene: Scene) -> None:
    info = await _on_the_owner(
        scene, lambda client: client.create_bucket(scene.database, "User", USER_FIELDS)
    )
    declared = {field.name for field in info.fields}
    assert info.name == "User" and {field.name for field in USER_FIELDS} <= declared


async def _bucket(scene: Scene) -> None:
    users = await must(scene.client).bucket(scene.database, "User")
    scene.users = users
    # GetManyKey names the asyncio handle; the blocking bucket keeps its twin as async_bucket.
    handle = users.handle
    if isinstance(handle, BlockingBucket):
        scene.key_bucket = handle.async_bucket
    else:
        assert isinstance(handle, RingBucket)
        scene.key_bucket = handle


async def _describe_bucket(scene: Scene) -> None:
    info = await must(scene.client).describe_bucket(scene.database, "User")
    assert info.name == "User" and info.database == scene.database


# ---- the documents -------------------------------------------------------------------------------


async def _bucket_info(scene: Scene) -> None:
    info = await must(scene.users).info()
    assert any(entry.name == "Purchases" and entry.type == "fifoStore" for entry in info.fields)


async def _bucket_entity(scene: Scene) -> None:
    scene.eve = await must(scene.users).entity(scene.doc_id("eve"))


async def _entity_store(scene: Scene) -> None:
    assert await must(scene.eve).store("Purchases") is not None


async def _bucket_insert(scene: Scene) -> None:
    result = await must(scene.users).insert(
        scene.doc_id("ada"), {"Name": "Ada", "Nick": "ada", "Age": 36}
    )
    assert result.outcome == "applied"


async def _bucket_get(scene: Scene) -> None:
    document = await must(scene.users).get(scene.doc_id("ada"))
    scene.document = document
    assert read_document(document)["Name"] == "Ada"


async def _bucket_update(scene: Scene) -> None:
    users = must(scene.users)
    # rename moves the value of the named field into the declared field it names.
    await users.update(scene.doc_id("ada"), RingUpdate(rename={"Nick": "Name"}))
    result = await users.update(
        scene.doc_id("ada"), RingUpdate(set={"Name": "Ada L."}, inc={"Age": 1}), return_="after"
    )
    assert result.outcome == "applied" and result.document is not None
    assert read_document(result.document)["Name"] == "Ada L."


async def _bucket_upsert(scene: Scene) -> None:
    result = await must(scene.users).upsert(scene.doc_id("ada"), {"Name": "Ada", "Age": 37})
    assert result.outcome == "applied"


async def _bucket_get_fields(scene: Scene) -> None:
    named = read_document(await must(scene.users).get_fields(scene.doc_id("ada"), ["Name"]))
    assert named["Name"] == "Ada"
    # A field the call did not name is not in the answer: the read is of the scalars named, not of
    # the document and a filter over it.
    assert "Age" not in named


async def _bucket_get_expanded(scene: Scene) -> None:
    # The bucket declares no field of another bucket, so the expansion of this read is None; what
    # the step holds is that the call asks for every scalar and returns the document it read.
    read = await must(scene.users).get_expanded(scene.doc_id("ada"))
    assert read_document(read.document)["Name"] == "Ada"
    assert read.expanded is None


async def _bucket_get_many(scene: Scene) -> None:
    results = await must(scene.users).get_many([scene.doc_id("ada"), scene.doc_id("nobody")])
    assert isinstance(results[0], GetManyFound)
    assert read_document(results[0].document)["Name"] == "Ada"


async def _client_get_many(scene: Scene) -> None:
    bucket = must(scene.key_bucket)
    results = await must(scene.client).get_many(
        [
            GetManyKey(bucket, scene.doc_id("ada"), fields=["Name"]),
            GetManyKey(bucket, scene.doc_id("nobody")),
        ]
    )
    assert isinstance(results[0], GetManyFound) and not isinstance(results[1], GetManyFound)


# ---- the bucket's own stores, called through the bucket ------------------------------------------


async def _bucket_push(scene: Scene) -> None:
    result = await must(scene.users).push(scene.doc_id("ada"), "Photos", {"item": "one"})
    assert result.outcome == "applied"


async def _bucket_pop(scene: Scene) -> None:
    element = await must(scene.users).pop(scene.doc_id("ada"), "Photos")
    assert read_document(element)["item"] == "one"


async def _bucket_pop_n(scene: Scene) -> None:
    users = must(scene.users)
    for item in ("two", "three", "four"):
        await users.push(scene.doc_id("ada"), "Photos", {"item": item})
    elements = await users.pop_n(scene.doc_id("ada"), "Photos", 2)
    # A lifoStore hands out the newest first.
    assert [read_document(element)["item"] for element in elements] == ["four", "three"]


async def _bucket_push_heap(scene: Scene) -> None:
    result = await must(scene.users).push_heap(
        scene.doc_id("ada"), "Inbox", "first", 10, {"task": "order"}
    )
    assert result.outcome == "applied"


async def _bucket_put(scene: Scene) -> None:
    result = await must(scene.users).put(scene.doc_id("ada"), "Tags", "counter", {"n": 1})
    assert result.outcome == "applied"


async def _bucket_inc(scene: Scene) -> None:
    result = await must(scene.users).inc(scene.doc_id("ada"), "Tags", "counter", {"n": 2})
    assert result.outcome == "applied"


async def _bucket_inc_after(scene: Scene) -> None:
    after = await must(scene.users).inc_after(scene.doc_id("ada"), "Tags", "counter", {"n": 4})
    assert after.element is not None and read_document(after.element)["n"] == 7


# ---- the many-element writes, the reads of a store field and its aggregates ---------------------


async def _bucket_put_many(scene: Scene) -> None:
    result = await must(scene.users).put_many(
        scene.doc_id("ada"),
        "Orders",
        [
            KeyedEntry("o1", {"Amount": 5, "Kind": "book"}),
            KeyedEntry("o2", {"Amount": 7, "Kind": "book"}),
            KeyedEntry("o3", {"Amount": 1, "Kind": "pen"}),
        ],
    )
    assert result.outcome == "applied"


async def _bucket_sum(scene: Scene) -> None:
    total = await must(scene.users).sum(scene.doc_id("ada"), "Orders", "Amount")
    assert total == 13, "the field keeps the sum of the three elements put_many wrote"


async def _bucket_sum_by(scene: Scene) -> None:
    page = await must(scene.users).sum_by(scene.doc_id("ada"), "Orders", "Amount", "Kind")
    values = read_document(page.document)["values"]
    assert len(values) == 2 and page.more is False


async def _bucket_count_by(scene: Scene) -> None:
    page = await must(scene.users).count_by(scene.doc_id("ada"), "Orders", "Kind")
    values = read_document(page.document)["values"]
    assert len(values) == 2 and page.more is False


async def _bucket_describe_store(scene: Scene) -> None:
    described = read_document(await must(scene.users).describe_store(scene.doc_id("ada"), "Orders"))
    assert len(described["aggregates"]) == 3


async def _bucket_push_many(scene: Scene) -> None:
    result = await must(scene.users).push_many(
        scene.doc_id("ada"), "Photos", [{"photo": "many-a"}, {"photo": "many-b"}]
    )
    assert result.outcome == "applied"


async def _bucket_push_heap_many(scene: Scene) -> None:
    result = await must(scene.users).push_heap_many(
        scene.doc_id("ada"), "Inbox", [HeapEntry("many-1", 7, {"task": "ship"})]
    )
    assert result.outcome == "applied"


async def _bucket_peek(scene: Scene) -> None:
    # A lifoStore hands out its newest element first, so the two push_many wrote are the ones the
    # peek would take next.
    elements = await must(scene.users).peek(scene.doc_id("ada"), "Photos", 2)
    assert [read_document(element)["photo"] for element in elements] == ["many-b", "many-a"]


async def _bucket_peek_keyed(scene: Scene) -> None:
    page = await must(scene.users).peek_keyed(scene.doc_id("ada"), "Photos", 1)
    assert read_document(page.elements[0])["photo"] == "many-b"
    assert page.keys == [], "a lifoStore's elements have no keys"


async def _bucket_store_get(scene: Scene) -> None:
    stored = await must(scene.users).store_get(scene.doc_id("ada"), "Tags", "counter")
    assert read_document(stored)["n"] == 7


async def _bucket_store_count(scene: Scene) -> None:
    users = must(scene.users)
    assert await users.store_count(scene.doc_id("ada"), "Tags") == 1
    assert await users.store_count(scene.doc_id("ada"), "Orders") == 3


async def _bucket_store_list(scene: Scene) -> None:
    users = must(scene.users)
    first = await users.store_list(scene.doc_id("ada"), "Orders", 2)
    assert len(first.keys) == 2 and first.more is True and first.cursor is not None
    second = await users.store_list(scene.doc_id("ada"), "Orders", 2, first.cursor)
    assert len(second.keys) == 1 and second.more is False


async def _bucket_store_list_expanded(scene: Scene) -> None:
    # Every key is expanded against the far bucket by the owner in the same call, one row per key.
    # The keys this step reads name no document in User, so each row says expanded false; what the
    # step holds is that the page carries a row for every key and says which side read them.
    page = await must(scene.users).store_list_expanded(
        scene.doc_id("ada"),
        "Orders",
        10,
        None,
        [RingExpandSpec(bucket="User", fields=["Name"])],
        False,
    )
    assert page.expanded is not None and len(page.expanded) == len(page.keys) == 3
    assert page.served in {"local", "owner"}


async def _bucket_field(scene: Scene) -> None:
    tags = await must(scene.users).field(scene.doc_id("ada"), "Tags")
    assert tags.field == "Tags" and tags.id == scene.doc_id("ada")


async def _bucket_take(scene: Scene) -> None:
    element = await must(scene.users).take(scene.doc_id("ada"), "Tags", "counter")
    assert read_document(element)["n"] == 7


async def _bucket_claim(scene: Scene) -> None:
    users = must(scene.users)
    for item in ("pie", "jam"):
        await users.push(scene.doc_id("ada"), "Purchases", {"item": item})
    lease = await users.claim(scene.doc_id("ada"), "Purchases", 1)
    scene.lease = lease
    assert any(lease.id) and len(lease.elements) == 1


async def _bucket_lease_get(scene: Scene) -> None:
    lease = must(scene.lease)
    held = await must(scene.users).lease_get(scene.doc_id("ada"), "Purchases", lease.id)
    assert held.found and read_document(held.elements[0])["item"] == "pie"


async def _bucket_extend(scene: Scene) -> None:
    changed = await must(scene.users).extend(
        scene.doc_id("ada"), "Purchases", must(scene.lease).id, 60_000
    )
    assert changed.live


async def _bucket_release(scene: Scene) -> None:
    changed = await must(scene.users).release(
        scene.doc_id("ada"), "Purchases", must(scene.lease).id
    )
    assert changed.live


async def _bucket_ack(scene: Scene) -> None:
    users = must(scene.users)
    lease = await users.claim(scene.doc_id("ada"), "Purchases", 2)
    assert any(lease.id)
    await users.ack(scene.doc_id("ada"), "Purchases", lease.id)


# ---- the same calls through the entity and store handles ---------------------------------------


async def _entity_insert(scene: Scene) -> None:
    result = await must(scene.eve).insert({"Name": "Eve", "Age": 30})
    assert result.outcome == "applied"


async def _entity_get(scene: Scene) -> None:
    document = await must(scene.eve).get()
    assert read_document(document)["Name"] == "Eve"


async def _entity_upsert(scene: Scene) -> None:
    result = await must(scene.eve).upsert({"Name": "Eve", "Age": 31})
    assert result.outcome == "applied"


async def _entity_update(scene: Scene) -> None:
    result = await must(scene.eve).update(RingUpdate(set={"Name": "Eve L."}), return_="after")
    assert result.document is not None and read_document(result.document)["Name"] == "Eve L."


async def _entity_get_fields(scene: Scene) -> None:
    named = read_document(await must(scene.eve).get_fields(["Name"]))
    assert named["Name"] == "Eve L." and "Age" not in named


async def _entity_get_expanded(scene: Scene) -> None:
    read = await must(scene.eve).get_expanded()
    assert read_document(read.document)["Name"] == "Eve L." and read.expanded is None


async def _store_push(scene: Scene) -> None:
    store = await must(scene.eve).store("Purchases")
    result = await store.push({"item": "tea"})
    assert result.outcome == "applied"


async def _store_pop(scene: Scene) -> None:
    store = await must(scene.eve).store("Purchases")
    assert read_document(await store.pop())["item"] == "tea"


async def _store_pop_n(scene: Scene) -> None:
    store = await must(scene.eve).store("Purchases")
    for item in ("a", "b", "c"):
        await store.push({"item": item})
    elements = await store.pop_n(2)
    assert [read_document(element)["item"] for element in elements] == ["a", "b"]


async def _store_peek(scene: Scene) -> None:
    # The fifo holds the one element pop_n left, so the peek is that element without taking it.
    store = await must(scene.eve).store("Purchases")
    assert [read_document(element)["item"] for element in await store.peek(1)] == ["c"]
    assert (await store.list(10)).elements, "a peek removes nothing"


async def _store_peek_keyed(scene: Scene) -> None:
    store = await must(scene.eve).store("Purchases")
    page = await store.peek_keyed(1)
    assert read_document(page.elements[0])["item"] == "c" and page.keys == []


async def _store_push_heap(scene: Scene) -> None:
    store = await must(scene.eve).store("Inbox")
    result = await store.push_heap("restock", 5, {"task": "order beans"})
    assert result.outcome == "applied"


async def _store_push_many(scene: Scene) -> None:
    store = await must(scene.eve).store("Photos")
    result = await store.push_many([{"photo": "three"}])
    assert result.outcome == "applied"


async def _store_push_heap_many(scene: Scene) -> None:
    store = await must(scene.eve).store("Inbox")
    result = await store.push_heap_many([HeapEntry("job-4", 4, {"task": "rest"})])
    assert result.outcome == "applied"


async def _store_put(scene: Scene) -> None:
    store = await must(scene.eve).store("Scores")
    result = await store.put("ada", {"points": 10})
    assert result.outcome == "applied"


async def _store_get(scene: Scene) -> None:
    store = await must(scene.eve).store("Scores")
    assert read_document(await store.get("ada"))["points"] == 10


async def _store_put_many(scene: Scene) -> None:
    store = await must(scene.eve).store("Orders")
    result = await store.put_many(
        [
            KeyedEntry("o1", {"Amount": 5, "Kind": "book"}),
            KeyedEntry("o2", {"Amount": 7, "Kind": "book"}),
            KeyedEntry("o3", {"Amount": 1, "Kind": "pen"}),
        ]
    )
    assert result.outcome == "applied"


async def _store_list(scene: Scene) -> None:
    store = await must(scene.eve).store("Scores")
    page = await store.list(10)
    assert page.keys == ["ada"] and len(page.elements) == 1 and page.more is False


async def _store_list_expanded(scene: Scene) -> None:
    store = await must(scene.eve).store("Scores")
    page = await store.list_expanded(
        10, None, [RingExpandSpec(bucket="User", fields=["Name"])], False
    )
    assert page.keys == ["ada"] and page.expanded is not None and len(page.expanded) == 1


async def _store_count(scene: Scene) -> None:
    store = await must(scene.eve).store("Scores")
    assert await store.count() == 1


async def _store_sum(scene: Scene) -> None:
    store = await must(scene.eve).store("Orders")
    assert await store.sum("Amount") == 13


async def _store_sum_by(scene: Scene) -> None:
    store = await must(scene.eve).store("Orders")
    page = await store.sum_by("Amount", "Kind")
    assert len(read_document(page.document)["values"]) == 2


async def _store_count_by(scene: Scene) -> None:
    store = await must(scene.eve).store("Orders")
    page = await store.count_by("Kind")
    assert len(read_document(page.document)["values"]) == 2


async def _store_describe(scene: Scene) -> None:
    store = await must(scene.eve).store("Orders")
    described = read_document(await store.describe())
    assert len(described["aggregates"]) == 3


async def _store_inc(scene: Scene) -> None:
    store = await must(scene.eve).store("Scores")
    result = await store.inc("ada", {"points": 5})
    assert result.outcome == "applied"


async def _store_inc_after(scene: Scene) -> None:
    store = await must(scene.eve).store("Scores")
    after = await store.inc_after("ada", {"points": 2})
    assert after.element is not None and read_document(after.element)["points"] == 17


async def _store_take(scene: Scene) -> None:
    store = await must(scene.eve).store("Scores")
    assert read_document(await store.take("ada"))["points"] == 17


async def _store_claim(scene: Scene) -> None:
    store = await must(scene.eve).store("Purchases")
    # The rows above leave elements in this fifo; lease from a store that holds only the two this
    # row pushes, so the lease this step hands on holds "x" and nothing else.
    await store.pop_n(100)
    for item in ("x", "y"):
        await store.push({"item": item})
    lease = await store.claim(1)
    scene.lease = lease
    assert any(lease.id)


async def _store_lease_get(scene: Scene) -> None:
    store = await must(scene.eve).store("Purchases")
    held = await store.lease_get(must(scene.lease).id)
    assert held.found and read_document(held.elements[0])["item"] == "x"


async def _store_extend(scene: Scene) -> None:
    store = await must(scene.eve).store("Purchases")
    assert (await store.extend(must(scene.lease).id, 60_000)).live


async def _store_release(scene: Scene) -> None:
    store = await must(scene.eve).store("Purchases")
    assert (await store.release(must(scene.lease).id)).live


async def _store_ack(scene: Scene) -> None:
    store = await must(scene.eve).store("Purchases")
    lease = await store.claim(2)
    assert any(lease.id)
    await store.ack(lease.id)


async def _read_document(scene: Scene) -> None:
    # scene.document is the bytes get returned right after the insert, before update and upsert.
    document = read_document(must(scene.document))
    assert document["Name"] == "Ada" and document["Age"] == 36


async def _bucket_delete(scene: Scene) -> None:
    result = await must(scene.users).delete(
        scene.doc_id("ada"), guard={"Name": "Ada"}, return_="before"
    )
    assert result.outcome == "applied" and result.document is not None


async def _entity_delete(scene: Scene) -> None:
    result = await must(scene.eve).delete()
    assert result.outcome == "applied"


# ---- a batch -----------------------------------------------------------------------------------


async def _client_new_batch(scene: Scene) -> None:
    batch = await must(scene.client).new_batch()
    scene.batch = batch
    assert batch.len() == 0, "a new batch queues nothing"


async def _bucket_in(scene: Scene) -> None:
    batch = must(scene.batch)
    queued = await must(scene.users).in_(batch)
    await queued.upsert(scene.doc_id("cleo"), {"Name": "Cleo", "Age": 30})
    sent: RingBatchResult = await settle(batch.send())
    assert sent.outcome == "ok"
    assert len(sent.answers) == 1 and sent.answers[0].error is None
    assert sent.answers[0].write.outcome == "applied", "the queued upsert was applied"
    document = await must(scene.users).get(scene.doc_id("cleo"))
    assert read_document(document)["Name"] == "Cleo"


# ---- the admin statements ----------------------------------------------------------------------
#
# Every statement here is one the ring's own text calls non-destructive: it reads a fact, creates a
# database or a bucket this run names and drops again, changes a scratch database this run made,
# or names a member or a node that is already there. Nothing touches the bucket and the documents
# the earlier rows built, so a run of this block changes nothing the rows above would read.


async def _client_describe_node(scene: Scene) -> None:
    node = await must(scene.client).describe_node()
    scene.node = node
    assert node.node_id, "the node that answered names itself"
    assert node.members >= 1 and node.voters >= 1
    assert node.cluster_version is None or node.cluster_version >= 1


async def _client_upgrade_status(scene: Scene) -> None:
    report = await _on_the_owner(scene, lambda client: client.upgrade_status())
    scene.upgrade = report
    assert report.cluster_version >= 1
    assert report.total == len(report.rows) + report.omitted and report.total >= 1


async def _client_finalize(scene: Scene) -> None:
    # The version the cluster already runs is in range, and the leader answers that there is nothing
    # to finalize: a run of this row never moves the cluster's version.
    report = must(scene.upgrade)
    result, refusal = await attempt(
        lambda: _on_the_owner(scene, lambda client: client.finalize(report.cluster_version))
    )
    if refusal is not None:
        assert "finalize" in refusal.message.lower(), (
            f"Finalize to the version the cluster runs was refused with {refusal.message!r}; want "
            "the refusal that says there is nothing to finalize"
        )
    else:
        assert result is not None and result.epoch >= 1


async def _client_seeding_status(scene: Scene) -> None:
    page = await _on_the_owner(
        scene, lambda client: client.seeding_status(RingSeedingQuery(database=scene.database))
    )
    assert all(row.database == scene.database for row in page.rows)


async def _client_seeding_retry(scene: Scene) -> None:
    # A database this run never made has no seeding record on any node, so the verb refuses and
    # nothing is pulled.
    missing = scene.doc_id("nosuchdb")
    _, refusal = await attempt(
        lambda: _on_the_owner(scene, lambda client: client.seeding_retry(missing, 0))
    )
    assert refusal is not None and refusal.code == "SEED_NOT_HELD", (
        refusal
        or f"seeding_retry of slot 0 of the database {missing} was answered, and nothing holds it"
    )


async def _client_seeding_forget(scene: Scene) -> None:
    missing = scene.doc_id("nosuchdb")
    _, refusal = await attempt(
        lambda: _on_the_owner(scene, lambda client: client.seeding_forget(missing, 0))
    )
    assert refusal is not None and refusal.code == "SEED_NOT_HELD", (
        refusal
        or f"seeding_forget of slot 0 of the database {missing} was answered, and nothing holds it"
    )


async def _client_show_databases(scene: Scene) -> None:
    page = await _on_the_owner(scene, lambda client: client.show_databases())
    assert any(database.name == scene.database for database in page.databases)


async def _client_show_buckets(scene: Scene) -> None:
    page = await _on_the_owner(scene, lambda client: client.show_buckets(scene.database))
    assert any(bucket.name == "User" for bucket in page.buckets)


async def _client_describe_database(scene: Scene) -> None:
    described = await _on_the_owner(scene, lambda client: client.describe_database(scene.database))
    assert described.name == scene.database and described.rf >= 1
    assert any(bucket.name == "User" for bucket in described.buckets)


async def _client_create_database_with_storage(scene: Scene) -> None:
    # The server may hold no in-memory database yet; its refusal says so and the step passes it
    # through, as the Go driver's step does. A server that has one answers memory.
    memory_name = scene.doc_id("memdb")
    memory, refusal = await attempt(
        lambda: _on_the_owner(
            scene, lambda client: client.create_database_with_storage(memory_name, 1, "memory")
        )
    )
    if refusal is not None:
        assert "memory is not available" in refusal.message.lower(), refusal
    else:
        assert memory is not None and memory.storage == "memory"
    disk_name = scene.doc_id("disksdb")
    disk = await _on_the_owner(
        scene, lambda client: client.create_database_with_storage(disk_name, 1, "disk")
    )
    scene.disk_database = disk_name
    assert disk is not None and disk.storage == "disk" and disk.rf == 1


async def _client_create_database_buffered(scene: Scene) -> None:
    name = scene.doc_id("logdb")
    created = await _on_the_owner(
        scene, lambda client: client.create_database_buffered(name, 1, "")
    )
    scene.buffered_database = name
    assert created is not None and created.durability == "buffered"


async def _client_sync_database(scene: Scene) -> None:
    synced = await _on_the_owner(
        scene, lambda client: client.sync_database(must(scene.buffered_database))
    )
    assert synced.synced_nodes >= 1, "a member confirmed the log is on disk"


async def _client_alter_database_durable(scene: Scene) -> None:
    name = must(scene.buffered_database)
    synced = await _on_the_owner(scene, lambda client: client.alter_database_durable(name))
    assert synced.synced_nodes >= 1
    described = await _on_the_owner(scene, lambda client: client.describe_database(name))
    assert described.durability is None, "the database is durable now"


async def _client_alter_database(scene: Scene) -> None:
    # A database this run just made is still copying, and a raise is refused until every copy of
    # the factor it has is ready; the server says so, changes nothing and tells the operator to
    # follow it with describe database and raise again. Either answer is the call's real answer:
    # the raise applied, or the server refused it with that sentence.
    name = must(scene.disk_database)
    altered, refusal = await attempt(
        lambda: _on_the_owner(scene, lambda client: client.alter_database(name, 2))
    )
    if refusal is not None:
        assert refusal.code == "UNAVAILABLE" and "still copying" in refusal.message, refusal
    else:
        assert altered is not None and altered.was_rf == 1 and altered.rf == 2


async def _client_create_bucket_expiring(scene: Scene) -> None:
    name = f"Session-{scene.suffix}"
    info = await _on_the_owner(
        scene,
        lambda client: client.create_bucket_expiring(
            scene.database,
            name,
            "ExpiresAt",
            [RingFieldDecl("Token", "string"), RingFieldDecl("ExpiresAt", "datetime")],
        ),
    )
    scene.session_bucket = name
    scene.session_info = info
    assert info.expire_field == "ExpiresAt"


async def _client_alter_bucket(scene: Scene) -> None:
    before = must(scene.session_info)
    after = await _on_the_owner(
        scene,
        lambda client: client.alter_bucket(
            scene.database,
            must(scene.session_bucket),
            RingAlterChange(add=(RingFieldDecl("Email", "string"),)),
        ),
    )
    assert after.decl_version == before.decl_version + 1
    assert any(field.name == "Email" for field in after.fields)


async def _client_create_user(scene: Scene) -> None:
    name = f"u14{scene.suffix}"
    scene.user_name = name
    # The create carries the store's drop fence as expect_drop_seq, so a second run of this table
    # (the other leg, or a rerun on this ring) is not refused CONFLICT for a drop it did not make.
    page = await _on_the_owner(scene, lambda client: client.show_users())
    result = await _on_the_owner(
        scene,
        lambda client: client.create_user(
            name,
            secrets.token_urlsafe(24),
            (RingUserGrant("reader", scene.database),),
            page.drop_seq,
        ),
    )
    assert result.revision >= 1


async def _client_show_users(scene: Scene) -> None:
    page = await _on_the_owner(scene, lambda client: client.show_users())
    assert any(user.name == must(scene.user_name) for user in page.users)


async def _client_describe_user(scene: Scene) -> None:
    described = await _on_the_owner(
        scene, lambda client: client.describe_user(must(scene.user_name))
    )
    assert described.user.name == must(scene.user_name)


async def _client_grant_role(scene: Scene) -> None:
    result = await _on_the_owner(
        scene,
        lambda client: client.grant_role(
            must(scene.user_name), RingUserGrant("writer", scene.database)
        ),
    )
    assert result.revision >= 1


async def _client_revoke_role(scene: Scene) -> None:
    result = await _on_the_owner(
        scene,
        lambda client: client.revoke_role(
            must(scene.user_name), RingUserGrant("writer", scene.database)
        ),
    )
    assert result.revision >= 1


async def _client_alter_user(scene: Scene) -> None:
    result = await _on_the_owner(
        scene,
        lambda client: client.alter_user(
            must(scene.user_name), RingUserChange(password=secrets.token_urlsafe(24))
        ),
    )
    assert result.revision >= 1


async def _client_drop_user(scene: Scene) -> None:
    result = await _on_the_owner(scene, lambda client: client.drop_user(must(scene.user_name)))
    assert result.revision >= 1


async def _client_drop_bucket(scene: Scene) -> None:
    # A bucket this run makes and drops: the name is unique per run, so a second run is not a
    # conflict, and nothing the earlier rows read is dropped.
    name = f"Drop-{scene.suffix}"
    await _on_the_owner(
        scene,
        lambda client: client.create_bucket(
            scene.database, name, [RingFieldDecl("Name", "string")]
        ),
    )
    await _on_the_owner(scene, lambda client: client.drop_bucket(scene.database, name, name))


async def _client_drop_bucket_expecting(scene: Scene) -> None:
    name = f"DropX-{scene.suffix}"
    info = await _on_the_owner(
        scene,
        lambda client: client.create_bucket(
            scene.database, name, [RingFieldDecl("Name", "string")]
        ),
    )
    await _on_the_owner(
        scene, lambda client: client.drop_bucket_expecting(scene.database, name, name, info.id)
    )


async def _current_member(scene: Scene) -> RingMember:
    """The member of the topology the connected node is, by the id describe_node named."""
    node = must(scene.node)
    topology: RingTopology = await must(scene.client).topology()
    member: RingMember = next(listed for listed in topology.members if listed.id == node.node_id)
    return member


async def _client_join(scene: Scene) -> None:
    member = await _current_member(scene)
    joined, refusal = await attempt(
        lambda: _on_the_owner(scene, lambda client: client.join(member.id, member.data_addr))
    )
    if refusal is not None:
        # A server that wants a key id refuses the bare join and names join_with_key, which is the
        # next row; either answer proves the call was made.
        assert "join_with_key" in refusal.message or "key-id" in refusal.message.lower(), refusal
    else:
        assert joined is not None and joined.epoch >= 1 and joined.result


async def _client_join_with_key(scene: Scene) -> None:
    node = must(scene.node)
    member = await _current_member(scene)
    joined = await _on_the_owner(
        scene,
        lambda client: client.join_with_key(member.id, member.data_addr, node.key_id or ""),
    )
    assert joined.epoch >= 1 and joined.result


async def _client_promote(scene: Scene) -> None:
    topology = await must(scene.client).topology()
    voter = next(member for member in topology.members if member.votes)
    promoted = await _on_the_owner(scene, lambda client: client.promote(voter.id))
    assert "vote" in promoted.result.lower(), promoted.result


async def _client_leave(scene: Scene) -> None:
    ghost = f"ghost-{scene.suffix}"
    _, refusal = await attempt(lambda: _on_the_owner(scene, lambda client: client.leave(ghost)))
    assert refusal is not None, f"leave of {ghost}, which is no member, was answered"
    assert ghost in refusal.message
    assert refusal.code in {"INVALID_ARGUMENT", "NOT_FOUND"}, refusal


async def _client_remove_node(scene: Scene) -> None:
    ghost = f"ghost-{scene.suffix}"
    _, refusal = await attempt(
        lambda: _on_the_owner(scene, lambda client: client.remove_node(ghost))
    )
    assert refusal is not None, f"remove_node of {ghost}, which is no member, was answered"
    assert refusal.code == "NOT_FOUND", refusal
    assert ghost in refusal.message


async def _client_replace_node(scene: Scene) -> None:
    ghost = f"ghost-{scene.suffix}"
    _, refusal = await attempt(
        lambda: _on_the_owner(scene, lambda client: client.replace_node(ghost, "127.0.0.1:1"))
    )
    assert refusal is not None, f"replace_node of {ghost}, which is no member, was answered"
    assert ghost in refusal.message
    assert refusal.code in {"INVALID_ARGUMENT", "NOT_FOUND"}, refusal


async def _client_replace_node_with_key(scene: Scene) -> None:
    ghost = f"ghost-{scene.suffix}"
    _, refusal = await attempt(
        lambda: _on_the_owner(
            scene,
            lambda client: client.replace_node_with_key(
                ghost, "127.0.0.1:1", "SHA256:not-a-member-key"
            ),
        )
    )
    assert refusal is not None, (
        f"replace_node_with_key of {ghost}, which is no member, was answered"
    )
    assert refusal.code == "NOT_FOUND", refusal
    assert ghost in refusal.message


async def _close(scene: Scene) -> None:
    await must(scene.client).close()


async def _aclose(scene: Scene) -> None:
    await must(scene.client).aclose()


@dataclass(frozen=True)
class Step:
    """One row: the method it calls, the call, and the legs that run it."""

    method: str
    run: Callable[[Scene], Awaitable[None]]
    legs: frozenset[str] = field(default_factory=lambda: frozenset(LEGS))


def steps() -> list[Step]:
    """The contract, in run order. A step is named after the asyncio method it calls; the blocking
    leg runs the same body against the blocking twin of the same name."""
    return [
        Step("RingClient.dial", _dial),
        Step("RingClient.topology", _topology),
        Step("RingClient.next_request_id", _next_request_id),
        Step("RingClient.create_database", _create_database),
        Step("RingClient.create_bucket", _create_bucket),
        Step("RingClient.bucket", _bucket),
        Step("RingClient.describe_bucket", _describe_bucket),
        Step("RingBucket.info", _bucket_info),
        Step("RingBucket.entity", _bucket_entity),
        Step("RingEntity.store", _entity_store),
        Step("RingBucket.insert", _bucket_insert),
        Step("RingBucket.get", _bucket_get),
        Step("RingBucket.update", _bucket_update),
        Step("RingBucket.upsert", _bucket_upsert),
        Step("RingBucket.get_fields", _bucket_get_fields),
        Step("RingBucket.get_expanded", _bucket_get_expanded),
        Step("RingBucket.get_many", _bucket_get_many),
        Step("RingClient.get_many", _client_get_many),
        Step("RingBucket.push", _bucket_push),
        Step("RingBucket.pop", _bucket_pop),
        Step("RingBucket.pop_n", _bucket_pop_n),
        Step("RingBucket.push_heap", _bucket_push_heap),
        Step("RingBucket.put", _bucket_put),
        Step("RingBucket.inc", _bucket_inc),
        Step("RingBucket.inc_after", _bucket_inc_after),
        Step("RingBucket.put_many", _bucket_put_many),
        Step("RingBucket.sum", _bucket_sum),
        Step("RingBucket.sum_by", _bucket_sum_by),
        Step("RingBucket.count_by", _bucket_count_by),
        Step("RingBucket.describe_store", _bucket_describe_store),
        Step("RingBucket.push_many", _bucket_push_many),
        Step("RingBucket.push_heap_many", _bucket_push_heap_many),
        Step("RingBucket.peek", _bucket_peek),
        Step("RingBucket.peek_keyed", _bucket_peek_keyed),
        Step("RingBucket.store_get", _bucket_store_get),
        Step("RingBucket.store_count", _bucket_store_count),
        Step("RingBucket.store_list", _bucket_store_list),
        Step("RingBucket.store_list_expanded", _bucket_store_list_expanded),
        Step("RingBucket.field", _bucket_field),
        Step("RingBucket.take", _bucket_take),
        Step("RingBucket.claim", _bucket_claim),
        Step("RingBucket.lease_get", _bucket_lease_get),
        Step("RingBucket.extend", _bucket_extend),
        Step("RingBucket.release", _bucket_release),
        Step("RingBucket.ack", _bucket_ack),
        Step("RingEntity.insert", _entity_insert),
        Step("RingEntity.get", _entity_get),
        Step("RingEntity.upsert", _entity_upsert),
        Step("RingEntity.update", _entity_update),
        Step("RingEntity.get_fields", _entity_get_fields),
        Step("RingEntity.get_expanded", _entity_get_expanded),
        Step("RingStore.push", _store_push),
        Step("RingStore.pop", _store_pop),
        Step("RingStore.pop_n", _store_pop_n),
        Step("RingStore.peek", _store_peek),
        Step("RingStore.peek_keyed", _store_peek_keyed),
        Step("RingStore.push_heap", _store_push_heap),
        Step("RingStore.push_many", _store_push_many),
        Step("RingStore.push_heap_many", _store_push_heap_many),
        Step("RingStore.put", _store_put),
        Step("RingStore.get", _store_get),
        Step("RingStore.put_many", _store_put_many),
        Step("RingStore.list", _store_list),
        Step("RingStore.list_expanded", _store_list_expanded),
        Step("RingStore.count", _store_count),
        Step("RingStore.sum", _store_sum),
        Step("RingStore.sum_by", _store_sum_by),
        Step("RingStore.count_by", _store_count_by),
        Step("RingStore.describe", _store_describe),
        Step("RingStore.inc", _store_inc),
        Step("RingStore.inc_after", _store_inc_after),
        Step("RingStore.take", _store_take),
        Step("RingStore.claim", _store_claim),
        Step("RingStore.lease_get", _store_lease_get),
        Step("RingStore.extend", _store_extend),
        Step("RingStore.release", _store_release),
        Step("RingStore.ack", _store_ack),
        Step("read_document", _read_document),
        Step("RingBucket.delete", _bucket_delete),
        Step("RingEntity.delete", _entity_delete),
        Step("RingClient.new_batch", _client_new_batch),
        Step("RingBucket.in_", _bucket_in),
        Step("RingClient.describe_node", _client_describe_node),
        Step("RingClient.upgrade_status", _client_upgrade_status),
        Step("RingClient.finalize", _client_finalize),
        Step("RingClient.seeding_status", _client_seeding_status),
        Step("RingClient.seeding_retry", _client_seeding_retry),
        Step("RingClient.seeding_forget", _client_seeding_forget),
        Step("RingClient.show_databases", _client_show_databases),
        Step("RingClient.show_buckets", _client_show_buckets),
        Step("RingClient.describe_database", _client_describe_database),
        Step("RingClient.create_database_with_storage", _client_create_database_with_storage),
        Step("RingClient.create_database_buffered", _client_create_database_buffered),
        Step("RingClient.sync_database", _client_sync_database),
        Step("RingClient.alter_database_durable", _client_alter_database_durable),
        Step("RingClient.alter_database", _client_alter_database),
        Step("RingClient.create_bucket_expiring", _client_create_bucket_expiring),
        Step("RingClient.alter_bucket", _client_alter_bucket),
        Step("RingClient.create_user", _client_create_user),
        Step("RingClient.show_users", _client_show_users),
        Step("RingClient.describe_user", _client_describe_user),
        Step("RingClient.grant_role", _client_grant_role),
        Step("RingClient.revoke_role", _client_revoke_role),
        Step("RingClient.alter_user", _client_alter_user),
        Step("RingClient.drop_user", _client_drop_user),
        Step("RingClient.drop_bucket", _client_drop_bucket),
        Step("RingClient.drop_bucket_expecting", _client_drop_bucket_expecting),
        Step("RingClient.join", _client_join),
        Step("RingClient.join_with_key", _client_join_with_key),
        Step("RingClient.promote", _client_promote),
        Step("RingClient.leave", _client_leave),
        Step("RingClient.remove_node", _client_remove_node),
        Step("RingClient.replace_node", _client_replace_node),
        Step("RingClient.replace_node_with_key", _client_replace_node_with_key),
        Step("RingClient.close", _close),
        # The blocking client's close is the asyncio client's close and aclose in one, so the row
        # that only the asyncio client has is the one leg that skips a row.
        Step("RingClient.aclose", _aclose, legs=frozenset({ASYNCIO})),
    ]


async def run_leg(leg: str, live: Live) -> Scene:
    """The whole table, once, on one leg: one client of ``live`` and the steps in order. The client
    is closed even when a step raised, so a failed run leaves no task or socket behind."""
    scene = Scene(leg=leg, live=live)
    try:
        for step in steps():
            if leg not in step.legs:
                continue
            await step.run(scene)
            scene.ran.append(_named_for(leg, step.method))
    finally:
        await _LEGS[leg].stop(scene.raw_client)
    return scene


def _named_for(leg: str, method: str) -> str:
    """A step's method named for the leg's class: the blocking leg calls Blocking* classes."""
    return method if leg == ASYNCIO else method.replace("Ring", "Blocking", 1)


def expected(leg: str) -> list[str]:
    """The methods the step file runs on one leg, in table order, named for that leg's classes."""
    return [_named_for(leg, step.method) for step in steps() if leg in step.legs]


__all__ = [
    "ASYNCIO",
    "BLOCKING",
    "LEGS",
    "USER_FIELDS",
    "Facade",
    "Live",
    "Scene",
    "Step",
    "attempt",
    "expected",
    "must",
    "run_leg",
    "settle",
    "steps",
    "wrap",
]
