# SPDX-License-Identifier: Apache-2.0
"""The admin commands of the ring: the database and bucket declarations a program makes, the
listings and node descriptions an operator reads, the seeding and membership verbs, the database
durability verbs and the upgrade verbs. Bodies are canonical documents from the wire's member
tables, held to the frozen rows of ring-inputs.json byte for byte; replies are read against the
same tables and the checks the wire module makes, so a client cannot accept what the server would
never have written. The Go driver's admin.go is the reference; the seven user commands are in
``_users.py`` because their members are written one by one and have no document table of their
own.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, cast

from hoarddb.ring._canonical import (
    check_bucket_name,
    elements_of,
    read_canonical,
    write_canonical,
)
from hoarddb.ring._constants import LIMIT, TYPE_WORDS, VALUE_RULES, WORDS
from hoarddb.ring._primitives import as_bytes, as_int, describe, utf8
from hoarddb.ring._refusal import refuse_bytes, refuse_request

COMMAND: Final = WORDS["admin_command"]
MAX_NAME: Final = LIMIT["MaxName"]
MAX_NODE_TEXT: Final = LIMIT["MaxNodeText"]
SLOTS: Final = LIMIT["Slots"]
MAX_CLUSTER_VERSION: Final = 255
MAX_USER_FIELDS: Final = LIMIT["MaxUserFields"]
MAX_FIELD_NAME: Final = VALUE_RULES["field_name_max_bytes"]
SEEDING_MAX_PAGE: Final = LIMIT["SeedingMaxPage"]
SEEDING_CURSOR_MAX: Final = LIMIT["SeedingCursorMax"]
SEEDING_STATES: Final = ("placing", "seeding", "stalled", "ready", "retired", "retiring")
BUCKET_STATES: Final = ("active", "dropping")
_UPGRADE_MAX_ROWS: Final = 64
_BUCKET_ID: Final = re.compile(r"[0-9a-f]{16}")
_ADDRESS: Final = re.compile(r"^(?:\[[^\]]+\]|[^:\[\]]+):([0-9]+)$")
_DURABILITIES: Final = ("durable", "buffered")
_STORAGES: Final = ("disk", "memory")


@dataclass(frozen=True, slots=True)
class RingAggregateDecl:
    """One aggregate a store field maintains: ``sum``, ``sum by`` or ``count by``."""

    kind: str
    field: str | None = None
    by: str | None = None


@dataclass(frozen=True, slots=True)
class RingFieldDecl:
    """One field a bucket declares: a scalar type word (``string``, ``int``, ...) or one of the six
    store types (``fifoStore``, ``hashStore``, ...)."""

    name: str
    type: str
    # For a field that holds references to another bucket's documents: the far bucket.
    of: str | None = None
    # For a fifoStore or lifoStore: the element path of the datetime its elements expire at.
    expire_path: str | None = None
    # The maintained aggregates of a store field, in the order written.
    aggregates: tuple[RingAggregateDecl, ...] = ()


@dataclass(frozen=True, slots=True)
class RingDatabaseInfo:
    """What the server says of a database it created."""

    id: int
    rf: int
    storage: str
    durability: str | None = None


@dataclass(frozen=True, slots=True)
class RingDatabaseSync:
    """What sync_database and alter_database_durable answer: the database and how many members
    confirmed their log is on disk."""

    id: int
    synced_nodes: int


@dataclass(frozen=True, slots=True)
class RingDatabaseAlter:
    """What alter_database answers: the factor now in force, the one before it, the progress of the
    copies it asks for and, for an alter that made a database durable, the members that confirmed
    their log."""

    id: int
    rf: int
    was_rf: int
    copies_ready: int
    copies_total: int
    durability: str | None = None
    synced_nodes: int = 0


@dataclass(frozen=True, slots=True)
class RingDatabaseSummary:
    """One row of a show_databases page."""

    name: str
    id: int
    rf: int


@dataclass(frozen=True, slots=True)
class RingBucketSummary:
    """One row of a show_buckets page."""

    name: str
    id: int
    state: str


@dataclass(frozen=True, slots=True)
class RingPageRequest:
    """One page of a listing: ``limit`` 0 or None takes the server's default, and ``cursor`` is the
    previous reply's cursor, sent back unchanged."""

    limit: int | None = None
    cursor: bytes | None = None


@dataclass(frozen=True, slots=True)
class RingDatabasePage:
    """One page of show_databases. When ``more`` is true, pass ``cursor`` back for the next."""

    databases: tuple[RingDatabaseSummary, ...]
    more: bool
    cursor: bytes


@dataclass(frozen=True, slots=True)
class RingBucketPage:
    """One page of show_buckets. When ``more`` is true, pass ``cursor`` back for the next."""

    buckets: tuple[RingBucketSummary, ...]
    more: bool
    cursor: bytes


@dataclass(frozen=True, slots=True)
class RingDatabaseDescription:
    """A database and one page of its buckets, as describe_database answers."""

    name: str
    id: int
    rf: int
    storage: str
    copies_ready: int
    copies_total: int
    buckets: tuple[RingBucketSummary, ...]
    more: bool
    cursor: bytes
    durability: str | None = None
    memory_bytes: int | None = None
    memory_cap_bytes: int | None = None


@dataclass(frozen=True, slots=True)
class RingAlterChange:
    """What alter_bucket changes: fields to add, names of fields to drop, and at most one expiry
    change. A name appears once in the whole change."""

    add: tuple[RingFieldDecl, ...] = ()
    drop: tuple[str, ...] = ()
    set_expire: str | None = None
    drop_expire: bool = False


@dataclass(frozen=True, slots=True)
class RingCatchUp:
    """The catch-up state of the node that answered describe_node. While not caught up, stopping
    another node can lose writes."""

    pairs_behind: int
    held: int
    seeding: int
    # The node has looked at its copies since it started; until then the counts say nothing, and
    # three zeros are not "caught up".
    checked: bool

    def caught_up(self) -> bool:
        """Whether the node has looked at its copies since it started and has nothing behind, held
        or still being copied."""
        return self.checked and self.pairs_behind == 0 and self.held == 0 and self.seeding == 0


@dataclass(frozen=True, slots=True)
class RingLoad:
    """The machine load of a node."""

    one: float
    five: float
    fifteen: float


@dataclass(frozen=True, slots=True)
class RingProcessMemory:
    """What the server process uses and the limit it is measured against, in bytes."""

    used: int
    limit: int


@dataclass(frozen=True, slots=True)
class RingHostDescription:
    """The machine a node runs on; None when the server could not read it."""

    cpus: int
    host_cpus: int | None = None
    load: RingLoad | None = None
    mem_used: int | None = None
    mem_total: int | None = None
    mem_source: str | None = None
    process: RingProcessMemory | None = None


@dataclass(frozen=True, slots=True)
class RingNodeDescription:
    """The node that answered describe_node."""

    node_id: str
    version: str
    uptime_ms: int
    member_state: str
    members: int
    voters: int
    epoch: int
    leader: str
    default_rf: int
    serving: str
    state_range: str | None = None
    refused_peers: tuple[str, ...] = ()
    key_id: str | None = None
    cluster_identity: str | None = None
    cluster_version: int | None = None
    password_key: str | None = None
    # None when the server did not send one: "the server did not say", never "caught up".
    catch_up: RingCatchUp | None = None
    host: RingHostDescription | None = None


@dataclass(frozen=True, slots=True)
class RingSeedingRow:
    """One slot of one database in the seeding view of the node the client is on."""

    database: str
    slot: int
    state: str
    source: str
    bytes_done: int
    bytes_known: int
    entries: int
    idle_ms: int
    refusal: str


@dataclass(frozen=True, slots=True)
class RingSeedingQuery:
    """A narrowing of the seeding view: ``database`` alone keeps one database's rows, and with
    ``slot`` one slot's."""

    database: str | None = None
    slot: int | None = None
    limit: int | None = None
    cursor: bytes | None = None


@dataclass(frozen=True, slots=True)
class RingSeedingPage:
    """One page of seeding_status, ordered by database then slot."""

    rows: tuple[RingSeedingRow, ...]
    more: bool
    cursor: bytes


@dataclass(frozen=True, slots=True)
class RingSeedingAction:
    """The database and slot a seeding verb acted on, as its reply names them."""

    database: str
    slot: int


@dataclass(frozen=True, slots=True)
class RingMembershipResult:
    """What the five membership verbs and finalize answer: the committed position of the change
    and the server's one-line account of it, which a front end prints as it is."""

    epoch: int
    state_seq: int
    result: str


@dataclass(frozen=True, slots=True)
class RingUpgradeRow:
    """One member of an upgrade report. A member that did not answer has an empty build and says
    why in ``reason``."""

    node: str
    build: str
    min: int
    max: int
    ready: bool
    reason: str


@dataclass(frozen=True, slots=True)
class RingUpgradeReport:
    """What every member of the cluster can run, as upgrade_status answers."""

    cluster_version: int
    next_version: int
    common_version: int
    omitted: int
    ready: int
    total: int
    rows: tuple[RingUpgradeRow, ...]


# ---- the argument checks, before a byte goes out ------------------------------------------------


def _name(command: str, member: str, value: object) -> str:
    """A database, bucket or field name: 1 to 1021 bytes of printable UTF-8."""
    raw = utf8(value)
    if raw is None or not 1 <= len(raw) <= MAX_NAME:
        shown = "not text" if raw is None else f"{len(raw)} bytes"
        raise refuse_request(
            f"{command}: {member} is {shown} and a name is 1 to {MAX_NAME}. Send the name "
            "'show databases' or 'show buckets' lists, or the one to create"
        )
    text = cast(str, value)
    if any(ord(character) < 0x20 or ord(character) == 0x7F for character in text):
        raise refuse_request(
            f"{command}: {member} holds a control character, which no name may hold. "
            "Send a name of printable characters"
        )
    return text


def _whole(member: str, value: object) -> int:
    whole = as_int(value)
    if whole is None:
        raise refuse_request(f"{member} is {describe(value)} and the wire holds a whole number")
    return whole


def _option(member: str, value: object, allowed: Sequence[str]) -> str:
    text = value if isinstance(value, str) else ""
    if value is not None and not isinstance(value, str):
        words = " or ".join(allowed)
        raise refuse_request(f"{member} is {describe(value)} and it is text. Send {words}")
    if text != "" and text not in allowed:
        raise refuse_request(
            f"{member} is {text!r} and it is {' or '.join(allowed)}. Leave it out for the default"
        )
    return text


def _check_field(command: str, index: int, field: RingFieldDecl) -> None:
    _name(command, f"field {index}'s name", field.name)
    if len(field.name.encode("utf-8")) > MAX_FIELD_NAME:
        raise refuse_request(
            f"{command}: field {index} has a name of {len(field.name.encode('utf-8'))} bytes and "
            f"a field name is 1 to {MAX_FIELD_NAME}. Send a name in that range"
        )
    word = field.type
    if word not in TYPE_WORDS["scalar"] and word not in TYPE_WORDS["store"]:
        synonym = TYPE_WORDS["synonyms"].get(word)
        if synonym is not None:
            raise refuse_request(
                f'{command}: field "{field.name}" is declared "{word}", which hoardDB does not '
                f'use. The type word is "{synonym}"'
            )
        raise refuse_request(
            f'{command}: field "{field.name}" is declared "{word}", which is not a type word. '
            f"The words are: {', '.join(TYPE_WORDS['scalar'])}, or a store: "
            f"{', '.join(TYPE_WORDS['store'])}"
        )
    if field.of is not None and field.of != "":
        database, dot, bucket = field.of.partition(".")
        if not dot:
            bucket = database
        too_long = len(field.of) > 2 * MAX_NAME + 1
        if bucket == "" or (dot and database == "") or "." in bucket or too_long:
            raise refuse_request(
                f'{command}: field "{field.name}" is declared of {field.of!r}, which is not a '
                'bucket. Send of as "<Bucket>" or "<Database>.<Bucket>"'
            )


def _field_member(field: RingFieldDecl) -> dict[str, Any]:
    member: dict[str, Any] = {"name": field.name, "type": field.type}
    if field.of:
        member["of"] = field.of
    return member


def _fields(command: str, fields: Sequence[RingFieldDecl]) -> list[dict[str, Any]]:
    if len(fields) > MAX_USER_FIELDS:
        raise refuse_request(
            f"{command}: fields holds {len(fields)} entries and a bucket declares at most "
            f"{MAX_USER_FIELDS}. Send fewer fields, or split the entity into two buckets"
        )
    for index, field in enumerate(fields):
        _check_field(command, index, field)
    return [_field_member(field) for field in fields]


def _aggregates(fields: Sequence[RingFieldDecl]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for field in fields:
        for aggregate in field.aggregates:
            member: dict[str, Any] = {"store": field.name, "kind": aggregate.kind}
            if aggregate.field:
                member["field"] = aggregate.field
            if aggregate.by:
                member["by"] = aggregate.by
            out.append(member)
    return out


def _expire_paths(fields: Sequence[RingFieldDecl]) -> list[dict[str, str]]:
    paths = [
        {"field": field.name, "path": field.expire_path} for field in fields if field.expire_path
    ]
    return sorted(paths, key=lambda item: item["field"])


def _page(page: RingPageRequest | None) -> dict[str, Any]:
    if page is None:
        return {}
    members: dict[str, Any] = {}
    if page.limit:
        members["limit"] = page.limit
    cursor = as_bytes(page.cursor)
    if cursor:
        members["cursor"] = cursor
    return members


def _seeding_slot(value: object) -> int:
    slot = _whole("slot", value)
    if slot < 0 or slot >= SLOTS:
        raise refuse_request(
            f"slot {slot} is outside 0 to {SLOTS - 1}. Send a slot 'status seeding' lists"
        )
    return slot


def _address(command: str, value: object) -> str:
    raw = utf8(value)
    text = value if isinstance(value, str) else ""
    if raw is None or not 1 <= len(raw) <= MAX_NODE_TEXT:
        raise refuse_request(
            f"{command}: data_addr is {'not text' if raw is None else f'{len(raw)} bytes'} and it "
            f"is 1 to {MAX_NODE_TEXT}. Send host:port, the address the node serves the cluster on, "
            "for example node-b.example:4433"
        )
    matched = _ADDRESS.match(text)
    if matched is None:
        raise refuse_request(
            f"{command}: data_addr {text!r} is not host:port. Send the address the node serves the "
            "cluster on, for example node-b.example:4433"
        )
    port = int(matched.group(1))
    if not 1 <= port <= 65535:
        raise refuse_request(
            f"{command}: data_addr {text!r} has port {matched.group(1)} and a port is 1 to 65535. "
            "Send host:port, for example node-b.example:4433"
        )
    return text


# ---- the requests -------------------------------------------------------------------------------


def encode_create_database(
    name: str, rf: int | None = None, storage: str = "", durability: str = ""
) -> bytes:
    """The RING_ADMIN body of a create_database command. ``rf`` 0 or None leaves the factor to the
    server (which means 1); ``storage`` is ``disk`` or ``memory`` ("" means disk); ``durability``
    is ``buffered`` for a database that answers a write before its log is synced ("" means
    durable)."""
    command = COMMAND["AdminCreateDatabase"]
    if name == "":
        raise refuse_request('a database name is empty. Name it, for example "app"')
    _name(command, "name", name)
    given = cast("object", rf)  # the type says int; a float or a bool is refused
    if given is not None and (isinstance(given, bool) or not isinstance(given, int) or given < 0):
        raise refuse_request(
            f"the replication factor is {rf!r}. Use a whole number from 1 up, or leave it out"
        )
    members: dict[str, Any] = {"cmd": command, "name": name}
    if rf:
        members["rf"] = rf
    word = _option("storage", storage, _STORAGES)
    if word:
        members["storage"] = word
    kept = _option("durability", durability, _DURABILITIES)
    if kept:
        members["durability"] = kept
    return write_canonical("adminCreateDatabaseDoc", members)


def decode_database_reply(payload: bytes) -> RingDatabaseInfo:
    """Reads the reply to create_database."""
    read = read_canonical("adminDatabaseReplyDoc", payload, "reply")
    if read["cmd"] != COMMAND["AdminCreateDatabase"]:
        raise refuse_bytes(
            f"asked {COMMAND['AdminCreateDatabase']} and the server answered {read['cmd']}. "
            "Check that the server is a hoarddb server of this version"
        )
    durability = read.get("durability")
    return RingDatabaseInfo(
        id=read["database_id"],
        rf=read["rf"],
        storage=read["storage"],
        durability=None if durability is None else str(durability),
    )


def encode_create_bucket(
    database: str,
    name: str,
    fields: Sequence[RingFieldDecl],
    expire_field: str = "",
) -> bytes:
    """The RING_ADMIN body of a create_bucket command, expiry and aggregates included."""
    command = COMMAND["AdminCreateBucket"]
    check_bucket_name(database, name)
    _name(command, "database", database)
    _name(command, "name", name)
    members: dict[str, Any] = {
        "cmd": command,
        "database": database,
        "name": name,
        "fields": _fields(command, fields),
    }
    aggregates = _aggregates(fields)
    if aggregates:
        members["aggregates"] = aggregates
    if expire_field:
        members["expire_field"] = expire_field
    paths = _expire_paths(fields)
    if paths:
        members["expire_paths"] = paths
    return write_canonical("adminCreateBucketDoc", members)


def encode_alter_bucket(database: str, name: str, change: RingAlterChange) -> bytes:
    """The RING_ADMIN body of an alter_bucket command."""
    command = COMMAND["AdminAlterBucket"]
    check_bucket_name(database, name)
    _name(command, "database", database)
    _name(command, "bucket", name)
    set_expire = change.set_expire or ""
    if set_expire and change.drop_expire:
        raise refuse_request(
            "an alter sets a new expiry or drops the one in force, not both. Send set_expire or "
            "drop_expire"
        )
    if not change.add and not change.drop and not set_expire and not change.drop_expire:
        raise refuse_request(
            "an alter with nothing in it changes nothing. Send a field to add, a field name to "
            "drop, set_expire or drop_expire"
        )
    for index, dropped in enumerate(change.drop):
        _name(command, f"drop {index}", dropped)
    members: dict[str, Any] = {
        "cmd": command,
        "database": database,
        "bucket": name,
        "add": _fields(command, change.add),
        "drop": list(change.drop),
    }
    if set_expire:
        members["expire_field"] = set_expire
    if change.drop_expire:
        members["drop_expire"] = True
    return write_canonical("adminAlterDoc", members)


def encode_describe_node() -> bytes:
    """The RING_ADMIN body of a describe_node command."""
    return write_canonical("adminNodeRequestDoc", {"cmd": COMMAND["AdminDescribeNode"]})


def encode_upgrade_status() -> bytes:
    """The RING_ADMIN body of an upgrade_status command."""
    return write_canonical("adminNodeRequestDoc", {"cmd": COMMAND["AdminUpgradeStatus"]})


def encode_drop_bucket(database: str, name: str, confirm: str, expect: int | None = None) -> bytes:
    """The RING_ADMIN body of a drop_bucket command. ``confirm`` is the name again, typed by the
    caller: an empty confirm or one that is not the name byte for byte is refused here, so a drop
    that reads its target from a variable cannot hit the wrong bucket."""
    command = COMMAND["AdminDropBucket"]
    check_bucket_name(database, name)
    _name(command, "database", database)
    _name(command, "bucket", name)
    if confirm == "":
        raise refuse_request(
            f"the confirm name is empty. Pass the bucket name again, so a drop reads its target "
            f"from one place: confirm={name!r}"
        )
    if confirm != name:
        raise refuse_request(
            f"the confirm name is {confirm!r} and the bucket is {name!r}. Pass the same name twice"
        )
    members: dict[str, Any] = {
        "cmd": command,
        "database": database,
        "bucket": name,
        "confirm": confirm,
    }
    if expect is not None:
        whole = _whole("expect", expect)
        if not 0 <= whole <= 0xFFFFFFFFFFFFFFFF:
            raise refuse_request(
                f"the expected bucket id is {expect} and an id is 0 to 2^64-1. Pass the id a "
                "describe or a create answered"
            )
        if whole:
            members["expect_bucket_id"] = f"{whole:016x}"
    return write_canonical("adminDropDoc", members)


def encode_show_buckets(database: str, page: RingPageRequest | None = None) -> bytes:
    """The RING_ADMIN body of a show_buckets command."""
    command = COMMAND["AdminShowBuckets"]
    _name(command, "database", database)
    members: dict[str, Any] = {"cmd": command, "database": database}
    members.update(_page(page))
    _check_page(command, page, LIMIT["MaxAfter"])
    return write_canonical("adminShowDoc", members)


def encode_show_databases(page: RingPageRequest | None = None) -> bytes:
    """The RING_ADMIN body of a show_databases command."""
    command = COMMAND["AdminShowDatabases"]
    members: dict[str, Any] = {"cmd": command}
    members.update(_page(page))
    _check_page(command, page, MAX_NAME)
    return write_canonical("adminShowDatabasesDoc", members)


def encode_describe_database(database: str, page: RingPageRequest | None = None) -> bytes:
    """The RING_ADMIN body of a describe_database command."""
    command = COMMAND["AdminDescribeDatabase"]
    _name(command, "database", database)
    members: dict[str, Any] = {"cmd": command, "database": database}
    members.update(_page(page))
    _check_page(command, page, LIMIT["MaxAfter"])
    return write_canonical("adminShowDoc", members)


def _check_page(command: str, page: RingPageRequest | None, cursor_max: int) -> None:
    if page is None:
        return
    limit = _whole("limit", page.limit) if page.limit is not None else None
    if limit is not None and limit < 1:
        raise refuse_request(
            f"{command}: limit is {limit} and a page holds 1 or more. Leave limit out for the "
            f"default of {LIMIT['DefaultPageLimit']}"
        )
    cursor = as_bytes(page.cursor)
    if cursor is not None and len(cursor) > cursor_max:
        raise refuse_request(
            f"{command}: cursor is {len(cursor)} bytes and at most {cursor_max} are taken. Send "
            "the cursor of the previous reply unchanged"
        )


def encode_alter_database(database: str, rf: int | None = None, durability: str = "") -> bytes:
    """The RING_ADMIN body of an alter_database command: one of a replication factor and a
    durability word. The factor rules (a factor is only raised, and it needs enough members) are
    the server's, which names the one a request breaks."""
    command = COMMAND["AdminAlterDatabase"]
    _name(command, "database", database)
    if rf is not None and durability != "":
        raise refuse_request(
            f"Database {database!r}: this alter sets both a replication factor and durability, and "
            "one alter changes one of them. Run the durability alter first, then the factor one"
        )
    if rf is None and durability == "":
        raise refuse_request(
            "alter_database: send rf, the replication factor to raise the database to (2 or more "
            "copies needs 3 voters), or durability: durable to make a buffered database durable"
        )
    members: dict[str, Any] = {"cmd": command, "database": database}
    if rf is not None:
        whole = _whole("rf", rf)
        if whole < 1:
            raise refuse_request(
                f"alter_database: rf is {whole} and a replication factor is 1 or more. Send the "
                "factor to raise the database to"
            )
        members["rf"] = whole
    else:
        members["durability"] = _option("durability", durability, _DURABILITIES)
    return write_canonical("adminAlterDatabaseDoc", members)


def encode_sync_database(database: str) -> bytes:
    """The RING_ADMIN body of a sync_database command."""
    command = COMMAND["AdminSyncDatabase"]
    _name(command, "database", database)
    return write_canonical("adminSyncDatabaseDoc", {"cmd": command, "database": database})


def encode_seeding_status(query: RingSeedingQuery | None = None) -> bytes:
    """The RING_ADMIN body of a seeding_status command. A slot needs the database it belongs
    to."""
    command = COMMAND["AdminSeedingStatus"]
    query = query or RingSeedingQuery()
    database = query.database or ""
    if database:
        _name(command, "database", database)
    members: dict[str, Any] = {"cmd": command}
    if database:
        members["database"] = database
    if query.slot is not None:
        if not database:
            raise refuse_request(
                "seeding_status: a slot needs the database it belongs to, and this request names "
                "none. Send database with slot, or leave both out"
            )
        members["slot"] = _seeding_slot(query.slot)
    if query.limit:
        limit = _whole("limit", query.limit)
        if limit < 1 or limit > SEEDING_MAX_PAGE:
            raise refuse_request(
                f"seeding_status: limit is {limit} and a page holds 1 to {SEEDING_MAX_PAGE}. "
                f"Leave limit out for the default of {LIMIT['DefaultPageLimit']}"
            )
        members["limit"] = limit
    cursor = as_bytes(query.cursor)
    if cursor is not None and len(cursor) > SEEDING_CURSOR_MAX:
        raise refuse_request(
            f"seeding_status: cursor is {len(cursor)} bytes and at most {SEEDING_CURSOR_MAX} are "
            "taken. Send the cursor of the previous reply unchanged"
        )
    if cursor:
        members["cursor"] = cursor
    return write_canonical("adminSeedingStatusDoc", members)


def encode_seeding_action(command: str, database: str, slot: int, anyway: bool = False) -> bytes:
    """The RING_ADMIN body of a seeding_retry or a seeding_forget command."""
    if command not in (COMMAND["AdminSeedingRetry"], COMMAND["AdminSeedingForget"]):
        raise refuse_request(
            f"{command} is not a seeding action. Send seeding_retry or seeding_forget"
        )
    _name(command, "database", database)
    members: dict[str, Any] = {
        "cmd": command,
        "database": database,
        "slot": _seeding_slot(slot),
    }
    if anyway:
        if command != COMMAND["AdminSeedingForget"]:
            raise refuse_request(
                f"{command} takes no anyway, which only seeding_forget takes. Remove anyway"
            )
        members["anyway"] = True
    return write_canonical("adminSeedingActionDoc", members)


def encode_membership(
    command: str,
    node_id: str,
    *,
    data_addr: str = "",
    witness: bool = False,
    accept_loss: bool = False,
    key_id: str = "",
) -> bytes:
    """The RING_ADMIN body of one of the five membership commands: join, promote, leave,
    remove_node or replace_node. ``data_addr`` is required by join and replace_node and refused by
    the others; ``witness`` is join's; ``accept_loss`` is remove_node's and replace_node's;
    ``key_id`` is join's and replace_node's."""
    documents: Mapping[str, str] = {
        COMMAND["AdminJoin"]: "adminMemberJoinDoc",
        COMMAND["AdminPromote"]: "adminMemberNodeDoc",
        COMMAND["AdminLeave"]: "adminMemberNodeDoc",
        COMMAND["AdminRemoveNode"]: "adminMemberRemoveDoc",
        COMMAND["AdminReplaceNode"]: "adminMemberReplaceDoc",
    }
    document = documents.get(command)
    if document is None:
        raise refuse_request(
            f"{command} is not a membership command. Send join, promote, leave, remove_node or "
            "replace_node"
        )
    raw = utf8(node_id)
    if raw is None or not 1 <= len(raw) <= MAX_NODE_TEXT:
        shown = "not text" if raw is None else f"{len(raw)} bytes"
        raise refuse_request(
            f"{command}: node_id is {shown} and it is 1 to {MAX_NODE_TEXT}. Send the node id that "
            "'nodes' lists"
        )
    takes_address = command in (COMMAND["AdminJoin"], COMMAND["AdminReplaceNode"])
    members: dict[str, Any] = {"cmd": command, "node_id": node_id}
    if takes_address:
        members["data_addr"] = _address(command, data_addr)
    elif data_addr != "":
        raise refuse_request(
            f"{command} takes only node_id and cmd, and this request also sets data_addr. Remove "
            "data_addr"
        )
    if witness and command != COMMAND["AdminJoin"]:
        raise refuse_request(
            f"{command} takes no witness, which only join takes. Remove witness; a node is made a "
            "witness when it joins"
        )
    if accept_loss and command not in (COMMAND["AdminRemoveNode"], COMMAND["AdminReplaceNode"]):
        raise refuse_request(
            f"{command} takes no accept_loss, which only replace_node and remove_node take. "
            "Remove accept_loss"
        )
    if key_id and not takes_address:
        raise refuse_request(
            f"{command} takes no key_id, which only join and replace_node take. Remove key_id"
        )
    if witness:
        members["witness"] = True
    if accept_loss:
        members["accept_loss"] = True
    if key_id:
        members["key_id"] = key_id
    return write_canonical(document, members)


def encode_finalize(to: int) -> bytes:
    """The RING_ADMIN body of a finalize command: the cluster version to move to, 1 to 255."""
    whole = _whole("to", to)
    if whole < 1 or whole > MAX_CLUSTER_VERSION:
        raise refuse_request(
            f"a cluster version is 1 to {MAX_CLUSTER_VERSION} and finalize was asked for {whole}. "
            "Send the version 'status upgrade' says every member can run"
        )
    return write_canonical("adminFinalizeDoc", {"cmd": COMMAND["AdminFinalize"], "to": whole})


# ---- the replies --------------------------------------------------------------------------------


def _expect_command(read: Mapping[str, Any], command: str, document: str) -> None:
    if read["cmd"] != command:
        raise refuse_bytes(
            f"asked {command} and the server answered {read['cmd']}. Check that the server is a "
            f"hoarddb server of this version ({document})"
        )


def _page_of(read: Mapping[str, Any]) -> tuple[bool, bytes]:
    more = read.get("more") is True
    cursor = as_bytes(read.get("cursor"))
    return more, b"" if cursor is None else cursor


def _bucket_id(text: object) -> int:
    if not isinstance(text, str) or _BUCKET_ID.fullmatch(text) is None:
        raise refuse_bytes(
            f"bucket_id {text!r} is not 16 lowercase hex digits, for example 1f4a2c9b7de30015"
        )
    return int(text, 16)


def _bucket_state(text: object) -> str:
    if not isinstance(text, str) or text not in BUCKET_STATES:
        raise refuse_bytes(
            f"the state of a bucket is {' or '.join(BUCKET_STATES)} and the server said {text!r}"
        )
    return text


def _bucket_summary(row: Mapping[str, Any]) -> RingBucketSummary:
    return RingBucketSummary(
        name=str(row["name"]),
        id=_bucket_id(row["bucket_id"]),
        state=_bucket_state(row["state"]),
    )


def decode_sync_database_reply(payload: bytes) -> RingDatabaseSync:
    """Reads the reply to sync_database."""
    read = read_canonical("adminSyncDatabaseReplyDoc", payload, "reply")
    _expect_command(read, COMMAND["AdminSyncDatabase"], "adminSyncDatabaseReplyDoc")
    if read["database_id"] < 1 or read["synced_nodes"] < 1:
        raise refuse_bytes(
            f"a sync_database reply has database_id {read['database_id']} and synced_nodes "
            f"{read['synced_nodes']}, and both are 1 or more"
        )
    return RingDatabaseSync(id=read["database_id"], synced_nodes=read["synced_nodes"])


def decode_alter_database_reply(payload: bytes) -> RingDatabaseAlter:
    """Reads the reply to alter_database."""
    read = read_canonical("adminAlterDatabaseReplyDoc", payload, "reply")
    _expect_command(read, COMMAND["AdminAlterDatabase"], "adminAlterDatabaseReplyDoc")
    durability = read.get("durability")
    synced_nodes = read.get("synced_nodes") or 0
    if (durability is None) != (synced_nodes == 0):
        raise refuse_bytes(
            "an alter_database reply carries durability and synced_nodes together for an alter "
            "that made a database durable, and neither otherwise"
        )
    if durability is not None and durability != "durable":
        raise refuse_bytes(
            f"an alter_database reply says durability {durability!r} and the only alter that "
            'answers one is "durable"'
        )
    return RingDatabaseAlter(
        id=read["database_id"],
        rf=read["rf"],
        was_rf=read["was_rf"],
        copies_ready=read["copies_ready"],
        copies_total=read["copies_total"],
        durability=None if durability is None else str(durability),
        synced_nodes=synced_nodes,
    )


def decode_bucket_page(payload: bytes) -> RingBucketPage:
    """Reads one page of show_buckets."""
    read = read_canonical("adminListReplyDoc", payload, "reply")
    _expect_command(read, COMMAND["AdminShowBuckets"], "adminListReplyDoc")
    more, cursor = _page_of(read)
    rows = cast("list[Mapping[str, Any]]", read["buckets"])
    return RingBucketPage(
        buckets=tuple(_bucket_summary(row) for row in rows), more=more, cursor=cursor
    )


def decode_database_page(payload: bytes) -> RingDatabasePage:
    """Reads one page of show_databases."""
    read = read_canonical("adminDatabasesReplyDoc", payload, "reply")
    _expect_command(read, COMMAND["AdminShowDatabases"], "adminDatabasesReplyDoc")
    more, cursor = _page_of(read)
    rows = cast("list[Mapping[str, Any]]", read["databases"])
    return RingDatabasePage(
        databases=tuple(
            RingDatabaseSummary(name=str(row["name"]), id=row["database_id"], rf=row["rf"])
            for row in rows
        ),
        more=more,
        cursor=cursor,
    )


def decode_database_description(payload: bytes) -> RingDatabaseDescription:
    """Reads the reply to describe_database: the database and one page of its buckets."""
    read = read_canonical("adminDescribeDatabaseReplyDoc", payload, "reply")
    _expect_command(read, COMMAND["AdminDescribeDatabase"], "adminDescribeDatabaseReplyDoc")
    more, cursor = _page_of(read)
    rows = cast("list[Mapping[str, Any]]", read["buckets"])
    durability = read.get("durability")
    return RingDatabaseDescription(
        name=str(read["name"]),
        id=read["database_id"],
        rf=read["rf"],
        storage=str(read["storage"]),
        copies_ready=read.get("copies_ready") or 0,
        copies_total=read.get("copies_total") or 0,
        buckets=tuple(_bucket_summary(row) for row in rows),
        more=more,
        cursor=cursor,
        durability=None if durability is None else str(durability),
        memory_bytes=read.get("memory_bytes"),
        memory_cap_bytes=read.get("memory_cap_bytes"),
    )


def _catch_up_of(raw: bytes) -> RingCatchUp:
    read = read_canonical("adminCatchUpDoc", raw, "reply")
    counts = (read["pairs_behind"], read["held"], read["seeding"])
    if any(count < 0 for count in counts):
        raise refuse_bytes("a catch_up member has a count below 0, and a count is 0 or more")
    return RingCatchUp(
        pairs_behind=read["pairs_behind"],
        held=read["held"],
        seeding=read["seeding"],
        checked=read["checked"] is True,
    )


def _host_of(raw: bytes) -> RingHostDescription:
    read = read_canonical("adminHostDoc", raw, "reply")
    load = None
    if "load_1" in read:
        load = RingLoad(one=read["load_1"], five=read["load_5"], fifteen=read["load_15"])
    process = None
    if "process_used" in read:
        process = RingProcessMemory(used=read["process_used"], limit=read["process_limit"])
    return RingHostDescription(
        cpus=read["cpus"],
        host_cpus=read.get("host_cpus"),
        load=load,
        mem_used=read.get("mem_used"),
        mem_total=read.get("mem_total"),
        mem_source=read.get("mem_source"),
        process=process,
    )


def decode_node_reply(payload: bytes) -> RingNodeDescription:
    """Reads the reply to describe_node."""
    read = read_canonical("adminNodeReplyDoc", payload, "reply")
    _expect_command(read, COMMAND["AdminDescribeNode"], "adminNodeReplyDoc")
    refused = cast("Sequence[str]", read.get("refused_peers") or ())
    catch_up = read.get("catch_up")
    host = read.get("host")
    return RingNodeDescription(
        node_id=str(read["node_id"]),
        version=str(read["version"]),
        uptime_ms=read["uptime_ms"],
        member_state=str(read["member_state"]),
        members=read["members"],
        voters=read["voters"],
        epoch=read["epoch"],
        leader=str(read["leader"]),
        default_rf=read["default_rf"],
        serving=str(read["serving"]),
        state_range=read.get("state_range"),
        refused_peers=tuple(str(peer) for peer in refused),
        key_id=read.get("key_id"),
        cluster_identity=read.get("cluster_identity"),
        cluster_version=read.get("cluster_version"),
        password_key=read.get("password_key"),
        catch_up=None if catch_up is None else _catch_up_of(cast(bytes, catch_up)),
        host=None if host is None else _host_of(cast(bytes, host)),
    )


def _seeding_row(row: Mapping[str, Any], index: int) -> RingSeedingRow:
    state = row["state"]
    if state not in SEEDING_STATES:
        raise refuse_bytes(
            f"seeding row {index} has state {state!r}, and a state is one of "
            f"{', '.join(SEEDING_STATES)}"
        )
    slot = row["slot"]
    if slot < 0 or slot >= SLOTS:
        raise refuse_bytes(f"seeding row {index} has slot {slot} and a slot is 0 to {SLOTS - 1}")
    counters = (row["bytes_done"], row["bytes_known"], row["entries"], row["idle_ms"])
    if any(count < 0 for count in counters):
        raise refuse_bytes(f"seeding row {index} has a counter below 0, and a counter is 0 or more")
    return RingSeedingRow(
        database=str(row["database"]),
        slot=slot,
        state=str(state),
        source=str(row["source"]),
        bytes_done=row["bytes_done"],
        bytes_known=row["bytes_known"],
        entries=row["entries"],
        idle_ms=row["idle_ms"],
        refusal=str(row["refusal"]),
    )


def decode_seeding_page(payload: bytes) -> RingSeedingPage:
    """Reads one page of seeding_status."""
    read = read_canonical("adminSeedingStatusReplyDoc", payload, "reply")
    _expect_command(read, COMMAND["AdminSeedingStatus"], "adminSeedingStatusReplyDoc")
    more, cursor = _page_of(read)
    rows = cast("list[Mapping[str, Any]]", read["rows"])
    return RingSeedingPage(
        rows=tuple(_seeding_row(row, index) for index, row in enumerate(rows)),
        more=more,
        cursor=cursor,
    )


def decode_seeding_action_reply(payload: bytes) -> RingSeedingAction:
    """Reads the reply to seeding_retry or seeding_forget: the database and slot it acted on."""
    read = read_canonical("adminSeedingActionReplyDoc", payload, "reply")
    command = read["cmd"]
    if command not in (COMMAND["AdminSeedingRetry"], COMMAND["AdminSeedingForget"]):
        raise refuse_bytes(
            f"asked a seeding action and the server answered {command}. Check that the server is "
            "a hoarddb server of this version"
        )
    return RingSeedingAction(database=str(read["database"]), slot=read["slot"])


_MEMBERSHIP_COMMANDS: Final = (
    COMMAND["AdminJoin"],
    COMMAND["AdminPromote"],
    COMMAND["AdminLeave"],
    COMMAND["AdminRemoveNode"],
    COMMAND["AdminReplaceNode"],
    COMMAND["AdminFinalize"],
)


def decode_membership_reply(payload: bytes) -> RingMembershipResult:
    """Reads the reply to one of the five membership verbs or to finalize. Its four members are
    the whole of it: a reply with a member more is not the layout the wire writes."""
    names = [element.name for element in elements_of(payload, "a membership reply")]
    if names != ["cmd", "epoch", "state_seq", "result"]:
        raise refuse_bytes(
            "a membership reply is cmd, epoch, state_seq and result, and nothing else: the server "
            f"sent {', '.join(names)}"
        )
    read = read_canonical("adminMemberReplyDoc", payload, "reply")
    command = read["cmd"]
    if command not in _MEMBERSHIP_COMMANDS:
        raise refuse_bytes(
            f"asked a membership command and the server answered {command}. Check that the "
            "server is a hoarddb server of this version"
        )
    epoch, state_seq = read["epoch"], read["state_seq"]
    if epoch < 0 or state_seq < 0:
        raise refuse_bytes(
            f"a membership reply has epoch {epoch} and state_seq {state_seq}, and both are 0 or "
            "more"
        )
    return RingMembershipResult(epoch=epoch, state_seq=state_seq, result=str(read["result"]))


def decode_upgrade_reply(payload: bytes) -> RingUpgradeReport:
    """Reads the reply to upgrade_status: what every member of the cluster can run."""
    read = read_canonical("adminUpgradeReplyDoc", payload, "reply")
    _expect_command(read, COMMAND["AdminUpgradeStatus"], "adminUpgradeReplyDoc")
    cluster = read["cluster_version"]
    next_version = read.get("next_version") or 0
    common = read.get("common_version") or 0
    if not 1 <= cluster <= MAX_CLUSTER_VERSION:
        raise refuse_bytes(
            f"cluster_version is {cluster} and a cluster version is 1 to {MAX_CLUSTER_VERSION}"
        )
    if next_version != 0 and not cluster < next_version <= MAX_CLUSTER_VERSION:
        raise refuse_bytes(
            f"an upgrade_status reply leaves next_version out unless it is above cluster_version: "
            f"this one is {next_version} against {cluster}"
        )
    if next_version != 0 and common != 0 and not cluster <= common <= next_version:
        raise refuse_bytes(
            f"common_version is {common} and it is between cluster_version {cluster} and "
            f"next_version {next_version}, or left out"
        )
    if next_version == 0 and common != 0 and common != cluster:
        raise refuse_bytes(
            f"common_version is {common} and, with no next_version, it is cluster_version "
            f"{cluster} or left out"
        )
    rows = cast("list[Mapping[str, Any]]", read["members"])
    omitted, ready, total = read["omitted"], read["ready"], read["total"]
    if ready < 0 or ready > total:
        raise refuse_bytes(f"ready is {ready} and total is {total}, and ready is 0 to total")
    if total != len(rows) + omitted:
        raise refuse_bytes(
            f"total is {total} but the reply holds {len(rows)} rows and omits {omitted}, and total "
            "is the two added"
        )
    if len(rows) > _UPGRADE_MAX_ROWS:
        raise refuse_bytes(
            f"an upgrade_status reply holds {len(rows)} rows and at most {_UPGRADE_MAX_ROWS}. "
            "Send the not-ready members first and count the rest in omitted"
        )
    return RingUpgradeReport(
        cluster_version=cluster,
        next_version=next_version,
        common_version=common,
        omitted=omitted,
        ready=ready,
        total=total,
        rows=tuple(
            RingUpgradeRow(
                node=str(row["node_id"]),
                build=str(row["build"]),
                min=row["min"],
                max=row["max"],
                ready=row["ready"] is True,
                reason=str(row["reason"]),
            )
            for row in rows
        ),
    )
