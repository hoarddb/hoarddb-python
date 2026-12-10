# SPDX-License-Identifier: Apache-2.0
"""The admin commands as codecs: every request row of ring-inputs.json encodes to its frozen bytes
and every admin reply row of v1.json decodes to its members, so the driver's codec and the
server's own codec are compared row for row and not only described. The refusals the wire raises
before a byte leaves are here too. Go's clients/go/ring/admin.go, users.go and repeat.go are the
reference."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any, cast

import pytest

import ringvec
import vectors
from hoarddb import errors
from hoarddb.ring._admin import (
    RingAggregateDecl,
    RingAlterChange,
    RingFieldDecl,
    RingPageRequest,
    RingSeedingQuery,
    decode_alter_database_reply,
    decode_bucket_page,
    decode_database_description,
    decode_database_page,
    decode_database_reply,
    decode_membership_reply,
    decode_node_reply,
    decode_seeding_action_reply,
    decode_seeding_page,
    decode_sync_database_reply,
    decode_upgrade_reply,
    encode_alter_bucket,
    encode_alter_database,
    encode_create_bucket,
    encode_create_database,
    encode_describe_database,
    encode_describe_node,
    encode_drop_bucket,
    encode_finalize,
    encode_membership,
    encode_seeding_action,
    encode_seeding_status,
    encode_show_buckets,
    encode_show_databases,
    encode_sync_database,
    encode_upgrade_status,
)
from hoarddb.ring._describe import encode_describe_bucket
from hoarddb.ring._users import (
    RingUserCommand,
    RingUserCredential,
    RingUserGrant,
    RingUserInfo,
    decode_user_description,
    decode_user_list,
    decode_user_result,
    encode_user_command,
)

ROWS = {row["name"]: row for row in vectors.driver_vectors()}
INPUTS = {row["row"]: row for row in ringvec.load_ring_inputs()["rows"]}
ADMIN_INPUTS = [row for row in INPUTS.values() if row["opcode_name"] == "RING_ADMIN"]


def row_hex(name: str) -> str:
    """The frozen request bytes of a ring-inputs row."""
    return str(INPUTS[name]["payload_hex"])


def reply_bytes(name: str) -> bytes:
    return bytes.fromhex(str(ROWS[name]["response"]["payload_hex"]))


def admin_input(name: str) -> Mapping[str, Any]:
    return cast("Mapping[str, Any]", INPUTS[name]["input"]["admin"])


def _aggr(form: Mapping[str, Any]) -> RingAggregateDecl:
    field = form.get("field") or None
    by = form.get("by") or None
    return RingAggregateDecl(
        kind=str(form["kind"]),
        field=None if field is None else str(field),
        by=None if by is None else str(by),
    )


def fields_of(form: Mapping[str, Any], member: str = "fields") -> list[RingFieldDecl]:
    """The fields of a create_bucket or alter_bucket input: each store field carries its own
    aggregates."""
    aggregates: Sequence[Mapping[str, Any]] = form.get("aggregates") or []
    out: list[RingFieldDecl] = []
    for field in form[member]:
        mine = tuple(_aggr(item) for item in aggregates if item["store"] == field["name"])
        of = field.get("of") or None
        path = field.get("expire_path") or None
        out.append(
            RingFieldDecl(
                name=str(field["name"]),
                type=str(field["type"]),
                of=None if of is None else str(of),
                expire_path=None if path is None else str(path),
                aggregates=mine,
            )
        )
    return out


def grants_of(forms: Sequence[Mapping[str, Any]]) -> tuple[RingUserGrant, ...]:
    return tuple(RingUserGrant(role=str(form["role"]), db=str(form["db"])) for form in forms)


def credential_of(form: Mapping[str, Any]) -> RingUserCredential:
    return RingUserCredential(
        algo=str(form["algo"]),
        salt=bytes.fromhex(str(form["salt_hex"])),
        stored_key=bytes.fromhex(str(form["stored_key_hex"])),
        server_key=bytes.fromhex(str(form["server_key_hex"])),
        memory=int(form["memory"]),
        iterations=int(form["iterations"]),
        parallelism=int(form["parallelism"]),
    )


def user_command_of(form: Mapping[str, Any]) -> RingUserCommand:
    user: Mapping[str, Any] = form.get("user") or {}
    grant = None
    if "role" in user or "db" in user:
        grant = RingUserGrant(role=str(user.get("role", "")), db=str(user.get("db", "")))
    return RingUserCommand(
        name=str(user.get("name", "")),
        expect_seq=user.get("expect_seq"),
        expect_drop_seq=user.get("expect_drop_seq"),
        credential=None if "credential" not in user else credential_of(user["credential"]),
        enabled=user.get("enabled"),
        roles=None if "roles" not in user else grants_of(user["roles"]),
        grant=grant,
    )


def encode_admin(form: Mapping[str, Any]) -> bytes:
    """The command a row names, from the structured input beside its bytes."""
    command = str(form["cmd"])
    if command == "create_database":
        return encode_create_database(
            str(form["name"]),
            form.get("rf"),
            str(form.get("storage", "")),
            str(form.get("durability", "")),
        )
    if command == "create_bucket":
        return encode_create_bucket(
            str(form["database"]),
            str(form["name"]),
            fields_of(form),
            str(form.get("expire_field", "")),
        )
    if command == "alter_bucket":
        return encode_alter_bucket(
            str(form["database"]),
            str(form["bucket"]),
            RingAlterChange(
                add=tuple(fields_of(form, "add")),
                drop=tuple(str(name) for name in form.get("drop") or ()),
                set_expire=str(form.get("expire_field", "")),
                drop_expire=bool(form.get("drop_expire", False)),
            ),
        )
    if command == "drop_bucket":
        expect = form.get("expect_bucket_id")
        return encode_drop_bucket(
            str(form["database"]),
            str(form["bucket"]),
            str(form.get("confirm", "")),
            None if expect is None else int(str(expect), 16),
        )
    if command == "describe_bucket":
        return encode_describe_bucket(str(form["database"]), str(form["bucket"]))
    if command in ("show_buckets", "show_databases", "describe_database"):
        page = RingPageRequest(limit=form.get("limit"), cursor=None)
        if command == "show_buckets":
            return encode_show_buckets(str(form["database"]), page)
        if command == "show_databases":
            return encode_show_databases(page)
        return encode_describe_database(str(form["database"]), page)
    if command == "describe_node":
        return encode_describe_node()
    if command == "upgrade_status":
        return encode_upgrade_status()
    if command == "alter_database":
        return encode_alter_database(
            str(form["database"]), form.get("rf"), str(form.get("durability", ""))
        )
    if command == "sync_database":
        return encode_sync_database(str(form["database"]))
    if command == "seeding_status":
        return encode_seeding_status(
            RingSeedingQuery(
                database=form.get("database"), slot=form.get("slot"), limit=form.get("limit")
            )
        )
    if command in ("seeding_retry", "seeding_forget"):
        return encode_seeding_action(
            command, str(form["database"]), int(form["slot"]), bool(form.get("anyway", False))
        )
    if command in ("join", "promote", "leave", "remove_node", "replace_node"):
        return encode_membership(
            command,
            str(form["node_id"]),
            data_addr=str(form.get("data_addr", "")),
            witness=bool(form.get("witness", False)),
            accept_loss=bool(form.get("accept_loss", False)),
            key_id=str(form.get("key_id", "")),
        )
    if command == "finalize":
        return encode_finalize(int(form["to"]))
    return encode_user_command(command, user_command_of(form))


def test_every_admin_request_row_encodes_to_its_frozen_bytes() -> None:
    assert len(ADMIN_INPUTS) >= 84, "the admin rows of ring-inputs.json are replayed, not sampled"
    for row in ADMIN_INPUTS:
        assert encode_admin(row["input"]["admin"]).hex() == row["payload_hex"], row["row"]


def test_every_user_request_row_encodes_to_its_frozen_bytes() -> None:
    users = [
        row
        for row in ADMIN_INPUTS
        if row["input"]["admin"]["cmd"].endswith("_user")
        or row["input"]["admin"]["cmd"] == "show_users"
    ]
    users += [row for row in ADMIN_INPUTS if "user" in row["input"]["admin"]]
    assert len(users) >= 11, "the seven user commands and the rows that repeat them"
    for row in users:
        form = row["input"]["admin"]
        assert (
            encode_user_command(str(form["cmd"]), user_command_of(form)).hex() == row["payload_hex"]
        ), row["row"]


def test_the_argument_checks_of_go_refuse_before_a_byte_is_sent() -> None:
    with pytest.raises(errors.InvalidArgumentError):
        encode_create_database("", 1)
    with pytest.raises(errors.InvalidArgumentError):
        encode_create_database("app", 0.5)  # type: ignore[arg-type]
    with pytest.raises(errors.InvalidArgumentError):
        encode_create_database("app", 1, "tape")
    with pytest.raises(errors.InvalidArgumentError):
        encode_create_database("app", 1, "disk", "fast")
    with pytest.raises(errors.InvalidArgumentError):
        encode_create_bucket("", "User", [])
    with pytest.raises(errors.InvalidArgumentError):
        encode_alter_bucket("app", "User", RingAlterChange())
    with pytest.raises(errors.InvalidArgumentError):
        encode_alter_bucket("app", "User", RingAlterChange(set_expire="Expires", drop_expire=True))
    with pytest.raises(errors.InvalidArgumentError):
        encode_drop_bucket("app", "User", "")
    with pytest.raises(errors.InvalidArgumentError):
        encode_drop_bucket("app", "User", "Order")
    with pytest.raises(errors.InvalidArgumentError):
        encode_alter_database("app")
    with pytest.raises(errors.InvalidArgumentError):
        encode_alter_database("app", 2, "durable")
    with pytest.raises(errors.InvalidArgumentError):
        encode_alter_database("app", 0)
    with pytest.raises(errors.InvalidArgumentError):
        encode_alter_database("app", None, "quick")
    with pytest.raises(errors.InvalidArgumentError):
        encode_seeding_action("seeding_retry", "app", 8192)
    with pytest.raises(errors.InvalidArgumentError):
        encode_seeding_action("seeding_forget", "app", -1)
    with pytest.raises(errors.InvalidArgumentError):
        encode_seeding_status(RingSeedingQuery(slot=3))
    with pytest.raises(errors.InvalidArgumentError):
        encode_finalize(0)
    with pytest.raises(errors.InvalidArgumentError):
        encode_finalize(256)
    with pytest.raises(errors.InvalidArgumentError):
        encode_membership("promote", "node-b", witness=True)
    with pytest.raises(errors.InvalidArgumentError):
        encode_membership("join", "node-b", data_addr="node-b.example:0")
    with pytest.raises(errors.InvalidArgumentError):
        encode_membership("join", "node-b", data_addr="node-b.example")
    with pytest.raises(errors.InvalidArgumentError):
        encode_membership("join", "node-b", data_addr="node-b.example:4433", accept_loss=True)
    with pytest.raises(errors.InvalidArgumentError):
        encode_membership("promote", "node-b", key_id="SHA256:5e31")
    with pytest.raises(errors.InvalidArgumentError):
        encode_membership("replace_node", "node-b", data_addr="node-b:4433", witness=True)
    with pytest.raises(errors.InvalidArgumentError):
        encode_create_bucket("app", "User", [RingFieldDecl("Age", "boolean")])
    with pytest.raises(errors.InvalidArgumentError):
        encode_create_bucket("app", "User", [RingFieldDecl("Age", "quantity")])
    with pytest.raises(errors.InvalidArgumentError):
        encode_create_bucket("app", "User", [RingFieldDecl("User", "string", of="a.b.c")])
    with pytest.raises(errors.InvalidArgumentError):
        encode_alter_bucket("app", "User", RingAlterChange(add=(RingFieldDecl("Age", "date"),)))
    with pytest.raises(errors.InvalidArgumentError):
        encode_user_command("show_users", RingUserCommand(name="ada"))


def test_a_user_command_refuses_what_the_wire_refuses_before_a_byte_is_sent() -> None:
    credential = credential_of(admin_input("ring admin: create_user")["user"]["credential"])
    with pytest.raises(errors.InvalidArgumentError):
        encode_user_command("create_user", RingUserCommand(name="ada", roles=(), credential=None))
    with pytest.raises(errors.InvalidArgumentError):
        encode_user_command("alter_user", RingUserCommand(name="ada"))
    with pytest.raises(errors.InvalidArgumentError):
        encode_user_command(
            "create_user",
            RingUserCommand(
                name="", roles=(RingUserGrant("reader", "app"),), credential=credential
            ),
        )
    with pytest.raises(errors.InvalidArgumentError):
        encode_user_command(
            "create_user",
            RingUserCommand(name="ada", roles=(RingUserGrant("", "app"),), credential=credential),
        )
    with pytest.raises(errors.InvalidArgumentError):
        encode_user_command(
            "create_user",
            RingUserCommand(
                name="ada", roles=(RingUserGrant("reader", ""),), credential=credential
            ),
        )
    with pytest.raises(errors.InvalidArgumentError):
        encode_user_command(
            "grant_role", RingUserCommand(name="ada", grant=RingUserGrant("reader", ""))
        )
    with pytest.raises(errors.InvalidArgumentError):
        encode_user_command("revoke_role", RingUserCommand(name="ada"))
    with pytest.raises(errors.InvalidArgumentError):
        encode_user_command("drop_user", RingUserCommand(name="ada", expect_seq=-1))
    with pytest.raises(errors.InvalidArgumentError):
        encode_user_command("users", RingUserCommand(name="ada"))


# ---- the replies, from the frozen payloads ------------------------------------------------------


def test_the_database_and_listing_replies_type_their_frozen_rows() -> None:
    created = decode_database_reply(reply_bytes("ring admin: create a database"))
    assert (created.id, created.rf, created.storage) == (1, 2, "disk")
    buffered = decode_database_reply(reply_bytes("ring admin: create a buffered database"))
    assert (buffered.id, buffered.rf, buffered.durability) == (2, 1, "buffered")

    buckets = decode_bucket_page(reply_bytes("ring admin: show buckets"))
    assert [(item.name, item.id, item.state) for item in buckets.buckets] == [
        ("User", 0x1F4A2C9B7DE30015, "active"),
        ("Order", 0x1F4A2C9B7DE30016, "active"),
    ]
    assert buckets.more is True
    assert buckets.cursor == b"Order"

    databases = decode_database_page(reply_bytes("ring admin: show databases"))
    assert [(item.name, item.id, item.rf) for item in databases.databases] == [
        ("app", 1, 2),
        ("logs", 2, 1),
    ]
    assert databases.cursor == b"logs"

    described = decode_database_description(reply_bytes("ring admin: describe a database"))
    assert (described.name, described.id, described.rf, described.storage) == ("app", 1, 2, "disk")
    assert [bucket.name for bucket in described.buckets] == ["User"]
    copying = decode_database_description(
        reply_bytes("ring admin: describe a database that is still copying")
    )
    assert (copying.copies_ready, copying.copies_total) == (0, 24576)


def test_the_sync_and_alter_database_replies_type_their_frozen_rows() -> None:
    synced = decode_sync_database_reply(reply_bytes("ring admin: sync a database"))
    assert (synced.id, synced.synced_nodes) == (3, 3)
    raised = decode_alter_database_reply(
        reply_bytes("ring admin: raise a database's replication factor")
    )
    assert (raised.id, raised.rf, raised.was_rf) == (1, 2, 1)
    assert (raised.copies_ready, raised.copies_total) == (8192, 16384)
    durable = decode_alter_database_reply(
        reply_bytes("ring admin: make a buffered database durable")
    )
    assert (durable.durability, durable.synced_nodes) == ("durable", 3)


def test_the_membership_and_upgrade_replies_type_their_frozen_rows() -> None:
    joined = decode_membership_reply(reply_bytes("ring admin: join"))
    assert (joined.epoch, joined.state_seq) == (2, 9)
    assert joined.result.startswith("Added node-b")
    report = decode_upgrade_reply(reply_bytes("ring admin: upgrade status"))
    assert (report.cluster_version, report.next_version, report.common_version) == (7, 8, 0)
    assert (report.omitted, report.ready, report.total) == (0, 2, 4)
    assert [(row.node, row.build, row.ready) for row in report.rows] == [
        ("node-c", "1.3.4", False),
        ("node-d", "", False),
        ("node-a", "1.4.0", True),
        ("node-b", "1.4.0", True),
    ]


def test_the_seeding_replies_type_their_frozen_rows() -> None:
    page = decode_seeding_page(reply_bytes("ring admin: seeding status"))
    assert len(page.rows) == 2
    first = page.rows[0]
    assert (first.database, first.slot, first.state, first.source) == (
        "app",
        2638,
        "stalled",
        "node-b",
    )
    assert (first.bytes_done, first.bytes_known, first.entries, first.idle_ms) == (
        10485760,
        41943040,
        123456,
        372000,
    )
    assert first.refusal == "node-b has not answered since 14:02:11"
    assert page.more is True
    action = decode_seeding_action_reply(reply_bytes("ring admin: seeding retry"))
    assert (action.database, action.slot) == ("app", 2638)


def test_the_node_reply_types_its_frozen_rows_and_says_when_it_is_caught_up() -> None:
    node = decode_node_reply(reply_bytes("ring admin: describe the node that answers"))
    assert (node.node_id, node.version, node.members, node.default_rf) == ("node-a", "devel", 3, 2)
    assert node.catch_up is None
    assert node.host is not None
    assert node.host.cpus == 4
    assert node.host.load is not None and node.host.load.one == 0.5
    assert node.host.process is not None and node.host.process.limit == 4294967296
    catching = decode_node_reply(reply_bytes("ring admin: describe a member that is catching up"))
    assert catching.catch_up is not None
    assert (
        catching.catch_up.pairs_behind,
        catching.catch_up.held,
        catching.catch_up.seeding,
        catching.catch_up.checked,
    ) == (96, 96, 2, True)
    assert catching.catch_up.caught_up() is False
    assert node.catch_up is None or node.catch_up.caught_up() is False
    old = decode_node_reply(reply_bytes("ring admin: describe a cluster member of v1.1.1"))
    assert old.key_id is None
    assert old.cluster_identity is None


def test_caught_up_needs_a_checked_pass_and_three_zeros() -> None:
    from hoarddb.ring._admin import RingCatchUp

    assert RingCatchUp(0, 0, 0, True).caught_up() is True
    assert RingCatchUp(0, 0, 0, False).caught_up() is False
    assert RingCatchUp(1, 0, 0, True).caught_up() is False
    assert RingCatchUp(0, 1, 0, True).caught_up() is False
    assert RingCatchUp(0, 0, 1, True).caught_up() is False


def test_the_user_replies_type_their_frozen_rows() -> None:
    changed = decode_user_result(reply_bytes("ring admin: create_user"))
    assert (changed.revision, changed.result) == (4, 'user "ada" created')
    listing = decode_user_list(reply_bytes("ring admin: show_users"))
    assert (listing.revision, listing.drop_seq) == (4, 3)
    assert [
        (user.name, user.enabled, [(grant.role, grant.db) for grant in user.roles])
        for user in listing.users
    ] == [
        ("admin", True, [("root", "*")]),
        ("ada", True, [("reader", "app")]),
    ]
    assert isinstance(listing.users[1], RingUserInfo)
    assert listing.users[1].created_ms == 1767225600000
    described = decode_user_description(reply_bytes("ring admin: describe_user"))
    assert described.drop_seq == 3
    assert (described.user.name, described.user.revision) == ("ada", 4)


def test_a_reply_that_is_not_the_layout_of_its_command_is_refused() -> None:
    cases: list[tuple[str, Callable[[bytes], object]]] = [
        ("ring admin reply refused: show_users without user_drop_seq", decode_user_list),
        ("ring admin reply refused: a user change reply with a list", decode_user_result),
        (
            "ring admin reply refused: a membership reply with a negative epoch",
            decode_membership_reply,
        ),
        (
            "ring admin reply refused: a membership reply with extra members",
            decode_membership_reply,
        ),
        ("ring admin reply refused: an unknown seeding state", decode_seeding_page),
        (
            "ring admin reply refused: a next version that is not above the cluster version",
            decode_upgrade_reply,
        ),
    ]
    for name, decode in cases:
        with pytest.raises(errors.ProtocolError):
            decode(reply_bytes(name))
