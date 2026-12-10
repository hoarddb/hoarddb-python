# SPDX-License-Identifier: Apache-2.0
"""The admin methods of the ring client: one function per Go method of clients/go/ring/admin.go and
users.go, each encoding its command, sending it under the call's one request id (``RingClient``
holds the send loop, its retry table and its folding) and reading the reply against the wire's
tables. ``RingClient`` has one thin method per function here.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Final

from hoarddb import errors
from hoarddb._deadline import Deadline
from hoarddb.ring._admin import (
    RingAlterChange,
    RingBucketPage,
    RingDatabaseAlter,
    RingDatabaseDescription,
    RingDatabaseInfo,
    RingDatabasePage,
    RingDatabaseSync,
    RingFieldDecl,
    RingMembershipResult,
    RingNodeDescription,
    RingPageRequest,
    RingSeedingAction,
    RingSeedingPage,
    RingSeedingQuery,
    RingUpgradeReport,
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
from hoarddb.ring._constants import WORDS
from hoarddb.ring._describe import RingBucketInfo, decode_describe_bucket
from hoarddb.ring._errors import refusal_of
from hoarddb.ring._outcome import UnknownOutcomeError, declared_unknown_outcome
from hoarddb.ring._repeat import admin_writes
from hoarddb.ring._users import (
    RingUserChange,
    RingUserCommand,
    RingUserDescription,
    RingUserGrant,
    RingUserList,
    RingUserResult,
    decode_user_description,
    decode_user_list,
    decode_user_result,
    derive_credential,
    encode_user_command,
)

if TYPE_CHECKING:
    from hoarddb.ring._client import CallOptions, RingClient

COMMAND: Final = WORDS["admin_command"]
# How long the server waits for each member's log to be confirmed (its 30 s bound), with a second
# of slack, added to a sync call's bound when the caller set none (Go's syncServerWait).
SYNC_SERVER_WAIT: Final = 31.0
_CREATES: Final = (COMMAND["AdminCreateDatabase"], COMMAND["AdminCreateBucket"])
_USER_COMMANDS: Final = tuple(
    COMMAND[name]
    for name in (
        "AdminCreateUser",
        "AdminAlterUser",
        "AdminDropUser",
        "AdminGrantRole",
        "AdminRevokeRole",
        "AdminShowUsers",
        "AdminDescribeUser",
    )
)
_NO_REQUEST_ID_ADVICE: Final = (
    "Read the cluster's state back before running it again: most admin commands take no request "
    "id to retry under"
)


def is_create(command: str) -> bool:
    """Whether one RING_ADMIN command is a create: the two commands whose every attempt keeps a
    write_outcome word."""
    return command in _CREATES


def is_user_command(command: str) -> bool:
    """Whether one RING_ADMIN command is a user command, whose request id the caller may pass."""
    return command in _USER_COMMANDS


def log_failed_refusal(error: object) -> bool:
    """Whether ``error`` is the server's UNAVAILABLE that says a member's log failed an fsync and
    refuses writes until it restarts: it does not clear by itself, so sending again only waits for
    the deadline."""
    refusal = refusal_of(error)
    return (
        refusal is not None
        and refusal.code == "UNAVAILABLE"
        and "refuses every write until" in refusal.message
    )


def not_applied_refusal(error: object) -> bool:
    """Whether ``error`` is the server's UNAVAILABLE that says nothing was written, as the create
    loop leaves it only when every attempt of the create said so."""
    if declared_unknown_outcome(error):
        return False
    refusal = refusal_of(error)
    return (
        refusal is not None
        and refusal.code == "UNAVAILABLE"
        and refusal.write_outcome == "not_applied"
    )


def without_request_id_advice(
    error: BaseException, command: str, request_id: bytes
) -> BaseException:
    """``error`` with the advice of a lost answer rewritten for an admin command that takes no
    request id of its own: the connection's text says to retry under the same id, which only a user
    command and a keyed write can."""
    if not isinstance(error, errors.RequestTimeoutError) or error.write_outcome != "unknown":
        return error
    return errors.RequestTimeoutError(
        f"no answer to {command} (request id {request_id.hex()}) before the deadline, so the "
        f"server may or may not have applied it. {_NO_REQUEST_ID_ADVICE}",
        operation=error.operation,
        target=error.target,
        request_id=error.request_id,
        write_outcome="unknown",
    )


def unknown_admin_on_unavailable(
    error: BaseException, command: str, request_id: bytes
) -> BaseException:
    """``error`` declared unknown when it is the server's answered UNAVAILABLE of an admin command
    that changes the cluster's state, and ``error`` itself otherwise: on the ring that answer does
    not say whether the change was applied."""
    refusal = refusal_of(error)
    if declared_unknown_outcome(error) or refusal is None or refusal.code != "UNAVAILABLE":
        return error
    return UnknownOutcomeError(error, request_id, advice=_NO_REQUEST_ID_ADVICE)


def admin_failure(
    error: BaseException, command: str, request_id: bytes, *, confirms_logs: bool
) -> BaseException:
    """The failure an admin call hands back, folded the way Go's adminWithID folds it: a lost
    answer's advice names the state to read back, and an answered UNAVAILABLE that ended a change is
    declared unknown unless the command makes the members confirm their logs (whose UNAVAILABLE says
    the sync did not finish) or it is a create that said nothing was written on every send."""
    failure = error
    if not is_user_command(command):
        failure = without_request_id_advice(failure, command, request_id)
    if (
        not confirms_logs
        and not (is_create(command) and not_applied_refusal(failure))
        and admin_writes(command)
    ):
        failure = unknown_admin_on_unavailable(failure, command, request_id)
    return failure


def deadline_of(
    client: RingClient, call: CallOptions | None, *, confirms_logs: bool = False
) -> Deadline:
    """The one deadline of the call. A sync with no caller timeout waits the server's 30 s per
    member on top of the request timeout, because the server's own bound must not be hidden by the
    client's (Go's adminWithID)."""
    if confirms_logs and (call is None or call.timeout is None):
        return Deadline(client.request_timeout + SYNC_SERVER_WAIT)
    return client.deadline_of(call)


# ---- databases ----------------------------------------------------------------------------------


async def create_database(
    client: RingClient,
    name: str,
    *,
    rf: int | None = None,
    storage: str = "",
    durability: str = "",
    if_not_exists: bool = False,
    call: CallOptions | None = None,
) -> RingDatabaseInfo | None:
    """Creates database ``name`` with the storage word ``disk`` or ``memory`` ("" means disk) and
    replication factor ``rf`` (0 or None leaves it to the server, which means 1). A database that
    exists is a CONFLICT refusal, or None with ``if_not_exists``. ``durability="buffered"`` answers
    a write before its log entry is fsynced. The returned storage is the word the server answers,
    which is the one the database keeps."""
    body = encode_create_database(name, rf, storage, durability)
    try:
        payload = await client.admin_send(
            COMMAND["AdminCreateDatabase"],
            body,
            client.request_id_of(call),
            deadline_of(client, call),
        )
    except Exception as failure:
        refusal = refusal_of(failure)
        if if_not_exists and refusal is not None and refusal.code == "CONFLICT":
            return None
        raise
    return decode_database_reply(payload)


async def create_database_with_storage(
    client: RingClient, name: str, rf: int, storage: str, call: CallOptions | None = None
) -> RingDatabaseInfo | None:
    """create_database with the storage word the server keeps: ``disk`` or ``memory`` ("" means
    disk)."""
    return await create_database(client, name, rf=rf, storage=storage, call=call)


async def create_database_buffered(
    client: RingClient, name: str, rf: int, storage: str, call: CallOptions | None = None
) -> RingDatabaseInfo | None:
    """Creates a buffered database: it keeps one copy and answers a write before its log entry is
    fsynced, so a power cut can lose the last moments of writes. sync_database makes everything
    acknowledged so far durable and alter_database_durable turns the mode off. The server refuses a
    buffered database with rf above 1."""
    return await create_database(
        client, name, rf=rf, storage=storage, durability="buffered", call=call
    )


async def sync_database(
    client: RingClient, database: str, call: CallOptions | None = None
) -> RingDatabaseSync:
    """Makes every write acknowledged to ``database`` so far durable on every member, and answers
    how many members confirmed. A member that is silent or behind is asked again until the call's
    deadline; a member whose log failed an fsync refuses until it restarts, and its refusal comes
    back at once. A call with no timeout waits the server's 30 s per member on top of the request
    timeout."""
    payload = await client.admin_send(
        COMMAND["AdminSyncDatabase"],
        encode_sync_database(database),
        client.request_id_of(call),
        deadline_of(client, call, confirms_logs=True),
        confirms_logs=True,
    )
    return decode_sync_database_reply(payload)


async def alter_database_durable(
    client: RingClient, database: str, call: CallOptions | None = None
) -> RingDatabaseSync:
    """Makes a buffered database durable. The server syncs every member's log before it answers,
    even when the database is already durable; an UNAVAILABLE refusal means the sync did not
    finish, and the call is safe to run again. It is sent once and never resent."""
    payload = await client.admin_send(
        COMMAND["AdminAlterDatabase"],
        encode_alter_database(database, None, "durable"),
        client.request_id_of(call),
        deadline_of(client, call, confirms_logs=True),
        confirms_logs=True,
    )
    alter = decode_alter_database_reply(payload)
    return RingDatabaseSync(id=alter.id, synced_nodes=alter.synced_nodes)


async def alter_database(
    client: RingClient, database: str, rf: int, call: CallOptions | None = None
) -> RingDatabaseAlter:
    """Raises ``database``'s replication factor to ``rf``. The server owns every rule (a factor is
    only raised, it needs enough ranked members, the session needs the cluster-manager role) and
    names the one a request breaks. Sent once and never resent: a retry after a lost reply is a new
    proposal the caller chooses to make."""
    payload = await client.admin_send(
        COMMAND["AdminAlterDatabase"],
        encode_alter_database(database, rf),
        client.request_id_of(call),
        deadline_of(client, call),
    )
    return decode_alter_database_reply(payload)


async def describe_database(
    client: RingClient,
    database: str,
    page: RingPageRequest | None = None,
    call: CallOptions | None = None,
) -> RingDatabaseDescription:
    """Reads a database's id and replication factor and one page of its buckets, paged as
    show_buckets is. A database that does not exist and one the session has no role on are the same
    PERMISSION_DENIED refusal."""
    payload = await client.admin_send(
        COMMAND["AdminDescribeDatabase"],
        encode_describe_database(database, page),
        client.request_id_of(call),
        deadline_of(client, call),
    )
    return decode_database_description(payload)


async def show_databases(
    client: RingClient, page: RingPageRequest | None = None, call: CallOptions | None = None
) -> RingDatabasePage:
    """Lists one page of the databases this session may see, by name. A session with no role on any
    database gets an empty page and no error. Keep asking with the returned cursor while ``more``
    is true."""
    payload = await client.admin_send(
        COMMAND["AdminShowDatabases"],
        encode_show_databases(page),
        client.request_id_of(call),
        deadline_of(client, call),
    )
    return decode_database_page(payload)


# ---- buckets ------------------------------------------------------------------------------------


async def create_bucket(
    client: RingClient,
    database: str,
    name: str,
    fields: Sequence[RingFieldDecl],
    expire_field: str = "",
    call: CallOptions | None = None,
) -> RingBucketInfo:
    """Declares bucket ``name`` in ``database`` with ``fields`` and keeps its header so the first
    call on it needs no describe. Repeating a create with the same fields returns the existing
    bucket; the same name with other fields is a BUCKET_EXISTS refusal. ``expire_field`` names the
    datetime field documents expire at ("" for none), and a field's ``expire_path`` makes a
    fifoStore or lifoStore expire its elements at that path."""
    payload = await client.admin_send(
        COMMAND["AdminCreateBucket"],
        encode_create_bucket(database, name, fields, expire_field),
        client.request_id_of(call),
        deadline_of(client, call),
    )
    info = decode_describe_bucket(payload, database, name, COMMAND["AdminCreateBucket"])
    client.keep_header(info)
    return info


async def create_bucket_expiring(
    client: RingClient,
    database: str,
    name: str,
    expire_field: str,
    fields: Sequence[RingFieldDecl],
    call: CallOptions | None = None,
) -> RingBucketInfo:
    """create_bucket for a bucket that expires: ``expire_field`` names the datetime field its
    documents expire at, and a field's ``expire_path`` makes a fifoStore or lifoStore expire its
    elements at that path."""
    return await create_bucket(client, database, name, fields, expire_field, call)


async def alter_bucket(
    client: RingClient,
    database: str,
    name: str,
    change: RingAlterChange,
    call: CallOptions | None = None,
) -> RingBucketInfo:
    """Adds and drops fields of bucket ``name`` in ``database`` and returns the declaration in force
    afterwards, which it also keeps as the bucket's header. Adding a field rewrites no document; a
    dropped field's values are deleted in the background and read as unset at once. A field's type
    never changes (INVALID_ARGUMENT). Sent once."""
    payload = await client.admin_send(
        COMMAND["AdminAlterBucket"],
        encode_alter_bucket(database, name, change),
        client.request_id_of(call),
        deadline_of(client, call),
    )
    info = decode_describe_bucket(payload, database, name, COMMAND["AdminAlterBucket"])
    client.keep_header(info)
    return info


async def drop_bucket(
    client: RingClient,
    database: str,
    name: str,
    confirm: str,
    expect: int | None = None,
    call: CallOptions | None = None,
) -> None:
    """Drops bucket ``name`` of ``database`` and its documents, and forgets the bucket's header. It
    returns as soon as the bucket is dropping: its documents are deleted in the background, and the
    name is free to create again when that is done. ``confirm`` is the name again, typed by the
    caller: a confirm that is empty or is not the name byte for byte is refused before anything is
    sent. ``expect`` is the bucket id the caller holds: if the name now carries another id, nothing
    is dropped and the call is refused."""
    await client.admin_send(
        COMMAND["AdminDropBucket"],
        encode_drop_bucket(database, name, confirm, expect),
        client.request_id_of(call),
        deadline_of(client, call),
    )
    client.forget_header(database, name)


async def drop_bucket_expecting(
    client: RingClient,
    database: str,
    name: str,
    confirm: str,
    expect: int,
    call: CallOptions | None = None,
) -> None:
    """drop_bucket for a caller that holds the id of the bucket it means, from a describe or a
    create: if the name now carries another id, because the bucket was dropped and created again,
    nothing is dropped and the call is refused."""
    await drop_bucket(client, database, name, confirm, expect, call)


async def show_buckets(
    client: RingClient,
    database: str,
    page: RingPageRequest | None = None,
    call: CallOptions | None = None,
) -> RingBucketPage:
    """Lists one page of the buckets of ``database`` in name-slot order. A page can hold fewer
    buckets than the limit; keep asking with the returned cursor while ``more`` is true."""
    payload = await client.admin_send(
        COMMAND["AdminShowBuckets"],
        encode_show_buckets(database, page),
        client.request_id_of(call),
        deadline_of(client, call),
    )
    return decode_bucket_page(payload)


# ---- the node, seeding and the cluster ----------------------------------------------------------


async def describe_node(client: RingClient, call: CallOptions | None = None) -> RingNodeDescription:
    """Reads the facts of the node this connection is on: id, build, uptime, its state in the
    cluster, the cluster's size, epoch and leader, the default replication factor, whether it is
    serving, its catch-up state and, when the server can read it, the machine. Any authenticated
    session may ask."""
    payload = await client.admin_send(
        COMMAND["AdminDescribeNode"],
        encode_describe_node(),
        client.request_id_of(call),
        deadline_of(client, call),
    )
    return decode_node_reply(payload)


async def seeding_status(
    client: RingClient, query: RingSeedingQuery | None = None, call: CallOptions | None = None
) -> RingSeedingPage:
    """Reads the slot pulls of the node this connection is on: the ones placed, seeding, stalled and
    retired, ordered by database then slot. It needs the cluster-manager role."""
    payload = await client.admin_send(
        COMMAND["AdminSeedingStatus"],
        encode_seeding_status(query),
        client.request_id_of(call),
        deadline_of(client, call),
    )
    return decode_seeding_page(payload)


async def seeding_retry(
    client: RingClient, database: str, slot: int, call: CallOptions | None = None
) -> RingSeedingAction:
    """Restarts the pull of one slot of a database on the node this connection is on, from a fresh
    cut. A slot with no seeding record is a SEED_NOT_HELD refusal that names the fix."""
    payload = await client.admin_send(
        COMMAND["AdminSeedingRetry"],
        encode_seeding_action(COMMAND["AdminSeedingRetry"], database, slot),
        client.request_id_of(call),
        deadline_of(client, call),
    )
    return decode_seeding_action_reply(payload)


async def seeding_forget(
    client: RingClient,
    database: str,
    slot: int,
    anyway: bool = False,
    call: CallOptions | None = None,
) -> RingSeedingAction:
    """Removes the retired record of one slot and keeps its range, so the slot seeds from scratch
    the next time it is in the node's copy set. A record that is not retired is a SEED_HELD refusal
    and nothing changes; no record is SEED_NOT_HELD. ``anyway`` goes ahead when no other member has
    confirmed a copy."""
    payload = await client.admin_send(
        COMMAND["AdminSeedingForget"],
        encode_seeding_action(COMMAND["AdminSeedingForget"], database, slot, anyway),
        client.request_id_of(call),
        deadline_of(client, call),
    )
    return decode_seeding_action_reply(payload)


async def _membership(
    client: RingClient, command: str, body: bytes, call: CallOptions | None
) -> RingMembershipResult:
    payload = await client.admin_send(
        command, body, client.request_id_of(call), deadline_of(client, call)
    )
    return decode_membership_reply(payload)


async def join(
    client: RingClient,
    node_id: str,
    addr: str,
    *,
    witness: bool = False,
    call: CallOptions | None = None,
) -> RingMembershipResult:
    """Registers the running node ``node_id`` at the internode address ``addr`` as a member of the
    cluster this connection is on. ``witness`` asks for a witness and must agree with the node's own
    configuration, which is the truth. A join of a known id at the same address answers the same
    result again. A server that wants a key id refuses this and names join_with_key."""
    return await join_with_key(client, node_id, addr, "", witness=witness, call=call)


async def join_with_key(
    client: RingClient,
    node_id: str,
    addr: str,
    key_id: str,
    *,
    witness: bool = False,
    call: CallOptions | None = None,
) -> RingMembershipResult:
    """join holding the join to the node key id the operator gives (``status`` shows it as "Key
    id"): the leader refuses a join whose key id is not the one the node at ``addr`` presents. An
    empty key id sends no key_id member, which is all a v1.1 server accepts."""
    return await _membership(
        client,
        COMMAND["AdminJoin"],
        encode_membership(
            COMMAND["AdminJoin"], node_id, data_addr=addr, witness=witness, key_id=key_id
        ),
        call,
    )


async def promote(
    client: RingClient, node_id: str, call: CallOptions | None = None
) -> RingMembershipResult:
    """Makes member ``node_id`` a voter, if the cluster has a free voter slot. A member that already
    votes is answered with the facts and nothing changes."""
    return await _membership(
        client, COMMAND["AdminPromote"], encode_membership(COMMAND["AdminPromote"], node_id), call
    )


async def leave(
    client: RingClient, node_id: str, call: CallOptions | None = None
) -> RingMembershipResult:
    """Starts the orderly departure of member ``node_id`` from the cluster this connection is on.
    The result is the position the start committed at, not the end of the departure."""
    return await _membership(
        client, COMMAND["AdminLeave"], encode_membership(COMMAND["AdminLeave"], node_id), call
    )


async def remove_node(
    client: RingClient,
    node_id: str,
    *,
    accept_loss: bool = False,
    call: CallOptions | None = None,
) -> RingMembershipResult:
    """Removes member ``node_id``, which must be down or dead; a member that is up leaves with
    ``leave``. With ``accept_loss`` the accept_loss member is sent: remove the member even though it
    held the only copy of some pairs, whose documents are then lost."""
    return await _membership(
        client,
        COMMAND["AdminRemoveNode"],
        encode_membership(COMMAND["AdminRemoveNode"], node_id, accept_loss=accept_loss),
        call,
    )


async def replace_node(
    client: RingClient, node_id: str, addr: str, call: CallOptions | None = None
) -> RingMembershipResult:
    """Puts the machine at the internode address ``addr`` in the place of member ``node_id``, which
    must be down or dead. A server that wants a key id refuses this and names
    replace_node_with_key."""
    return await replace_node_with_key(client, node_id, addr, "", call=call)


async def replace_node_with_key(
    client: RingClient,
    node_id: str,
    addr: str,
    key_id: str,
    *,
    accept_loss: bool = False,
    call: CallOptions | None = None,
) -> RingMembershipResult:
    """replace_node with the new node's key id (empty sends no key_id member) and, when
    ``accept_loss`` is set, the accept_loss member: replace a member that held the only copy of some
    pairs, whose documents are then lost."""
    return await _membership(
        client,
        COMMAND["AdminReplaceNode"],
        encode_membership(
            COMMAND["AdminReplaceNode"],
            node_id,
            data_addr=addr,
            accept_loss=accept_loss,
            key_id=key_id,
        ),
        call,
    )


async def upgrade_status(client: RingClient, call: CallOptions | None = None) -> RingUpgradeReport:
    """Asks the node this connection is on what every member of the cluster can run. It needs the
    cluster-manager role and changes nothing, so it is sent again on a refusal that passes by
    itself."""
    payload = await client.admin_send(
        COMMAND["AdminUpgradeStatus"],
        encode_upgrade_status(),
        client.request_id_of(call),
        deadline_of(client, call),
    )
    return decode_upgrade_reply(payload)


async def finalize(
    client: RingClient, to: int, call: CallOptions | None = None
) -> RingMembershipResult:
    """Moves the cluster version to ``to``, once every member can run it. It cannot be undone and
    needs the root role. Sent once and never repeated: a lost reply surfaces as an unknown outcome,
    and running the same finalize again is safe (a finalize that did commit is answered "the
    cluster already runs version <to>")."""
    return await _membership(client, COMMAND["AdminFinalize"], encode_finalize(to), call)


# ---- users --------------------------------------------------------------------------------------


async def _user_change(
    client: RingClient, command: str, user: RingUserCommand, call: CallOptions | None
) -> RingUserResult:
    payload = await client.admin_send(
        command,
        encode_user_command(command, user),
        client.request_id_of(call),
        deadline_of(client, call),
    )
    return decode_user_result(payload, command)


async def create_user(
    client: RingClient,
    name: str,
    password: str,
    roles: Sequence[RingUserGrant],
    expect_drop_seq: int = 0,
    call: CallOptions | None = None,
) -> RingUserResult:
    """Creates account ``name`` with ``password`` and ``roles``. The password is derived into an
    Argon2id credential here and never sent. ``expect_drop_seq`` is the drop_seq of the last
    show_users or describe_user: the server refuses the create CONFLICT when a user was dropped
    since, so a retry under the same request id never brings back a dropped account."""
    credential = await derive_credential(password)
    return await _user_change(
        client,
        COMMAND["AdminCreateUser"],
        RingUserCommand(
            name=name,
            expect_drop_seq=expect_drop_seq,
            credential=credential,
            roles=tuple(roles),
        ),
        call,
    )


async def alter_user(
    client: RingClient, name: str, change: RingUserChange, call: CallOptions | None = None
) -> RingUserResult:
    """Changes account ``name`` as ``change`` says; a new password is derived here and never
    sent."""
    credential = None
    if change.password is not None:
        credential = await derive_credential(change.password)
    return await _user_change(
        client,
        COMMAND["AdminAlterUser"],
        RingUserCommand(
            name=name,
            expect_seq=change.expect_seq,
            credential=credential,
            enabled=change.enabled,
            roles=change.roles,
        ),
        call,
    )


async def drop_user(
    client: RingClient, name: str, expect_seq: int | None = None, call: CallOptions | None = None
) -> RingUserResult:
    """Removes account ``name``. ``expect_seq``, when given, is the revision the caller last read.
    An absent name is a NOT_FOUND refusal."""
    return await _user_change(
        client,
        COMMAND["AdminDropUser"],
        RingUserCommand(name=name, expect_seq=expect_seq),
        call,
    )


async def grant_role(
    client: RingClient,
    name: str,
    grant: RingUserGrant,
    expect_seq: int | None = None,
    call: CallOptions | None = None,
) -> RingUserResult:
    """Adds ``grant`` to account ``name``; a grant already held succeeds and changes nothing."""
    return await _user_change(
        client,
        COMMAND["AdminGrantRole"],
        RingUserCommand(name=name, expect_seq=expect_seq, grant=grant),
        call,
    )


async def revoke_role(
    client: RingClient,
    name: str,
    grant: RingUserGrant,
    expect_seq: int | None = None,
    call: CallOptions | None = None,
) -> RingUserResult:
    """Removes ``grant`` from account ``name``; a grant not held succeeds and changes nothing."""
    return await _user_change(
        client,
        COMMAND["AdminRevokeRole"],
        RingUserCommand(name=name, expect_seq=expect_seq, grant=grant),
        call,
    )


async def show_users(client: RingClient, call: CallOptions | None = None) -> RingUserList:
    """Lists every account with the store's revision and drop fence."""
    payload = await client.admin_send(
        COMMAND["AdminShowUsers"],
        encode_user_command(COMMAND["AdminShowUsers"], RingUserCommand()),
        client.request_id_of(call),
        deadline_of(client, call),
    )
    return decode_user_list(payload)


async def describe_user(
    client: RingClient, name: str, call: CallOptions | None = None
) -> RingUserDescription:
    """Returns account ``name`` and the store's drop fence; an absent name is a NOT_FOUND
    refusal."""
    payload = await client.admin_send(
        COMMAND["AdminDescribeUser"],
        encode_user_command(COMMAND["AdminDescribeUser"], RingUserCommand(name=name)),
        client.request_id_of(call),
        deadline_of(client, call),
    )
    return decode_user_description(payload)
