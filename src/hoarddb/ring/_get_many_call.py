# SPDX-License-Identifier: Apache-2.0
"""The get-many call: keys of any buckets and databases are split by owner through plan_frames,
cut into frames of at most 255 keys, and sent in parallel, at most 16 frames at once; the results
come back in the order of the keys. A key's refusal is that key's result; only a failure of a whole
frame fails the call. A frame whose member could not be reached, or whose connection ended after it
was sent, is planned again once with that member left out (a get-many is a read, so a second send
is safe), and a frame sent a second time with the same keys carries the request id of the first.
The Go driver's ring/getmany.go is the reference."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

from hoarddb import errors
from hoarddb._deadline import Deadline
from hoarddb.ring._canonical import check_field_names
from hoarddb.ring._constants import OPCODE, READ_CLASS
from hoarddb.ring._describe import RingBucketInfo
from hoarddb.ring._errors import refusal_of, ring_error_of, stale_header
from hoarddb.ring._get_many import (
    GetManyAnswer,
    GetManyError,
    GetManyFound,
    GetManyNotFound,
    RingGetManyRequest,
    decode_ring_get_many_reply,
    encode_ring_get_many,
)
from hoarddb.ring._keyed import RingRead
from hoarddb.ring._options import RingReadOptions
from hoarddb.ring._plan import PlanFrame, PlanKey, cut_frames, plan_frames
from hoarddb.ring._pool import MemberPool
from hoarddb.ring._primitives import Prologue, encode_string_id
from hoarddb.ring._refusal import refuse_request
from hoarddb.ring._route import (
    copies_of,
    ended_after_send,
    last_dial_error,
    member_ids,
    never_left,
    replication_factors,
)
from hoarddb.ring._slot import ring_slot
from hoarddb.ring._watch import stale_view

if TYPE_CHECKING:
    from hoarddb.ring._bucket import RingBucket
    from hoarddb.ring._client import CallOptions, RingClient

# How many frames one call has on the wire at once, so a call of a million ids queues its frames
# and does not open a million waiters.
FRAMES_IN_FLIGHT: Final = 16
_NOTHING_SENT: Final = ". Nothing was sent"


@dataclass(frozen=True, slots=True)
class GetManyKey:
    """One document of a get-many: its bucket, its id, and what to read of it. ``fields`` are the
    scalar fields to return besides _id_ (a get_fields); None reads the whole document. ``local``
    lets a ready copy on the answering node serve this key; the result then says
    ``served_from == "local"``. Keys sent as local are grouped by copy holder, so fewer frames
    cover them."""

    bucket: RingBucket
    id: str
    fields: Sequence[str] | None = None
    local: bool = False


@dataclass(frozen=True, slots=True)
class GetManyFailed:
    """The refusal of one key alone, or the reason the key could not be built or reached."""

    error: Exception


# What one key of a get-many came to: a document, no document (an answer, not an error), or the
# failure of that key alone.
GetManyResult = GetManyNotFound | GetManyFound | GetManyFailed


@dataclass(slots=True)
class _Read:
    """A key of the call with its encoded id; ``index`` is its place in the results."""

    index: int
    key: GetManyKey
    encoded: bytes


@dataclass(slots=True)
class _Frame:
    """One frame to send: the member it is for ("" is the dialled node), its pool, its keys."""

    member: str
    pool: MemberPool
    reads: list[_Read]


@dataclass(slots=True)
class _Call:
    """What every step of one call shares."""

    client: RingClient
    deadline: Deadline
    deadline_ms: int
    infos: dict[tuple[str, str], RingBucketInfo] = field(
        default_factory=dict[tuple[str, str], RingBucketInfo]
    )
    results: list[GetManyResult | None] = field(default_factory=list[GetManyResult | None])
    # The request id of each set of keys already sent, so a frame sent again with the same keys
    # keeps its id.
    ids: dict[tuple[int, ...], bytes] = field(default_factory=dict[tuple[int, ...], bytes])


def _bucket_key(bucket: RingBucket) -> tuple[str, str]:
    return (bucket.database, bucket.name)


async def get_many_call(
    client: RingClient, keys: Sequence[GetManyKey], call: CallOptions | None
) -> list[GetManyResult]:
    """Reads the documents of ``keys`` and returns one result per key in the order of ``keys``.
    See ``RingClient.get_many``."""
    context = _Call(
        client,
        client.deadline_of(call),
        call.write_deadline_ms if call is not None else 0,
        results=[None] * len(keys),
    )
    work: list[_Read] = []
    checked: Sequence[str] | None = None
    for index, key in enumerate(keys):
        if key.bucket.queued:
            raise refuse_request(
                f"a batch carries writes only, and this is a read of {key.bucket.where}. Make "
                "the read on a bucket that was not made with in_(batch)"
            )
        if key.bucket.client is not client:
            raise refuse_request(
                f"key {index} of the get-many names a bucket of another client. Make the bucket "
                "with the client that calls get_many"
            )
        try:
            encoded = encode_string_id(key.id)
        except errors.InvalidArgumentError as refusal:
            context.results[index] = GetManyFailed(refusal)
            continue
        # A call's ids usually share one list, which is judged once.
        if key.fields is not None and (checked is None or list(key.fields) != list(checked)):
            try:
                check_field_names("fields", list(key.fields))
            except errors.InvalidArgumentError as refusal:
                context.results[index] = GetManyFailed(
                    refuse_request(
                        f"key {index} of the get-many ({key.id!r} in {key.bucket.where}): "
                        f"{refusal.message.removesuffix(_NOTHING_SENT)}"
                    )
                )
                continue
            checked = key.fields
        work.append(_Read(index, key, encoded))
    await _learn_headers(context, work)
    live = [read for read in work if context.results[read.index] is None]
    await _send_many(context, live)
    await _resend_moved(context, live)
    return [
        result
        if result is not None
        else GetManyFailed(RuntimeError("the get-many left a key with no result"))
        for result in context.results
    ]


async def _learn_headers(call: _Call, work: Sequence[_Read]) -> None:
    """Learns the header of every distinct bucket of ``work``, from the cache or by one describe
    each. A bucket that cannot be described fails its own keys and no others."""
    failures: dict[tuple[str, str], Exception] = {}
    for read in work:
        name = _bucket_key(read.key.bucket)
        if name in call.infos:
            continue
        if name in failures:
            call.results[read.index] = GetManyFailed(failures[name])
            continue
        bucket = read.key.bucket
        try:
            held = call.client.cached_header(bucket.database, bucket.name)
            call.infos[name] = (
                held
                if held is not None
                else await call.client.describe_with(bucket.database, bucket.name, call.deadline)
            )
        except Exception as failure:
            failures[name] = failure
            call.results[read.index] = GetManyFailed(failure)


async def _plan_many(
    call: _Call, reads: Sequence[_Read], avoid: set[str]
) -> tuple[list[_Frame], list[_Read]]:
    """Groups ``reads`` by the member that should answer them, cut into frames of at most 255
    keys; the reads no node can carry come back apart."""
    client = call.client
    # A call under the split threshold asks for no view: it is one frame to the dialled node, as
    # before the driver routed.
    view = client.view
    if view is None and len(reads) >= client.get_many_split_min:
        view = await client.routing_view()
    if view is None:
        frames = [
            _Frame("", client.home_pool, [reads[position] for position in frame.keys])
            for frame in cut_frames([PlanFrame("", list(range(len(reads))))])
        ]
        return frames, []
    factors = replication_factors(view)
    keys = [
        PlanKey(
            index=position,
            local=read.key.local,
            copies=copies_of(
                view,
                factors.get(read.key.bucket.database),
                ring_slot(read.key.bucket.database, read.key.bucket.name, read.encoded),
            ),
        )
        for position, read in enumerate(reads)
    ]
    plan = plan_frames(
        keys,
        client.get_many_split_min,
        lambda member: member not in avoid and client.usable(view, member),
        member_ids(view),
    )
    frames = [
        _Frame(
            frame.member,
            client.home_pool if frame.member == "" else view.pools[frame.member],
            [reads[position] for position in frame.keys],
        )
        for frame in cut_frames(plan.frames)
    ]
    return frames, [reads[position] for position in plan.unreachable]


async def _send_many(call: _Call, reads: Sequence[_Read]) -> None:
    """Sends ``reads`` as frames per member and puts each answer in its place. A frame is planned
    again, once, when it never left (its member turned out unreachable, or left the cluster,
    between the plan and the send) or when its connection ended after it was sent: a get-many is a
    read and may be repeated, so its keys are sent once more with that member left out (never with
    no_resend, whose contract is that a frame goes out at most once). The first failure of a whole
    frame that was not planned again fails the call."""
    avoid: set[str] = set()
    again = await _send_planned(call, reads, avoid, True)
    if not again:
        return
    # request order, so the frames of 255 hold the earliest keys first
    again.sort(key=lambda read: read.index)
    await _send_planned(call, again, avoid, False)


async def _send_planned(
    call: _Call, reads: Sequence[_Read], avoid: set[str], replan: bool
) -> list[_Read]:
    client = call.client
    frames, unreachable = await _plan_many(call, reads, avoid)
    for read in unreachable:
        reason = last_dial_error(client.home_pool)
        call.results[read.index] = GetManyFailed(
            errors.ConnectionFailedError(
                f"no node of the cluster could be reached for {read.key.id!r} in "
                f"{read.key.bucket.where}{'' if reason is None else f': {reason}'}. Check that "
                "the servers are running and that this host can reach the addresses they publish",
                operation="get-many",
                target=client.home_pool.address,
            )
        )
    again: list[_Read] = []
    failure: list[Exception] = []
    queue = iter(frames)

    async def worker() -> None:
        for frame in queue:
            if failure:
                return
            try:
                answers = await _send_frame(call, frame)
            except Exception as error:
                lost = ended_after_send(error) and not client.no_resend
                never = never_left(error)
                caller_alive = not call.deadline.expired()
                if replan and caller_alive and (frame.pool.status != "reachable" or lost or never):
                    again.extend(frame.reads)
                    if lost or never:
                        avoid.add(frame.member)
                    continue
                failure.append(error)
                return
            stale = False
            for position, answer in enumerate(answers):
                read = frame.reads[position]
                result = _result_of(answer, read)
                call.results[read.index] = result
                stale = stale or (isinstance(result, GetManyFailed) and stale_view(result.error))
            # The view this frame was routed with is old; the poll would notice only in minutes.
            if stale:
                client.wake_refresh()

    await asyncio.gather(*(worker() for _ in range(min(FRAMES_IN_FLIGHT, len(frames)))))
    if failure:
        raise failure[0]
    return again


def _id_of(call: _Call, frame: _Frame) -> bytes:
    """The id a frame of these keys is sent under: the id of the first send of the same keys, else
    a new one."""
    name = tuple(read.index for read in frame.reads)
    held = call.ids.get(name)
    if held is None:
        held = call.client.next_request_id()
        call.ids[name] = held
    return held


async def _send_frame(call: _Call, frame: _Frame) -> list[GetManyAnswer]:
    """Sends one frame of at most 255 keys on its member's pool and decodes its answers."""
    reads: list[RingRead] = []
    for read in frame.reads:
        info = call.infos[_bucket_key(read.key.bucket)]
        fields = read.key.fields
        reads.append(
            RingRead(
                info.id,
                info.decl_version,
                info.schema_version_seen,
                read.encoded,
                klass=READ_CLASS["RingClassGet" if fields is None else "RingClassGetFields"],
                field_names=None if fields is None else list(fields),
                options=RingReadOptions(local=True) if read.key.local else None,
            )
        )
    body = encode_ring_get_many(RingGetManyRequest(Prologue(0, 0, call.deadline_ms), reads))
    try:
        payload = await call.client.call_at(
            frame.pool,
            OPCODE["OpRingGetMany"],
            body,
            _id_of(call, frame),
            "get-many",
            call.deadline,
        )
    except Exception as error:
        if stale_view(error):
            call.client.wake_refresh()
        raise
    return decode_ring_get_many_reply(payload, len(reads))


def _result_of(answer: GetManyAnswer, read: _Read) -> GetManyResult:
    """The result of one key from its answer."""
    if isinstance(answer, GetManyError):
        return GetManyFailed(
            ring_error_of(
                message=answer.error.message,
                ring_code=answer.error.code,
                operation="get-many",
                target=read.key.bucket.where,
                detail=answer.error.detail,
            )
        )
    return answer


async def _resend_moved(call: _Call, reads: Sequence[_Read]) -> None:
    """Describes again, once, each bucket that answered a key with a refusal a fresh header can fix
    (the schema moved, or the bucket id is unknown and the header really changed), as a lone get
    does, and sends only those keys once more. A key still refused keeps its refusal. With
    no_resend nothing is described or sent: the keys keep their refusals and the headers of their
    buckets are forgotten."""
    moved: dict[tuple[str, str], list[tuple[_Read, str]]] = {}
    for read in reads:
        result = call.results[read.index]
        refusal = refusal_of(result.error) if isinstance(result, GetManyFailed) else None
        if refusal is None or not stale_header(refusal):
            continue
        if call.client.no_resend:
            # the next call describes the bucket again
            call.client.forget_header(read.key.bucket.database, read.key.bucket.name)
            continue
        moved.setdefault(_bucket_key(read.key.bucket), []).append((read, refusal.code))
    again: list[_Read] = []
    for name, keys in moved.items():
        bucket = keys[0][0].key.bucket
        try:
            fresh = await call.client.describe_with(bucket.database, bucket.name, call.deadline)
        except Exception as failure:
            for read, _ in keys:
                call.results[read.index] = GetManyFailed(failure)
            continue
        old = call.infos[name]
        changed = (
            fresh.id != old.id
            or fresh.decl_version != old.decl_version
            or fresh.schema_version_seen != old.schema_version_seen
        )
        call.infos[name] = fresh
        again.extend(read for read, code in keys if code == "SCHEMA_NOT_CURRENT" or changed)
    if not again:
        return
    again.sort(key=lambda read: read.index)
    await _send_many(call, again)
