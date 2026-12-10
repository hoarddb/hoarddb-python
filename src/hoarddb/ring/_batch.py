# SPDX-License-Identifier: Apache-2.0
"""A batch: write operations on any buckets, queued on handles made with ``bucket.in_(batch)`` and
sent in one call. A frame carries at most 255 operations, so a larger batch is cut into frames of
that many and sent together; with a view of the cluster each owner gets the operations of its own
slots, in the order they were queued. Each frame has a request id of its own, kept for every retry,
because the server de-duplicates by (request id, place in the frame). A batch is not a transaction
and not ordered across documents: each operation is applied or refused on its own. The Go driver's
Batch (clients/go/ring/batch.go) is the reference, rule for rule. No per-bucket cost: a batch
holds the queued requests it was given and nothing per bucket."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Final, cast

from hoarddb import errors
from hoarddb._deadline import Deadline
from hoarddb.ring._bucket import RingBucket
from hoarddb.ring._connection import not_sent
from hoarddb.ring._constants import CODES, OPCODE
from hoarddb.ring._describe import RingBucketInfo
from hoarddb.ring._docs import RingWriteResult
from hoarddb.ring._document_requests import write_result_of
from hoarddb.ring._error_frame import RingWriteOutcome
from hoarddb.ring._errors import (
    RingError,
    refusal_of,
    ring_error_of,
    stale_header,
    with_write_outcome,
)
from hoarddb.ring._keyed import BatchRequest, RingKeyedRequest, RingWrite, encode_ring_batch
from hoarddb.ring._outcome import (
    OutcomeTrail,
    UnknownOutcomeError,
    declared_unknown_outcome,
)
from hoarddb.ring._plan import PlanKey, plan_frames
from hoarddb.ring._pool import MemberPool
from hoarddb.ring._primitives import Prologue
from hoarddb.ring._refusal import refuse_request
from hoarddb.ring._reply import (
    RingAnswerError,
    RingReply,
    decode_ring_answers,
    decode_ring_reply,
)
from hoarddb.ring._route import copies_of, member_ids, replication_factors
from hoarddb.ring._slot import ring_slot
from hoarddb.ring._watch import stale_view

if TYPE_CHECKING:
    from hoarddb.ring._client import CallOptions, RingClient
    from hoarddb.ring._view import RingView

_FIELD_TYPE: Final = next(entry["value"] for entry in CODES if entry["name"] == "FIELD_TYPE")
# The most operations one RING_BATCH frame carries: each is numbered in one byte.
BATCH_FRAME_OPS: Final = 255
# How many frames of one send are on the wire at once.
FRAMES_IN_FLIGHT: Final = 16
LEASE_BYTES: Final = 16
BATCH_OPCODE: Final = OPCODE["OpRingBatch"]
NO_PROLOGUE: Final = Prologue(epoch=0, state_seq=0, deadline_ms=0)

# The failure of a frame the server answered with some operations refused: it is not a failure of
# the frame and is never returned.
_PARTIAL_FRAME: Final = RuntimeError("a frame was answered with refused operations")


@dataclass(frozen=True, slots=True)
class RingBatchAnswer:
    """What one operation of a batch came to: its answer, or the refusal of that operation
    alone."""

    # The server's refusal of this operation. None when it was answered.
    error: BaseException | None = None
    # What the owner said about the write; the zero result when the operation was refused.
    write: RingWriteResult = field(default_factory=RingWriteResult)
    # What a pop, a take or a claim removed or leased.
    elements: list[bytes] = field(default_factory=list[bytes])
    # Whether a pop or a take found an element, or a release or an extend found its lease live.
    found: bool = False
    # The lease id a claim returned; all zeros when there was nothing to lease.
    lease: bytes = bytes(LEASE_BYTES)


@dataclass(frozen=True, slots=True)
class RingBatchResult:
    """The answer to a batch: one entry per operation, in the order they were queued."""

    # ``ok`` when every operation was answered, ``partial`` when any was refused.
    outcome: str
    answers: list[RingBatchAnswer]


class RingBatchFailed(errors.HoardDBError):
    """The failure of one or more frames of a batch that was sent as several frames. Every answer
    the send has is in ``result``; the operations of a failed frame carry that failure in
    ``error``. Match the failure with ``write_outcome_of``: a failed frame may have been
    applied."""

    default_code = "UNAVAILABLE"

    def __init__(self, failures: Sequence[BaseException], frames: int, result: RingBatchResult):
        text = (
            f"{len(failures)} of the {frames} frames of the batch failed, and their operations "
            "carry the failure in error. Nothing was sent again"
        )
        cause = failures[0] if failures else None
        code = cause.code if isinstance(cause, errors.HoardDBError) else "UNAVAILABLE"
        super().__init__(
            text,
            code=code,
            operation="batch",
            target="batch",
            write_outcome="unknown"
            if any(isinstance(failure, UnknownOutcomeError) for failure in failures)
            else None,
        )
        self.result = result
        self.failures = tuple(failures)


@dataclass(slots=True)
class _Queued:
    """One queued write and the bucket it was built against."""

    bucket: RingBucket
    build: Callable[[RingBucketInfo], RingKeyedRequest]
    # The document the operation writes, or "" when it writes no one document.
    doc: str


@dataclass(slots=True)
class _Frame:
    """One RING_BATCH frame of a send: the operations (their places in the batch, in queue order)
    one node carries and the id it goes out under."""

    pool: MemberPool
    ops: list[int]
    id: bytes = b""


class RingBatch:
    """The write operations of any buckets, queued and sent in one call. Build the handles with
    ``bucket.in_(batch)``, queue the writes on them, then call ``send``. A batch keeps every queued
    operation in memory until it is dropped, so memory is the bound on its size."""

    def __init__(self, client: RingClient) -> None:
        self._client = client
        self._ops: list[_Queued] = []
        # The request id of a single-frame send, drawn on the first send and kept for every retry.
        self._id: bytes | None = None
        # Whether the caller pinned the id, so a batch that would split is refused.
        self._pinned = False
        # The plan of the last send: which node carries which operations, under which request id.
        self._frames: list[_Frame] | None = None
        self._planned = 0

    def len(self) -> int:
        """How many operations are queued."""
        return len(self._ops)

    async def queue(
        self,
        bucket: RingBucket,
        call: CallOptions | None,
        build: Callable[[RingBucketInfo], RingKeyedRequest],
    ) -> RingReply:
        """Queues the operation ``build`` makes, after the checks a lone request meets, and
        answers the zero reply: the real answer comes with ``send``. A read, and an operation that
        names a request id or a write deadline, are refused here, because both belong to the whole
        batch. Internal: the keyed path of a bucket made with ``in_`` calls this."""
        if call is not None and (call.request_id is not None or (call.write_deadline_ms or 0) != 0):
            raise refuse_request(
                "a queued operation takes no request_id or write_deadline_ms: they belong to the "
                "whole batch. Pass them to batch.send"
            )
        deadline = self._client.deadline_of(call)
        request = await self._build_one(bucket, build, deadline, False)
        if request.read is not None:
            raise refuse_request(
                f"a batch carries writes only, and this is a read of {bucket.where}. Make the "
                "read on a bucket that was not made with in_(batch)"
            )
        write = request.write
        encoded = b"" if write is None else write.encoded_id
        doc = "" if not encoded else f"{bucket.database}\x00{bucket.name}\x00{encoded.hex()}"
        self._ops.append(_Queued(bucket, build, doc))
        return RingReply()

    async def send(self, call: CallOptions | None = None) -> RingBatchResult:
        """Sends the queued operations and answers each, in the order they were queued.

        With a view of the cluster one frame goes to each node that owns some of the operations, so
        no node forwards the others' operations; each frame has a request id of its own, kept for
        every retry. A node's operations over 255 are cut, in queue order, into frames of at most
        255. Operations on one document keep their order: a frame that holds a document an earlier
        frame holds is sent after that one is answered, and frames that share no document go out
        together. A ``request_id`` names one frame, so a batch that needs more than one is refused
        before anything is sent.

        Operations queued after a send join its plan and never replace it: every frame keeps its id
        and its operations at their places, so a send again after a lost answer is still
        de-duplicated by the server.

        A refusal of one operation is that operation's answer. A frame the node refuses whole
        fails that frame's operations, and so does a frame that was not sent because an earlier
        frame holding one of its documents failed; when the batch is several frames, ``send``
        raises a ``RingBatchFailed`` whose ``result`` carries every answer, and the operations of a
        failed frame carry the failure in ``error``. A frame whose answers say the bucket's schema
        moved is learned again and sent once more under its id. A frame refused whole with
        UNAVAILABLE not_applied is sent again with the backoff of a lone write, until the call's
        deadline: nothing in it was written, and an operation that applied on an earlier send
        answers deduped. ``no_resend`` turns both resends off."""
        deadline = self._client.deadline_of(call)
        write_deadline_ms = call.write_deadline_ms if call is not None else 0
        prebuilt = await self._plan(call, deadline)
        frames = cast("list[_Frame]", self._frames)
        if len(frames) == 1:
            return await self._send_lone(deadline, write_deadline_ms, prebuilt)
        return await self._send_split(deadline, write_deadline_ms, prebuilt)

    async def _build_one(
        self,
        bucket: RingBucket,
        build: Callable[[RingBucketInfo], RingKeyedRequest],
        deadline: Deadline,
        refresh: bool,
    ) -> RingKeyedRequest:
        """One operation, built under its bucket's header; a field the cached header does not
        declare relearns the header once."""
        if refresh:
            info = await self._client.describe_with(bucket.database, bucket.name, deadline)
        else:
            held = self._client.cached_header(bucket.database, bucket.name)
            info = (
                held
                if held is not None
                else await self._client.describe_with(bucket.database, bucket.name, deadline)
            )
        try:
            return build(info)
        except Exception as error:
            from hoarddb.ring._undeclared import UndeclaredFieldError

            if not isinstance(error, UndeclaredFieldError):
                raise
            # Still undeclared after the header was refreshed: the name is wrong, not stale.
            if refresh:
                raise ring_error_of(
                    message=str(error),
                    ring_code=_FIELD_TYPE,
                    operation="batch",
                    target=bucket.where,
                ) from None
            return await self._build_one(bucket, build, deadline, True)

    async def _plan(self, call: CallOptions | None, deadline: Deadline) -> list[RingWrite] | None:
        """Decides the frames of this send and returns the operations it built to decide them
        (None when the plan of an earlier send stands and the operations are built again). It
        keeps the plan on the batch."""
        pinned = self._pinned or (call is not None and call.request_id is not None)
        if (
            self._id is not None
            and call is not None
            and call.request_id is not None
            and call.request_id != self._id
        ):
            raise refuse_request(
                f"this batch was already sent under request id {self._id.hex()}, and a resend "
                "must go out under that id for the server to de-duplicate it, so request_id "
                f"{call.request_id.hex()} is refused. Send again with that id or none, or start "
                "a new batch"
            )
        frames = self._frames
        built: list[RingWrite] | None = None
        if frames is None or self._planned != len(self._ops):
            built = await self._build_all(deadline)
            view = await self._client.routing_view()

            def usable(member: str) -> bool:
                return view is not None and self._client.usable(view, member)

            if frames is None:
                frames = self._cut(
                    self._plan_frames_for(view, built, list(range(len(built))), usable)
                )
                if len(frames) > 1:
                    for frame in frames:
                        frame.id = self._client.next_request_id()
            else:
                frames = self._extend_frames(view, frames, built, usable)
        if len(frames) > 1 and pinned:
            raise refuse_request(
                f"request_id names one frame, and this batch of {len(self._ops)} operations "
                f"needs {len(frames)} frames on {_distinct_pools(frames)} nodes (a frame carries "
                f"at most {BATCH_FRAME_OPS} operations and one node's), so each needs an id of "
                f"its own. Send at most {BATCH_FRAME_OPS} of one owner's operations per batch, "
                "or drop the request_id"
            )
        self._frames = frames
        self._planned = len(self._ops)
        if len(frames) > 1:
            return built
        if call is not None and call.request_id is not None:
            self._id = call.request_id
            self._pinned = True
        if self._id is None:
            self._id = self._client.next_request_id()
        frames[0].id = self._id
        return built

    async def _build_all(self, deadline: Deadline) -> list[RingWrite]:
        """Builds every queued operation under its bucket's header."""
        built: list[RingWrite] = []
        for place, queued in enumerate(self._ops):
            try:
                request = await self._build_one(queued.bucket, queued.build, deadline, False)
            except Exception as error:
                raise RuntimeError(
                    f"building operation {place} of the batch for {queued.bucket.where}: "
                    f"{getattr(error, 'message', str(error))}"
                ) from error
            if request.write is None:
                raise refuse_request(
                    f"a batch carries writes only, and operation {place} of it is a read of "
                    f"{queued.bucket.where}"
                )
            built.append(request.write)
        return built

    def _plan_frames_for(
        self,
        view: RingView | None,
        built: Sequence[RingWrite],
        places: list[int],
        usable: Callable[[str], bool],
    ) -> list[_Frame]:
        """Groups the operations at ``places`` by the node that owns their slot, the rules a lone
        keyed write and a get-many use: the first usable member of the slot's copy set, else the
        dialled node. With no view, or no operation, it is one frame to the dialled node."""
        client = self._client
        if view is None or not places:
            return [_Frame(client.home_pool, list(places))]
        factors = replication_factors(view)
        asked: dict[str, bool] = {}

        def steady(member: str) -> bool:
            if member not in asked:
                asked[member] = usable(member)
            return asked[member]

        keys = [
            PlanKey(
                index=position,
                local=False,
                copies=(
                    ()
                    if not built[place].encoded_id
                    else copies_of(
                        view,
                        factors.get(self._ops[place].bucket.database),
                        ring_slot(
                            self._ops[place].bucket.database,
                            self._ops[place].bucket.name,
                            built[place].encoded_id,
                        ),
                    )
                ),
            )
            for position, place in enumerate(places)
        ]
        plan = plan_frames(keys, 1, steady, member_ids(view))
        frames = [
            _Frame(
                client.home_pool if planned.member == "" else view.pools[planned.member],
                [places[position] for position in planned.keys],
            )
            for planned in plan.frames
        ]
        if plan.unreachable:
            # No node can be used: the dialled node's own error is the honest answer.
            frames.append(
                _Frame(client.home_pool, [places[position] for position in plan.unreachable])
            )
        return frames

    def _cut(self, frames: Sequence[_Frame]) -> list[_Frame]:
        """Cuts each frame of more than 255 operations into frames of at most that many, in queue
        order."""
        cut: list[_Frame] = []
        for frame in frames:
            start = 0
            while start < len(frame.ops) or start == 0:
                cut.append(_Frame(frame.pool, frame.ops[start : start + BATCH_FRAME_OPS]))
                start += BATCH_FRAME_OPS
        return cut

    def _extend_frames(
        self,
        view: RingView | None,
        held: Sequence[_Frame],
        built: Sequence[RingWrite],
        usable: Callable[[str], bool],
    ) -> list[_Frame]:
        """Adds the operations queued since the plan to a copy of its frames. A new operation
        joins the last frame of its owner while that frame has room, and only if no later frame
        holds an older operation on its document; otherwise it starts a frame of its own under a
        fresh id."""
        frames = [_Frame(frame.pool, list(frame.ops), frame.id) for frame in held]
        last_of: dict[int, int] = {}
        holder: dict[str, int] = {}
        for place, frame in enumerate(frames):
            last_of[id(frame.pool)] = place
            for op in frame.ops:
                doc = self._ops[op].doc
                if doc:
                    holder[doc] = place
        added = self._plan_frames_for(
            view,
            built,
            list(range(self._planned, len(built))),
            usable,
        )
        for frame in added:
            for op in frame.ops:
                doc = self._ops[op].doc
                last = last_of.get(id(frame.pool))
                later = holder.get(doc)
                at = last
                if (
                    at is None
                    or len(frames[at].ops) >= BATCH_FRAME_OPS
                    or (doc != "" and later is not None and later > at)
                ):
                    at = len(frames)
                    frames.append(_Frame(frame.pool, [], self._client.next_request_id()))
                    last_of[id(frame.pool)] = at
                frames[at].ops.append(op)
                if doc:
                    holder[doc] = at
        return frames

    async def _send_lone(
        self, deadline: Deadline, write_deadline_ms: int, built: list[RingWrite] | None
    ) -> RingBatchResult:
        """Sends the batch's one frame and returns its answers. A failure is raised as it came:
        there is no other frame whose answers could be returned with it."""
        answers, outcome, failure = await self._run_frame(
            cast("list[_Frame]", self._frames)[0], deadline, write_deadline_ms, built
        )
        if outcome is not None and failure is not None:
            # The first send answered and the second, after a moved header, did not: the answers
            # the first has are returned with the failure, as Go's Batch.Send does.
            raise RingBatchFailed([failure], 1, RingBatchResult(outcome, answers))
        if failure is not None:
            raise failure
        assert outcome is not None  # a lone frame has one outcome
        return RingBatchResult(outcome, answers)

    async def _send_split(
        self, deadline: Deadline, write_deadline_ms: int, built: list[RingWrite] | None
    ) -> RingBatchResult:
        """Sends the frames together, at most 16 at once, each after the earlier frames that hold
        a document it holds, and puts each answer where its operation was queued. A frame that
        failed does not stop the others: their writes are being applied, and the caller learns
        which ones were."""
        frames = cast("list[_Frame]", self._frames)
        answers: list[RingBatchAnswer] = [_failed_answer(None)] * len(self._ops)
        failures: list[BaseException | None] = [None] * len(frames)
        waits = self._frame_order(frames)
        finished = [asyncio.Event() for _ in frames]
        queue = iter(range(len(frames)))

        async def worker() -> None:
            for place in queue:
                frame = frames[place]
                # A frame waits only for earlier frames, which were taken before it, so the wait
                # cannot be a cycle.
                for earlier in waits[place]:
                    await finished[earlier].wait()
                held = next(
                    (
                        earlier
                        for earlier in waits[place]
                        if failures[earlier] is not None and failures[earlier] is not _PARTIAL_FRAME
                    ),
                    None,
                )
                if held is not None:
                    held_failure = not_sent(
                        errors.ConnectionFailedError(
                            "not sent: an earlier frame of this batch holding the same document "
                            "failed. Send again to retry them in order",
                            operation="batch",
                            target=frame.pool.address,
                        )
                    )
                    failures[place] = held_failure
                    for op in frame.ops:
                        answers[op] = _failed_answer(held_failure)
                    finished[place].set()
                    continue
                try:
                    sent, outcome, failure = await self._run_frame(
                        frame, deadline, write_deadline_ms, built
                    )
                except Exception as error:
                    # A cancelled call is not a frame failure: it ends the whole send, and the
                    # workers waiting on this one are cancelled with it.
                    failures[place] = error
                    for op in frame.ops:
                        answers[op] = _failed_answer(error)
                    finished[place].set()
                    continue
                for position, op in enumerate(frame.ops):
                    answers[op] = sent[position]
                if failure is not None:
                    failures[place] = failure
                elif outcome != "ok":
                    failures[place] = _PARTIAL_FRAME
                finished[place].set()

        await asyncio.gather(*(worker() for _ in range(min(FRAMES_IN_FLIGHT, len(frames)))))
        result = RingBatchResult(
            "partial" if any(failure is not None for failure in failures) else "ok", answers
        )
        failed = [
            failure for failure in failures if failure is not None and failure is not _PARTIAL_FRAME
        ]
        if not failed:
            return result
        raise RingBatchFailed(failed, len(frames), result)

    def _frame_order(self, frames: Sequence[_Frame]) -> list[list[int]]:
        """The earlier frames each frame must wait for: those that hold a document it holds.
        Operations on one document apply in queue order, which two frames in flight together would
        not keep."""
        last: dict[str, int] = {}
        waits: list[list[int]] = [[] for _ in frames]
        for place, frame in enumerate(frames):
            for op in frame.ops:
                doc = self._ops[op].doc
                if not doc:
                    continue
                earlier = last.get(doc)
                if earlier is not None and earlier != place and earlier not in waits[place]:
                    waits[place].append(earlier)
                last[doc] = place
        return waits

    async def _run_frame(
        self,
        frame: _Frame,
        deadline: Deadline,
        write_deadline_ms: int,
        built: list[RingWrite] | None,
    ) -> tuple[list[RingBatchAnswer], str | None, BaseException | None]:
        """Sends one frame and returns its answers in frame order, the server's outcome for it,
        and the failure when a second send after a moved header failed. A frame the node refuses
        whole with UNAVAILABLE not_applied is sent again as the same bytes under the same id, with
        the backoff of a lone write, until the call's deadline. Answers that say the bucket's
        header moved are answered by describing it again and sending the frame once more."""
        client = self._client
        body = await self._encode_frame(frame, write_deadline_ms, built, False, deadline)
        first: list[RingBatchAnswer] | None = None
        resent_view = False
        # One trail per operation across every send of this frame, and one for a refusal of the
        # whole frame.
        trail = [OutcomeTrail() for _ in frame.ops]
        frame_trail = OutcomeTrail()
        resends = 0
        while True:
            try:
                answers, outcome, moved = await self._exchange(frame, body, deadline)
            except Exception as error:
                failure: BaseException = error
                if stale_view(failure):
                    client.wake_refresh()
                    if not resent_view and not client.no_resend:
                        resent_view = True
                        continue
                refusal = _unavailable_refusal(failure)
                if (
                    refusal is not None
                    and refusal.write_outcome == "not_applied"
                    and not client.no_resend
                ):
                    frame_trail.note_answered(failure)
                    if await self._wait_to_resend(deadline, resends):
                        resends += 1
                        continue
                failure = self._settle_frame_failure(failure, frame, frame_trail, trail)
                if first is None:
                    raise failure from None
                return _keep_first_answers(first, failure), "partial", failure
            _note_answers(trail, answers)
            if (
                _only_not_applied(answers) is not None
                and not moved
                and not client.no_resend
                and await self._wait_to_resend(deadline, resends)
            ):
                resends += 1
                continue
            _settle_answers(answers, trail)
            if not moved or first is not None or client.no_resend:
                return answers, outcome, None
            first = answers
            try:
                body = await self._encode_frame(frame, write_deadline_ms, None, True, deadline)
            except Exception as error:
                failure = error
                return _keep_first_answers(first, failure), "partial", failure

    async def _exchange(
        self, frame: _Frame, body: bytes, deadline: Deadline
    ) -> tuple[list[RingBatchAnswer], str, bool]:
        """Sends one encoded frame to its node and decodes the answers. ``moved`` says some answer
        was a refusal that a fresh header can fix."""
        payload = await self._client.call_at(
            frame.pool,
            BATCH_OPCODE,
            body,
            frame.id,
            "batch",
            deadline,
            write=True,
        )
        reply = decode_ring_reply(payload)
        decoded = decode_ring_answers(reply)
        if len(decoded) != len(frame.ops):
            raise errors.ProtocolError(
                f"the server answered a batch of {len(frame.ops)} operations with "
                f"{len(decoded)} answers. Check that the server is a hoarddb server of this "
                "version",
                operation="batch",
                target=frame.pool.address,
                request_id=frame.id.hex(),
            )
        moved = False
        answers: list[RingBatchAnswer] = []
        for position, answer in enumerate(decoded):
            if isinstance(answer, RingAnswerError):
                frame_error = answer.error
                refusal = ring_error_of(
                    message=frame_error.message,
                    ring_code=frame_error.code,
                    operation="batch",
                    target=frame.pool.address,
                    request_id=frame.id.hex(),
                    detail=frame_error.detail,
                    write_outcome=frame_error.write_outcome,
                )
                if stale_header(refusal):
                    moved = True
                    # send will not describe and send again, so the next call must.
                    if self._client.no_resend:
                        queued = self._ops[frame.ops[position]].bucket
                        self._client.forget_header(queued.database, queued.name)
                answers.append(_failed_answer(refusal))
                continue
            lone = answer.reply
            answers.append(
                RingBatchAnswer(
                    write=write_result_of(lone),
                    elements=list(lone.elements or []),
                    found=lone.found is True,
                    lease=_lease_of(lone.lease),
                )
            )
        return answers, reply.outcome or "ok", moved

    async def _encode_frame(
        self,
        frame: _Frame,
        write_deadline_ms: int,
        built: list[RingWrite] | None,
        refresh: bool,
        deadline: Deadline | None = None,
    ) -> bytes:
        """The frame's operations, built again under a fresh header when ``refresh`` is set,
        encoded as one RING_BATCH payload."""
        ops: list[RingWrite] = []
        described: dict[int, bool] = {}
        for place in frame.ops:
            if built is not None:
                ops.append(built[place])
                continue
            queued = self._ops[place]
            again = refresh and not described.get(id(queued.bucket), False)
            described[id(queued.bucket)] = True
            request = await self._build_one(
                queued.bucket,
                queued.build,
                deadline if deadline is not None else self._client.deadline_of(None),
                again,
            )
            if request.write is None:
                raise refuse_request(
                    f"operation {place} of the batch is a read of {queued.bucket.where}"
                )
            ops.append(request.write)
        return encode_ring_batch(
            BatchRequest(
                prologue=Prologue(epoch=0, state_seq=0, deadline_ms=write_deadline_ms),
                ops=ops,
            )
        )

    async def _wait_to_resend(self, deadline: Deadline, resends: int) -> bool:
        """Waits the backoff before the refusal rule's next send of a frame and reports whether
        that send is to be made: False when the call's deadline would pass during the wait, or
        the client closed, so the answers in hand are the result."""
        return await self._client.wait_to_resend(self._client.retry_wait(resends + 1), deadline)

    def _settle_frame_failure(
        self,
        error: BaseException,
        frame: _Frame,
        frame_trail: OutcomeTrail,
        trail: Sequence[OutcomeTrail],
    ) -> BaseException:
        """The failure of a frame the server refused whole, or whose answers could not be had,
        after its sends: a refusal that is not UNAVAILABLE comes back as it is; an UNAVAILABLE
        comes back by what every send said, as a lone write's does."""
        refusal = _unavailable_refusal(error)
        if declared_unknown_outcome(error) or refusal is None:
            return error
        frame_trail.note_answered(error)
        for seen in trail:
            if seen.word is not None:
                frame_trail.note(seen.word)
        # Only a frame every send of which said nothing was written comes back as the refusal. A
        # frame refused whole with applied, unknown or no word is declared unknown.
        if frame_trail.word == "not_applied":
            return error
        cause = error
        return UnknownOutcomeError(cause, frame.id)


class RingBatchBucket(RingBucket):
    """A handle on one bucket whose writes queue on a batch: what ``bucket.in_(batch)`` hands
    back. Every queuing method answers nothing (the answer to each is in the ``RingBatchResult``
    that ``send`` returns), which is what this class's signatures say; its read methods are refused
    when called, because a batch carries writes only."""

    async def insert(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().insert(*args, **kwargs)

    async def upsert(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().upsert(*args, **kwargs)

    async def update(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().update(*args, **kwargs)

    async def delete(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().delete(*args, **kwargs)

    async def push(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().push(*args, **kwargs)

    async def push_heap(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().push_heap(*args, **kwargs)

    async def push_many(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().push_many(*args, **kwargs)

    async def push_heap_many(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().push_heap_many(*args, **kwargs)

    async def put(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().put(*args, **kwargs)

    async def put_many(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().put_many(*args, **kwargs)

    async def inc(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().inc(*args, **kwargs)

    async def inc_after(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().inc_after(*args, **kwargs)

    async def pop(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().pop(*args, **kwargs)

    async def pop_n(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().pop_n(*args, **kwargs)

    async def take(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().take(*args, **kwargs)

    async def claim(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().claim(*args, **kwargs)

    async def ack(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().ack(*args, **kwargs)

    async def release(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().release(*args, **kwargs)

    async def extend(self, *args: Any, **kwargs: Any) -> None:  # type: ignore[override]
        await super().extend(*args, **kwargs)


def _failed_answer(error: BaseException | None) -> RingBatchAnswer:
    """The answer of an operation that was never carried by a frame, or whose frame failed."""
    return RingBatchAnswer(error=error)


def _lease_of(lease: bytes | None) -> bytes:
    if lease is None or len(lease) != LEASE_BYTES:
        return bytes(LEASE_BYTES)
    return lease


def _distinct_pools(frames: Sequence[_Frame]) -> int:
    """How many nodes the frames go to."""
    return len({id(frame.pool) for frame in frames})


def _unavailable_refusal(error: object) -> RingError | None:
    refusal = refusal_of(error)
    return refusal if refusal is not None and refusal.code == "UNAVAILABLE" else None


def _word_of_reply(outcome: str | None) -> RingWriteOutcome:
    """The claim of a success reply's write_outcome, as a word of an error frame."""
    if outcome in ("applied", "applied_degraded"):
        return "applied"
    if outcome == "not_applied":
        return "not_applied"
    return "unknown"


def _note_answers(trail: Sequence[OutcomeTrail], answers: Sequence[RingBatchAnswer]) -> None:
    """Adds the word of each operation's answer in one send to its trail."""
    for position, answer in enumerate(answers):
        if answer.error is not None:
            refusal = refusal_of(answer.error)
            if refusal is not None and refusal.code == "UNAVAILABLE":
                trail[position].note(refusal.write_outcome or "unknown")
            continue
        trail[position].note(_word_of_reply(answer.write.outcome))


def _only_not_applied(answers: Sequence[RingBatchAnswer]) -> RingError | None:
    """The first UNAVAILABLE refusal of a frame's answers when every UNAVAILABLE says
    not_applied: the case in which the whole frame is sent again. None when no operation was
    refused UNAVAILABLE, and when any UNAVAILABLE says applied, unknown or nothing."""
    first: RingError | None = None
    for answer in answers:
        refusal = _unavailable_refusal(answer.error)
        if refusal is None:
            continue
        if refusal.write_outcome != "not_applied":
            return None
        if first is None:
            first = refusal
    return first


def _settle_answers(answers: list[RingBatchAnswer], trail: Sequence[OutcomeTrail]) -> None:
    """Writes, on each UNAVAILABLE refusal among the answers, the least certain word of every send
    of its operation."""
    for position, answer in enumerate(answers):
        refusal = _unavailable_refusal(answer.error)
        if refusal is None or refusal.write_outcome is None:
            continue
        word = trail[position].word
        if word is not None:
            answers[position] = RingBatchAnswer(
                error=with_write_outcome(refusal, word),
                write=answer.write,
                elements=answer.elements,
                found=answer.found,
                lease=answer.lease,
            )


def _keep_first_answers(
    first: Sequence[RingBatchAnswer], failure: BaseException
) -> list[RingBatchAnswer]:
    """The answers of a first exchange with the failure of the second written on the operations
    that were refused for a stale header and so were sent again."""
    kept: list[RingBatchAnswer] = []
    for answer in first:
        refusal = refusal_of(answer.error)
        if refusal is None:
            kept.append(answer)
            continue
        if stale_header(refusal):
            kept.append(RingBatchAnswer(error=failure))
            continue
        if refusal.code == "UNAVAILABLE" and refusal.write_outcome is not None:
            kept.append(
                RingBatchAnswer(
                    error=with_write_outcome(refusal, "unknown"),
                    write=answer.write,
                    elements=answer.elements,
                    found=answer.found,
                    lease=answer.lease,
                )
            )
            continue
        kept.append(answer)
    return kept
