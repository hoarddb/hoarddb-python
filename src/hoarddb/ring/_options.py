# SPDX-License-Identifier: Apache-2.0
"""The read options trailer: what a get, a store list and a get_fields carry after their class form.
It is a 2-byte big-endian length and one canonical BSON document of ``local`` and ``expand``, the
last two members of a list request in the same order. A read that asks for neither carries no
trailer at all; an empty one has no encoding."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Final

from hoarddb.ring._canonical import (
    check_bucket_name,
    check_field_names,
    document_problem,
    read_canonical,
    write_canonical,
)
from hoarddb.ring._constants import LIMIT
from hoarddb.ring._primitives import utf8
from hoarddb.ring._refusal import as_wire_refusal, refuse_bytes, refuse_request

MAX_TRAILER: Final = LIMIT["MaxOptionsTrailer"]
MAX_EXPAND: Final = LIMIT["MaxExpandFields"]
MAX_NAME: Final = LIMIT["MaxName"]
# The nesting a where filter may have: the same bound a list request's filter has.
FILTER_DEPTH: Final = 4


@dataclass(slots=True)
class RingExpandSpec:
    """One expansion of a read: which scalar field holds the id of another bucket's document, and
    what to read there. On a store list ``field`` is left out, because the element keys are the
    ids. ``database`` and ``bucket`` name the far bucket and are both left out when the declaration
    names the reference."""

    field: str | None = None
    database: str | None = None
    bucket: str | None = None
    # The far document's scalar fields to return; left out for every scalar.
    fields: list[str] | None = None
    # One BSON document of equalities on the far document's declared scalars.
    where: bytes | None = None


@dataclass(slots=True)
class RingReadOptions:
    """What a read carries besides its class form: ``local`` asks the owner to answer from its own
    copy."""

    local: bool | None = None
    expand: list[RingExpandSpec] | None = None


def is_empty_read_options(options: RingReadOptions | None) -> bool:
    """Whether ``options`` names nothing, which is a request with no trailer."""
    return options is None or (options.local is not True and not options.expand)


def _check_expand_spec(index: int, spec: RingExpandSpec) -> None:
    database = spec.database or ""
    bucket = spec.bucket or ""
    if database and not bucket:
        raise refuse_request(
            f'expand[{index}] names database "{database}" and no bucket. Name the bucket with it, '
            "or leave both empty and expand the field the declaration names as a reference"
        )
    if bucket and database:
        check_bucket_name(database, bucket)
    else:
        size = len(utf8(bucket) or b"")
        if size > MAX_NAME:
            raise refuse_request(
                f"expand[{index}] names a bucket of {size} bytes and a bucket name is at most "
                f"{MAX_NAME}"
            )
    if spec.field:
        check_field_names(f"expand[{index}].field", [spec.field])
    if spec.fields is not None:
        if len(spec.fields) == 0:
            raise refuse_request(
                f"expand[{index}].fields is empty, and an empty list has no encoding: it would "
                "arrive as every scalar field. Leave fields out for every field, or name the "
                "ones you want"
            )
        check_field_names(f"expand[{index}].fields", spec.fields)
    if spec.where:
        problem = document_problem(spec.where, FILTER_DEPTH)
        if problem is not None:
            raise refuse_request(
                f"the filter is not a valid BSON document: {problem}. "
                'Send one document of equality matches such as {City: "Oslo"}'
            )


def check_read_options(options: RingReadOptions) -> None:
    """Holds options to what a trailer can carry: at most 8 expansions, a database only with its
    bucket, a where that is one document."""
    expand = options.expand or []
    if len(expand) > MAX_EXPAND:
        raise refuse_request(
            f"expand names {len(expand)} fields and a call takes at most {MAX_EXPAND}. "
            "Run the read with fewer fields in expand, or run it twice"
        )
    for index, spec in enumerate(expand):
        _check_expand_spec(index, spec)


def _document_of_options(options: RingReadOptions) -> dict[str, Any]:
    members: dict[str, Any] = {}
    if options.local is True:
        members["local"] = True
    elif options.local is not None and options.local is not False:
        raise refuse_request('"local" is true or false')
    if options.expand:
        members["expand"] = [
            {
                name: getattr(spec, name)
                for name in ("field", "database", "bucket", "fields", "where")
                if getattr(spec, name) is not None
            }
            for spec in options.expand
        ]
    return members


def encode_ring_read_options(options: RingReadOptions | None) -> bytes:
    """The trailer [length:2 BE][BSON document] for ``options``, or no bytes when they name nothing.
    It refuses more than 8 expansions, a database with no bucket and a trailer over 4096 bytes."""
    if options is None or is_empty_read_options(options):
        return b""
    check_read_options(options)
    document = write_canonical("ringOptionsDoc", _document_of_options(options))
    if 2 + len(document) > MAX_TRAILER:
        raise refuse_request(
            f"the read options trailer is {2 + len(document)} bytes and at most {MAX_TRAILER} are "
            "taken. Drop local and expand, or ask for fewer fields"
        )
    return len(document).to_bytes(2, "big") + document


def decode_ring_read_options(tail: bytes) -> tuple[RingReadOptions, int]:
    """Reads a trailer that starts ``tail`` and says how many bytes it used. It refuses a length
    that lies, a document that is not the canonical layout of ``local`` and ``expand``, and an
    empty set of options."""
    if len(tail) == 0:
        return RingReadOptions(), 0
    if len(tail) < 2:
        raise refuse_bytes(
            f"a read options trailer after the last field is a 2-byte length and a BSON document, "
            f"and {len(tail)} bytes remain. Drop local and expand "
            "(the fields names of a get_fields end before it)"
        )
    size = int.from_bytes(tail[:2], "big")
    if 2 + size > MAX_TRAILER:
        raise refuse_bytes(
            f"the read options trailer claims {size} bytes and at most {MAX_TRAILER - 2} are "
            "taken. Drop local and expand, or ask for fewer fields"
        )
    if size > len(tail) - 2:
        raise refuse_bytes(
            f"the read options trailer claims {size} bytes and {len(tail) - 2} follow its length. "
            "Drop local and expand"
        )
    raw = tail[2 : 2 + size]
    problem = document_problem(raw, FILTER_DEPTH + 1)
    if problem is not None:
        raise refuse_bytes(
            f"the read options trailer is not a valid BSON document: {problem}. "
            "Send local and expand only"
        )
    read = read_canonical("ringOptionsDoc", raw, "request")
    options = RingReadOptions()
    if read.get("local") is True:
        options.local = True
    if "expand" in read:
        options.expand = [RingExpandSpec(**spec) for spec in read["expand"]]
    if is_empty_read_options(options):
        raise refuse_bytes(
            "the read options trailer is present and names neither local nor expand; leave the "
            "trailer off, as an empty one has no encoding. Drop local and expand"
        )
    as_wire_refusal(lambda: check_read_options(options))
    return options, 2 + size
