# SPDX-License-Identifier: Apache-2.0
"""Canonical documents: the BSON bodies of RING_LIST, RING_COUNT, the reply and the admin commands
have exactly one byte layout, so the writer and the reader are driven by the member tables compiled
in from ring-constants.json (name, order, BSON type, optional, written when empty, written at a
present zero, what an array holds) and not by a general BSON encoder, which writes in insertion
order and refuses nothing.

Requests are written strictly: a member the table does not have, a value of the wrong width or
type, and an optional member written at its zero are refused before any byte is sent. A reply is
read strictly except for one thing: a top-level member the table does not know is skipped, so a
server one version ahead can add an optional member. Order, width, a written default, a repeated
member and trailing bytes are refused in both directions.
"""

from __future__ import annotations

import struct
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, fields
from typing import Any, Final, Literal

from hoarddb.errors import ProtocolError
from hoarddb.ring._constants import DOCUMENTS, LIMIT, VALUE_RULES
from hoarddb.ring._primitives import (
    as_bytes,
    as_finite_float,
    as_int,
    as_mapping,
    as_sequence,
    describe,
    utf8,
)
from hoarddb.ring._refusal import refuse_bytes, refuse_request
from hoarddb.ring._tables import DocumentSpec, MemberSpec, MemberType

# How strictly a document is read: a request body is exact; a reply skips a member it does not know.
Strictness = Literal["request", "reply"]

BSON_TYPE: Final[dict[str, int]] = {
    "double": 0x01,
    "string": 0x02,
    "document": 0x03,
    "array": 0x04,
    "binary": 0x05,
    "bool": 0x08,
    "int32": 0x10,
    "int64": 0x12,
}
INT32_MIN: Final = -(2**31)
INT32_MAX: Final = 2**31 - 1
INT64_MIN: Final = -(2**63)
INT64_MAX: Final = 2**63 - 1
# The largest int a float holds exactly, as every smaller one is held.
EXACT_FLOAT: Final = 2**53


def document_spec(name: str) -> DocumentSpec:
    spec = DOCUMENTS.get(name)
    if spec is None:
        raise ValueError(
            f"the ring constants hold no document named {name}; run scripts/gen_ring_constants.py"
        )
    return spec


# ---- writing -----------------------------------------------------------------------------------


def _document_of(elements: list[bytes]) -> bytes:
    body = b"".join(elements)
    return struct.pack("<i", 4 + len(body) + 1) + body + b"\x00"


def _name_of(name: str) -> bytes:
    return name.encode("utf-8") + b"\x00"


def is_framed_document(data: bytes) -> bool:
    """Whether ``data`` is one BSON document by its framing: its stated length and terminator."""
    if len(data) < 5:
        return False
    (stated,) = struct.unpack_from("<i", data, 0)
    return stated == len(data) and data[-1] == 0


def _value_of(
    kind: MemberType,
    value: object,
    where: str,
    member: MemberSpec | None,
    array_element: bool,
) -> bytes:
    """The value bytes of a member or array element of ``kind``, or the refusal naming ``where``."""
    if kind == "string":
        raw = utf8(value)
        if raw is None:
            raise refuse_request(
                f"{where} is a string and {describe(value)} is not text that is valid UTF-8. "
                "Send a string"
            )
        return struct.pack("<i", len(raw) + 1) + raw + b"\x00"
    if kind == "int32":
        whole = as_int(value)
        if whole is None or not INT32_MIN <= whole <= INT32_MAX:
            raise refuse_request(
                f"{where} is an int32 and {describe(value)} is not a whole number from "
                f"{INT32_MIN} to {INT32_MAX}. The wire does not widen it"
            )
        return struct.pack("<i", whole)
    if kind == "int64":
        whole = as_int(value)
        if whole is None or not INT64_MIN <= whole <= INT64_MAX:
            raise refuse_request(
                f"{where} is an int64 and {describe(value)} is not a whole number in range. "
                "Send an int"
            )
        return struct.pack("<q", whole)
    if kind == "double":
        whole = as_int(value)
        if whole is not None and abs(whole) <= EXACT_FLOAT:
            return struct.pack("<d", float(whole))
        real = as_finite_float(value)
        if real is None:
            raise refuse_request(
                f"{where} is a double and {describe(value)} is not a finite number"
            )
        return struct.pack("<d", real)
    if kind == "bool":
        if not isinstance(value, bool):
            raise refuse_request(
                f"{where} is a boolean and {describe(value)} is not. Send True or False"
            )
        return b"\x01" if value else b"\x00"
    if kind == "binary":
        raw = as_bytes(value)
        if raw is None:
            raise refuse_request(
                f"{where} is binary and {describe(value)} is not bytes. Send the bytes"
            )
        return struct.pack("<i", len(raw)) + b"\x00" + raw
    if kind == "document":
        if member is not None and member.element_document is not None and array_element:
            fields_of = as_mapping(value)
            if fields_of is None:
                raise refuse_request(f"{where} is a document and {describe(value)} is not a dict")
            return write_canonical(member.element_document, fields_of)
        framed = as_bytes(value)
        if framed is None or not is_framed_document(framed):
            raise refuse_request(
                f"{where} is a BSON document and {describe(value)} is not one. "
                "Send the document's bytes"
            )
        return framed
    if kind == "array":
        items = as_sequence(value)
        if items is None:
            raise refuse_request(f"{where} is an array and {describe(value)} is not. Send a list")
        if member is None or member.element is None:
            raise ValueError(f"the table of {where} gives no element type")
        element = member.element
        elements = [
            bytes([_type_byte(element)])
            + _name_of(str(index))
            + _value_of(element, entry, f"{where}[{index}]", member, True)
            for index, entry in enumerate(items)
        ]
        return _document_of(elements)
    raise refuse_request(
        f"{where} is a typed value, which this writer does not form. Use typed_value"
    )


def _type_byte(kind: MemberType) -> int:
    if kind == "any":
        raise ValueError("an any member has no one type byte")
    return BSON_TYPE[kind]


def _is_zero(kind: MemberType, value: object) -> bool:
    """Whether a value is its type's zero: the value an optional member leaves out."""
    if kind == "string":
        return value == ""
    if kind in ("int32", "int64"):
        return as_int(value) == 0
    if kind == "double":
        return isinstance(value, int | float) and not isinstance(value, bool) and value == 0
    if kind == "bool":
        return value is False
    if kind == "binary":
        raw = as_bytes(value)
        return raw is not None and len(raw) == 0
    if kind == "array":
        items = as_sequence(value)
        return items is not None and len(items) == 0
    return False


def write_canonical(document_name: str, values: Mapping[str, Any]) -> bytes:
    """The canonical bytes of one document: members in table order, each its table's BSON type. A
    member that is None or missing is absent; an optional member given its zero is refused (leave
    it out), except a member the wire holds as a pointer, whose present zero is written. A required
    array is written even when empty."""
    spec = document_spec(document_name)
    known = {member.name for member in spec.members}
    for key, value in values.items():
        if key not in known and value is not None:
            raise refuse_request(
                f'"{key}" is not a member of this request ({document_name} has '
                f"{', '.join(member.name for member in spec.members)}). Remove it"
            )
    elements: list[bytes] = []
    for member in spec.members:
        value = values.get(member.name)
        where = f'"{member.name}"'
        if value is None:
            if member.optional:
                continue
            if member.type == "array" and member.written_when_empty:
                elements.append(b"\x04" + _name_of(member.name) + _document_of([]))
                continue
            raise refuse_request(f"the member {where} is required and was not given")
        if member.optional and not member.present_zero_written and _is_zero(member.type, value):
            raise refuse_request(
                f"the member {where} is optional and is absent, not written as {describe(value)}. "
                "Leave it out"
            )
        elements.append(
            bytes([_type_byte(member.type)])
            + _name_of(member.name)
            + _value_of(member.type, value, where, member, False)
        )
    return _document_of(elements)


# ---- reading -----------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TypedBytes:
    """What a member of type ``any`` reads as: its BSON type byte and the bytes of its value."""

    type: int
    data: bytes


def _width_of(kind: int, data: bytes, at: int, where: str) -> int:
    """The bytes a value of this BSON type takes at ``at``, or a refusal for a type this reader
    does not know."""

    def need(width: int) -> int:
        if at + width > len(data):
            raise refuse_bytes(f"{where} is cut off")
        return width

    if kind in (0x01, 0x09, 0x11, 0x12):
        return need(8)
    if kind in (0x02, 0x0D, 0x0E):
        need(4)
        return need(4 + max(0, struct.unpack_from("<i", data, at)[0]))
    if kind in (0x03, 0x04):
        need(4)
        return need(max(5, struct.unpack_from("<i", data, at)[0]))
    if kind == 0x05:
        need(4)
        return need(5 + max(0, struct.unpack_from("<i", data, at)[0]))
    if kind in (0x06, 0x0A, 0x7F, 0xFF):
        return 0
    if kind == 0x07:
        return need(12)
    if kind == 0x08:
        return need(1)
    if kind == 0x10:
        return need(4)
    if kind == 0x13:
        return need(16)
    raise refuse_bytes(f"{where} has BSON type 0x{kind:02x}, which this reader cannot step over")


def _read_cstring(data: bytes, at: int, where: str) -> tuple[str, int]:
    end = data.find(b"\x00", at)
    if end < 0:
        raise refuse_bytes(f"{where} has a member name with no end")
    try:
        return data[at:end].decode("utf-8"), end + 1
    except UnicodeDecodeError:
        raise refuse_bytes(f"{where} has a member name that is not valid UTF-8") from None


@dataclass(frozen=True, slots=True)
class RawElement:
    """One top-level member of a BSON document: its type byte, name and where its value sits."""

    type: int
    name: str
    start: int
    width: int


def elements_of(data: bytes, where: str) -> list[RawElement]:
    """The top-level members of one BSON document, in order, with no table: the framing is checked
    (the length it states, its terminator) and every value is stepped over, so a caller can look at
    members by name and position. ``where`` names the document in a refusal."""
    if len(data) < 5:
        raise refuse_bytes(f"{where} is {len(data)} bytes and a document is at least 5")
    (stated,) = struct.unpack_from("<i", data, 0)
    if stated != len(data):
        raise refuse_bytes(
            f"{where} states {stated} bytes and {len(data)} arrived "
            "(cut short, or a byte after the document)"
        )
    if data[-1] != 0:
        raise refuse_bytes(f"{where} does not end in a zero byte")
    members: list[RawElement] = []
    position = 4
    while position < len(data) - 1:
        kind = data[position]
        name, start = _read_cstring(data, position + 1, where)
        width = _width_of(kind, data, start, f"{where}.{name}")
        if start + width > len(data) - 1:
            raise refuse_bytes(f"{where}.{name} runs past the end of the document")
        members.append(RawElement(kind, name, start, width))
        position = start + width
    return members


def document_problem(data: bytes, max_depth: int) -> str | None:
    """Why ``data`` is not one BSON document nested at most ``max_depth`` deep (the document itself
    is depth 1), or None when it is. It checks the structure only: lengths, terminators, names, and
    the types a value can have."""
    try:
        return _nesting_problem(data, max_depth, 1)
    except ProtocolError as refusal:
        return refusal.message


def _nesting_problem(data: bytes, max_depth: int, depth: int) -> str | None:
    if depth > max_depth:
        return f"the document nests deeper than {max_depth} levels"
    for member in elements_of(data, "the document"):
        if member.type == 0x08 and data[member.start] not in (0, 1):
            return f'a boolean\'s byte is neither 0 nor 1 (member "{member.name}")'
        if member.type not in (0x03, 0x04):
            continue
        inner = _nesting_problem(
            data[member.start : member.start + member.width], max_depth, depth + 1
        )
        if inner is not None:
            return inner
    return None


def non_canonical_problem(data: bytes) -> str | None:
    """Why a valid document is not the one canonical byte layout of what it holds, or None when it
    is. Writing a document back from what was read must give the same bytes, and the one place a
    valid document can differ is an array, whose elements are named 0, 1, 2 in order. Nested
    documents and arrays are held to the same rule. The caller has already checked the document
    with document_problem."""
    for member in elements_of(data, "the document"):
        if member.type not in (0x03, 0x04):
            continue
        inner = data[member.start : member.start + member.width]
        if member.type == 0x04:
            for position, entry in enumerate(elements_of(inner, f'array "{member.name}"')):
                if entry.name != str(position):
                    return (
                        f'array "{member.name}" has an element named "{entry.name}" where '
                        f'"{position}" belongs'
                    )
        nested = non_canonical_problem(inner)
        if nested is not None:
            return nested
    return None


def _read_value(
    member: MemberSpec,
    kind: MemberType,
    data: bytes,
    at: int,
    width: int,
    where: str,
    mode: Strictness,
    array_element: bool,
) -> Any:
    """One value of the table's type, read from ``at`` for exactly ``width`` bytes."""
    raw = data[at : at + width]
    if kind == "string":
        (length,) = struct.unpack_from("<i", raw, 0)
        if length < 1 or width != 4 + length or raw[-1] != 0:
            raise refuse_bytes(f"{where} is not a well-formed string")
        try:
            return raw[4:-1].decode("utf-8")
        except UnicodeDecodeError:
            raise refuse_bytes(f"{where} is not valid UTF-8") from None
    if kind == "int32":
        return struct.unpack_from("<i", raw, 0)[0]
    if kind == "int64":
        return struct.unpack_from("<q", raw, 0)[0]
    if kind == "double":
        return struct.unpack_from("<d", raw, 0)[0]
    if kind == "bool":
        if raw[0] not in (0, 1):
            raise refuse_bytes(f"{where} is a boolean written as 0x{raw[0]:x}, not 0 or 1")
        return raw[0] == 1
    if kind == "binary":
        if raw[4] != 0:
            raise refuse_bytes(
                f"{where} is binary of subtype {raw[4]}, and the wire writes subtype 0"
            )
        return bytes(raw[5:])
    if kind == "document":
        if member.element_document is not None and array_element:
            return read_canonical(member.element_document, bytes(raw), mode)
        if not is_framed_document(raw):
            raise refuse_bytes(f"{where} is not one BSON document")
        return bytes(raw)
    if kind == "array":
        return _read_array(member, raw, where, mode)
    raise ValueError(f"{where} is a typed value, which is read by read_canonical itself")


def _read_array(member: MemberSpec, raw: bytes, where: str, mode: Strictness) -> list[Any]:
    if not is_framed_document(raw):
        raise refuse_bytes(f"{where} is not one BSON array")
    if member.element is None:
        raise ValueError(f"the table of {where} gives no element type")
    element = member.element
    expected = _type_byte(element)
    values: list[Any] = []
    position = 4
    while position < len(raw) - 1:
        if raw[position] != expected:
            raise refuse_bytes(
                f"{where}[{len(values)}] has BSON type 0x{raw[position]:02x} "
                f"and the table says {element}"
            )
        name, start = _read_cstring(raw, position + 1, where)
        if name != str(len(values)):
            raise refuse_bytes(
                f'{where} has an element named "{name}" where "{len(values)}" belongs'
            )
        label = f"{where}[{len(values)}]"
        element_width = _width_of(expected, raw, start, label)
        values.append(_read_value(member, element, raw, start, element_width, label, mode, True))
        position = start + element_width
    return values


def read_canonical(document_name: str, data: bytes, mode: Strictness) -> dict[str, Any]:
    """Reads one canonical document against its table. A request is read exactly; a reply skips a
    top-level member the table does not know. Either way a member out of order or repeated, one of
    the wrong width or type, an optional member written at its zero, a required member missing, a
    short document and a byte after it are refused with a ProtocolError."""
    spec = document_spec(document_name)
    where = document_name
    if len(data) < 5:
        raise refuse_bytes(f"{where} is {len(data)} bytes and a document is at least 5")
    (stated,) = struct.unpack_from("<i", data, 0)
    if stated != len(data):
        raise refuse_bytes(
            f"{where} states {stated} bytes and {len(data)} arrived "
            "(cut short, or a byte after the document)"
        )
    if data[-1] != 0:
        raise refuse_bytes(f"{where} does not end in a zero byte")

    out: dict[str, Any] = {}
    names = [member.name for member in spec.members]
    next_index = 0
    position = 4

    def absent(up_to: int) -> None:
        for skipped in spec.members[next_index:up_to]:
            if not skipped.optional:
                raise refuse_bytes(f'{where} lacks the required member "{skipped.name}"')

    while position < len(data) - 1:
        kind = data[position]
        name, start = _read_cstring(data, position + 1, where)
        index = names.index(name) if name in names else -1
        width = _width_of(kind, data, start, f"{where}.{name}")
        if start + width > len(data) - 1:
            raise refuse_bytes(f"{where}.{name} runs past the end of the document")
        if index < 0:
            if mode == "request":
                raise refuse_bytes(
                    f'{where} has a member "{name}", which the table does not define. '
                    "A request has one byte layout"
                )
            position = start + width
            continue
        if index < next_index:
            raise refuse_bytes(
                f"{where}.{name} is out of order or repeated: the layout is {', '.join(names)}"
            )
        absent(index)
        member = spec.members[index]
        label = f"{where}.{member.name}"
        if member.type != "any" and kind != BSON_TYPE[member.type]:
            raise refuse_bytes(
                f"{label} has BSON type 0x{kind:02x} and the table says {member.type}: "
                "a widened or changed type is refused"
            )
        value: Any
        if member.type == "any":
            value = TypedBytes(kind, bytes(data[start : start + width]))
        else:
            value = _read_value(member, member.type, data, start, width, label, mode, False)
        if member.optional and not member.present_zero_written and _is_zero(member.type, value):
            raise refuse_bytes(
                f"{label} is optional and is absent, not written as {describe(value)}"
            )
        out[member.name] = value
        next_index = index + 1
        position = start + width
    absent(len(spec.members))
    return out


# ---- RING_LIST and RING_COUNT ------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class RingListRequest:
    """The RING_LIST request. A member left as None is absent on the wire."""

    database: str
    bucket: str
    # One BSON document of equality matches.
    filter: bytes | None = None
    # The scalar fields to return besides _id_, 1 to 64 names.
    fields: Sequence[str] | None = None
    # The page size; 0 and a negative value are carried to the node, which answers for them.
    limit: int | None = None
    cursor: bytes | None = None
    epoch: int | None = None
    local: bool | None = None
    # One mapping per expansion (field, database, bucket, fields, where) of ringExpandDoc.
    expand: Sequence[Mapping[str, Any]] | None = None


@dataclass(frozen=True, slots=True)
class RingCountRequest:
    """The RING_COUNT request."""

    database: str
    bucket: str
    filter: bytes | None = None


MAX_NAME: Final = LIMIT["MaxName"]
MAX_AFTER: Final = LIMIT["MaxAfter"]
MAX_FIELDS: Final = LIMIT["MaxFields"]
MAX_FIELD_NAME: Final = VALUE_RULES["field_name_max_bytes"]


def _members_of(request: RingListRequest | RingCountRequest) -> dict[str, Any]:
    return {field.name: getattr(request, field.name) for field in fields(request)}


def check_bucket_name(database: object, bucket: object) -> None:
    """The database name is judged before the bucket name, so a request with both wrong always
    names the database."""
    for what, name in (("database", database), ("bucket", bucket)):
        raw = utf8(name)
        size = -1 if raw is None else len(raw)
        if size < 1 or size > MAX_NAME:
            shown = "not text" if size < 0 else f"{size} bytes"
            raise refuse_request(
                f"the {what} name is {shown} and must be 1 to {MAX_NAME}. "
                f"Send the name 'show {what}s' lists"
            )


def _check_filter(filter_bytes: object) -> None:
    if filter_bytes is None:
        return
    framed = as_bytes(filter_bytes)
    if framed is None or not is_framed_document(framed):
        raise refuse_request(
            "the filter is not one valid BSON document. "
            'Send one document of equality matches such as {City: "Oslo"}'
        )


def check_field_names(member: str, names: object) -> None:
    """The names of a fields member: 1 to 64, each 1 to 255 bytes of text, none twice."""
    listed = as_sequence(names)
    if listed is None:
        raise refuse_request(
            f"{member} is an array of field names and {describe(names)} is not. "
            'Send a list such as ["Name"]'
        )
    if len(listed) == 0:
        raise refuse_request(
            f'{member} is empty. Send at least one field name such as ["Name"], '
            f"or leave {member} out to get every field"
        )
    if len(listed) > MAX_FIELDS:
        raise refuse_request(
            f"{member} has {len(listed)} names and at most {MAX_FIELDS} are taken. "
            f"Send the names you need, or leave {member} out to get every field"
        )
    seen: set[str] = set()
    for name in listed:
        if not isinstance(name, str):
            raise refuse_request(
                f"a name in {member} is {describe(name)} and a field name is text. "
                "Send names that 'describe bucket <name>' lists"
            )
        raw = utf8(name)
        if raw is None:
            raise refuse_request(f"a name in {member} is not valid UTF-8. Send field names as text")
        if not 1 <= len(raw) <= MAX_FIELD_NAME:
            raise refuse_request(
                f"a name in {member} is {len(raw)} bytes and a field name is "
                f"1 to {MAX_FIELD_NAME}. "
                "Send names that 'describe bucket <name>' lists"
            )
        if name in seen:
            raise refuse_request(f'{member} names "{name}" twice. Send each field name once')
        seen.add(name)


def encode_ring_list(request: RingListRequest) -> bytes:
    """The RING_LIST body for a request. It refuses what the wire refuses: a name outside 1 to 1021
    bytes, a filter that is not one document, fields that are empty, repeated or too many, a cursor
    past 2059 bytes, a negative epoch. The options trailer's own rules (expand) are the keyed-read
    unit's."""
    check_bucket_name(request.database, request.bucket)
    _check_filter(request.filter)
    if request.fields is not None:
        check_field_names("fields", request.fields)
    cursor = as_bytes(request.cursor)
    if cursor is not None and len(cursor) > MAX_AFTER:
        raise refuse_request(
            f"the list cursor is {len(cursor)} bytes and at most {MAX_AFTER} are taken"
        )
    epoch = as_int(request.epoch)
    if epoch is not None and epoch < 0:
        raise refuse_request(f"epoch is {epoch} and an epoch counts from 0")
    return write_canonical("ringListDoc", _members_of(request))


def encode_ring_count(request: RingCountRequest) -> bytes:
    """The RING_COUNT body for a request. A count takes no limit: a limited count is wrong."""
    check_bucket_name(request.database, request.bucket)
    _check_filter(request.filter)
    return write_canonical("ringCountDoc", _members_of(request))
