# SPDX-License-Identifier: Apache-2.0
"""The payload of an ERROR frame on the ring: {code: int32, message: string, detail?: document,
write_outcome?: string}, in that order. It is read strictly for the shape (order, types, a
duplicated member, a detail the code has no shape for, a write_outcome that is empty, outside the
three words or not last) and leniently for two things a newer server may do: add a member this
reader does not know, and send a code this reader does not list, which is kept as a number with the
server's own text. The text is never refused for its bytes: it is made safe to print.
"""

from __future__ import annotations

import json
import struct
import unicodedata
from dataclasses import dataclass, fields
from typing import Any, Final, Literal

from hoarddb.ring._canonical import RawElement, document_problem, elements_of, read_canonical
from hoarddb.ring._constants import CODES, DOCUMENTS, LIMIT, WORDS
from hoarddb.ring._refusal import refuse_bytes

# What a server knows about the write an error answers, from the write_outcome member.
RingWriteOutcome = Literal["not_applied", "applied", "unknown"]

# The most message bytes the wire takes.
MAX_MESSAGE: Final = 1 << 16
MAX_PAYLOAD: Final = LIMIT["MaxRingErrorPayload"]
MAX_NODE_TEXT: Final = LIMIT["MaxNodeText"]
SLOTS: Final = LIMIT["Slots"]
INT32_MAX: Final = 2**31 - 1
# An error payload nests the document and its detail.
DEPTH: Final = 2

OUTCOME_WORDS: Final = tuple(WORDS["error_write_outcome"].values())

_CODE_NAMES: Final = {entry["value"]: entry["name"] for entry in CODES}

# The detail document each code defines; a code not listed here has no detail.
DETAIL_DOCUMENT: Final = {
    "NOT_OWNER": "notOwnerDetailDoc",
    "STALE_EPOCH": "staleEpochDetailDoc",
    "OWNER_DOWN": "ownerDownDetailDoc",
    "NO_QUORUM": "noQuorumDetailDoc",
    "LEASE_LAPSED": "leaseLapsedDetailDoc",
    "RF_UNSUPPORTED": "rfUnsupportedDetailDoc",
    "NOT_FOUND": "notFoundDetailDoc",
}

# The order of the members an error payload has.
ORDER: Final = ("code", "message", "detail", "write_outcome")


@dataclass(frozen=True, slots=True)
class RingErrorDetail:
    """The structured detail of the codes that define one. A member a code's shape does not use is
    None. The names are the wire's."""

    owner: str | None = None
    owner_addr: str | None = None
    epoch: int | None = None
    slot: int | None = None
    missing_slots: int | None = None
    voters: int | None = None
    answered: int | None = None
    node: str | None = None
    lapsed_ms: int | None = None
    rf: int | None = None
    data_members: int | None = None
    # NOT_FOUND of a document that exists but is past its expire time.
    expired: bool | None = None

    def members(self) -> dict[str, Any]:
        """The members this detail carries, by their wire names."""
        present = {member.name: getattr(self, member.name) for member in fields(self)}
        return {name: value for name, value in present.items() if value is not None}


@dataclass(frozen=True, slots=True)
class RingErrorFrame:
    """One decoded ERROR payload."""

    # The registered ring code, or the number a newer server sent.
    code: int
    # The server's text, escaped where it could not be printed safely.
    message: str
    detail: RingErrorDetail | None = None
    # The word of the member, or None when the member is absent. Absent is never "not applied".
    write_outcome: RingWriteOutcome | None = None


def ring_code_name(code: int) -> str | None:
    """The name of a registered code, or None for a number this reader does not list."""
    return _CODE_NAMES.get(code)


def is_registered_ring_code(code: int) -> bool:
    """Whether the registry lists ``code``."""
    return code in _CODE_NAMES


# ---- the text ----------------------------------------------------------------------------------


def _code_point_at(data: bytes, at: int) -> tuple[int, int] | None:
    """The code point at ``at`` and how many bytes it took, or None when the bytes there are not
    valid UTF-8."""
    lead = data[at]
    if lead < 0x80:
        return lead, 1
    width = 4 if lead >= 0xF0 else 3 if lead >= 0xE0 else 2 if lead >= 0xC2 else 0
    if width == 0 or lead > 0xF4 or at + width > len(data):
        return None
    try:
        return ord(data[at : at + width].decode("utf-8")), width
    except UnicodeDecodeError:
        return None


def display_text(data: bytes) -> str:
    """Makes a message safe to print without refusing the frame it came on: control characters
    other than newline and tab and every byte that is not valid UTF-8 become \\xNN; format
    characters (the bidirectional controls, zero-width characters, the byte order mark) and the
    line and paragraph separators become \\uNNNN (\\UNNNNNNNN above U+FFFF). A newline and a tab
    stay."""
    out: list[str] = []
    at = 0
    while at < len(data):
        decoded = _code_point_at(data, at)
        if decoded is None:
            out.append(f"\\x{data[at]:02x}")
            at += 1
            continue
        point, width = decoded
        character = chr(point)
        at += width
        if point in (0x0A, 0x09):
            out.append(character)
        elif point < 0x20 or 0x7F <= point <= 0x9F:
            out.append(f"\\x{point:02x}")
        elif point in (0x2028, 0x2029) or unicodedata.category(character) == "Cf":
            out.append(f"\\U{point:08x}" if point > 0xFFFF else f"\\u{point:04x}")
        else:
            out.append(character)
    return "".join(out)


# ---- the members -------------------------------------------------------------------------------


def _string_bytes(payload: bytes, element: RawElement, what: str) -> bytes:
    if element.type != 0x02:
        raise refuse_bytes(f"{what} of an error payload is not a string")
    (length,) = struct.unpack_from("<i", payload, element.start)
    if length < 1 or element.width != 4 + length or payload[element.start + element.width - 1] != 0:
        raise refuse_bytes(f"{what} of an error payload is not a well-formed string")
    return payload[element.start + 4 : element.start + element.width - 1]


def _strict_text(data: bytes) -> str | None:
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        return None


def _write_outcome_member(payload: bytes, elements: list[RawElement]) -> RingWriteOutcome | None:
    """Refuses a write_outcome that is not a string, is empty or outside the three words, or is
    not the last member."""
    index = next(
        (position for position, found in enumerate(elements) if found.name == "write_outcome"),
        -1,
    )
    if index < 0:
        return None
    element = elements[index]
    first, second, third = OUTCOME_WORDS
    words = f"{first}, {second} or {third}"
    if element.type != 0x02:
        raise refuse_bytes(f"write_outcome is not a string; it is one of {words}")
    word = _strict_text(_string_bytes(payload, element, "write_outcome"))
    if word is None or word not in OUTCOME_WORDS:
        shown = json.dumps(word if word is not None else "(not text)", ensure_ascii=False)
        raise refuse_bytes(f"write_outcome {shown} is not one of {words}")
    if index != len(elements) - 1:
        raise refuse_bytes(
            "write_outcome must be the last member of an error payload, after detail"
        )
    outcome: RingWriteOutcome = word  # type: ignore[assignment]
    return outcome


def _check_text(name: str, text: object, required: bool) -> None:
    size = len(str(text).encode("utf-8", "replace"))
    if required and size == 0:
        raise refuse_bytes(f"detail {name} is empty; name the node")
    if size > MAX_NODE_TEXT:
        raise refuse_bytes(f"detail {name} is {size} bytes and at most {MAX_NODE_TEXT} are taken")


def _check_count(name: str, number: object, maximum: int) -> None:
    if not isinstance(number, int) or number < 0 or number > maximum:
        raise refuse_bytes(f"detail {name} is {number} and must be 0 to {maximum}")


def _non_negative_epoch(epoch: object) -> int:
    if isinstance(epoch, int) and epoch >= 0:
        return epoch
    raise refuse_bytes(f"detail epoch is {epoch} and an epoch counts from 0")


def _slot_of(slot: object) -> int:
    if not isinstance(slot, int) or slot < 0 or slot >= SLOTS:
        raise refuse_bytes(f"detail slot {slot} is outside 0 to {SLOTS - 1}")
    return slot


def _read_detail(code_name: str, data: bytes) -> RingErrorDetail:
    """The detail of ``code_name``, read by the shape of its code and held to the rules of the
    wire."""
    document_name = DETAIL_DOCUMENT.get(code_name)
    if document_name is None:
        raise refuse_bytes(f"{code_name} has no detail shape, yet the payload carries one")
    if document_name not in DOCUMENTS:
        raise ValueError(
            f"the ring constants hold no document named {document_name}; "
            "run scripts/gen_ring_constants.py"
        )
    read = read_canonical(document_name, data, "request")
    if code_name == "NOT_OWNER":
        _check_text("owner", read["owner"], True)
        _check_text("owner_addr", read.get("owner_addr"), False)
        return RingErrorDetail(
            owner=read["owner"],
            owner_addr=read.get("owner_addr"),
            epoch=_non_negative_epoch(read["epoch"]),
            slot=_slot_of(read["slot"]),
        )
    if code_name == "STALE_EPOCH":
        _check_text("owner", read["owner"], True)
        _check_text("owner_addr", read.get("owner_addr"), False)
        return RingErrorDetail(
            owner=read["owner"],
            owner_addr=read.get("owner_addr"),
            epoch=_non_negative_epoch(read["epoch"]),
        )
    if code_name == "OWNER_DOWN":
        _check_text("owner", read["owner"], True)
        _check_count("missing_slots", read["missing_slots"], INT32_MAX)
        return RingErrorDetail(owner=read["owner"], missing_slots=read["missing_slots"])
    if code_name == "NO_QUORUM":
        _check_count("voters", read["voters"], INT32_MAX)
        _check_count("answered", read["answered"], INT32_MAX)
        return RingErrorDetail(voters=read["voters"], answered=read["answered"])
    if code_name == "LEASE_LAPSED":
        _check_text("node", read["node"], True)
        _check_count("lapsed_ms", read["lapsed_ms"], INT32_MAX)
        return RingErrorDetail(node=read["node"], lapsed_ms=read["lapsed_ms"])
    if code_name == "RF_UNSUPPORTED":
        for name in ("rf", "voters", "data_members"):
            _check_count(name, read[name], INT32_MAX)
        return RingErrorDetail(
            rf=read["rf"], voters=read["voters"], data_members=read["data_members"]
        )
    if read.get("expired") is not True:
        raise refuse_bytes(
            "a NOT_FOUND carries the detail {expired: true} or none: {expired: false} would be a "
            "second spelling of a plain miss. Send the message alone"
        )
    return RingErrorDetail(expired=True)


# ---- the frame ---------------------------------------------------------------------------------


def decode_ring_error_frame(payload: bytes) -> RingErrorFrame:
    """Reads the payload of an ERROR frame. It refuses a payload that is not one document of the
    layout above, over the size the wire takes, nested deeper than the document and its detail,
    with a duplicated or misplaced member, an empty message, a code outside 0 to 65535, or a
    write_outcome that is not one of the three words or not last. A member it does not know is
    skipped, and a code it does not list keeps its number, its message and no detail."""
    if len(payload) > MAX_PAYLOAD:
        raise refuse_bytes(
            f"an error payload is {len(payload)} bytes and at most {MAX_PAYLOAD} are taken"
        )
    elements = elements_of(payload, "an error payload")
    problem = document_problem(payload, DEPTH)
    if problem is not None:
        raise refuse_bytes(f"an error payload is not a valid BSON document: {problem}")
    names: set[str] = set()
    for element in elements:
        if element.name in names:
            raise refuse_bytes(
                f'an error payload names "{element.name}" twice. Each member is written once'
            )
        names.add(element.name)
    write_outcome = _write_outcome_member(payload, elements)
    known = [element for element in elements if element.name in ORDER]
    previous = -1
    for element in known:
        position = ORDER.index(element.name)
        if position < previous:
            raise refuse_bytes(
                "an error payload does not have the canonical layout: "
                f'"{element.name}" is out of order (code, message, then detail, then write_outcome)'
            )
        previous = position
    code_element = next((element for element in known if element.name == "code"), None)
    message_element = next((element for element in known if element.name == "message"), None)
    if code_element is None or message_element is None:
        raise refuse_bytes("an error payload needs a code and a message, in that order")
    if code_element.type != 0x10:
        raise refuse_bytes("the code of an error payload is not an int32")
    (code,) = struct.unpack_from("<i", payload, code_element.start)
    if code < 0 or code > 0xFFFF:
        raise refuse_bytes(f"error code {code} is outside 0 to 65535")
    message_bytes = _string_bytes(payload, message_element, "the message")
    if len(message_bytes) == 0:
        raise refuse_bytes("an error needs a message that names the thing and the fix")
    if len(message_bytes) > MAX_MESSAGE:
        raise refuse_bytes(
            f"the error message is {len(message_bytes)} bytes and at most {MAX_MESSAGE} are taken"
        )
    detail: RingErrorDetail | None = None
    detail_element = next((element for element in known if element.name == "detail"), None)
    if detail_element is not None:
        if detail_element.type != 0x03:
            raise refuse_bytes("the detail of an error payload is not a document")
        name = ring_code_name(code)
        # A code this reader does not list has a detail with no known shape: left out, not refused.
        if name is not None:
            start = detail_element.start
            detail = _read_detail(name, payload[start : start + detail_element.width])
    return RingErrorFrame(code, display_text(message_bytes), detail, write_outcome)
