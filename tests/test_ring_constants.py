# SPDX-License-Identifier: Apache-2.0
"""The numbers and document tables of the ring wire are compiled into src/hoarddb/ring/_constants.py
from the shared corpus's driver-vectors/ring-constants.json, because the installed wheel ships
without the testdata directory. This holds the compiled copy to the file, so a constant the wire
module changes fails here until scripts/gen_ring_constants.py is run."""

from __future__ import annotations

from typing import Any

import gen_ring_constants
import ringvec
from hoarddb.ring import _constants as constants
from hoarddb.ring._tables import MemberSpec

FILE = ringvec.load_ring_constants()


def by_name(rows: list[dict[str, Any]]) -> dict[str, Any]:
    return {row["name"]: row["value"] for row in rows}


def member_as_json(member: MemberSpec) -> dict[str, Any]:
    """A member as the file spells it: only the keys the file carries."""
    out: dict[str, Any] = {"name": member.name, "type": member.type}
    for key in ("optional", "written_when_empty", "present_zero_written"):
        if getattr(member, key):
            out[key] = True
    if member.element is not None:
        out["element"] = member.element
    if member.element_document is not None:
        out["element_document"] = member.element_document
    return out


def test_constants_equal_ring_constants_json() -> None:
    assert FILE["format"] == constants.RING_CONSTANTS_FORMAT
    assert by_name(FILE["opcodes"]) == constants.OPCODE
    assert by_name(FILE["write_classes"]) == constants.WRITE_CLASS
    assert by_name(FILE["read_classes"]) == constants.READ_CLASS
    assert by_name(FILE["verbs"]) == constants.VERB
    assert by_name(FILE["update_operators"]) == constants.UPDATE_OPERATOR
    assert by_name(FILE["key_tags"]) == constants.KEY_TAG
    assert by_name(FILE["aggregate_kinds"]) == constants.AGGREGATE_KIND
    assert by_name(FILE["metrics"]) == constants.METRIC
    assert by_name(FILE["limits"]) == constants.LIMIT
    assert FILE["trailer"] == constants.TRAILER
    assert FILE["value_rules"] == constants.VALUE_RULES
    assert FILE["type_words"] == constants.TYPE_WORDS
    assert FILE["codes"] == constants.CODES
    assert {family: by_name(rows) for family, rows in FILE["words"].items()} == constants.WORDS


def test_every_canonical_document_table_equals_the_file_member_by_member_and_in_order() -> None:
    assert sorted(constants.DOCUMENTS) == sorted(document["name"] for document in FILE["documents"])
    for document in FILE["documents"]:
        spec = constants.DOCUMENTS[document["name"]]
        assert spec.name == document["name"]
        assert [member_as_json(member) for member in spec.members] == document["members"], (
            f"document {document['name']}"
        )


def test_the_numbers_the_codec_leans_on_are_what_the_wire_module_says() -> None:
    assert constants.OPCODE["OpRingList"] == 218
    assert constants.OPCODE["OpRingCount"] == 219
    assert constants.LIMIT["HeaderLen"] == 40
    assert constants.LIMIT["MaxEncodedID"] == 1024


def test_the_file_marks_the_pointer_members_whose_present_zero_is_written() -> None:
    members = {member.name: member for member in constants.DOCUMENTS["ringListDoc"].members}
    assert members["limit"].present_zero_written is True
    assert members["epoch"].present_zero_written is False


def test_the_compiled_file_is_what_the_generator_writes() -> None:
    """Editing _constants.py by hand, or changing the JSON without regenerating, fails here."""
    written = gen_ring_constants.render(FILE)
    assert constants.__file__ is not None
    with open(constants.__file__, encoding="utf-8") as compiled:
        assert compiled.read() == written, "run: python scripts/gen_ring_constants.py"
