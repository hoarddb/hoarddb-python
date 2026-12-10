# SPDX-License-Identifier: Apache-2.0
"""One corpus. The frozen vectors every driver is tested against live in clients/testdata/ in the
monorepo and in testdata/ at the repository root in the exported repository, where clients/python
is the root. This package keeps no copy of them, nor of the handbook beside them: a copy falls
behind the original and hides every change the server made since (it did: the drift test that
stood here failed). The exported repository is the one layout that carries the copy, and
tests/vectors.py.vector_directory() reads it there first.

The second test holds the corpus to a rule: every row is either run by a replay test of this
package or held for a stated reason, so a row added to the corpus fails here until someone says
which.
"""

from __future__ import annotations

from pathlib import Path

import pytest

import ringkeyedrows
import ringvec
import vectors


def test_the_corpus_is_read_where_it_lives_never_from_a_stale_copy() -> None:
    package_tree = vectors.ROOT / "testdata"
    shared_tree = vectors.ROOT.parent / "testdata"
    assert vectors.vector_directory("driver-vectors").parent in (package_tree, shared_tree)
    if shared_tree.is_dir():
        assert not package_tree.exists(), (
            f"{package_tree} exists: the shared original is {shared_tree}, and a second copy "
            "drifts from it. Delete this one."
        )
    handbook = vectors.ROOT / "handbook"
    assert not handbook.exists(), (
        f"{handbook} exists: the shared original is {vectors.ROOT.parent / 'handbook'}, and a "
        "second copy drifts from it. Delete this one."
    )


def test_the_vector_loaders_read_the_shared_corpus() -> None:
    corpus = vectors.vector_directory("driver-vectors").parent
    for loaded in (vectors.DRIVER_VECTORS, vectors.URI_VECTORS, vectors.BSON_CORPUS):
        assert loaded.is_relative_to(corpus), f"{loaded} is not under {corpus}"


def test_a_vector_folder_is_found_in_the_package_first_then_beside_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repository = tmp_path / "hoarddb-python"
    (repository / "testdata" / "driver-vectors").mkdir(parents=True)
    (tmp_path / "testdata" / "bson-vectors").mkdir(parents=True)
    monkeypatch.setattr(vectors, "ROOT", repository)
    assert vectors.vector_directory("driver-vectors") == repository / "testdata" / "driver-vectors"
    assert vectors.vector_directory("bson-vectors") == tmp_path / "testdata" / "bson-vectors"


def test_a_missing_vector_folder_names_both_places_it_looked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repository = tmp_path / "hoarddb-python"
    monkeypatch.setattr(vectors, "ROOT", repository)
    with pytest.raises(FileNotFoundError) as missing:
        vectors.vector_directory("trust-vectors")
    assert str(repository / "testdata" / "trust-vectors") in str(missing.value)
    assert str(tmp_path / "testdata" / "trust-vectors") in str(missing.value)


RING_HELD = "held: ring wire: a row no named ring test replays yet"

# The ring rows the value codec of unit 2 makes pass: the canonical documents of RING_LIST,
# RING_COUNT and the reply.
RING_CANONICAL = "run: tests/test_ring_canonical.py"

# The keyed request refusals the keyed codec of unit 3 decides on the bytes (and, for three, on the
# intent a typed call could form).
RING_KEYED = "run: tests/test_ring_keyed.py"

# The reply and error decoders of unit 3 (the replies of a list, a count and a keyed request).
RING_EXCHANGE = (
    "run: tests/test_ring_reply.py and tests/test_ring_errors.py, with the request of the row "
    "written by tests/test_ring_canonical.py or tests/test_ring_keyed.py"
)

# The topology rows of unit 4: the request and reply codec, the member blobs and the slot table.
RING_TOPOLOGY = "run: tests/test_ring_topology.py"

# The get-many rows of unit 4: the frame and its reply.
RING_GET_MANY = "run: tests/test_ring_get_many.py"

# The one keyed refusal of a many-element verb, which unit 4 decides on the bytes.
RING_VERB_ARG = "run: tests/test_ring_verb_arg.py"

# The batch rows of ring-inputs.json and v1.json: the frame codec and its replies.
RING_BATCH = "run: tests/test_ring_batch.py"

# The one topology reply a hand-written reader does not refuse: an integer written wider is read on
# purpose, as the Go decoder reads it (the test of test_ring_topology.py reads this row through).
WIDENED_INTEGER = (
    "held: topology-widened-integer: the node refuses a reply whose rf is not an int32, and this "
    "reader takes any integer width so a server one version ahead can widen one"
)

# The one reply row a canonical reader does not refuse: a member the table does not know is skipped
# (the test of test_ring_canonical.py reads this row through); no ring decoder refuses it.
LENIENT_UNKNOWN_MEMBER = (
    "held: lenient-unknown-member: a reply member the reader does not know is skipped"
)


# The login exchange and the pre-authentication PING of the ring connection (unit 5).
RING_AUTH = "run: tests/test_ring_auth_rows.py"


def ring_canonical_rule(row: dict[str, object]) -> str | None:
    """The ring rows a canonical document decides on its own bytes: refusals of a list or count
    request, and of a reply."""
    if row["kind"] != "refuse":
        return None
    refuse: dict[str, object] = row["refuse"]  # type: ignore[assignment]
    request: dict[str, object] = row.get("request") or {}  # type: ignore[assignment]
    name = str(row["name"])
    if refuse.get("direction") == "request" and request.get("opcode") in (218, 219):
        return RING_CANONICAL
    if refuse.get("direction") == "request" and request.get("opcode") == 220:
        return RING_KEYED
    if refuse.get("direction") == "request" and request.get("opcode") == 224:
        return RING_BATCH
    if refuse.get("direction") == "reply" and name.startswith("ring batch reply refused:"):
        return RING_BATCH
    if refuse.get("direction") == "reply" and name == "ring reply refused: an extra member":
        return LENIENT_UNKNOWN_MEMBER
    if refuse.get("direction") == "reply" and name.startswith("ring reply refused:"):
        return RING_CANONICAL
    return None


def _class_of_input(row: dict[str, object]) -> int:
    form: dict[str, dict[str, int]] = row["input"]  # type: ignore[assignment]
    return (form.get("write") or form["read"])["class"]


# The class of every RING_KEYED request of ring-inputs.json, by its bytes; a request with no input
# row is not one a typed call forms.
_INPUT_ROWS: list[dict[str, object]] = ringvec.load_ring_inputs()["rows"]
KEYED_CLASS_OF_REQUEST: dict[str, int] = {
    str(row["payload_hex"]): _class_of_input(row) for row in _INPUT_ROWS if row["opcode"] == 220
}
LIST_OR_COUNT_REQUESTS: set[str] = {
    str(row["payload_hex"]) for row in _INPUT_ROWS if row["opcode"] in (218, 219)
}


def ring_exchange_rule(row: dict[str, object]) -> str | None:
    """An exchange of a list, a count or a keyed request that this package writes and whose answer
    it decodes."""
    request: dict[str, object] = row.get("request") or {}  # type: ignore[assignment]
    response: dict[str, object] = row.get("response") or {}  # type: ignore[assignment]
    opcode = request.get("opcode")
    payload = str(request.get("payload_hex") or "")
    if row["kind"] != "exchange" or response.get("opcode") not in (223, 162):
        return None
    if opcode == 224:
        return RING_BATCH
    if opcode in (218, 219) and payload in LIST_OR_COUNT_REQUESTS:
        return RING_EXCHANGE
    klass = KEYED_CLASS_OF_REQUEST.get(payload)
    if opcode == 220 and klass in ringkeyedrows.KEYED_CLASSES_OF_UNIT_3:
        return RING_EXCHANGE
    return None


def ring_unit4_rule(row: dict[str, object]) -> str | None:
    """The topology and get-many rows, and the one keyed refusal of a many-element verb."""
    request: dict[str, object] = row.get("request") or {}  # type: ignore[assignment]
    opcode = request.get("opcode")
    name = str(row["name"])
    if row["kind"] == "refuse":
        refuse: dict[str, object] = row["refuse"]  # type: ignore[assignment]
        if refuse.get("direction") == "request":
            if opcode == 222:
                return RING_TOPOLOGY
            if opcode == 225:
                return RING_GET_MANY
        if refuse.get("direction") == "reply" and name.startswith("ring topology reply refused:"):
            if name == "ring topology reply refused: a widened integer":
                return WIDENED_INTEGER
            return RING_TOPOLOGY
    if row["kind"] == "exchange":
        if opcode == 222:
            return RING_TOPOLOGY
        if opcode == 225:
            return RING_GET_MANY
        if name == "ring store: push many refused, more than 1000 elements":
            return RING_VERB_ARG
    return None


def rule_for(row: dict[str, object]) -> str | None:
    """The rule for one row, 'run: ...' or 'held: ...'; the first match wins."""
    group = row["group"]
    if group == "ring":
        return (
            ring_canonical_rule(row) or ring_exchange_rule(row) or ring_unit4_rule(row) or RING_HELD
        )
    if group == "frame":
        return "run: tests/test_frame.py"
    if group == "decode":
        return (
            "held: the decode rows carry the ring's error and AUTH_FAIL frames; the ring "
            "decoders of unit 3 replay them (the earlier wire's own replay went with it)"
        )
    if group == "trust":
        return "run: tests/test_trust_der.py and tests/test_known_servers.py"
    if group in ("auth", "session"):
        return RING_AUTH
    return None


def test_every_row_of_the_corpus_is_run_or_held_by_a_rule() -> None:
    rows = vectors.driver_vectors()
    assert len(rows) >= 300, f"expected the whole corpus, read {len(rows)} rows"
    unruled = [f"{row['group']}/{row['name']}" for row in rows if rule_for(row) is None]
    assert unruled == [], "rows with no rule: add the group to rule_for() as run or held, and why"
    held = [row for row in rows if str(rule_for(row)).startswith("held")]
    assert len(rows) - len(held) > 0, "no row is run: the package replays none of the corpus"


def test_the_ring_rows_run_are_the_ones_this_package_replays_and_answers() -> None:
    ring = [row for row in vectors.driver_vectors() if row["group"] == "ring"]
    run = [row for row in ring if str(rule_for(row)).startswith("run")]
    assert len(run) == 151, f"ring rows run: {[row['name'] for row in run]}"
    refusals = [row for row in run if row["kind"] == "refuse"]
    assert len(refusals) == 50
    requests = [row for row in refusals if row["refuse"]["direction"] == "request"]
    assert len(requests) == 35, "list, count, keyed, batch, topology and get-many requests"
    assert len([row for row in requests if row["request"]["opcode"] == 220]) == 8, "keyed"
    assert len([row for row in requests if row["request"]["opcode"] == 222]) == 4, "topology"
    assert len([row for row in requests if row["request"]["opcode"] == 225]) == 5, "get-many"
    replies = [row for row in refusals if row["refuse"]["direction"] == "reply"]
    assert len(replies) == 15, (
        "four of a list or count, five of a keyed or batch request and ten of a topology"
    )
    exchanges = [row for row in run if row["kind"] == "exchange"]
    assert len(exchanges) == 101, "exchanges whose request this driver writes or refuses"
    assert len([row for row in exchanges if row["response"]["opcode"] == 162]) == 35, "errors"
    assert len([row for row in exchanges if row["request"]["opcode"] == 222]) == 5, "topology"
    assert len([row for row in exchanges if row["request"]["opcode"] == 225]) == 11, "get-many"


def test_the_ring_rows_held_are_the_ones_the_units_after_4_run_and_the_widened_integer() -> None:
    ring = [row for row in vectors.driver_vectors() if row["group"] == "ring"]
    held = {
        str(row["name"]): str(rule_for(row))
        for row in ring
        if str(rule_for(row)).startswith("held")
    }
    widened = "ring topology reply refused: a widened integer"
    assert held[widened].startswith("held: topology-widened-integer:")
    assert len(held) == len(ring) - 151


def test_every_test_file_a_run_rule_names_exists() -> None:
    import re

    rules = [
        RING_CANONICAL,
        RING_KEYED,
        RING_EXCHANGE,
        RING_TOPOLOGY,
        RING_GET_MANY,
        RING_VERB_ARG,
        RING_BATCH,
        RING_AUTH,
        "run: tests/test_frame.py",
        "run: tests/test_trust_der.py and tests/test_known_servers.py",
    ]
    for rule in rules:
        for name in re.findall(r"tests/(test_\w+\.py)", rule):
            assert (vectors.ROOT / "tests" / name).is_file(), f"{rule} names {name}, which is gone"


def test_the_auth_and_session_rows_are_run_by_the_ring_login_and_connection() -> None:
    rows = [row for row in vectors.driver_vectors() if row["group"] in ("auth", "session")]
    assert len(rows) == 11, "ten login exchanges and one ping"
    held = [str(row["name"]) for row in rows if str(rule_for(row)).startswith("held")]
    assert held == [], "every auth and session row is run now that the ring connection logs in"
    assert (vectors.ROOT / "tests" / "test_ring_auth_rows.py").is_file()
