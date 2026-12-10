# SPDX-License-Identifier: Apache-2.0
"""The differential check of unit 14: seeded ring requests, encoded by this driver and by ringvec,
the Go codec that writes the wire, and compared byte for byte.

The seed is fixed, so the 20,000 requests are the same on every run and a failure names one of
them. The inputs are in ringvec's own input format (the one `ring-inputs.json` holds), and the
Python side reads them through the same reader the vector replay uses, so the two encoders are
given the same data and nothing is compared against a second hand-written expectation.

What the check holds is the layout of a request: the prologue, the class byte, the header, the
form of the class, the guard trailer, the options trailer and the get-many framing. A field value
goes in as the bytes the value codec wrote (`value_hex`), which is what the wire's own request
format holds, so the encoding of a value is not part of this comparison; the frozen rows of
`ring-inputs.json` and the value tests are its reference.

`ringvec` is the command in `clients/wire/cmd/ringvec` (S2). `RINGVEC_BIN` names one to use; with
no binary the check builds it from the tree with `go build`, and without a Go toolchain the test
skips with the way to build it.
"""

from __future__ import annotations

import datetime
import decimal
import functools
import json
import os
import random
import shutil
import subprocess
import tempfile
import uuid
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

from hoarddb._bson import serialize
from hoarddb.ring import RingFieldDecl
from hoarddb.ring._admin import encode_create_bucket, encode_create_database
from hoarddb.ring._canonical import (
    RingCountRequest,
    RingListRequest,
    encode_ring_count,
    encode_ring_list,
)
from hoarddb.ring._describe import encode_describe_bucket
from hoarddb.ring._get_many import RingGetManyRequest, encode_ring_get_many
from hoarddb.ring._keyed import encode_ring_keyed
from hoarddb.ring._primitives import Prologue, encode_string_id
from hoarddb.ring._values import (
    binary_value,
    decimal_value,
    object_id,
    regex,
    timestamp,
    typed_value,
    uuid_value,
)
from ringkeyedrows import keyed_request_of, read_of

# The seed and the count the unit names. Neither changes: a request that fails is reproduced by
# running the test again, and the only way to change what is compared is to change this number of
# requests and the unit with it.
SEED: Final = 20261208
COUNT: Final = 20_000

RING_KEYED: Final = 220
RING_LIST: Final = 218
RING_COUNT: Final = 219
RING_ADMIN: Final = 221
RING_GET_MANY: Final = 225

INSERT: Final = 0x01
UPDATE: Final = 0x02
UPSERT: Final = 0x03
DELETE: Final = 0x04
STORE_VERB: Final = 0x05
CLAIM: Final = 0x06
ACK: Final = 0x07
RELEASE: Final = 0x08
EXTEND: Final = 0x09
GET: Final = 0x81
PEEK: Final = 0x82
STORE_LIST: Final = 0x83
STORE_COUNT: Final = 0x84
LEASE_GET: Final = 0x87
STORE_GET: Final = 0x88
GET_FIELDS: Final = 0x89

SCALAR_WORDS: Final = (
    "string",
    "int32",
    "int",
    "double",
    "bool",
    "datetime",
    "binary",
    "decimal",
    "number",
    "any",
    "object",
    "array",
    "null",
    "bsontimestamp",
    "regex",
    "uuid",
    "objectid",
)

# Alphanumeric names: a bucket name is 1 to 1021 bytes and a field name is a word, and neither
# check has anything to say about these.
ALPHABET: Final = "abcdefghijklmnopqrstuvwxyz0123456789"
MAX_KEYS: Final = 8


@dataclass(frozen=True)
class Seeded:
    """One generated request: what it is, the ringvec input, and this driver's encoding of it."""

    name: str
    opcode: int
    input: dict[str, Any]
    payload: bytes


@dataclass(frozen=True)
class Mismatch:
    """One request whose two encodings differ, or which ringvec refused."""

    name: str
    reference: str
    driver: str
    note: str


def seeded_requests(count: int = COUNT) -> list[Seeded]:
    """``count`` requests from the fixed seed, one form after another so every form is exercised

    The first ``count`` entries of a fixed generator list, indexed by position: the same call
    returns the same requests, and every form appears within the first few.
    """
    rng = random.Random(SEED)
    builders = _builders()
    requests: list[Seeded] = []
    for index in range(count):
        requests.append(builders[index % len(builders)](rng, index))
    return requests


# ---- the input format ------------------------------------------------------------------------


def _name(rng: random.Random, prefix: str, length: int = 8) -> str:
    return prefix + "".join(rng.choice(ALPHABET) for _ in range(length))


def _prologue(rng: random.Random) -> dict[str, int]:
    return {
        "epoch": rng.getrandbits(64),
        "state_seq": rng.getrandbits(64),
        # A client sets no deadline; a write's deadline may be anything a uint32 holds.
        "deadline_ms": rng.choice([0, rng.getrandbits(32)]),
    }


def _target(rng: random.Random) -> dict[str, Any]:
    return {
        "bucket_id": rng.getrandbits(64),
        "decl_version": rng.randrange(1, 1 << 20),
        "schema_seen": rng.randrange(1, 1 << 20),
        "id_hex": encode_string_id(_name(rng, "id")).hex(),
    }


def _value(rng: random.Random) -> bytes:
    """A typed value of a declared word: its type byte and the value, as the wire holds it."""
    word = rng.choice(SCALAR_WORDS)
    value: object
    if word == "string":
        value = _name(rng, "text", rng.randrange(0, 12))
    elif word == "int32":
        value = rng.randrange(-(1 << 31), 1 << 31)
    elif word == "int":
        value = rng.randrange(-(1 << 63), 1 << 63)
    elif word == "double":
        value = rng.uniform(-1e9, 1e9)
    elif word == "bool":
        value = rng.choice([True, False])
    elif word == "datetime":
        value = datetime.datetime.fromtimestamp(rng.randrange(0, 1 << 31), tz=datetime.UTC)
    elif word == "binary":
        value = binary_value(bytes(rng.getrandbits(8) for _ in range(rng.randrange(0, 8))), 0)
    elif word == "decimal":
        value = decimal_value(
            decimal.Decimal(f"{rng.randrange(-9999, 9999)}.{rng.randrange(0, 99)}")
        )
    elif word == "object":
        value = {"n": rng.randrange(0, 100), "s": _name(rng, "v", 4)}
    elif word == "array":
        value = [rng.randrange(0, 100), _name(rng, "v", 4)]
    elif word == "null":
        value = None
    elif word == "bsontimestamp":
        value = timestamp(rng.randrange(0, 1 << 31), rng.randrange(0, 1000))
    elif word == "regex":
        value = regex("^" + _name(rng, "", 3), rng.choice(["", "i", "m"]))
    elif word == "uuid":
        value = uuid_value(str(uuid.UUID(int=rng.getrandbits(128), version=4)))
    elif word == "objectid":
        value = object_id(f"{rng.getrandbits(96):024x}")
    elif word == "number":
        value = rng.choice([rng.randrange(0, 100), rng.uniform(-1e6, 1e6), _name(rng, "n", 3)])
    else:  # any
        value = rng.choice(
            [{"n": rng.randrange(0, 100)}, [rng.randrange(0, 10)], _name(rng, "a", 3)]
        )
    return typed_value(word, value, "Field")


def _id_value(target: dict[str, Any]) -> str:
    """The id as a typed value: the `_id_` of a string id is an `any` that holds a string."""
    return typed_value("any", _decode_id(target["id_hex"]), "_id_").hex()


def _decode_id(encoded_id: str) -> str:
    """The text of an encoded string-id component (tag 0x50, the text, then 00 00)."""
    raw = bytes.fromhex(encoded_id)
    assert raw[0] == 0x50 and raw.endswith(b"\x00\x00"), "the seeded ids are string ids"
    return raw[1:-2].decode("utf-8")


def _fields(rng: random.Random, how_many: int) -> list[dict[str, Any]]:
    ids = rng.sample(range(2, 40), how_many)
    return [{"id": field_id, "value_hex": _value(rng).hex()} for field_id in ids]


def _guard(rng: random.Random) -> list[dict[str, Any]]:
    ids = sorted(rng.sample(range(2, 40), rng.randrange(0, 4)))
    return [{"id": field_id, "value_hex": _value(rng).hex()} for field_id in ids]


def _key(rng: random.Random) -> str:
    return _name(rng, "key", rng.randrange(1, 10))


def _lease(rng: random.Random) -> str:
    # A claim returns a lease id, and an all-zero lease is what "nothing to lease" returns; a
    # lease_get refuses it, so the seeded leases are never all zeros.
    return bytes([rng.randrange(1, 256), *(rng.randrange(0, 256) for _ in range(15))]).hex()


def _verb_arg(rng: random.Random, verb: int) -> bytes:
    argument: dict[str, Any]
    if verb == 1:  # push
        argument = {"v": {"item": _name(rng, "e", 5)}}
    elif verb == 2:  # pop
        argument = {"n": rng.randrange(1, 101)}
    elif verb == 3:  # take
        argument = {"k": _key(rng)}
    elif verb == 4:  # put
        argument = {"k": _key(rng), "v": {"n": rng.randrange(0, 100)}}
    else:  # 5, inc
        argument = {"k": _key(rng), "v": {"n": rng.randrange(-100, 100)}}
    return serialize(argument)


def _options(rng: random.Random, *, with_field: bool) -> dict[str, Any]:
    """A read's options trailer: local, expand, or both."""
    form: dict[str, Any] = {}
    if rng.random() < 0.5:
        form["local"] = True
    if rng.random() < 0.6:
        expand: list[dict[str, Any]] = []
        for _ in range(rng.randrange(1, 3)):
            entry: dict[str, Any] = {}
            if with_field:
                entry["field"] = _name(rng, "F", 4)
            if rng.random() < 0.5:
                entry["database"] = _name(rng, "db", 4)
                entry["bucket"] = _name(rng, "B", 4)
            if rng.random() < 0.5:
                entry["fields"] = [_name(rng, "F", 4) for _ in range(rng.randrange(1, 3))]
            if rng.random() < 0.5:
                entry["where"] = {"City": _name(rng, "c", 4)}
            expand.append(entry)
        form["expand"] = expand
    return form


# ---- the keyed forms -------------------------------------------------------------------------


def _keyed(rng: random.Random, index: int, klass: int, body: dict[str, Any]) -> Seeded:
    target = _target(rng)
    if klass < GET:
        form = body
        form.update(target)
        write = form
        request_form = {"opcode": RING_KEYED, "prologue": _prologue(rng), "write": write}
        payload = encode_ring_keyed(keyed_request_of(request_form))
        return Seeded(f"keyed write 0x{klass:02x} #{index}", RING_KEYED, request_form, payload)
    read = body
    read.update(target)
    request_form = {"opcode": RING_KEYED, "prologue": _prologue(rng), "read": read}
    payload = encode_ring_keyed(keyed_request_of(request_form))
    return Seeded(f"keyed read 0x{klass:02x} #{index}", RING_KEYED, request_form, payload)


def _insert_full(rng: random.Random, index: int, klass: int) -> Seeded:
    target = _target(rng)
    body: dict[str, Any] = {
        "class": klass,
        "id_value_hex": _id_value(target),
        "fields": _fields(rng, rng.randrange(0, 6)),
        **target,
    }
    request_form = {"opcode": RING_KEYED, "prologue": _prologue(rng), "write": body}
    payload = encode_ring_keyed(keyed_request_of(request_form))
    return Seeded(f"keyed write 0x{klass:02x} #{index}", RING_KEYED, request_form, payload)


def _update(rng: random.Random, index: int) -> Seeded:
    ids = rng.sample(range(2, 40), rng.randrange(0, 6))
    fields = [
        {
            "id": field_id,
            "op": op,
            # A rename (op 9) names the field to move the value to, two bytes; any other update
            # code carries a typed value.
            "value_hex": (
                bytes(rng.getrandbits(8) for _ in range(2)).hex() if op == 9 else _value(rng).hex()
            ),
        }
        for field_id in ids
        for op in [rng.randrange(1, 10)]
    ]
    body: dict[str, Any] = {"class": UPDATE, "fields": fields, "guard": _guard(rng)}
    body["return"] = rng.randrange(0, 3)
    return _keyed(rng, index, UPDATE, body)


def _delete(rng: random.Random, index: int) -> Seeded:
    body: dict[str, Any] = {"class": DELETE, "guard": _guard(rng)}
    # A delete cannot return the document after it is gone, so its return is none or before.
    body["return"] = rng.choice([0, 2])
    return _keyed(rng, index, DELETE, body)


def _store_verb(rng: random.Random, index: int) -> Seeded:
    verb = rng.randrange(1, 6)
    body = {
        "class": STORE_VERB,
        "fields": [
            {"id": rng.randrange(2, 40), "verb": verb, "value_hex": _verb_arg(rng, verb).hex()}
        ],
    }
    return _keyed(rng, index, STORE_VERB, body)


def _claim(rng: random.Random, index: int) -> Seeded:
    body = {
        "class": CLAIM,
        "fields": [{"id": rng.randrange(2, 40)}],
        "count": rng.randrange(1, 1 << 16),
    }
    return _keyed(rng, index, CLAIM, body)


def _lease_write(rng: random.Random, index: int, klass: int) -> Seeded:
    body: dict[str, Any] = {
        "class": klass,
        "fields": [{"id": rng.randrange(2, 40)}],
        "lease_hex": _lease(rng),
    }
    if klass == EXTEND:
        body["until"] = rng.randrange(1, 1 << 63)
    return _keyed(rng, index, klass, body)


def _read(rng: random.Random, index: int, klass: int) -> Seeded:
    body: dict[str, Any] = {"class": klass}
    if klass in (GET, STORE_LIST, GET_FIELDS):
        options = _options(rng, with_field=klass != STORE_LIST)
        if options:
            body["options"] = options
    if klass == STORE_GET:
        body["field_id"] = rng.randrange(1, 1 << 16)
        body["key"] = _key(rng)
    elif klass == GET_FIELDS:
        body["fields"] = [_name(rng, "F", 4) for _ in range(rng.randrange(1, 6))]
    elif klass == PEEK:
        body["field_id"] = rng.randrange(1, 1 << 16)
        body["limit"] = rng.randrange(1, 101)
    elif klass == STORE_LIST:
        body["field_id"] = rng.randrange(1, 1 << 16)
        body["limit"] = rng.randrange(1, 1001)
        if rng.random() < 0.5:
            body["after_hex"] = bytes(rng.getrandbits(8) for _ in range(rng.randrange(1, 32))).hex()
    elif klass == STORE_COUNT:
        body["field_id"] = rng.randrange(1, 1 << 16)
    elif klass == LEASE_GET:
        body["field_id"] = rng.randrange(1, 1 << 16)
        body["lease_hex"] = _lease(rng)
    return _keyed(rng, index, klass, body)


# ---- the frames around the keyed body ---------------------------------------------------------


def _get_many(rng: random.Random, index: int) -> Seeded:
    reads: list[dict[str, Any]] = []
    for _ in range(rng.randrange(1, MAX_KEYS + 1)):
        read: dict[str, Any] = {"class": GET, **_target(rng)}
        options = _options(rng, with_field=False)
        if options and "expand" not in options:
            read["options"] = options
        if rng.random() < 0.3:
            read = {"class": GET_FIELDS, **_target(rng), "fields": [_name(rng, "F", 4)]}
        reads.append(read)
    request_form: dict[str, Any] = {
        "opcode": RING_GET_MANY,
        "prologue": _prologue(rng),
        "reads": reads,
    }
    prologue_form: dict[str, int] = request_form["prologue"]
    prologue = Prologue(
        epoch=prologue_form["epoch"],
        state_seq=prologue_form["state_seq"],
        deadline_ms=prologue_form["deadline_ms"],
    )
    payload = encode_ring_get_many(RingGetManyRequest(prologue, [read_of(read) for read in reads]))
    return Seeded(f"get-many of {len(reads)} #{index}", RING_GET_MANY, request_form, payload)


def _filter(rng: random.Random) -> dict[str, Any]:
    return {"City": _name(rng, "c", 5), "Age": rng.randrange(0, 100)}


def _list(rng: random.Random, index: int) -> Seeded:
    form: dict[str, Any] = {"database": _name(rng, "db", 4), "bucket": _name(rng, "B", 5)}
    if rng.random() < 0.5:
        form["filter"] = _filter(rng)
    if rng.random() < 0.5:
        form["fields"] = [_name(rng, "F", 4) for _ in range(rng.randrange(1, 4))]
    if rng.random() < 0.5:
        form["limit"] = rng.randrange(0, 1000)
    if rng.random() < 0.3:
        form["cursor_hex"] = bytes(rng.getrandbits(8) for _ in range(rng.randrange(1, 24))).hex()
    if rng.random() < 0.3:
        form["epoch"] = rng.randrange(0, 1 << 62)
    if rng.random() < 0.3:
        form["local"] = True
    if rng.random() < 0.3:
        form["expand"] = [{"field": _name(rng, "F", 4), "fields": [_name(rng, "F", 4)]}]
    request_form = {"opcode": RING_LIST, "list": form}
    payload = encode_ring_list(_list_request(form))
    return Seeded(f"list #{index}", RING_LIST, request_form, payload)


def _list_request(form: dict[str, Any]) -> RingListRequest:
    """The list form of a ring-inputs row as the request the encoder takes."""
    members: dict[str, Any] = dict(form)
    if "filter" in members:
        members["filter"] = serialize(members["filter"])
    if "cursor_hex" in members:
        members["cursor"] = bytes.fromhex(members.pop("cursor_hex"))
    if "expand" in members:
        # A list's expand is the document the request carries, so a where is its BSON bytes; the
        # keyed reader options take a RingExpandSpec instead, and ringkeyedrows builds those.
        members["expand"] = [
            {**entry, **({"where": serialize(entry["where"])} if "where" in entry else {})}
            for entry in members["expand"]
        ]
    return RingListRequest(**members)


def _count(rng: random.Random, index: int) -> Seeded:
    form: dict[str, Any] = {"database": _name(rng, "db", 4), "bucket": _name(rng, "B", 5)}
    if rng.random() < 0.7:
        form["filter"] = _filter(rng)
    request_form = {"opcode": RING_COUNT, "count": form}
    members: dict[str, Any] = dict(form)
    if "filter" in members:
        members["filter"] = serialize(members["filter"])
    payload = encode_ring_count(RingCountRequest(**members))
    return Seeded(f"count #{index}", RING_COUNT, request_form, payload)


def _create_database(rng: random.Random, index: int) -> Seeded:
    name = _name(rng, "db", 6)
    rf = rng.choice([None, 1, 2, 3])
    admin: dict[str, Any] = {"cmd": "create_database", "name": name}
    if rf is not None:
        admin["rf"] = rf
    request_form = {"opcode": RING_ADMIN, "admin": admin}
    return Seeded(
        f"create_database #{index}", RING_ADMIN, request_form, encode_create_database(name, rf)
    )


def _create_bucket(rng: random.Random, index: int) -> Seeded:
    database = _name(rng, "db", 4)
    name = _name(rng, "B", 5)
    fields = [
        {"name": _name(rng, "F", 4), "type": rng.choice(SCALAR_WORDS)}
        for _ in range(rng.randrange(1, 5))
    ]
    admin = {"cmd": "create_bucket", "database": database, "name": name, "fields": fields}
    request_form = {"opcode": RING_ADMIN, "admin": admin}
    declared = [RingFieldDecl(entry["name"], entry["type"]) for entry in fields]
    return Seeded(
        f"create_bucket #{index}",
        RING_ADMIN,
        request_form,
        encode_create_bucket(database, name, declared),
    )


def _describe_bucket(rng: random.Random, index: int) -> Seeded:
    database = _name(rng, "db", 4)
    bucket = _name(rng, "B", 5)
    request_form = {
        "opcode": RING_ADMIN,
        "admin": {"cmd": "describe_bucket", "database": database, "bucket": bucket},
    }
    return Seeded(
        f"describe_bucket #{index}",
        RING_ADMIN,
        request_form,
        encode_describe_bucket(database, bucket),
    )


def _builders() -> list[Callable[[random.Random, int], Seeded]]:
    return [
        functools.partial(_insert_full, klass=INSERT),
        functools.partial(_insert_full, klass=UPSERT),
        _update,
        _delete,
        _store_verb,
        _claim,
        functools.partial(_lease_write, klass=ACK),
        functools.partial(_lease_write, klass=RELEASE),
        functools.partial(_lease_write, klass=EXTEND),
        functools.partial(_read, klass=GET),
        functools.partial(_read, klass=PEEK),
        functools.partial(_read, klass=STORE_LIST),
        functools.partial(_read, klass=STORE_COUNT),
        functools.partial(_read, klass=LEASE_GET),
        functools.partial(_read, klass=STORE_GET),
        functools.partial(_read, klass=GET_FIELDS),
        _get_many,
        _list,
        _count,
        _create_database,
        _create_bucket,
        _describe_bucket,
    ]


# ---- the reference command ------------------------------------------------------------------


class RingvecMissing(Exception):
    """No ringvec binary and no way to build one from this tree."""


def ringvec_binary() -> Path:
    """The reference command: ``RINGVEC_BIN``, or one built from clients/wire with ``go build``."""
    named = Path(__file__).resolve().parents[2] / "wire"
    if (binary := _from_environment()) is not None:
        return binary
    main = named / "cmd" / "ringvec" / "main.go"
    go = shutil.which("go")
    if go is None or not main.is_file():
        raise RingvecMissing(
            "the reference needs ringvec, the Go codec command: set RINGVEC_BIN to a built one "
            "(cd clients/wire && go build -o /tmp/ringvec ./cmd/ringvec), or have go on PATH so "
            f"this test can build {main}"
        )
    target = Path(tempfile.mkdtemp(prefix="ringvec-")) / "ringvec"
    built = subprocess.run(
        [go, "build", "-o", str(target), "./cmd/ringvec"],
        cwd=named,
        capture_output=True,
        text=True,
    )
    if built.returncode != 0:
        raise RingvecMissing(
            f"building ringvec from {main} failed: {built.stderr.strip() or built.stdout.strip()}"
        )
    return target


def _from_environment() -> Path | None:
    named = os.environ.get("RINGVEC_BIN", "").strip()
    if not named:
        return None
    path = Path(named)
    if not (path.is_file() and path.stat().st_mode & 0o111):
        raise RingvecMissing(f"RINGVEC_BIN={named} is not an executable")
    return path


class Differential:
    """ringvec as a function from a request's input to the payload it writes."""

    def __init__(self, binary: Path, workers: int = 16) -> None:
        self.binary = binary
        self.workers = workers

    def encode(self, request: Seeded) -> bytes:
        """ringvec's payload for one request, or its refusal as an exception's message."""
        done = subprocess.run(
            [str(self.binary), "encode"],
            input=json.dumps(request.input).encode("utf-8"),
            capture_output=True,
        )
        if done.returncode != 0:
            raise ValueError(done.stderr.decode("utf-8", "replace").strip())
        return bytes.fromhex(done.stdout.decode("ascii").strip())

    def compare(
        self,
        requests: Sequence[Seeded],
        encode: Callable[[Seeded], bytes] | None = None,
    ) -> list[Mismatch]:
        """Every request whose driver encoding differs from ringvec's, in request order.

        ``encode`` replaces the driver's own encoding, so a test can hand in a deliberately wrong
        one and watch the check go red; by default it is the payload the generator wrote.
        """
        encode = (lambda request: request.payload) if encode is None else encode

        def one(request: Seeded) -> Mismatch | None:
            driver = encode(request).hex()
            try:
                reference = self.encode(request).hex()
            except ValueError as refused:
                return Mismatch(request.name, "ringvec refused", driver, str(refused))
            if reference == driver:
                return None
            return Mismatch(request.name, reference, driver, "the two encodings differ")

        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            found = list(pool.map(one, requests))
        return [mismatch for mismatch in found if mismatch is not None]


def flip_last_byte(request: Seeded) -> bytes:
    """The motor of the self-check: the payload with its last byte changed."""
    payload = bytearray(request.payload)
    payload[-1] ^= 0x01
    return bytes(payload)


def describe(mismatches: Sequence[Mismatch], limit: int = 5) -> str:
    """The first few mismatches as one line each, for a test's failure message."""
    lines = [
        f"{mismatch.name}: ringvec {mismatch.reference}, driver {mismatch.driver} ({mismatch.note})"
        for mismatch in mismatches[:limit]
    ]
    if len(mismatches) > limit:
        lines.append(f"... and {len(mismatches) - limit} more")
    return "\n".join(lines)


def request_kinds(requests: Sequence[Seeded]) -> set[int]:
    """The opcodes a run covers, so a test can say no form dropped out."""
    return {request.opcode for request in requests}


__all__ = [
    "COUNT",
    "RING_ADMIN",
    "RING_COUNT",
    "RING_GET_MANY",
    "RING_LIST",
    "SEED",
    "Differential",
    "Mismatch",
    "RingvecMissing",
    "Seeded",
    "describe",
    "flip_last_byte",
    "request_kinds",
    "ringvec_binary",
    "seeded_requests",
]
