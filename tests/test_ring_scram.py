# SPDX-License-Identifier: Apache-2.0
"""The arithmetic and the grammar of the login (RFC 5802 over an Argon2id-derived key), against
scram-argon2id.json: the RFC 7677 vector for the proof arithmetic, the exchange rows (the keys, the
proof and the signature at fixed inputs) and the window rows (which challenges this driver derives
at)."""

from __future__ import annotations

import base64
import hashlib
import re
from typing import Any

import pytest

import scramvec
from hoarddb.ring._scram import (
    GS2_HEADER,
    KEY_LENGTH,
    ScramError,
    auth_message,
    check_username,
    client_final,
    client_first_bare,
    client_proof,
    escape_username,
    keys_from_salted_password,
    new_client_nonce,
    parse_server_final,
    parse_server_first,
    server_signature,
    server_signature_checks,
)

VECTORS = scramvec.load_scram()


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def test_the_proof_arithmetic_is_rfc_7677_section_3_with_pbkdf2_in_place_of_argon2id() -> None:
    row = VECTORS["rfc7677"]
    salted = hashlib.pbkdf2_hmac(
        "sha256",
        row["password"].encode(),
        base64.b64decode(row["salt"]),
        row["pbkdf2_iterations"],
        KEY_LENGTH,
    )
    assert salted.hex() == row["salted_password"]
    keys = keys_from_salted_password(salted)
    assert keys.client_key.hex() == row["client_key"]
    assert keys.stored_key.hex() == row["stored_key"]
    assert keys.server_key.hex() == row["server_key"]
    nonce = row["client_final"].split(",")[1][2:]
    message = auth_message(row["client_first_bare"], row["server_first"], nonce)
    assert message.decode() == row["auth_message"]
    proof = client_proof(keys, message)
    assert b64(proof) == row["client_proof"]
    assert client_final(nonce, proof) == row["client_final"]
    assert b64(server_signature(keys.server_key, message)) == row["server_signature"]
    assert server_signature_checks(
        keys.server_key, message, parse_server_final(row["server_final"])
    )


@pytest.mark.parametrize("row", VECTORS["exchanges"], ids=lambda row: str(row["name"]))
def test_every_exchange_row_gives_the_keys_the_proof_and_the_signature_of_the_vector(
    row: dict[str, Any],
) -> None:
    assert (
        GS2_HEADER + client_first_bare(row["username"], row["client_nonce"]) == row["client_first"]
    )
    challenge = parse_server_first(row["server_first"], row["client_nonce"])
    assert (
        challenge.params.iterations,
        challenge.params.memory_kib,
        challenge.params.parallelism,
    ) == (row["iterations"], row["memory_kib"], row["parallelism"])
    assert b64(challenge.salt) == row["salt"]
    keys = keys_from_salted_password(bytes.fromhex(row["salted_password"]))
    assert keys.client_key.hex() == row["client_key"]
    assert keys.stored_key.hex() == row["stored_key"]
    assert keys.server_key.hex() == row["server_key"]
    bare = client_first_bare(row["username"], row["client_nonce"])
    message = auth_message(bare, row["server_first"], challenge.nonce)
    assert message.decode() == row["auth_message"]
    proof = client_proof(keys, message)
    assert b64(proof) == row["client_proof"]
    assert client_final(challenge.nonce, proof) == row["client_final"]
    assert b64(server_signature(keys.server_key, message)) == row["server_signature"]
    assert f"v={row['server_signature']}" == row["server_final"]
    assert server_signature_checks(
        keys.server_key, message, parse_server_final(row["server_final"])
    )


def test_the_window_rows_say_which_challenges_the_driver_derives_at() -> None:
    client_nonce = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYX"
    assert len(VECTORS["window"]) == 12
    for row in VECTORS["window"]:
        salt = b64(bytes(row["salt_len"]))
        server_first = (
            f"r={client_nonce}{'s' * 32},s={salt},i={row['iterations']},"
            f"k={row['memory_kib']},l={row['parallelism']}"
        )
        try:
            parse_server_first(server_first, client_nonce)
            accepted = True
        except ScramError:
            accepted = False
        assert accepted == row["accepted"], row["name"]


@pytest.mark.parametrize(
    ("parameters", "pattern"),
    [
        (
            "i=3,k=1048576,l=4",
            r"memory cost is 1048576 KiB and this driver derives at 65536 to 131072 KiB",
        ),
        ("i=1,k=65536,l=4", r"1 iterations and this driver derives at 3 to 6"),
        ("i=3,k=65536,l=17", r"parallelism is 17 and this driver derives at 1 to 16"),
    ],
)
def test_a_challenge_outside_the_window_is_refused_in_words_that_name_the_limit(
    parameters: str, pattern: str
) -> None:
    nonce = "c" * 32
    with pytest.raises(ScramError, match=pattern):
        parse_server_first(f"r={nonce}{'s' * 32},s=AQEBAQEBAQEBAQEBAQEBAQ==,{parameters}", nonce)


@pytest.mark.parametrize(
    ("username", "escaped"),
    [("ada", "ada"), ("ops,team=blue", "ops=2Cteam=3Dblue"), ("=,", "=3D=2C"), ("a=2C", "a=3D2C")],
)
def test_sasl_names_escape_equals_and_comma(username: str, escaped: str) -> None:
    assert escape_username(username) == escaped


def test_a_user_name_the_server_would_refuse_is_refused_before_anything_is_derived_or_sent() -> (
    None
):
    assert check_username("ada") is None
    assert check_username("ops,team=blue") is None
    assert "empty" in str(check_username(""))
    assert "1022 bytes and a server accepts at most 1021" in str(check_username("a" * 1022))
    assert check_username("a" * 1021) is None
    # a character of two UTF-8 bytes counts as two
    assert "1022 bytes" in str(check_username("a" * 1020 + "é"))
    assert "control character" in str(check_username("bad\x00name"))
    assert "control character" in str(check_username("tab\there"))
    assert "not valid UTF-8" in str(check_username("lone\ud800surrogate"))


CLIENT_NONCE = "c" * 32
SERVER_PART = "s" * 32
SALT = b64(bytes([1]) * 16)
VALID = f"r={CLIENT_NONCE}{SERVER_PART},s={SALT},i=3,k=65536,l=4"


def test_the_server_first_message_of_the_grammar_is_accepted_and_keeps_the_whole_nonce() -> None:
    assert parse_server_first(VALID, CLIENT_NONCE).nonce == CLIENT_NONCE + SERVER_PART


@pytest.mark.parametrize(
    ("name", "message"),
    [
        ("foreign nonce", f"r={'d' * 32}{SERVER_PART},s={SALT},i=3,k=65536,l=4"),
        ("client nonce alone", f"r={CLIENT_NONCE},s={SALT},i=3,k=65536,l=4"),
        ("short server nonce", f"r={CLIENT_NONCE}{'s' * 23},s={SALT},i=3,k=65536,l=4"),
        ("nonce with a space", f"r={CLIENT_NONCE}{SERVER_PART} ,s={SALT},i=3,k=65536,l=4"),
        ("attributes reordered", f"r={CLIENT_NONCE}{SERVER_PART},s={SALT},k=65536,i=3,l=4"),
        ("rfc iteration only", f"r={CLIENT_NONCE}{SERVER_PART},s={SALT},i=4096"),
        ("an extension", f"{VALID},x=1"),
        ("m attribute", f"r={CLIENT_NONCE}{SERVER_PART},s={SALT},i=3,m=65536,l=4"),
        ("salt not base64", f"r={CLIENT_NONCE}{SERVER_PART},s=***,i=3,k=65536,l=4"),
        (
            "salt unpadded",
            f"r={CLIENT_NONCE}{SERVER_PART},s={SALT.rstrip('=')},i=3,k=65536,l=4",
        ),
        (
            "salt with a newline",
            f"r={CLIENT_NONCE}{SERVER_PART},s={SALT[:8]}\n{SALT[8:]},i=3,k=65536,l=4",
        ),
        ("leading zero", f"r={CLIENT_NONCE}{SERVER_PART},s={SALT},i=03,k=65536,l=4"),
        ("signed number", f"r={CLIENT_NONCE}{SERVER_PART},s={SALT},i=+3,k=65536,l=4"),
        ("number with a newline", f"r={CLIENT_NONCE}{SERVER_PART},s={SALT},i=3\n,k=65536,l=4"),
        ("number over 32 bits", f"r={CLIENT_NONCE}{SERVER_PART},s={SALT},i=3,k=4294967296,l=4"),
        ("lanes over a byte", f"r={CLIENT_NONCE}{SERVER_PART},s={SALT},i=3,k=65536,l=260"),
        ("error attribute", "e=other-error"),
        ("empty", ""),
        ("missing equals", f"r{CLIENT_NONCE}{SERVER_PART},s={SALT},i=3,k=65536,l=4"),
        ("memory over the limit", f"r={CLIENT_NONCE}{SERVER_PART},s={SALT},i=3,k=131073,l=4"),
    ],
)
def test_a_server_first_message_that_breaks_the_grammar_is_refused(name: str, message: str) -> None:
    with pytest.raises(ScramError):
        parse_server_first(message, CLIENT_NONCE)


def test_the_server_final_grammar_is_v_equals_and_the_standard_base64_of_32_bytes() -> None:
    good = f"v={b64(bytes(KEY_LENGTH))}"
    assert len(parse_server_final(good)) == KEY_LENGTH
    for bad in (
        "",
        "v=",
        "e=invalid-proof",
        f"v={b64(bytes(31))}",
        f"v={b64(bytes(33))}",
        good.rstrip("="),
    ):
        with pytest.raises(ScramError):
            parse_server_final(bad)


def test_a_client_nonce_is_24_random_bytes_in_standard_base64_new_every_time() -> None:
    first = new_client_nonce()
    assert re.fullmatch(r"[A-Za-z0-9+/]{32}", first)
    assert first != new_client_nonce()
