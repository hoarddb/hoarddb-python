# SPDX-License-Identifier: Apache-2.0
"""The login of a ring connection: what it sends, what it keeps and what ends it. Each test runs the
whole exchange against a node that holds the account (tests/fakescram.py), with a fast stand-in for
the derivation; the real Argon2id is proven in test_ring_argon2.py. The Go driver's login tests are
the reference for every rule here, and Node's ring-login tests are ported one for one."""

from __future__ import annotations

import asyncio
import copy
import pickle
import re
from collections.abc import Callable
from typing import Any

import pytest

from aiokit import aio
from fakescram import (
    AUTH,
    AUTH_FAIL,
    PASSWORD,
    FakeScramNode,
    auth_fail_frame,
    frame_of,
    salt_of,
    stand_in_derive,
)
from hoarddb.errors import AuthenticationError, ConfigError, ProtocolError
from hoarddb.ring._login import (
    LAG_GRACE_SECONDS,
    RATE_LIMITED_HOLD_SECONDS,
    ChallengeRefusedError,
    LaggingNodeError,
    LoginEndedError,
    LoginFrame,
    LoginHoldingOffError,
    LoginInfo,
    LoginOptions,
    LoginRefusedError,
    PasswordChangedError,
    RingLogin,
    ServerProofError,
    UnexpectedAuthReplyError,
)

USER = "ada"


class Clock:
    """A clock the test moves, in seconds."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class Derives:
    def __init__(self) -> None:
        self.count = 0

    def __call__(self) -> None:
        self.count += 1


def login_for(
    node: FakeScramNode,
    *,
    clock: Clock | None = None,
    **overrides: Any,
) -> tuple[RingLogin, Derives, Clock]:
    clock = clock or Clock()
    derives = Derives()
    fields: dict[str, Any] = {
        "username": node.username,
        "password": PASSWORD,
        "client_name": "login-test",
        "now": clock,
        "derive_salted": stand_in_derive,
        "on_derive": derives,
    }
    fields.update(overrides)
    return RingLogin(LoginOptions(**fields)), derives, clock


async def exchange_on(login: RingLogin, node: FakeScramNode) -> LoginInfo:
    return await login.exchange(node.connection(), node.address)


async def error_of(login: RingLogin, node: FakeScramNode) -> BaseException:
    try:
        await exchange_on(login, node)
    except Exception as error:
        return error
    raise AssertionError("the exchange did not fail")


def test_the_lag_grace_is_five_seconds_and_a_rate_limited_login_is_held_off_for_five_seconds() -> (
    None
):
    assert LAG_GRACE_SECONDS == 5.0
    assert RATE_LIMITED_HOLD_SECONDS == 5.0


@aio
async def test_an_exchange_logs_in_and_sends_the_frames_the_vectors_show() -> None:
    node = FakeScramNode(USER, PASSWORD, salt_of(1))
    login, _, _ = login_for(node)
    info = await exchange_on(login, node)
    assert info == LoginInfo(
        server_version="fake-1.3", protocol_version=1, capabilities=[], password_min_length=12
    )
    opening = node.requests[0]
    assert list(opening) == ["mechanism", "message", "protocol_version", "capabilities", "client"]
    assert opening["mechanism"] == "scram-argon2id"
    assert re.fullmatch(r"n,,n=ada,r=[A-Za-z0-9+/]{32}", opening["message"])
    assert opening["protocol_version"] == 1
    assert opening["capabilities"] == []
    assert opening["client"] == "login-test"
    assert list(node.requests[1]) == ["message"], "the second frame is the proof alone"


@aio
async def test_the_default_client_name_names_the_python_driver() -> None:
    node = FakeScramNode(USER, PASSWORD, salt_of(1))
    login = RingLogin(LoginOptions(username=USER, password=PASSWORD, derive_salted=stand_in_derive))
    await exchange_on(login, node)
    assert node.requests[0]["client"].startswith("hoarddb-python/")


@aio
async def test_a_user_name_with_a_comma_and_an_equals_sign_logs_in() -> None:
    node = FakeScramNode("ops,team=blue", PASSWORD, salt_of(1))
    login, _, _ = login_for(node)
    await exchange_on(login, node)
    assert node.client_firsts[0].startswith("n,,n=ops=2Cteam=3Dblue,r=")


@aio
async def test_the_keys_are_derived_once_however_many_connections_log_in_and_at_once() -> None:
    node = FakeScramNode(USER, PASSWORD, salt_of(1))
    login, derives, _ = login_for(node)
    await asyncio.gather(*(exchange_on(login, node) for _ in range(8)))
    await exchange_on(login, node)
    assert derives.count == 1
    assert node.opened == 9


@aio
async def test_a_cancelled_login_does_not_stop_the_derivation_the_others_wait_for() -> None:
    node = FakeScramNode(USER, PASSWORD, salt_of(1))
    started = asyncio.Event()
    release = asyncio.Event()

    async def slow_derive(password: bytes, salt: bytes, params: Any) -> bytes:
        started.set()
        await release.wait()
        return await stand_in_derive(password, salt, params)

    login, derives, _ = login_for(node, derive_salted=slow_derive)
    first = asyncio.create_task(exchange_on(login, node))
    second = asyncio.create_task(exchange_on(login, node))
    await started.wait()
    first.cancel()
    release.set()
    await asyncio.gather(first, return_exceptions=True)
    assert (await second).password_min_length == 12
    assert derives.count == 1


@aio
async def test_every_connection_sends_a_fresh_nonce() -> None:
    node = FakeScramNode(USER, PASSWORD, salt_of(1))
    login, _, _ = login_for(node)
    for _ in range(4):
        await exchange_on(login, node)
    assert len(set(node.client_firsts)) == 4


async def assert_ended_without_dial(login: RingLogin, node: FakeScramNode, first: object) -> None:
    """A login that has ended refuses at ready() and never touches a transport."""
    opened = node.opened
    with pytest.raises(AuthenticationError) as raised:
        login.ready()
    assert raised.value is first or raised.value.__cause__ is first
    with pytest.raises(Exception):  # noqa: B017,PT011 - which class is asserted by the caller
        await exchange_on(login, node)
    assert node.opened == opened, "an ended login does not open an exchange"


@aio
async def test_a_forged_server_signature_ends_the_login_with_server_proof_error() -> None:
    node = FakeScramNode(USER, PASSWORD, salt_of(1))
    node.auth_ok = lambda _final: {
        "success": True,
        "protocol_version": 1,
        "server_version": "fake-1.3",
        "server_final": "v=" + "A" * 43 + "=",
    }
    login, _, _ = login_for(node)
    error = await error_of(login, node)
    assert isinstance(error, ServerProofError), str(error)
    assert 'could not prove it holds the credential of user "ada"' in str(error)
    await assert_ended_without_dial(login, node, error)


@aio
async def test_an_auth_ok_with_no_server_final_ends_the_login_with_server_proof_error() -> None:
    node = FakeScramNode(USER, PASSWORD, salt_of(1))
    node.auth_ok = lambda _final: {
        "success": True,
        "protocol_version": 1,
        "server_version": "fake-1.3",
    }
    login, _, _ = login_for(node)
    error = await error_of(login, node)
    assert isinstance(error, ServerProofError)
    assert "carries no server_final" in str(error)
    await assert_ended_without_dial(login, node, error)


@aio
async def test_the_server_final_is_checked_before_any_other_field_of_auth_ok_is_read() -> None:
    node = FakeScramNode(USER, PASSWORD, salt_of(1))
    node.auth_ok = lambda _final: {
        "success": True,
        "server_version": "fake-1.3",
        "capabilities": "not-a-list",
        "server_final": "v=" + "B" * 43 + "=",
    }
    login, _, _ = login_for(node)
    assert isinstance(await error_of(login, node), ServerProofError)


@aio
async def test_a_challenge_outside_the_window_is_refused_and_nothing_is_derived_or_sent() -> None:
    overrides: dict[str, Callable[[str], str]] = {
        "memory 1 GiB": lambda n: f"r={n}{'s' * 32},s=AQEBAQEBAQEBAQEBAQEBAQ==,i=3,k=1048576,l=4",
        "one pass": lambda n: f"r={n}{'s' * 32},s=AQEBAQEBAQEBAQEBAQEBAQ==,i=1,k=65536,l=4",
        "eight-byte salt": lambda n: f"r={n}{'s' * 32},s=AQEBAQEBAQE=,i=3,k=65536,l=4",
    }
    for name, override in overrides.items():
        node = FakeScramNode(USER, PASSWORD, salt_of(1))
        node.challenge_override = override
        login, derives, _ = login_for(node)
        error = await error_of(login, node)
        assert isinstance(error, ChallengeRefusedError), f"{name}: {error}"
        assert "outside the work this driver derives at" in str(error), name
        assert derives.count == 0, name
        assert node.proofs == 0, name


@aio
async def test_a_challenge_whose_nonce_does_not_extend_the_clients_is_answered_with_nothing() -> (
    None
):
    node = FakeScramNode(USER, PASSWORD, salt_of(1))
    node.challenge_override = lambda _n: f"r={'x' * 64},s=AQEBAQEBAQEBAQEBAQEBAQ==,i=3,k=65536,l=4"
    login, derives, _ = login_for(node)
    error = await error_of(login, node)
    assert isinstance(error, ChallengeRefusedError)
    assert "does not start with the nonce this client sent" in str(error)
    assert derives.count == 0
    assert node.proofs == 0
    node.challenge_override = None
    await exchange_on(login, node)  # a refused challenge does not end the login


@aio
async def test_a_node_with_another_salt_is_lagging_inside_the_grace_and_the_login_lives() -> None:
    current = FakeScramNode(USER, PASSWORD, salt_of(2))
    lagging = FakeScramNode(USER, "the old password", salt_of(1))
    login, derives, clock = login_for(current)
    await exchange_on(login, current)
    start = clock.now
    for step in (0.0, LAG_GRACE_SECONDS - 0.001):
        clock.now = start + step
        with pytest.raises(LaggingNodeError):
            await exchange_on(login, lagging)
        await exchange_on(login, current)
    assert derives.count == 1
    assert lagging.proofs == 0, "no proof is sent to a node on a foreign salt"


@aio
async def test_the_same_foreign_salt_after_the_grace_ends_the_login() -> None:
    node = FakeScramNode(USER, PASSWORD, salt_of(1))
    login, derives, clock = login_for(node)
    await exchange_on(login, node)
    node.change_password("a new password", salt_of(9))
    with pytest.raises(LaggingNodeError):
        await exchange_on(login, node)
    clock.advance(LAG_GRACE_SECONDS)
    error = await error_of(login, node)
    assert isinstance(error, PasswordChangedError)
    assert str(error) == (
        'the password for user "ada" changed; reconnect with the new password '
        "(create a new client with it)"
    )
    assert derives.count == 1, "the password is gone after the first derivation"
    await assert_ended_without_dial(login, node, error)


@aio
async def test_a_login_on_the_current_salt_clears_a_stale_sighting() -> None:
    current = FakeScramNode(USER, PASSWORD, salt_of(1))
    first_lagging = FakeScramNode(USER, "before", salt_of(7))
    second_lagging = FakeScramNode(USER, "before", salt_of(7))
    login, _, clock = login_for(current)
    await exchange_on(login, current)
    with pytest.raises(LaggingNodeError):
        await exchange_on(login, first_lagging)
    await exchange_on(login, current)
    clock.advance(LAG_GRACE_SECONDS + 1)
    with pytest.raises(LaggingNodeError):
        await exchange_on(login, second_lagging)
    await exchange_on(login, current)


@aio
async def test_the_grace_runs_from_the_first_sighting_and_a_repeat_does_not_restart_it() -> None:
    node = FakeScramNode(USER, PASSWORD, salt_of(1))
    login, _, clock = login_for(node)
    await exchange_on(login, node)
    node.change_password("a new password", salt_of(9))
    start = clock.now
    for after in (0.0, LAG_GRACE_SECONDS - 1):
        clock.now = start + after
        with pytest.raises(LaggingNodeError):
            await exchange_on(login, node)
    clock.now = start + LAG_GRACE_SECONDS
    with pytest.raises(PasswordChangedError):
        await exchange_on(login, node)


@aio
async def test_the_same_foreign_salt_from_a_second_node_ends_the_login_at_once() -> None:
    derived_at = FakeScramNode(USER, PASSWORD, salt_of(1))
    first = FakeScramNode(USER, "a new password", salt_of(9))
    second = FakeScramNode(USER, "a new password", salt_of(9))
    login, _, _ = login_for(derived_at)
    await exchange_on(login, derived_at)
    with pytest.raises(LaggingNodeError):
        await exchange_on(login, first)
    with pytest.raises(PasswordChangedError):
        await exchange_on(login, second)


@aio
async def test_a_different_foreign_salt_restarts_the_grace() -> None:
    node = FakeScramNode(USER, PASSWORD, salt_of(1))
    login, _, clock = login_for(node)
    await exchange_on(login, node)
    node.change_password("second", salt_of(8))
    with pytest.raises(LaggingNodeError):
        await exchange_on(login, node)
    clock.advance(LAG_GRACE_SECONDS)
    node.change_password("third", salt_of(7))
    with pytest.raises(LaggingNodeError):
        await exchange_on(login, node)


@aio
async def test_a_first_login_at_a_lagging_node_is_refused_and_ends_the_login() -> None:
    lagging = FakeScramNode(USER, "the old password", salt_of(1))
    current = FakeScramNode(USER, PASSWORD, salt_of(2))
    login, derives, _ = login_for(lagging)
    error = await error_of(login, lagging)
    assert isinstance(error, LoginRefusedError)
    assert error.reason == "CREDENTIALS"
    with pytest.raises(LoginEndedError):
        await exchange_on(login, current)
    assert current.opened == 0
    assert derives.count == 1


@aio
async def test_after_a_wrong_password_64_more_logins_produce_no_exchange_at_all() -> None:
    node = FakeScramNode(USER, "not the password", salt_of(1))
    login, _, _ = login_for(node)
    first = await error_of(login, node)
    assert isinstance(first, LoginRefusedError)
    assert first.reason == "CREDENTIALS"
    opened = node.opened
    results = await asyncio.gather(
        *(exchange_on(login, node) for _ in range(64)), return_exceptions=True
    )
    assert all(isinstance(r, LoginEndedError) and r.reason == "CREDENTIALS" for r in results)
    assert node.opened == opened


@pytest.mark.parametrize(
    ("reason", "at_open", "ends"),
    [
        (9, True, True),
        (9, False, True),
        (5, True, True),
        (1, False, True),
        (7, True, False),
        (8, True, False),
        (2, True, False),
    ],
)
@aio
async def test_which_refusals_end_the_login(reason: int, at_open: bool, ends: bool) -> None:
    label = f"reason {reason} at {'open' if at_open else 'proof'}"
    node = FakeScramNode(USER, PASSWORD, salt_of(1))
    if at_open:
        node.opening_reply = auth_fail_frame(reason, "refused")
    else:
        node.proof_reply = auth_fail_frame(reason, "refused")
    login, _, _ = login_for(node)
    error = await error_of(login, node)
    assert isinstance(error, LoginRefusedError), f"{label}: {error}"
    assert isinstance(error, AuthenticationError)
    assert error.auth_fail_code == reason
    assert error.reason_code == reason
    node.opening_reply = None
    node.proof_reply = None
    opened = node.opened
    try:
        await exchange_on(login, node)
        following: BaseException | None = None
    except Exception as caught:
        following = caught
    assert isinstance(following, LoginEndedError) == ends, (
        f"{label}: the next login gave {following}"
    )
    if ends:
        assert node.opened == opened, f"{label}: an ended login does not open an exchange"


@aio
async def test_a_rate_limited_login_holds_logins_off_for_five_seconds_then_goes_on() -> None:
    node = FakeScramNode(USER, PASSWORD, salt_of(1))
    node.opening_reply = auth_fail_frame(6, "too many failed logins")
    login, _, clock = login_for(node)
    first = await error_of(login, node)
    assert isinstance(first, LoginRefusedError)
    assert first.reason == "RATE_LIMITED"
    assert first.retryable
    node.opening_reply = None
    opened = node.opened
    with pytest.raises(LoginHoldingOffError):
        await exchange_on(login, node)
    with pytest.raises(LoginHoldingOffError):
        login.ready()
    assert node.opened == opened, "no exchange is opened while the login is held off"
    clock.advance(RATE_LIMITED_HOLD_SECONDS)
    await exchange_on(login, node)


@aio
async def test_a_login_with_no_password_or_an_impossible_user_name_never_opens_an_exchange() -> (
    None
):
    node = FakeScramNode(USER, PASSWORD, salt_of(1))
    cases: list[dict[str, Any]] = [{"password": ""}, {"username": ""}, {"username": "bad\x00name"}]
    for overrides in cases:
        login, _, _ = login_for(node, **overrides)
        with pytest.raises(ConfigError, match=r"(?i)password|user"):
            login.ready()
        with pytest.raises(ConfigError):
            await exchange_on(login, node)
    assert node.opened == 0


@aio
async def test_the_answers_a_node_can_give_that_are_not_a_login_are_named() -> None:
    class Replying:
        def __init__(self, frame: LoginFrame) -> None:
            self.frame = frame

        async def exchange(self, opcode: int, payload: bytes) -> LoginFrame:
            return self.frame

    login, _, _ = login_for(FakeScramNode(USER, PASSWORD, salt_of(1)))
    wrong_opcode = Replying(frame_of(0x02, {"success": True}))
    with pytest.raises(
        UnexpectedAuthReplyError, match="answered AUTH with an unexpected AUTH_OK frame"
    ):
        await login.exchange(wrong_opcode, "node:1")
    refusal = Replying(frame_of(0xA2, {"code": 12, "message": "no"}))
    with pytest.raises(UnexpectedAuthReplyError, match="answered AUTH with an error"):
        await login.exchange(refusal, "node:1")
    assert issubclass(UnexpectedAuthReplyError, ProtocolError)
    assert AUTH == 1
    assert AUTH_FAIL == 3


def test_the_password_leaves_the_login_in_no_text_and_no_copy() -> None:
    login, _, _ = login_for(FakeScramNode(USER, PASSWORD, salt_of(1)))
    text = "\n".join([repr(login), str(login), f"{login}"])
    assert PASSWORD not in text
    assert USER in repr(login)
    for duplicate in (lambda: pickle.dumps(login), lambda: copy.deepcopy(login)):
        with pytest.raises(TypeError, match="password"):
            duplicate()
