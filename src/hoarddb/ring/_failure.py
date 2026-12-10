# SPDX-License-Identifier: Apache-2.0
"""The one rule for a failed send. Nothing else in the package inspects a dial or a write error to
decide a retry, a backoff or a member's status. This is the Go driver's table, and the rows of it
that are about a dial live here as code; the rows that are about a write are the behaviour of the
connection (``_connection``) and the link (``_pool``), and ``tests/test_ring_failure.py`` holds
every row. Each row reads: what happened (bytes sent; connection; backoff of the link; member's
status; the call).

- The caller's timeout or cancellation came before the write (waiting for its turn): none; kept;
  none; unchanged; fails, "not sent".
- The frame is over the size limit: none; kept; none; unchanged; fails, "not sent".
- The socket write failed, or took longer than the stall bound: maybe; ended; advances if the
  connection was never answered; see "ended" below; fails, outcome unknown.
- The connection ended while the call waited (read error, server closed it): all; ended; advances
  if never answered; see "ended" below; fails, outcome unknown.
- No answer before the caller's timeout: all; kept; none; unchanged; fails, outcome unknown.
- The server answered with a refusal (any ring error): all; kept and proven; reset; reachable; the
  refusal is returned.
- A dial was cut off by the caller's own timeout: none; none; none; unchanged; fails.
- A dial failed (refused, timed out, reset during the login, a TLS failure that is not a trust
  failure): none; none; advances; dead, if no link of the member is up; fails, or uses another
  open link.
- A dial was refused for the server's cap (``TooManyConnectionsError``): none; none; held 30 s;
  capped, if no link of the member is up; as above.
- A dial failed the trust check (``TlsTrustError``): none; none; held 30 s; untrusted, if no link
  of the member is up, and cleared only by a dial that succeeds; as above.
- The login was rejected or ended (credentials, exchange, protocol mismatch, a password that
  changed, a server that could not prove itself): none; none; n/a; n/a, final for the client;
  every later call returns it.
- The login waits (a node with another salt within the grace, or the hold after RATE_LIMITED):
  none; none; advances; unchanged; fails, or uses another open link.
- The server revoked the connection's login (NOT_AUTHENTICATED, 0x0C): all; ended; none; unchanged;
  sent once more on a new connection under the same request id, and a second refusal is returned
  as it came.

"Ended" changes no status by itself: a member becomes dead only when a dial has failed and no link
to it is up. So a connection that drops costs one redial before the member is given up.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final, Literal

from hoarddb import errors
from hoarddb.ring._connection import TooManyConnectionsError
from hoarddb.ring._login import (
    LaggingNodeError,
    LoginEndedError,
    LoginHoldingOffError,
    LoginRefusedError,
    PasswordChangedError,
    ServerProofError,
)

# What this client knows about reaching one member. It is the client's own view and says nothing of
# what the cluster thinks of the member.
MemberStatus = Literal["reachable", "dead", "capped", "untrusted"]

# What a failed dial means for the link's backoff and the member's status.
DialFailure = Literal[
    # Every failure that says the member could not be reached.
    "failed",
    # A dial the caller's own timeout ended: it says nothing about the member.
    "caller_gave_up",
    # A login the server refused, which is final for the whole client.
    "rejected",
    # The server's per-address connection limit.
    "capped",
    # A server whose key failed the trust check.
    "untrusted",
    # A login that failed for a reason that is not the member's: a node that has not applied the
    # account's latest change, or the hold after RATE_LIMITED.
    "login_waits",
]

# The AUTH_FAIL reasons that end the login: credentials, protocol mismatch, exchange. The same keys
# would be refused again.
_LOGIN_ENDING_REASONS: Final = frozenset({1, 5, 9})


def _ends_the_login(error: object) -> bool:
    return isinstance(error, PasswordChangedError | ServerProofError | LoginEndedError) or (
        isinstance(error, LoginRefusedError) and error.auth_fail_code in _LOGIN_ENDING_REASONS
    )


def classify_dial(error: object, caller_gave_up: bool) -> DialFailure:
    """What the error of a failed dial means, by its class and never by its text, so the backoff,
    the member's status and the call all read the same answer. ``caller_gave_up`` is true when the
    caller's own timeout has come by the time the dial returned. An answer the server or the trust
    check gave is believed even when the caller gave up in the same instant; only a failure with no
    such answer is put down to the caller."""
    if _ends_the_login(error):
        return "rejected"
    if isinstance(error, LoginHoldingOffError | LaggingNodeError):
        return "login_waits"
    if isinstance(error, TooManyConnectionsError):
        return "capped"
    if isinstance(error, errors.TlsTrustError):
        return "untrusted"
    return "caller_gave_up" if caller_gave_up else "failed"


@dataclass(frozen=True, slots=True)
class DialRule:
    """What a failed dial does. ``ladder`` is the link's next redial: it advances the ladder, is
    held for the cap hold, or is left alone (``none``). ``status`` is the member's status after the
    dial when no link of the member is up; ``unchanged`` leaves it as it is. ``final``: the login
    was rejected, so every later call of the client returns the rejection and nothing is dialled
    again."""

    ladder: Literal["advances", "held", "none"]
    status: MemberStatus | Literal["unchanged"]
    final: bool


# Capped and untrusted neither say the connection is broken, so the ladder is left alone: the slot
# is held. A full server is asked again then; a key that is not pinned stays refused until the
# options change, and asking sooner is noise.
_RULES: Final[dict[DialFailure, DialRule]] = {
    "failed": DialRule("advances", "dead", False),
    "caller_gave_up": DialRule("none", "unchanged", False),
    "rejected": DialRule("none", "unchanged", True),
    "capped": DialRule("held", "capped", False),
    "untrusted": DialRule("held", "untrusted", False),
    "login_waits": DialRule("advances", "unchanged", False),
}


def dial_rule(kind: DialFailure) -> DialRule:
    """The rule for one kind of failed dial."""
    return _RULES[kind]
