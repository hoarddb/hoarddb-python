# SPDX-License-Identifier: Apache-2.0
"""The host and port of one node, read the one way the driver accepts it.

    host
    host:port
    [ipv6]:port

Every refusal is a :class:`~hoarddb.errors.ConfigError` (``INVALID_URI``) whose message says which
part is wrong and what shape is expected. The port defaults to 7433.
"""

from __future__ import annotations

import ipaddress
from dataclasses import dataclass
from typing import Final

from hoarddb import errors

DEFAULT_PORT: Final = 7433
_HOST_CHARS: Final = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-._~")
_HEXDIGITS: Final = frozenset("0123456789abcdefABCDEF")


@dataclass(frozen=True, slots=True)
class HostPort:
    host: str
    port: int

    def __str__(self) -> str:
        return f"[{self.host}]:{self.port}" if ":" in self.host else f"{self.host}:{self.port}"


def _bad(message: str) -> errors.ConfigError:
    return errors.ConfigError(message, code="INVALID_URI", operation="connect")


def _unquote(text: str, what: str) -> str:
    if "%" not in text:
        return text
    out = bytearray()
    i = 0
    while i < len(text):
        char = text[i]
        if char == "%":
            pair = text[i + 1 : i + 3]
            if len(pair) != 2 or not set(pair) <= _HEXDIGITS:
                raise _bad(f"the {what} has a bad percent escape; write %XX with two hex digits")
            out.append(int(pair, 16))
            i += 3
        else:
            out.extend(char.encode("utf-8"))
            i += 1
    # The refusal is raised outside the except block: inside it, the UnicodeDecodeError (which
    # holds the raw bytes of the host) would stay on the new error as __context__.
    decoded: str | None
    try:
        decoded = out.decode("utf-8")
    except UnicodeDecodeError:
        decoded = None
    if decoded is None:
        raise _bad(f"the {what} is not valid UTF-8 after percent-decoding")
    return decoded


def _parse_port(text: str, host: str) -> int:
    if not text.isascii() or not text.isdigit():
        raise _bad(f'the port for host "{host}" is not a number; use 1-65535')
    port = int(text)
    if not 1 <= port <= 65535:
        raise _bad(f'the port {port} for host "{host}" is outside 1-65535')
    return port


def _bad_host_char(host: str) -> bool:
    """True when ``host`` holds a character a registered name cannot: anything but letters,
    digits and ``-._~``, or a non-ASCII character that is not printable text (control characters,
    whitespace, separators)."""
    return any(
        c not in _HOST_CHARS and (c.isascii() or not c.isprintable() or c.isspace()) for c in host
    )


def _zone(raw: str) -> str:
    """The text after ``%25`` in an IPv6 zone (RFC 6874), percent-decoded and checked."""
    zone = _unquote(raw, "IPv6 zone")
    if not zone or _bad_host_char(zone) or set(zone) & set(":@[]%"):
        raise _bad(
            "the IPv6 zone after %25 is empty or holds a character an interface name cannot; "
            "write [fe80::1%25eth0]"
        )
    return zone


def _ipv6_literal(literal: str) -> str:
    """The checked IPv6 address of a bracketed host, with a zone ``%25name`` decoded to
    ``%name`` (what the resolver takes)."""
    address, percent, zone_raw = literal.partition("%")
    try:
        ipaddress.IPv6Address(address)
    except ValueError:
        raise _bad(f'"[{address}]" is not an IPv6 address') from None
    if not percent:
        return address
    if not zone_raw.startswith("25"):
        raise _bad(
            "an IPv6 zone is written %25 then the interface name, for example [fe80::1%25eth0]; "
            'a bare "%" would be read as a percent escape'
        )
    return f"{address}%{_zone(zone_raw[2:])}"


def check_host_name(host: str) -> None:
    """Refuse a host (already percent-decoded, or given in code) that cannot be a registered name
    or an IPv6 address; the message never carries more than the offending host's role."""
    if not host:
        raise _bad("an empty host in the host list; give a host name or address")
    if ":" in host:
        _ipv6_literal_unbracketed(host)
    elif _bad_host_char(host):
        raise _bad(
            "a host holds a character a host name cannot: use letters, digits, '-', '.', "
            "'_' or '~' (a percent-escape that decodes to a space, control character or one of "
            "'/', ':', '@' is refused)"
        )


def _ipv6_literal_unbracketed(host: str) -> None:
    address, percent, zone = host.partition("%")
    try:
        ipaddress.IPv6Address(address)
    except ValueError:
        raise _bad(
            "a host holds ':' but is not an IPv6 address; give a host name, or an IPv6 address"
        ) from None
    if percent and (not zone or _bad_host_char(zone) or set(zone) & set(":@[]%")):
        raise _bad("the IPv6 zone is empty or holds a character an interface name cannot")


def parse_host_port(text: str) -> HostPort:
    """``host``, ``host:port`` or ``[ipv6]:port``; the port defaults to 7433."""
    if not text:
        raise _bad("an empty host in the host list; give a host name or address")
    if text.startswith("["):
        close = text.find("]")
        if close == -1:
            raise _bad(f'the IPv6 host "{text}" has no closing "]"')
        literal = _ipv6_literal(text[1:close])
        tail = text[close + 1 :]
        if not tail:
            return HostPort(literal, DEFAULT_PORT)
        if not tail.startswith(":"):
            raise _bad(f'unexpected text "{tail}" after the IPv6 host "[{literal}]"')
        return HostPort(literal, _parse_port(tail[1:], literal))
    if text.count(":") > 1:
        raise _bad(
            f'"{text}" looks like an IPv6 address; write it in brackets, for example [::1]:7433'
        )
    host, _, port = text.partition(":")
    if not host:
        raise _bad("an empty host in the host list; give a host name or address")
    if not set(host) <= _HOST_CHARS | {"%"}:
        raise _bad(f'the host "{host}" has characters a host name cannot hold')
    decoded = _unquote(host, "host")
    check_host_name(decoded)
    return HostPort(decoded, _parse_port(port, decoded) if ":" in text else DEFAULT_PORT)
