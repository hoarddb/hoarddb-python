# SPDX-License-Identifier: Apache-2.0
"""The package is the ring driver and nothing else: the ring client is the main export, and the
earlier single-store client is removed in the same release
(docs/specs/node-python-ring-drivers-split.md question 4, owner ruling 4 of 2026-12-08, AGENTS.md
rule 10; ring only, rule 12).

Four surfaces decide it: the modules that ship, the names the package root exports, the README and
the examples. A name the earlier client added and the ring client does not have fails here, which is
the point: the removal is not a deprecation, so the package keeps no second way in.
"""

from __future__ import annotations

import importlib
import importlib.util
from pathlib import Path
from typing import Final

import hoarddb
from hoarddb._core.uri import HostPort
from hoarddb._trust import connect, policy

ROOT = Path(__file__).resolve().parent.parent
PACKAGE = ROOT / "src" / "hoarddb"
README = ROOT / "README.md"

# Every module of the earlier single-store client, as it sits under src/hoarddb: the two client
# trees, the operation, message, failure and pool layers they are built on, and the modules of the
# wire they spoke. Nothing here is imported by hoarddb/ring.
LEGACY_FILES: Final = (
    "aio.py",
    "types.py",
    "_wire.py",
    "_forkguard.py",
    "_poolstate.py",
    "_secret.py",
    "_aio",
    "_sync",
    "_ops",
    "_core/call.py",
    "_core/config.py",
    "_core/diagnostics.py",
    "_core/dialplan.py",
    "_core/failure.py",
    "_core/handshake.py",
    "_core/interrupt.py",
    "_core/kinds.py",
    "_core/messages.py",
    "_core/paging.py",
    "_core/payloads.py",
    "_core/retry.py",
    "_core/schema.py",
    "_core/token.py",
    "_core/updates.py",
    "_core/validate.py",
)

# The names the earlier client put in front of a developer. The ring client's names (RingClient,
# RingBucket, RingEntity, RingStore) are not among them: nothing is shared but the error vocabulary.
LEGACY_NAMES: Final = frozenset(
    {
        "AsyncClient",
        "AsyncConnect",
        "AsyncCursor",
        "BTreeBucket",
        "BatchResult",
        "Blob",
        "BlobBucket",
        "BlobWriteResult",
        "Bucket",
        "BucketDeclaration",
        "BucketInfo",
        "BucketStats",
        "Client",
        "ConnectOptions",
        "Cursor",
        "Database",
        "DatabaseInfo",
        "Entry",
        "FieldBlob",
        "FieldEntry",
        "FieldSpec",
        "FieldStore",
        "FieldTypes",
        "FieldWriteResult",
        "FifoBucket",
        "Filter",
        "HashBucket",
        "Health",
        "HeapBucket",
        "IndexSpec",
        "LifoBucket",
        "NodeInfo",
        "OpenedBucket",
        "PoolOptions",
        "PoolStats",
        "ServerInfo",
        "StoreFieldInfo",
        "StoreSpec",
        "StoreType",
        "UpdateOps",
        "WriteResult",
        "connect",
    }
)

# What the package root exports: the ring client and the shapes of its calls, the error vocabulary
# both clients always shared, the one BSON class a caller passes in, the version and the ready-made
# trust callback.
EXPECTED_EXPORTS: Final = frozenset(
    {
        # the ring client, its handles and the shapes of its calls
        "CallOptions",
        "GetManyFailed",
        "GetManyFound",
        "GetManyKey",
        "GetManyNotFound",
        "GetManyResult",
        "RingBucket",
        "RingBucketInfo",
        "RingClient",
        "RingDatabaseInfo",
        "RingEntity",
        "RingError",
        "RingFieldDecl",
        "RingIncAfter",
        "RingLease",
        "RingLeaseChange",
        "RingLeaseRead",
        "RingStore",
        "RingTopology",
        "RingUpdate",
        "RingWriteResult",
        "UnknownOutcomeError",
        "read_document",
        # the shared error vocabulary
        "AlreadyExistsError",
        "AuthenticationError",
        "BatchTooLargeError",
        "ClientClosedError",
        "ConfigError",
        "ConflictError",
        "ConnectionFailedError",
        "DocumentExistsError",
        "DuplicateKeyError",
        "FieldTypeError",
        "ForkedClientError",
        "FrameTooLargeError",
        "HoardDBError",
        "InsecureTlsWarning",
        "InternalError",
        "InvalidArgumentError",
        "NotAuthenticatedError",
        "NotFoundError",
        "OverloadedError",
        "PermissionDeniedError",
        "PoolTimeoutError",
        "ProtocolError",
        "QuotaExceededError",
        "RequestTimeoutError",
        "ResultTooLargeError",
        "TlsTrustError",
        "UnavailableError",
        "UnsupportedFeatureError",
        "UnsupportedVersionError",
        "WriteConcernTimeoutError",
        # the rest of the root: one BSON class, the version, the trust callback and the module
        "Opaque",
        "__version__",
        "accept_first_sight",
        "errors",
    }
)


def module_of(rel: str) -> str:
    """The import name of a file or package path under src/hoarddb."""
    return "hoarddb." + rel.removesuffix(".py").replace("/", ".")


def ships(name: str) -> bool:
    """Whether the interpreter can import ``name`` from real code: a directory left with only a
    stale ``__pycache__`` is not a module the package ships (its spec is a namespace one)."""
    try:
        spec = importlib.util.find_spec(name)
    except ModuleNotFoundError:
        return False
    return spec is not None and spec.origin is not None


def test_no_module_of_the_earlier_client_is_left_on_disk() -> None:
    left = [
        rel
        for rel in LEGACY_FILES
        if (PACKAGE / rel).is_file() or any((PACKAGE / rel).glob("*.py"))
    ]
    assert left == [], (
        "the earlier single-store client is removed, not deprecated (AGENTS.md rule 10): "
        f"delete {left}"
    )


def test_no_module_of_the_earlier_client_is_importable() -> None:
    shipped = [module_of(rel) for rel in LEGACY_FILES if ships(module_of(rel))]
    assert shipped == [], f"these modules of the earlier client are still importable: {shipped}"


def test_the_package_root_exports_the_ring_client_and_no_name_of_the_earlier_client() -> None:
    exported = set(hoarddb.__all__)
    assert exported == set(EXPECTED_EXPORTS), (
        "the package root exports "
        f"{sorted(exported ^ set(EXPECTED_EXPORTS))} more or less than the ring client and the "
        "shared error vocabulary"
    )
    missing = sorted(name for name in exported if not hasattr(hoarddb, name))
    assert missing == [], f"__all__ names what the package does not export: {missing}"
    still_there = sorted(name for name in LEGACY_NAMES if hasattr(hoarddb, name))
    assert still_there == [], (
        f"the package root still exports {still_there}; the earlier client is removed"
    )


def test_the_blocking_client_of_the_ring_driver_stays() -> None:
    blocking = importlib.import_module("hoarddb.ring.blocking")
    assert hasattr(blocking, "BlockingClient"), "the blocking ring client is not legacy"


def test_the_readme_documents_the_ring_client_only() -> None:
    text = README.read_text(encoding="utf-8")
    for gone in (
        "hoarddb.connect",
        "hoarddb.aio",
        "single-store",
        "## Five minutes",
        "## The six store types",
        "examples/hash.py",
    ):
        assert gone not in text, f"the README still documents the earlier client: {gone!r}"
    assert "## Quickstart (ring cluster)" in text, "the ring quickstart stays"
    assert "from hoarddb.ring import RingClient" in text, "the README imports the ring client"
    assert "BlockingClient.dial" in text, "the blocking form of the quickstart stays"


def test_the_examples_are_the_ring_ones() -> None:
    assert sorted(path.name for path in (ROOT / "examples").iterdir()) == ["ring"]
    assert (ROOT / "examples" / "ring" / "quickstart.py").is_file()


def test_the_untrusted_key_refusal_names_the_ring_clients_fixes() -> None:
    message = policy.untrusted(HostPort("db.example", 7433), "SHA256:" + "00" * 32).message
    assert "fingerprint=" in message, "dial with the pin"
    assert "python -m hoarddb trust db.example:7433" in message, "record the key once"
    assert "insecure_reason" in message, "the local-development way"
    assert "hoarddb.connect" not in message, "that call is gone"
    assert "TlsOptions" not in message, "no ring call takes one"


def test_the_awaitable_callback_refusal_names_the_ring_client() -> None:
    assert "hoarddb.aio" not in connect.awaitable_callback_error().message
