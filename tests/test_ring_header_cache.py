# SPDX-License-Identifier: Apache-2.0
"""The header cache holds the declaration of every bucket the client has described. Its cost per
bucket is the one number the small-bucket principle asks of the driver (bytes per declaration
under 2.5 KiB), and "describes stay linear" is the measurement that the client does no work that
grows with the number of buckets: 10^5 stores, then 4x10^5 more, each store costs about the same.
Node's ring-header-cache tests, one for one."""

from __future__ import annotations

import gc
import time
import tracemalloc

from hoarddb.ring._canonical import write_canonical
from hoarddb.ring._describe import RingBucketInfo, RingFieldInfo, decode_describe_bucket
from hoarddb.ring._header_cache import HeaderCache


def info_of(database: str, name: str, bucket_id: int, **overrides: object) -> RingBucketInfo:
    fields: dict[str, object] = {
        "database": database,
        "name": name,
        "id": bucket_id,
        "state": "active",
        "decl_version": 1,
        "schema_version_seen": 1,
        "fields": (RingFieldInfo(1, "_id_", "any"),),
    }
    fields.update(overrides)
    return RingBucketInfo(**fields)  # type: ignore[arg-type]


def test_a_stored_header_is_read_back_by_database_and_name_and_forgotten() -> None:
    cache = HeaderCache()
    assert cache.load("app", "User") is None
    cache.store(info_of("app", "User", 7))
    cache.store(info_of("other", "User", 8))
    first, second = cache.load("app", "User"), cache.load("other", "User")
    assert first is not None and first.id == 7
    assert second is not None and second.id == 8
    cache.forget("app", "User")
    assert cache.load("app", "User") is None
    second = cache.load("other", "User")
    assert second is not None and second.id == 8
    assert cache.size == 1


def test_a_name_with_a_dot_or_a_separator_in_it_does_not_collide_with_another_database() -> None:
    cache = HeaderCache()
    cache.store(info_of("a.b", "c", 1))
    cache.store(info_of("a", "b.c", 2))
    cache.store(info_of("a\0b", "c", 3))
    for database, name, expected in (("a.b", "c", 1), ("a", "b.c", 2), ("a\0b", "c", 3)):
        held = cache.load(database, name)
        assert held is not None and held.id == expected
    assert cache.size == 3


def test_storing_again_replaces_the_header_and_never_changes_the_count() -> None:
    cache = HeaderCache()
    cache.store(info_of("app", "User", 1))
    cache.store(info_of("app", "User", 1, decl_version=2))
    held = cache.load("app", "User")
    assert cache.size == 1
    assert held is not None and held.decl_version == 2


FIELDS = (
    RingFieldInfo(1, "_id_", "any"),
    RingFieldInfo(2, "Name", "string"),
    RingFieldInfo(3, "Purchases", "fifoStore"),
)


def fill(cache: HeaderCache, start: int, until: int) -> float:
    """Nanoseconds per store of buckets start to until."""
    began = time.perf_counter_ns()
    for number in range(start, until):
        cache.store(info_of("app", f"bucket-{number}", number, fields=FIELDS))
    return (time.perf_counter_ns() - began) / (until - start)


def test_describes_stay_linear_a_store_at_4e5_headers_costs_within_1_5_times_a_store_at_1e5() -> (
    None
):
    ratio = 0.0
    for _attempt in range(3):
        cache = HeaderCache()
        first = fill(cache, 0, 100_000)
        second = fill(cache, 100_000, 500_000)
        assert cache.size == 500_000
        last = cache.load("app", "bucket-499999")
        assert last is not None and last.id == 499_999
        ratio = second / first
        # The test VMs are shared: one slow stretch must not fail a linear cache, a quadratic one
        # fails every attempt.
        if ratio <= 1.5:
            return
    raise AssertionError(
        f"a store at 4x10^5 headers cost {ratio:.2f} times a store at 10^5 in three attempts"
    )


DECLARED = (
    ("_id_", "any"),
    ("Name", "string"),
    ("Purchases", "fifoStore"),
    ("Photos", "lifoStore"),
    ("Friends", "hashStore"),
    ("Recipes", "btreeStore"),
    ("Books", "heapStore"),
    ("Data", "blobStore"),
    ("Email", "string"),
)


def reply_of(count: int) -> bytes:
    return write_canonical(
        "adminBucketReplyDoc",
        {
            "cmd": "describe_bucket",
            "bucket_id": "000000000000004d",
            "state": "active",
            "decl_version": 1,
            "schema_version_seen": 1,
            "fields": [
                {"id": index + 1, "name": name, "type": kind}
                for index, (name, kind) in enumerate(DECLARED[:count])
            ],
        },
    )


def bytes_per_header(count: int, buckets: int) -> float:
    payload = reply_of(count)
    cache = HeaderCache()
    gc.collect()
    tracemalloc.start()
    try:
        before = tracemalloc.get_traced_memory()[0]
        for number in range(buckets):
            cache.store(decode_describe_bucket(payload, "app", f"bucket-{number}"))
        gc.collect()
        held = tracemalloc.get_traced_memory()[0] - before
    finally:
        tracemalloc.stop()
    assert cache.size == buckets
    return held / buckets


def test_a_declaration_of_nine_fields_costs_under_2_5_kib_and_one_more_adds_bytes() -> None:
    one = bytes_per_header(1, 5_000)
    nine = bytes_per_header(9, 5_000)
    assert 0 < one < 1000, f"one field costs {one:.0f} B"
    assert one < nine < 2.5 * 1024, f"nine fields cost {nine:.0f} B, more than {one:.0f} B"
