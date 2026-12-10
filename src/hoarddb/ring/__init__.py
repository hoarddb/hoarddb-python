# SPDX-License-Identifier: Apache-2.0
"""The ring client: connect to a hoardDB cluster, create databases and buckets, administer the
cluster's users and members, and read and write the documents and the stores each document
carries.

    from hoarddb.ring import RingClient, read_document

The asyncio client is here; ``hoarddb.ring.blocking`` has the same calls as plain functions.
"""

from hoarddb.ring._admin import (
    RingAggregateDecl,
    RingAlterChange,
    RingBucketPage,
    RingBucketSummary,
    RingCatchUp,
    RingDatabaseAlter,
    RingDatabaseDescription,
    RingDatabaseInfo,
    RingDatabasePage,
    RingDatabaseSummary,
    RingDatabaseSync,
    RingFieldDecl,
    RingHostDescription,
    RingLoad,
    RingMembershipResult,
    RingNodeDescription,
    RingPageRequest,
    RingProcessMemory,
    RingSeedingAction,
    RingSeedingPage,
    RingSeedingQuery,
    RingSeedingRow,
    RingUpgradeReport,
    RingUpgradeRow,
)
from hoarddb.ring._batch import (
    RingBatch,
    RingBatchAnswer,
    RingBatchBucket,
    RingBatchFailed,
    RingBatchResult,
)
from hoarddb.ring._bucket import RingBucket
from hoarddb.ring._client import CallOptions, RingClient
from hoarddb.ring._describe import RingBucketInfo
from hoarddb.ring._docs import RingIncAfter, RingUpdate, RingWriteResult
from hoarddb.ring._entity import RingEntity, RingStore
from hoarddb.ring._errors import RingError
from hoarddb.ring._get_many import GetManyFound, GetManyNotFound
from hoarddb.ring._get_many_call import GetManyFailed, GetManyKey, GetManyResult
from hoarddb.ring._lease import RingLease, RingLeaseChange, RingLeaseRead
from hoarddb.ring._options import RingExpandSpec, RingReadOptions
from hoarddb.ring._outcome import UnknownOutcomeError
from hoarddb.ring._read_document import read_document
from hoarddb.ring._store_reads import (
    RingAggregatePage,
    RingElementPage,
    RingExpandedDocument,
)
from hoarddb.ring._store_requests import HeapEntry, KeyedEntry
from hoarddb.ring._topology import RingTopology
from hoarddb.ring._users import (
    RingUserChange,
    RingUserCredential,
    RingUserDescription,
    RingUserGrant,
    RingUserInfo,
    RingUserList,
    RingUserResult,
)

__all__ = [
    "CallOptions",
    "GetManyFailed",
    "GetManyFound",
    "GetManyKey",
    "GetManyNotFound",
    "GetManyResult",
    "HeapEntry",
    "KeyedEntry",
    "RingAggregateDecl",
    "RingAggregatePage",
    "RingAlterChange",
    "RingBatch",
    "RingBatchAnswer",
    "RingBatchBucket",
    "RingBatchFailed",
    "RingBatchResult",
    "RingBucket",
    "RingBucketInfo",
    "RingBucketPage",
    "RingBucketSummary",
    "RingCatchUp",
    "RingClient",
    "RingDatabaseAlter",
    "RingDatabaseDescription",
    "RingDatabaseInfo",
    "RingDatabasePage",
    "RingDatabaseSummary",
    "RingDatabaseSync",
    "RingElementPage",
    "RingEntity",
    "RingError",
    "RingExpandSpec",
    "RingExpandedDocument",
    "RingFieldDecl",
    "RingHostDescription",
    "RingIncAfter",
    "RingLease",
    "RingLeaseChange",
    "RingLeaseRead",
    "RingLoad",
    "RingMembershipResult",
    "RingNodeDescription",
    "RingPageRequest",
    "RingProcessMemory",
    "RingReadOptions",
    "RingSeedingAction",
    "RingSeedingPage",
    "RingSeedingQuery",
    "RingSeedingRow",
    "RingStore",
    "RingTopology",
    "RingUpdate",
    "RingUpgradeReport",
    "RingUpgradeRow",
    "RingUserChange",
    "RingUserCredential",
    "RingUserDescription",
    "RingUserGrant",
    "RingUserInfo",
    "RingUserList",
    "RingUserResult",
    "RingWriteResult",
    "UnknownOutcomeError",
    "read_document",
]
