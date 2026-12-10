# SPDX-License-Identifier: Apache-2.0
"""The blocking ring client: the calls of ``hoarddb.ring`` as plain functions, for scripts and
notebooks.

    from hoarddb.ring.blocking import BlockingClient

One event loop runs on a helper thread of its own; a client may be shared by threads.
"""

from hoarddb.ring._blocking import (
    BlockingBatch,
    BlockingBatchBucket,
    BlockingBucket,
    BlockingClient,
    BlockingEntity,
    BlockingStore,
)

__all__ = [
    "BlockingBatch",
    "BlockingBatchBucket",
    "BlockingBucket",
    "BlockingClient",
    "BlockingEntity",
    "BlockingStore",
]
