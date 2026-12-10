# SPDX-License-Identifier: Apache-2.0
"""The view a client holds of its cluster: the topology it last fetched and one pool per member that
published an address. Unit 8 keeps it fresh (``_watch``); unit 11 routes with it. The Go driver's
view is the reference."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from hoarddb.ring._pool import MemberPool
from hoarddb.ring._topology import RingTopology


@dataclass(frozen=True, slots=True)
class RingView:
    """The topology held, and the pool of each member of it (by member id) that has an address a
    driver can dial."""

    topology: RingTopology
    pools: Mapping[str, MemberPool]


def not_older(got: RingTopology, held: RingTopology) -> bool:
    """Whether ``got`` may replace ``held``: its (epoch, state sequence) pair is not lower. A node
    that lags behind the cluster answers with an older pair, and must not roll the view back."""
    if got.epoch != held.epoch:
        return got.epoch > held.epoch
    return got.state_seq >= held.state_seq
