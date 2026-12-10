# SPDX-License-Identifier: Apache-2.0
"""The one error a request builder raises for a field the bucket's header does not declare. It
lives apart from ``_bucket`` so the request builders can name it without importing the bucket they
are built for."""

from __future__ import annotations


class UndeclaredFieldError(Exception):
    """Raised by the function that builds a keyed request when it names a field the header it was
    given does not declare. The header may be older than an alter, so ``keyed`` learns it again
    once before it believes the refusal."""
