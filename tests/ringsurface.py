# SPDX-License-Identifier: Apache-2.0
"""The public methods of a ring class, read from the class itself: a function it defines whose name
does not start with an underscore and whose docstring does not say ``Internal``. The one rule the
handle tests, the parity test and the README test share."""

from __future__ import annotations

import inspect
from collections.abc import Callable
from typing import Any


def public_methods(type_: type) -> dict[str, Callable[..., Any]]:
    """The public methods ``type_`` defines itself, by name. A classmethod is unwrapped."""
    found: dict[str, Callable[..., Any]] = {}
    for name, member in vars(type_).items():
        if name.startswith("_"):
            continue
        function: Any = getattr(member, "__func__", member)  # a classmethod is unwrapped
        if inspect.isfunction(function) and "Internal" not in (function.__doc__ or ""):
            found[name] = function
    return found
