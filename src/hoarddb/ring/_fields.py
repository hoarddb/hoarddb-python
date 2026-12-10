# SPDX-License-Identifier: Apache-2.0
"""Looking up the fields of a bucket header for the request builders: a declared scalar or store by
name, and the lists a refusal names so the caller can see what the bucket does declare."""

from __future__ import annotations

from typing import Final

from hoarddb.ring._describe import RingBucketInfo, RingFieldInfo, is_store_type
from hoarddb.ring._refusal import refuse_request
from hoarddb.ring._undeclared import UndeclaredFieldError

_ID_FIELD: Final = "_id_"


def field_named(info: RingBucketInfo, name: str) -> RingFieldInfo | None:
    """The field a header declares under ``name``, or None."""
    return next((field for field in info.fields if field.name == name), None)


def declared_list(info: RingBucketInfo, stores: bool) -> str:
    """The declared scalar fields (or the stores) as ``Name type, Name type``, for a refusal;
    ``none`` when there are none."""
    names = [
        f"{field.name} {field.type}"
        for field in info.fields
        if field.name != _ID_FIELD and is_store_type(field.type) == stores
    ]
    return ", ".join(names) if names else "none"


def scalar_field(
    info: RingBucketInfo, where: str, name: str, role: str, store_advice: str
) -> RingFieldInfo:
    """A declared scalar field, named by ``role`` (``a guard``, ``an update``) in a refusal. A name
    the header does not declare is an UndeclaredFieldError (the header may be older than an
    alter); a store is refused, saying which call changes it."""
    field = field_named(info, name)
    if field is None or name == _ID_FIELD:
        raise UndeclaredFieldError(
            f'bucket {where} declares no field "{name}". Its scalar fields are: '
            f"{declared_list(info, False)}. Check the spelling; the document id is the id "
            "argument, not a field"
        )
    if is_store_type(field.type):
        raise refuse_request(
            f'{role} on bucket {where} names "{name}", a {field.type} store. {store_advice}'
        )
    return field


def store_field(info: RingBucketInfo, where: str, name: str) -> RingFieldInfo:
    """A declared store field, or the refusal that names the stores the bucket does declare."""
    field = field_named(info, name)
    if field is None:
        raise UndeclaredFieldError(
            f'bucket {where} declares no field "{name}". Its store fields are: '
            f"{declared_list(info, True)}. Add one with 'alter bucket {info.name} in "
            f"{info.database} {{ add {name} <type> }}', or check the spelling"
        )
    if not is_store_type(field.type):
        raise refuse_request(
            f'field "{name}" of bucket {where} is a {field.type}, not a store. Its store fields '
            f"are: {declared_list(info, True)}. Write a scalar with insert, upsert or update"
        )
    return field
