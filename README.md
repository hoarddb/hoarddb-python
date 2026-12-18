# hoarddb: the Python driver for hoardDB

hoardDB is a distributed database. Its nodes form a ring that holds many small buckets, and each
document can carry its own queues, stacks, keyed stores and heaps. This package is its Python
driver:

- `hoarddb.ring`: the asyncio client.
- `hoarddb.ring.blocking`: the same calls as plain functions.

It needs Python 3.11 or newer on Linux or macOS. Its one runtime dependency is `argon2-cffi`, which
derives the login key. The driver is pre-release (0.0.0): it is not on PyPI yet, and the API can
still change. Licensed under Apache-2.0; see `LICENSE`.

## Quickstart (ring cluster)

You need Python 3.11 or later (`python --version`). The server listens on port 7433, and its account
is `admin`.

**Step 1.** Build the wheel from a clone and install it into a virtual environment:

```bash
git clone https://github.com/hoarddb/hoarddb-python.git
python -m pip install build && python -m build --wheel hoarddb-python
mkdir hello && cd hello && python -m venv .venv && . .venv/bin/activate
pip install ../hoarddb-python/dist/hoarddb-*.whl
```

**Step 2.** Build `hoarddb-server` from
[`github.com/hoarddb/hoarddb-server`](https://github.com/hoarddb/hoarddb-server) and start it
with a password:

```bash
HOARDDB_ROOT_PASSWORD='choose-a-long-password' hoarddb-server
```

It logs one line with its key fingerprint.

**Step 3.** In a second terminal, set the password and the fingerprint. Copy the fingerprint whole, from
`SHA256:` to the last character:

```bash
export HOARDDB_ROOT_PASSWORD='choose-a-long-password'
export HOARDDB_FINGERPRINT='SHA256:8c63...2796'
```

**Step 4.** Save this as `first.py`:

```python
import asyncio
import os

from hoarddb.ring import RingClient, RingFieldDecl, read_document


async def main() -> None:
    client = await RingClient.dial(
        address=os.environ.get("HOARDDB_ADDR", "localhost:7433"),
        user="admin",
        password=os.environ.get("HOARDDB_ROOT_PASSWORD"),
        fingerprint=os.environ.get("HOARDDB_FINGERPRINT"),
    )
    try:
        await client.create_database("app", if_not_exists=True)
        await client.create_bucket(
            "app",
            "User",
            [
                RingFieldDecl("Name", "string"),
                RingFieldDecl("Purchases", "fifoStore"),  # each user's own queue
            ],
        )

        users = client.bucket("app", "User")
        ada = users["ada"]
        await ada.upsert({"Name": "Ada"})
        purchases = ada.store("Purchases")
        await purchases.push({"item": "coffee"})

        profile = read_document(await ada.get())
        bought = read_document(await purchases.pop())
        print(f"{profile['Name']} bought {bought['item']}")
    finally:
        await client.aclose()


asyncio.run(main())
```

**Step 5.** Run it:

```bash
python first.py
```

It prints `Ada bought coffee`. You can run it again: `create_database` with `if_not_exists`, the
same `create_bucket` and `upsert` are all safe to repeat, and `pop` removes what `push` added.

`Purchases` is a store field: every `User` document has its own queue, so Ada's and Bob's
purchases stay apart. `ada.store("Purchases")` is a handle on Ada's queue and sends nothing until
you call a method on it. `users["ada"]` is short for `users.entity("ada")`.

### Without asyncio

Use the blocking client in a script or a notebook. Save this as `first_blocking.py`:

```python
import os

from hoarddb.ring import RingFieldDecl, read_document
from hoarddb.ring.blocking import BlockingClient

client = BlockingClient.dial(
    address=os.environ.get("HOARDDB_ADDR", "localhost:7433"),
    user="admin",
    password=os.environ.get("HOARDDB_ROOT_PASSWORD"),
    fingerprint=os.environ.get("HOARDDB_FINGERPRINT"),
)
try:
    client.create_database("app", if_not_exists=True)
    client.create_bucket(
        "app",
        "User",
        [
            RingFieldDecl("Name", "string"),
            RingFieldDecl("Purchases", "fifoStore"),  # each user's own queue
        ],
    )

    users = client.bucket("app", "User")
    ada = users["ada"]
    ada.upsert({"Name": "Ada"})
    purchases = ada.store("Purchases")
    purchases.push({"item": "coffee"})

    profile = read_document(ada.get())
    bought = read_document(purchases.pop())
    print(f"{profile['Name']} bought {bought['item']}")
finally:
    client.close()
```

```bash
python first_blocking.py
```

It prints `Ada bought coffee` too. The blocking classes have the same method names and parameters
as the asyncio ones; they run the calls on a helper thread. Threads can share one client. `close()`
stops its thread.

### The calls

On the asyncio client you `await` every call; on the blocking client (`BlockingClient`,
`BlockingBucket`, `BlockingEntity`, `BlockingStore`) it is a plain call. An entity handle
(`bucket[id]`) and a store handle (`entity.store(field)`) make the same bucket call with the id
and field filled in, so use whichever reads better.

| Group | Client | Bucket | Entity | Store |
|---|---|---|---|---|
| Connect | `RingClient.dial`, `aclose` (`close` when blocking) | | | |
| Databases and buckets | `create_database`, `create_database_with_storage`, `create_database_buffered`, `create_bucket`, `create_bucket_expiring`, `alter_bucket`, `drop_bucket`, `drop_bucket_expecting`, `show_buckets`, `show_databases`, `describe_database`, `describe_bucket`, `alter_database`, `alter_database_durable`, `sync_database`, `topology` | `info` | | |
| Users and roles | `create_user`, `alter_user`, `drop_user`, `grant_role`, `revoke_role`, `show_users`, `describe_user`, `password_min_length` | | | |
| The cluster | `describe_node`, `seeding_status`, `seeding_retry`, `seeding_forget`, `upgrade_status`, `finalize` | | | |
| Cluster members | `join`, `join_with_key`, `promote`, `leave`, `remove_node`, `replace_node`, `replace_node_with_key` | | | |
| Documents | `get_many`, `new_batch` | `get`, `get_fields`, `get_expanded`, `insert`, `upsert`, `update`, `delete`, `get_many` | `get`, `get_fields`, `get_expanded`, `insert`, `upsert`, `update`, `delete` | |
| A batch of writes | `new_batch` | `in_` | | |
| Queues and stacks (fifoStore, lifoStore) | | `push`, `push_many`, `pop`, `pop_n` | | `push`, `push_many`, `pop`, `pop_n` |
| Leases (fifoStore, lifoStore) | | `claim`, `ack`, `release`, `extend`, `lease_get` | | `claim`, `ack`, `release`, `extend`, `lease_get` |
| Keyed stores (hashStore, btreeStore) | | `put`, `put_many`, `inc`, `inc_after`, `take` | | `put`, `put_many`, `inc`, `inc_after`, `take` |
| Heaps (heapStore) | | `push_heap`, `push_heap_many` | | `push_heap`, `push_heap_many` |
| Reading a store | | `peek`, `peek_keyed`, `store_get`, `store_list`, `store_list_expanded`, `store_count` | | `peek`, `peek_keyed`, `get`, `list`, `list_expanded`, `count` |
| Aggregates | | `sum`, `sum_by`, `count_by`, `describe_store` | | `sum`, `sum_by`, `count_by`, `describe` |
| Handles | `bucket` | `entity`, `field`, `bucket["id"]`, `in_` | `store` | |
| Retries | `next_request_id` | | | |

- **Fields.** A bucket's fields are `RingFieldDecl(name, type, of, expire_path, aggregates)`. One
  create declares any of the six store types, the expiry of the bucket and of each queue, and the
  aggregates a store keeps.
- **Results.** `get`, `get_fields`, `pop`, `take`, `peek`, `store_get`, `describe_store` and
  `get_many` return BSON bytes. `read_document(data)` turns them into a dict. Admin calls return
  typed results such as `RingDatabasePage`, `RingBucketInfo`, `RingUserList` and
  `RingNodeDescription`.
- **Pages.** `store_list`, `store_list_expanded` and `peek_keyed` return a page: the elements, the
  keys of a hash or btree store, the priorities of a heap, and a `cursor`. Read on while `more` is
  true.
- **Options.** Every call takes a last argument `call=CallOptions(timeout=..., request_id=...)`.
  `timeout` bounds the whole call, in seconds. `request_id` retries a write under the id it had.
  Cancelling the task ends an asyncio call.
- **Many elements.** `push_many`, `push_heap_many` and `put_many` write 1 to 1000 elements in one
  call, all or none. Name the entries with `KeyedEntry(key, element)` and
  `HeapEntry(entry_id, priority, element)`. Split a longer list into several calls.
- **Aggregates.** `sum`, `sum_by` and `count_by` read an aggregate the bucket declares on the store
  field. `describe_store` lists the ones it keeps.

### Batches

A batch sends writes on any buckets in one call:

1. `batch = client.new_batch()`
2. Queue writes on `bucket.in_(batch)`. They return `None`.
3. `await batch.send()` returns one answer per operation, in queue order.

A batch is not a transaction. A refused operation does not stop the others; its refusal is that
operation's `error` in the result. A frame holds at most 255 operations, so the driver splits a
larger batch into frames of 255. Sending the same batch again reuses each frame's request id, so
the server applies it only once.

### Retries

The driver resends a call by itself when that is safe, always under the call's one request id:

- a call the server refused with `NO_QUORUM`, `LEASE_LAPSED`, `DECL_UNAVAILABLE` or `STOPPING`,
  after a wait that starts at 100 ms and doubles up to 5 s, with jitter;
- a call that was never sent;
- a read whose connection closed.

A write whose connection closed after it was sent goes once more, at once, to the same node. The
node remembers the request ids it applied, so the write applies at most once. If that resend is
lost too, the call raises `UnknownOutcomeError`, which names the request id to retry with. Pass
`no_resend=True` to `dial` to send every frame only once. `examples/ring/cluster.py` shows a retry
under a kept id.

Admin calls:

- `create_database`, `create_bucket` and the admin reads (`describe_*`, `show_*`,
  `seeding_status`, `upgrade_status`, `sync_database`) are resent after a refusal too: they are
  safe to repeat. Their `write_outcome` keeps the least certain answer of all sends. If it is
  `unknown`, read the cluster's state back.
- `sync_database` is not resent when a member's log failed an fsync, because that does not clear
  by itself.
- Alters, drops, membership calls and `finalize` are never resent; you decide.
- The five account changes take `CallOptions(request_id=...)`, so retrying under the same id does
  not apply twice. Other admin commands take no request id; their `UNAVAILABLE` is reported as
  `unknown`, so read the state back.

### Examples

`examples/ring/` in the repository has one runnable program per group of calls (they are not in
the wheel):

| File | Shows |
|---|---|
| `quickstart.py`, `quickstart_blocking.py` | the programs above |
| `documents.py` | documents |
| `queues.py` | queues, stacks and leases |
| `keyed_stores.py` | hash and btree stores |
| `cluster.py` | the cluster and retries |
| `admin.py` | databases, buckets, accounts and cluster state |
| `blocking.py` | the blocking client |

Run one from the root of the clone, in the virtual environment from step 1, after the two `export`
lines of step 3:

```bash
python examples/ring/documents.py
```

They connect through `examples/ring/ringenv.py`, which reads `HOARDDB_ADDR`,
`HOARDDB_ROOT_PASSWORD` and `HOARDDB_FINGERPRINT`.

## Trusting a server

A hoardDB server has a self-signed key and no certificate authority. The driver checks the key
before it sends a password. If it does not know the key, `RingClient.dial` raises `TlsTrustError`
and sends nothing. Tell it which server to trust in one of three ways, best first:

1. **Pin the key** (production, CI). Pass `fingerprint="SHA256:..."` from the server's startup line
   to `dial`, or pass `known_servers_path=` to read another `known_servers` file. A different key
   is refused, naming both fingerprints, and never retried.
2. **Trust it once from a terminal.** Run `python -m hoarddb trust localhost:7433`. It shows the
   fingerprint, asks, and on yes records the key in `~/.hoarddb/known_servers`, the file the
   `hoarddb` command-line tool also reads. After that, `dial` needs no `fingerprint`. It sends no
   password.
3. **A throwaway server on this machine.** Pass `insecure_reason="why"` to `dial`. The check is
   off, and the reason is printed as a warning on every dial.

The second way trusts the first connection: anyone in the middle at that moment could show you a
different key, so a pin is stronger. A key that later changes is refused in every case.

## Errors

Every error the driver raises is a `hoarddb.HoardDBError`, so one `except` catches them all.

A refusal from a ring node is a `hoarddb.RingError`, a subclass, with:

- `err.code`: the code name, such as `NOT_FOUND`, `DOCUMENT_EXISTS` or `MOVED`;
- `err.message`: the server's sentence, word for word, with the fix it knows;
- `err.detail`: structured detail, for the codes that define it;
- `err.error_class`: the group, one of `not_found`, `exists`, `permission`, `invalid`,
  `too_large`, `unavailable`, `moved`, `schema`, `conflict`, `cluster`, `corrupt`;
- `err.write_outcome`: for a keyed write, a batch operation or a create, `"applied"`,
  `"not_applied"` or `"unknown"`. A create is several writes, so a create whose last step was
  applied still reports `"unknown"`.

A ring refusal is also an instance of the matching driver class, so `except hoarddb.NotFoundError`
catches a ring `NOT_FOUND` and `except hoarddb.DocumentExistsError` a ring `DOCUMENT_EXISTS`. A
request the driver cannot build raises `InvalidArgumentError` before anything is sent. Bytes that
break the wire layout raise `ProtocolError`.

## Repository layout

| Path | Holds |
|---|---|
| `src/hoarddb/` | the driver |
| `examples/ring/` | the runnable examples |
| `testdata/` | the wire test vectors shared by every hoardDB driver |
| `CHANGELOG.md` | every user-visible change |

## Contributing

- Run `pytest -q`. It needs no server, no network and no `HOARDDB_*` variable: a fake ring node
  answers the tests. The same run checks style and types with `ruff`, `ruff format --check`,
  `mypy --strict` and `pyright` in strict mode.
- Check the wheel and the sdist with `python scripts/smoke_dist.py --build`. It builds both,
  installs the wheel in a clean virtual environment and runs the README quickstarts there.
- `testdata/` is shared by every hoardDB driver and is not edited here. A payload change must match
  the vectors. If the vectors look wrong, open an issue naming the vector.
- The driver never imports or copies code from the hoardDB server.
