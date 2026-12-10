# Changelog

User-visible changes before 1.0, newest first. Before 1.0 a change is made directly, with no alias
and no deprecation.

The driver speaks the ring protocol only; `hoarddb.ring.RingClient` is the entry point. The
entries under "The earlier client" record the single-store client that "Removed" deletes. They
describe no code in this package.

## Unreleased

### Added

- **Batches, many-element writes, store reads and aggregates, matching the Go ring driver.**
  - `RingClient.new_batch()` and `bucket.in_(batch)` queue writes on any buckets, and
    `batch.send()` sends them in one call. It answers every operation in queue order; a refused
    operation is that operation's `error`. A frame holds at most 255 operations, so a larger batch
    is split into frames of 255 sent together. Each frame keeps its request id for a retry.
  - Writes queued on a batch-bound handle answer `None`. A plain bucket's writes still answer
    `RingWriteResult`, `bytes` or the lease type.
  - `push_many`, `push_heap_many` and `put_many` write 1 to 1000 elements, all or none.
    `KeyedEntry` and `HeapEntry` name the entries.
  - `peek`, `peek_keyed`, `store_get`, `store_list`, `store_list_expanded` and `store_count` read a
    store without a scan. A page is a `RingElementPage` (elements, keys, heap priorities, `more`,
    `cursor`, `expanded`, `served`).
  - `get_fields` reads named scalars; `get_expanded` (`RingExpandedDocument`) also reads the
    documents they point at.
  - `sum`, `sum_by`, `count_by` and `describe_store` read an aggregate the store keeps.
  - Entity and store handles have the same calls (`get`, `list`, `list_expanded`, `count`,
    `describe`, ...), and the blocking client has all of them, including `BlockingBatch`.
  - The README shows the calls.

- **Every admin call of the Go ring driver.** `RingClient` gains:
  - databases: `create_database_with_storage`, `create_database_buffered`, `show_databases`,
    `describe_database`, `alter_database`, `alter_database_durable`, `sync_database`;
  - buckets: `create_bucket_expiring` (a bucket's expiry field, each queue's `expire_path`, and
    the aggregates a store field keeps), `alter_bucket`, `drop_bucket`, `drop_bucket_expecting`,
    `show_buckets`;
  - the cluster: `describe_node` (its `RingNodeDescription.catch_up` has `caught_up()`),
    `seeding_status`, `seeding_retry`, `seeding_forget`, `join`, `join_with_key`, `promote`,
    `leave`, `remove_node`, `replace_node`, `replace_node_with_key`, `upgrade_status`, `finalize`;
  - users: `create_user`, `alter_user`, `drop_user`, `grant_role`, `revoke_role`, `show_users`,
    `describe_user`, and `password_min_length`.

  A password is never sent: `create_user` and `alter_user` derive the Argon2id credential on the
  client. The blocking client has the same names. Every request and reply is checked byte for byte
  against the shared wire vectors. `examples/ring/admin.py` shows the calls.

- **Admin reads, `sync_database` and account changes are retried; other admin calls are not.**
  - `describe_*`, `show_*`, `seeding_status`, `upgrade_status`, `sync_database` and the two creates
    are resent under the same request id after a refusal that clears by itself.
  - `sync_database` is not resent when a member's log failed an fsync, because that does not clear
    by itself. With no timeout, it waits the server's 30 s per member on top of the request
    timeout.
  - Alters, drops, membership calls and `finalize` are sent once. An `UNAVAILABLE` answer to one
    raises `UnknownOutcomeError`, with the advice to read the cluster's state back.
  - Account changes take `CallOptions(request_id=...)`, so retrying under the same id does not
    apply twice.

- **`write_outcome` on a ring refusal.** `err.write_outcome` says what the node knows about a
  failed write: `"not_applied"` (nothing was written), `"applied"` (the write took its position)
  or `"unknown"`. It is set on an `UNAVAILABLE` that answers a keyed write, a batch operation or a
  create. A create is several writes, so an `applied` step reports `"unknown"`, as does a frame
  from an older node that sends no outcome. A read has no outcome.

- **`create_database` and `create_bucket` are resent after a refusal that wrote nothing.** The
  server documents both as safe to repeat. The driver resends under the same request id, with the
  same backoff, until it gets an answer or the call's deadline passes; `no_resend` turns this off.
  The outcomes of all sends combine as in the Go driver: `not_applied` every time returns that
  refusal, and `applied` or `unknown` on any send reports `unknown`, with the advice to read the
  cluster's state back before running it again. Admin reads and account changes follow the same
  rule; see the entry above.

- **Leases on a fifoStore or lifoStore field.**
  - `claim(count)` leases up to 65535 messages without removing them, and returns the lease id and
    the messages.
  - `ack` removes them for good; `release` puts them back.
  - `extend` moves the deadline to 1000 to 3600000 ms from now.
  - `lease_get` reads what a live lease holds, so you can recover a lost claim reply.

  An expired or unknown lease is an answer (`live` or `found` is False), not an error. The calls
  are on a bucket, on a store handle and on the blocking client. `examples/ring/queues.py` runs
  them.

### Removed

- **The earlier single-store client is removed: the package is the ring driver only.** `connect()` is
  gone; the entry point is `RingClient` (`RingClient.dial` takes an address, a password and a
  fingerprint), as the README quickstart shows, and `hoarddb/__init__.py` exports the ring client, its
  call shapes and the error vocabulary. Gone with it: `Client`, `Database`, `AsyncClient`,
  `ConnectOptions`, `PoolOptions`, the typed bucket handles (`HashBucket`, `BTreeBucket`,
  `FifoBucket`, `LifoBucket`, `HeapBucket`, `BlobBucket`, `Bucket`, `OpenedBucket`, `FieldStore`,
  `AsyncCursor`, `Cursor`) and their options, the cursor and the find/range/count/peek verbs, the
  update-operation types, and the public types of that API (`BatchResult`, `Blob`, `BlobWriteResult`,
  `BucketDeclaration`, `BucketInfo`, `BucketStats`, `DatabaseInfo`, `Entry`, `FieldBlob`,
  `FieldEntry`, `FieldSpec`, `FieldTypes`, `FieldWriteResult`, `Filter`, `Health`, `IndexSpec`,
  `NodeInfo`, `PoolStats`, `ServerInfo`, `StoreFieldInfo`, `StoreSpec`, `StoreType`, `UpdateOps`,
  `WriteResult`). The modules that spoke the earlier wire are deleted, not deprecated: `from hoarddb import connect` fails at import, and there is no alias, no
  subpath to reach the old client and no version stamp to select it. The ring calls that replace them
  are in the README's "The calls" table.
- **`import hoarddb.aio` is gone**: the asyncio client of the earlier wire is deleted with it. The
  ring client is asyncio, and `hoarddb.ring.blocking` has the same calls as plain functions.
- The examples of that client (`examples/*.py`, one per store type) are gone; `examples/ring/` holds
  one runnable example per group of ring calls. The live-server suite it ran, its helpers and its
  download script (`scripts/fetch-server.sh`, `testing/server.json`, `testing/README.md`) are gone
  too: the unit tests answer the frames of a ring node from a fake and need no server binary.
  `read_document`, `accept_first_sight` and the error classes stay.
- The README documents the ring client only: its "Five minutes" path, its "Status", its "The six
  store types", "Errors", "Cancellation", "Retries" and "Compatibility" sections went with the API
  they described, and "Trusting a server" and a new "Errors" section are written for `RingClient`.

### Changed

- **The refusal of a key the client has not been told to trust names the ring fixes.** It said to pin
  the key in a `hoarddb://` URI and to pass `tls=TlsOptions(on_unknown_server=accept_first_sight)`;
  it now says to dial with `fingerprint="SHA256:..."`, to record the key in
  `~/.hoarddb/known_servers` with `python -m hoarddb trust`, or to dial with
  `insecure_reason="..."` for a throwaway server. `python -m hoarddb --help` and the message of a
  non-terminal `trust` say the same, and the refusal of an awaitable `on_unknown_server` names the
  ring client instead of `hoarddb.aio`.
- The package's own `testdata/` and `handbook/` copies are gone: the tests read the shared wire
  vectors, and `tests/test_corpus.py` fails if a copy comes back. The shared corpus holds the ring wire only, and
  the tests that replayed rows of the earlier engine's wire are deleted with that wire; `tests/held/` keeps only the BSON vector tests.

### Fixed

- **A claim made right after `create_database` no longer fails with NOT_OWNER.** A claim is the one
  keyed call a node does not forward, so a claim routed by a view taken before its database existed
  went to the dialled node and came back NOT_OWNER until the background refresh ran. The driver now
  fetches the view at once (bounded by the call's deadline) and sends the claim once more, under the
  same request id, to the owner the new view names. A second refusal is returned as it came.
- **The test suite runs in the published repository.** The tests look for each vector folder in
  the repository's own `testdata/` first and then in the `testdata/` beside it, and a missing folder
  names both places they looked.

### The earlier client

The entries below describe the single-store client that "Removed" deletes; they are kept as the
record of what it changed and describe no code in this package.

- Fixed: `pop()` returned `None` (from a store field, an empty `FieldEntry`) while the server removed the
  entry. The server answers a pop with a list, and the driver now reads it.
- **BREAKING: `pop()` returns a list**, on buckets and on store fields, as `peek()` does: one entry by
  default, up to 100 with the new `pop(limit=...)`, and `[]` when there is nothing to take. It returned
  one document or `None`. Code written for the old return value still runs and means something else,
  so change every call:

  ```python
  # A bucket, before:
  job = jobs.pop()
  if job is not None:
      handle(job)

  # A bucket, after:
  popped = jobs.pop()
  if popped:
      handle(popped[0])

  # A store field, before:
  entry = purchases.pop()
  if entry is not None:
      handle(entry.element)

  # A store field, after:
  popped = purchases.pop()
  if popped:
      handle(popped[0].element)
  ```

  The loop that silently changes meaning is the usual consumer:

  ```python
  # Before. With this release it NEVER ENDS: [] is not None, and handle() is given a list.
  while (job := jobs.pop()) is not None:
      handle(job)

  # After: [] ends the loop.
  while popped := jobs.pop():
      handle(popped[0])

  # Or take up to 100 in one request.
  while batch := jobs.pop(limit=100):
      for job in batch:
          handle(job)
  ```

  A pop answer that says an entry was removed and carries none the driver can read now raises
  `ProtocolError`; it is never reported as an empty queue.
- Changed: a `pop` whose answer is lost says in its hint how many entries it may have removed. A pop
  answer that says "not found" and still carries entries raises `ProtocolError`.
- Changed: the connection is kept after `DocumentExistsError` and `BatchTooLargeError`, as the server
  keeps it; a refused `put` no longer costs a new connection.
- Changed: the driver vectors under `testdata/` are refreshed to the current wire contract, and a test
  now fails when the copy differs from its source.

- New: `upsert(key, doc)` on `HashBucket`, `BTreeBucket` and `Bucket`, blocking and asyncio. It replaces
  the document under the key, or creates it.
- Changed: a `put`, `insert` or `insert_many` that names a key which already holds a document now raises
  `DocumentExistsError` (code `DOCUMENT_EXISTS`, `write_outcome="not_applied"`). It was reported as
  `InternalError` with the code `UNKNOWN(18)`. On a hash or btree bucket `put` stores a new document
  and never replaces one; its documentation said it replaced. (A heap replaces the entry under a held
  key, a fifo or lifo pushes a second entry, and a blob bucket refuses `put`.) The quick start uses
  `upsert`, so it can be run again.
- New: `BatchTooLargeError` (code `BATCH_TOO_LARGE`) for a batch the store refuses whole. It was
  reported as `InternalError` with the code `UNKNOWN(17)`.
- Fixed: `insert_many` halves a batch the server refuses with `BATCH_TOO_LARGE` and sends the halves in
  order, as its documentation says. It raised instead, because it only recognised the refusal an
  earlier server sent.
- Changed: when a later part of a halved `insert_many` fails after earlier parts were stored, the error's
  `write_outcome` is `"unknown"` and `retryable` is false, whatever the failed part reported for
  itself, and its hint says how many documents were written and to resend only
  `docs[written_count:]`. It could say `"not_applied"` with a hint that began "Nothing was stored".

- A per-call `timeout=` or `request_timeout=` of zero is now refused locally, as is a negative,
  non-finite or over-an-hour value. `timeout=0` raises `InvalidArgumentError`; `request_timeout=0`
  raises `ConfigError`.
- asyncio client: an idle connection that the server closed while the event loop was not running
  (the close sits unread in the socket) is now found at checkout and replaced. Before, the pool
  handed it out, and a write on it failed with `ConnectionFailedError` (outcome unknown). The
  blocking client already behaved this way.
- New: `python -m hoarddb trust <host[:port]>` shows the key a server presents, asks once on a
  terminal and records it in `~/.hoarddb/known_servers`, so that a bare `hoarddb://host` URI works. It
  sends no password and writes nothing unless you answer yes. The README now opens with the
  five-minute path, and `examples/` holds one runnable example per store type.
- Typing: `HoardDBError`'s attributes are now declared on the class, so `err.write_outcome` is
  `Literal["applied", "not_applied", "unknown"] | None` under pyright too (it was widened to
  `str | None`). New: `scripts/smoke_dist.py`, the wheel and sdist smoke test.
