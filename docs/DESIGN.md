# distkv design

> **Status: M4 consistent hashing ring.** `internal/store` implements a
> mutex-safe map with optional WAL/snapshot durability, `internal/wal` provides
> the log, `internal/api` plus `cmd/distkv` serve the single-node HTTP API, and
> `internal/ring` maps keys to ordered replica lists. The distributed
> architecture and request flow below remain the target design for later
> milestones in [PLAN.md](PLAN.md).

## Goal

Build a small Dynamo-style key-value store that keeps acknowledged writes
durable, stays available when a minority of replicas fail, and is simple enough
to explain line by line.

## Implemented in M1: in-memory store

`internal/store.Store` is a `map[string]string` guarded by a `sync.RWMutex`.
`Get` takes the read lock so concurrent reads can proceed together. `Put` takes
the map write lock; `Delete` checks existence under the read lock and removes
under the write lock. Each individual operation is atomic; a sequence of calls
is not a transaction. Values are immutable Go strings, so returning them needs
no defensive copy. Keys and values are opaque strings, including empty ones;
request-level key policy belongs to the HTTP layer.

A plain `sync.Mutex` would be simpler. `RWMutex` is used so reads do not block
each other, assuming a read-heavy workload. For tiny critical sections such as
one map lookup, a plain mutex may be faster; M8 can benchmark both variants
and record the result in `RESULTS.md`. The cost of `RWMutex` is slightly more
bookkeeping and a more careful explanation. The zero value of `Store` is
usable because `Put` creates the map under the write lock on first use.

The store keeps no timestamps or tombstones yet. Last-write-wins metadata
arrives with replication in M5.

## Implemented in M2: WAL, recovery, and snapshots

A durable store opened with `store.Open(dir, opts)` owns three paths in its
data directory: `wal.log`, `snapshot`, and the transient `snapshot.tmp`.
`store.New()` and the zero value remain in-memory-only and perform no I/O.

**WAL record format.** Each record is a 4-byte big-endian payload length, a
4-byte big-endian IEEE CRC32 of the payload, and the payload bytes. The payload
is JSON describing one absolute operation (`put` or `delete`); keys and values
are JSON byte arrays so base64 preserves arbitrary bytes, including invalid
UTF-8. The WAL package treats payloads as opaque bytes; operation encoding and
decoding live in `internal/store`.

**Write path.** `Put` and `Delete` take a writer mutex, append the record to
the WAL (fsyncing when the policy is `always`), and only then mutate the map
under its `RWMutex`. Reads take only the map read lock, so they do not wait for
disk fsyncs. If a WAL write or fsync fails, the log tries to truncate back to
the previous valid size and sync that rollback; the map is unchanged and the
log is marked unusable until it is reset by compaction or reopened. If that
rollback also fails, the returned error says the record may replay after a
restart. A delete of a missing key writes no record.

**Recovery.** `Open` loads the snapshot (if present), then replays WAL records
in order. A short header or payload or an invalid length marks the first
invalid record: the valid prefix is kept, the trailing bytes are truncated and
fsynced, and the repair is reported in `wal.ReplayResult`, which `store.Open`
exposes through `Store.ReplayResult()` (the node binary prints a warning on
stderr when repair happens). A complete record with a bad CRC and trailing
bytes after it is treated as mid-log corruption and fails startup without
truncating, protecting later records. A complete record with a valid CRC but
an unknown version, operation, or invalid JSON is also a hard error, and so is
a corrupt snapshot. A corrupted length field in the middle of the log can
still look like a torn tail and discard the suffix, because the format has no
resync marker; that limitation is covered by a test and the repair report.

**Compaction.** `Compact` blocks writers, copies the map while reads may
continue, and writes `snapshot.tmp` with fsync, renames it to `snapshot`, and
fsyncs the directory. Only then does it truncate and fsync `wal.log`. If a
crash happens between the snapshot rename and WAL truncation, replay applies
the old absolute operations over the new snapshot again; replay is idempotent,
so the result is unchanged. Writes stay blocked for the whole compaction, so
no newer record can be lost by the truncation. Compaction is manual in M2.

**Fsync policy.** `always` (the default) fsyncs every append. `never` skips
per-append fsync for speed but does not promise machine-crash durability; tail
repair, snapshot writes, directory syncs, and WAL reset always fsync. The node
binary exposes this as `--fsync` along with `--data-dir` and `--addr` (see M3
below).

**Limits.** A complete record with a bad CRC and later bytes fails startup
without truncating, but a corrupt length field in the middle (or a bad CRC in
the final record) still truncates from the first invalid record onward because
there is no resync marker. There is no file lock yet, so only one process
should use a data directory (M7). There is no group commit or background
compaction; M8 can measure whether either is worthwhile.

## Implemented in M3: HTTP API and node lifecycle

`internal/api.Handler` wraps a small `Store` interface (`Put`, `Get`,
`Delete`) and routes requests with Go 1.22 method-and-path patterns. The
durable `*store.Store` satisfies it directly; tests can inject a fake store to
exercise error paths. `cmd/distkv` builds the handler around the opened store
and serves it with `net/http`.

The API is deliberately small and uses raw request/response bodies for values:

| Request | Response |
| --- | --- |
| `PUT /kv/{key}` | Raw request body becomes the value. `204 No Content`; empty body is an empty value; bodies over the limit are `413`. |
| `GET /kv/{key}` | `200 OK` with raw bytes and `application/octet-stream`; missing key is `404`. |
| `DELETE /kv/{key}` | `204 No Content` if present; missing key is `404`. |
| `GET /health` | `200 OK` with `{"status":"ok"}`. |
| `GET /metrics` | `200 OK` with Prometheus-style plain-text counters. |
| `/kv/` | `400 Bad Request` with a JSON error for GET/PUT/DELETE; other methods are `405`. |

Error responses are JSON `{"error":"..."}` with constant messages; store
errors become a generic `500` and do not leak file paths or WAL details. The
server logs the operation, key, and underlying error for a store failure, never
the value. Wrong methods return `405` with an `Allow` header, and unknown paths
return JSON `404`. Keys are single decoded path segments via
`r.PathValue("key")`; an escaped slash inside a key (for example `a%2Fb`) works
and is not treated as a nested path, but a key that is exactly `/` cannot be
represented because `/kv/` is the empty-key route. Keys `.` and `..` should also
be escaped. Query strings are ignored. `HEAD` is rejected explicitly with `405`
because `GET` patterns also match it.

**Metrics.** Each `/metrics` response prints fixed-order, label-free counters
for total HTTP requests, 5xx responses, bad KV requests (400/413), store
errors, and successful/missed PUT/GET/DELETE operations. They are `atomic.Uint64`
values so handlers and scrapes can run concurrently without a shared mutex. A
scrape loads counters independently, so values can be slightly inconsistent
across lines; `/metrics` also counts its own request. The 5xx counter observes
the final response status rather than only store errors. There are no labels,
histograms, or per-status counters yet because plain counters are enough for
M3.

**Node lifecycle.** `cmd/distkv` keeps `--data-dir` and `--fsync` and adds
`--addr` (default `127.0.0.1:8080`) and `--max-value-bytes` (default 1 MiB);
`--id`, `--peers`, `--n`, `--r`, and `--w` wait for the milestones that use
them. After opening/replaying the store (and warning about any repaired WAL
tail), it binds the address, prints the listening address (warning if it is
non-loopback), and serves with server read-header, read, write, and idle
timeouts. `PUT` bodies are capped with `http.MaxBytesReader` before reading; the
default can be raised or lowered with the flag as needed.

On the first SIGINT/SIGTERM it calls `http.Server.Shutdown` with a bounded
timeout, restores default signal handling so a second signal can terminate a
stuck process, forces `Close` if draining expires, waits for `Serve` to return,
and then closes the store under a bounded timeout too. That order means
in-flight handlers normally finish before the WAL closes, while a slow WAL sync
cannot hold process shutdown forever. If store close times out, the process
returns a nonzero exit code.

**Trade-offs and limits.** Raw bodies preserve arbitrary bytes (including NUL
and invalid UTF-8) and are simple with `curl`, but later replication metadata
(timestamps, node IDs) will need headers or an envelope. The 1 MiB body cap
protects memory but rejects larger single values unless the operator changes
the flag; there is no streaming path yet. `DELETE` of a missing key returns
`404` for clarity even though it is idempotent. Health reports that the process
is alive, not that the disk or WAL is healthy. There is no authentication or
TLS; the default listens only on loopback, so exposing the node requires an
explicit non-loopback `--addr` (which logs a warning). One process per data
directory is assumed until a file lock arrives in M7.

## Implemented in M4: consistent hashing ring

`internal/ring.Ring` maps a key to an ordered list of physical nodes. The
coordinator in M5 will use the first `N` entries as its preference list, so the
ring deliberately returns node IDs only: network addresses stay in the M5
transport configuration.

**Positions.** Every physical node owns `V` virtual nodes (vnodes), `100` by
default. Vnode `i` of node `id` is hashed from the label `id + "#" + i`; a key
is hashed directly. The hash is the first 8 bytes of SHA-1, read as a big-endian
`uint64`. SHA-1 is used as a non-cryptographic hash because it has good
avalanche behaviour: a one-character key change should land in an unrelated
place on the ring. FNV is faster, but hashing happens once per lookup and once
per vnode during a membership rebuild, so the cost is small compared with the
network calls in M5.

**Lookup.** All vnode positions are kept in one slice sorted by `(hash, node,
vnode)`. `Lookup(key, n)` hashes the key, binary-searches for the first entry
at or after that hash, wraps to the start if needed, and walks clockwise until
it has collected `n` distinct physical nodes. Equal hashes are ordered by node
ID and vnode index, so collisions are deterministic. The result is a fresh
slice; callers cannot mutate ring state through it.

**Membership changes.** `AddNode` and `RemoveNode` rebuild the sorted entry
slice from the node set under a write lock. A full rebuild builds `N × V`
entries and sorts them in `O(N × V log(N × V))`, which is negligible for the 3
to 5 node cluster in this project, and it avoids stale-vnode bugs that
incremental insertion and removal can introduce. Lookups take only the read
lock, so readers run concurrently with each other and block only while
membership changes. Removing a node deletes all of its vnodes; adding it back
recreates exactly the same positions.

**Virtual nodes and balance.** A single hash position per node would leave one
node owning a large or tiny arc by chance. Many vnodes split each node's
ownership into small arcs, which spreads keys more evenly. With vnodes, adding
or removing one node moves only keys whose clockwise successor changed: for
primary ownership, roughly `1/(N+1)` of keys on a join and `1/N` on a leave,
instead of remapping almost everything as `hash(key) mod N` would. The balance
test uses 10,000 fixed keys and asserts that the relative standard deviation of
primary-key counts is at most `0.25`. The join and leave tests use 5,000 fixed
keys and measure primary ownership with `Lookup(key, 1)`: a join must move only
keys whose new primary is the joining node, with moved fraction in `[0.15,
0.35]` (theoretical `1/(N+1) = 0.25`), and a leave must not change the primary
of keys owned by another node. Replica lists of more than one node can still
change for keys whose primary did not move; that is expected. These thresholds
are correctness bounds for deterministic tests, not benchmark results.

**Errors.** `Lookup` rejects a non-positive replica count (`ErrInvalidCount`),
an empty ring (`ErrEmptyRing`), and a request for more distinct nodes than the
ring contains (`ErrNotEnoughNodes`); it never returns a partial list. `New` and
`AddNode` reject empty (`ErrInvalidNode`) and duplicate (`ErrDuplicateNode`)
node IDs; `RemoveNode` rejects empty (`ErrInvalidNode`) and unknown
(`ErrUnknownNode`) node IDs. Failed mutations leave the ring unchanged. The
zero value is an empty ring with the default vnode count.

**Limits.** Membership is static in each process; there is no gossip or
automatic discovery (M9 is a possible stretch). The ring has no health
awareness, so M5 and M6 must skip failed replicas and handle read repair. All
nodes have equal weight; rack awareness and per-node capacity weighting are out
of scope. Memory is `O(N × V)` entries, which is fine for a small cluster but
would need a different structure at thousands of nodes.

## Target architecture

```text
                         client
                           |
                    HTTP + JSON
                           |
                  +--------v---------+
                  | internal/api     |
                  +--------+---------+
                           |
              +------------v-------------+
              | internal/replication     |
              | coordinator              |
              | N=3 replicas, W=2, R=2   |
              +--+-----------+--------+-+
                 |           |        |
          +------v---+ +-----v----+ +-v--------+
          | replica  | | replica  | | replica  |
          |    A     | |    B     | |    C     |
          +----------+ +----------+ +----------+
            each replica:
              internal/store  (in-memory map + snapshot)
              internal/wal    (length + CRC32 + payload)
```

Supporting pieces:

```text
key -----------------> internal/ring ------> N distinct replicas (vnodes)
heartbeat -----------> internal/failure ---> suspect / down nodes
down replica ---------> hinted handoff ----> replay when it returns
stale read response --> read repair -------> update lagging replicas
```

## Request flow (planned)

- **Write:** the coordinator hashes the key on the ring to find `N` replicas,
  writes to them, and returns success after `W` acknowledgements. Each value
  carries a timestamp and node ID so replicas can resolve conflicts with
  last-write-wins.
- **Read:** the coordinator asks `R` replicas, returns the newest value, and
  repairs replicas that returned older versions.
- **Durability:** before a replica acknowledges a write, the record is appended
  to its WAL. A torn or corrupt tail is detected on replay and discarded.

With `R + W > N`, reads and writes overlap in at least one replica, which gives
read-your-writes when there are no partitions. Under a partition the store
favours availability and later convergence, so reads may be stale; this
trade-off and its limits will be expanded in M8.

## Component responsibilities

| Component | Responsibility | Milestone |
| --- | --- | --- |
| `internal/store` | Mutex-safe in-memory map (M1), WAL-backed durability, snapshots, and compaction (M2). | M1, M2 |
| `internal/wal` | Append-only log, fsync policy, CRC-checked replay and tail repair. | M2 |
| `internal/api` | `/kv/{key}`, `/health`, `/metrics` handlers and plain counters (M3); `/ring` later. | M3 |
| `internal/ring` | Consistent hash ring with virtual nodes. | M4 |
| `internal/replication` | Quorum coordinator, read repair, hinted handoff. | M5, M6 |
| `internal/failure` | Heartbeat-based suspect/down detection. | M6 |
| `cmd/bench` | Latency percentiles and throughput measurements. | M8 |

## Guiding choices

- **Standard library first.** Core logic uses only Go's standard library, which
  keeps the code easy to read and the dependency surface small.
- **Simple conflict resolution.** Last-write-wins with a timestamp and node-ID
  tie-break is easier to reason about than vector clocks. The cost is that
  concurrent writes can silently discard the older one. Vector clocks are a
  later option if needed.
- **Tests prove the guarantees.** Quorum behaviour, replay after corruption,
  convergence, and chaos runs are tested before their numbers are recorded in
  [RESULTS.md](RESULTS.md).
