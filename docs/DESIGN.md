# distkv design

> **Status: M9 complete (Merkle-tree anti-entropy).** All milestones
> (`M0`–`M9`) are implemented and verified: durable WAL/snapshot store with
> `LOCK` guard (`internal/store`, `internal/wal`), consistent hash ring
> (`internal/ring`), heartbeat failure detector (`internal/failure`), quorum
> coordinator with read repair and hinted handoff (`internal/replication`),
> Merkle-tree anti-entropy (`internal/merkle`), HTTP+JSON API & peer client
> (`internal/api`), cluster CLI (`cmd/distkv`), Docker Compose + chaos script
> (`deploy/docker-compose.yml`, `scripts/chaos.sh`), and load generator
> (`cmd/bench`) with measured results in [RESULTS.md](RESULTS.md).

## Goal

Build a small Dynamo-style key-value store that keeps acknowledged writes
durable, stays available when a minority of replicas fail, and is simple enough
to explain line by line.

## Implemented in M1: in-memory store

`internal/store.Store` began in M1 as a `map[string]string` guarded by a `sync.RWMutex`.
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

M1 kept no timestamps or tombstones; M5 adds versioned last-write-wins entries
and tombstones on top of the same map.

## Implemented in M2: WAL, recovery, and snapshots

A durable store opened with `store.Open(dir, opts)` owns three paths in its
data directory: `wal.log`, `snapshot`, and the transient `snapshot.tmp`.
`store.New()` and the zero value remain in-memory-only and perform no I/O.

**WAL record format.** Each record is a 4-byte big-endian payload length, a
4-byte big-endian IEEE CRC32 of the payload, and the payload bytes. The M2
payload is JSON describing one absolute operation (`put` or `delete`); keys and
values are JSON byte arrays so base64 preserves arbitrary bytes, including
invalid UTF-8. M5 adds versioned `putv`/`deletev` records described in its
section below. The WAL package treats payloads as opaque bytes; operation
encoding and decoding live in `internal/store`.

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

`internal/ring.Ring` maps a key to an ordered list of physical nodes. The M5
coordinator uses the first `N` entries as its preference list, so the ring
deliberately returns node IDs only: network addresses will stay in the M7
transport configuration.

**Positions.** Every physical node owns `V` virtual nodes (vnodes), `100` by
default. Vnode `i` of node `id` is hashed from the label `id + "#" + i`; a key
is hashed directly. The hash is the first 8 bytes of SHA-1, read as a big-endian
`uint64`. SHA-1 is used as a non-cryptographic hash because it has good
avalanche behaviour: a one-character key change should land in an unrelated
place on the ring. FNV is faster, but hashing happens once per lookup and once
per vnode during a membership rebuild, so the cost is small compared with the
network calls in later milestones.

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
awareness: the M5 coordinator treats replica errors as failed calls and
tolerates a minority of failures, while M6 adds failure tracking and read
repair. All nodes have equal weight; rack awareness and per-node capacity
weighting are out of scope. Memory is `O(N × V)` entries, which is fine for a small cluster but
would need a different structure at thousands of nodes.

## Implemented in M5: replication and quorum

`internal/replication.Coordinator` combines `internal/ring` with a `Replica`
interface (`PutVersioned`, `GetVersioned`). M5 provides the coordinator library
and tests against in-process fake replicas; peer-to-peer HTTP transport, CLI
flags, and wiring the HTTP API through the coordinator arrive with the cluster
milestone (M7). Defaults are N=3, W=2, R=2 (`DefaultConfig`), configurable in
`Config`. `New` validates positive N/W/R, `W <= N`, `R <= N`, non-negative
timeout (zero selects `DefaultTimeout`, 2 seconds), a non-nil ring and replica
map, non-empty local and replica IDs, and copies the replica map. `New` does
not reject `W + R <= N`, because weaker quorums are valid when configured
deliberately; `Config.QuorumIntersects` reports whether `W + R > N`. Every
operation derives a context with the configured timeout. An already-canceled
parent context returns its context error unchanged before fan-out; cancellation
or deadline expiry after fan-out returns `ErrUnavailable` wrapping the context
error. Ring lookup errors are wrapped so callers can still use `errors.Is`.

**Versioned entries and LWW.** The store's internal map is now
`map[string]Entry`, where an `Entry` has `Value`, `Tombstone`, and
`Version{Timestamp int64, NodeID string}`. Higher timestamps win; equal
timestamps are broken by the lexicographically higher node ID so every replica
resolves a tie identically. The coordinator assigns timestamps from the wall
clock, but a mutex-guarded `lastTimestamp` makes its timestamps strictly
increasing even if the clock repeats or moves backwards, and uses its local ID
as `NodeID`. This is a simple monotonic wall-clock timestamp rather than a full
hybrid logical clock: nodes can still have skewed clocks, so real-time ordering
across coordinators depends on the clock and the deterministic tie-break. A
full HLC or vector clocks remain future options.

`Store.PutVersioned` stores an entry only if its version is newer than the
current entry. It reports `true` when the write was applied or the identical
entry was already present, and `false` for a stale version or a conflicting
entry with the same version; rejected writes add no WAL record. Identical
retries are therefore safe to acknowledge without writing again.
`Store.DeleteVersioned` writes a tombstone at the given version, and
`Store.GetVersioned` returns tombstones as present so replication can resolve
them by version. Versioned mutations reject the zero `Version` with
`ErrInvalidVersion`, because the zero version is reserved for legacy
unversioned entries and could not be distinguished from them after reopen.
Tombstones carry no value: the store normalizes a tombstone's
value to the empty string on write, WAL replay, and snapshot decode.
`Entry.Compare` extends version ordering with a deterministic tombstone-first,
then value tie-break for read resolution of the invalid case where two
coordinator writes share a version; store writes still require a strictly newer
version.

`Put`/`Get`/`Delete` remain unversioned single-node helpers for the M3 HTTP
API: `Put` overwrites unconditionally, while `Get` and `Delete` hide
tombstones. Raw and versioned mutations cannot be mixed on one store: the
first mutation selects the mode and a mutation from the other mode returns
`ErrMixedOperations`, so raw `Put`/`Delete` cannot erase version or tombstone
metadata once a store is used as a replica. `Open` infers versioned mode when
loaded data contains any versioned or tombstone entry. Reads are allowed in
either mode. M7 must route replicated HTTP mutations through the coordinator
rather than the raw store methods.

**Durability format.** Legacy raw `put`/`delete` WAL records use format version
1 and keep unconditional replay semantics. Versioned writes use format version
2 `putv`/`deletev` records with optional `ts` and `node` fields. Replay accepts
both versions but rejects an operation from the wrong version, so an older
binary sees version 2 records as an unsupported operation version rather than
silently ignoring them. Snapshots are now format version 2 and include each
entry's timestamp, node ID, and tombstone flag; decoding still accepts legacy
version 1 snapshots as unversioned entries. On replay, versioned records are
applied only when newer than the current entry, so an old WAL record replayed
over a newer snapshot during compaction's crash window cannot regress state.
Tombstones survive WAL replay, compaction, and snapshots; there is no tombstone
garbage collection yet.

**Write path.** `Put` and `Delete` compute a new version, resolve the N
preference-list replicas with `ring.Lookup(key, N)`, and fan out one
`PutVersioned` call per replica with one goroutine per replica (bounded by N).
`Replica.PutVersioned` returns `(applied bool, err error)`; the coordinator
counts a replica only when that call succeeds with `applied == true` (stored,
or an identical entry was already present). A stale or conflicting rejection
returns `applied == false` and counts as a failed replica, so it cannot fill
the write quorum. The coordinator returns `nil` once W replicas acknowledge,
canceling pending calls through the operation context. A result channel of
capacity N means canceled stragglers can still send and exit without blocking;
when the context becomes ready, the coordinator drains already-buffered results
before deciding whether quorum was reached. Partial writes may remain on
replicas that did not acknowledge; this is safe because retried or later
writes are ordered by version, and M6 adds repair/hinted handoff. Fewer than W
acknowledgements or an expired context returns `ErrUnavailable` with the
per-replica failures and context error wrapped. A missing replica entry for a
ring node counts as a failed replica.

**Read path.** `Get` resolves the same N preference replicas, fans out
`GetVersioned`, and returns once R successful responses arrive. A missing key
or tombstone counts as a successful response; an error does not. Among the
responses received it picks the newest entry using `Entry.Compare`. If the
newest entry is a tombstone or no entry exists, `Get` returns `("", false,
nil)`; an empty value returns `("", true, nil)`. Fewer than R successful
responses or a timeout returns `ErrUnavailable`; as on writes, buffered results
are drained first when the context becomes ready. Sending requests to all N
replicas but waiting for only R means one slow or dead replica does not block
reads even before failure detection exists; the cost is N-R extra read RPCs
per operation. Read repair is deferred to M6.

**Quorum guarantee.** With `W + R > N`, any set of R read responses intersects
any set of W write acknowledgements, so a read sees the newest acknowledged
write when there are no partitions. Because a replica only acknowledges when
it holds the entry (applied or identical duplicate), a stale rejection cannot
stand in for a write acknowledgement. Under a partition the coordinator may
return `ErrUnavailable` or stale data until repair; `Config.QuorumIntersects`
exposes whether the configured N, W, R values give the intersection property.
Deletes are versioned tombstones, so on replicas using versioned operations a
stale replica cannot resurrect a deleted key; raw mutations are rejected once a
store is in versioned mode.

**Limits.** M5 has no real peer-to-peer transport, no CLI flags, and no HTTP
API integration yet. There is no heartbeat failure detector, hinted handoff,
or read repair (M6), no tombstone GC, no retry loop around partial failures or
stale rejections, and no cross-coordinator clock synchronization. Coordinator
timestamps saturate at `math.MaxInt64` to avoid overflow and restart from the
wall clock when the process restarts. Writes can leave partial state on
replicas, which is intentional and safe under version ordering. `Delete`
reports only success or error, not whether the key existed.

## Implemented in M6: failure detection, hinted handoff, and read repair

`internal/failure.Detector` tracks peer liveness with periodic heartbeat probes
(`Interval` 500ms, `ProbeTimeout` 300ms). Each peer starts `Alive` and moves
to `Suspect` after `SuspectTimeout` (1.5s) without a successful heartbeat and to
`Down` after `DownTimeout` (3s). Any successful probe or `RecordHeartbeat`
returns the peer to `Alive` and notifies subscribers outside the detector mutex.

**Hinted handoff.** When `Coordinator` is configured with a `Detector` via
`NewWithOptions`, `Put` and `Delete` skip `Down` replicas without wasting an
RPC, while still sending RPCs to `Suspect` replicas. Once an acknowledged write
reaches `W` replicas, the coordinator records a hint in an in-memory `hintStore`
for any `Down` or failing replica (collecting remaining in-flight replicas in a
bounded background task). Hints coalesce per `(node, key)` using `Entry.Compare`
and are capped per target node (`DefaultMaxHintsPerNode = 10000`) so memory stays
bounded. Writes still require `W` real replica acknowledgements (strict quorum),
so `W + R > N` read-your-writes is preserved. When the failure detector reports a
node back to `Alive` (or on `FlushHints` / optional `HintReplayInterval`), the
coordinator replays queued hints via `PutVersioned` and removes each hint using a
compare-and-delete check so newer concurrent writes are never lost.

**Read repair.** After `Get` collects `R` responses and returns the newest entry
to the caller, a bounded background task collects any remaining `N - R`
responses within the operation timeout and issues `PutVersioned` to every
responder whose entry was missing or older (`!found || entry.Compare(newest) < 0`),
including propagating tombstones so lagging replicas cannot resurrect deleted
keys.

**Limits.** Hints live in coordinator memory rather than on disk or a fallback
peer: if the coordinator itself crashes before replay, un-replayed hints are
lost and convergence falls back to read repair (or Merkle-tree anti-entropy in
M9). Skipping `Down` nodes also means a node that recovers between heartbeat
probes waits up to one `Interval` to receive traffic again.

## Implemented in M7: HTTP peer transport, cluster CLI, and Docker cluster

`cmd/distkv` runs in single-node mode by default, or in replicated cluster mode
when `--id` or `--peers` is set (`--id`, `--peers`, `--n`, `--w`, `--r`). Every
cluster node exposes the client endpoints (`/kv/{key}`, `/ring`, `/health`,
`/metrics`) and internal replica endpoints (`PUT/GET /internal/kv/{key}`) on the
same HTTP listener.

**Transport and wiring.** The coordinator routes local writes/reads through
`LocalReplica` directly into `*store.Store` (avoiding loopback HTTP) and routes
remote replica RPCs through `PeerReplica` (`PUT/GET /internal/kv/{key}` with
JSON + base64 `[]byte` values, version timestamps, node IDs, and tombstone
flags). A shared `PeerProber` drives `internal/failure.Detector` against peers'
`GET /health` endpoints, and `GET /ring` exposes node states, `pending_hints`,
and optional `?key=` preference lists. Client operations return `503` when quorum
(`ErrUnavailable`) cannot be reached, and `DELETE /kv/{key}` is idempotent (`204`
on quorum tombstone write). `store.Open` acquires an exclusive non-blocking
`flock` on `<data-dir>/LOCK` on Unix so two processes cannot share a data
directory.

**Docker and chaos testing.** `Dockerfile` builds a static `distkv` binary into
Alpine, and `deploy/docker-compose.yml` defines a 3-node cluster (`node1`,
`node2`, `node3` on ports `8081..8083`, `N=3, W=2, R=2`) with per-node named
volumes and healthchecks. `scripts/chaos.sh` drives writes against a surviving
node, kills `node3` mid-load, verifies zero acknowledged-write loss while
`node3` is down, restarts `node3`, and verifies convergence after recovery. An
in-process multi-node Go integration test (`TestClusterZeroAcknowledgedWriteLossOnNodeKill`)
verifies the same property deterministically under `-race`.

## Implemented in M8: benchmarks, CAP trade-offs, and next steps

`cmd/bench` drives concurrent mixed `PUT`/`GET` HTTP workloads against either an
external cluster (`--urls`) or locally spawned `distkv` node processes
(`--nodes 1|3|5`), reporting throughput (`ops/sec`) and nearest-rank `p50`,
`p95`, and `p99` latencies overall and broken down by `PUT` and `GET`. With
`--measure-recovery`, it also kills a replica mid-stream, writes while it is
down, restarts it, and measures elapsed wall-clock time to full replica
convergence. Actual measured runs are recorded in [RESULTS.md](RESULTS.md).

### CAP and Consistency Trade-offs

- **Tunable quorum on a static preference list:** With defaults `N=3, W=2, R=2`,
  `W + R > N` ensures every read quorum overlaps every write quorum when there
  are no partitions, giving read-your-writes. Choosing `W=1, R=1` trades away
  that overlap for lower write latency and higher availability during multi-node
  failures.
- **Strict quorum over sloppy quorum:** `distkv` requires `W` acknowledgements
  from the key's `N` preference-list replicas rather than counting a hinted
  fallback node toward `W`. Under a single-node crash (`N=3, W=2`), all
  acknowledged writes survive on at least one remaining preference replica; the
  cost is rejecting writes (`503`) if two of the three replicas fail.

### What Breaks Under a Network Partition

- **Minority side availability:** A node isolated from a quorum (`< W` or `< R`
  reachable preference replicas) returns `503 Service Unavailable` (`ErrUnavailable`)
  for both reads and writes until connectivity heals.
- **Silent overwrites and clock-skew rejections (LWW):** Concurrent writes to the
  same key from different partitions or coordinators are ordered solely by
  `(Timestamp, NodeID)`. When the partition heals, the lower-version write is
  silently discarded. If one coordinator's wall clock lags behind another's,
  its writes can be rejected by replicas as stale (`503`) until its clock
  advances past the stored version.
- **In-memory hint loss on coordinator crash:** Hinted handoff queues missed
  writes in coordinator memory rather than on disk. If the coordinator crashes
  while holding un-replayed hints, those hints are lost; convergence then
  depends on read repair or periodic Merkle-tree anti-entropy (`M9`).
- **Static membership:** Ring membership is fixed by `--peers` at startup, so
  permanently replacing a dead machine requires updating configuration and
  restarting nodes.

### What to Do Next

- **Vector clocks (or Dotted Version Vectors):** Track causal history across
  coordinators so concurrent conflicting writes are preserved as siblings
  instead of silently dropped by wall-clock LWW.
- **gRPC + binary framing:** Replace HTTP+JSON+base64 internal replica calls to
  remove the ~33% base64 payload overhead and support streaming snapshot/Merkle
  transfers.
- **Dynamic membership (gossip) & on-disk hint log / tombstone GC:** Add SWIM
  membership discovery, persist hints to disk across restarts, and expire old
  tombstones once all replicas have converged past a safe cluster watermark.

## Implemented in M9: Merkle-tree anti-entropy

`internal/merkle` adds periodic background anti-entropy synchronization so
replicas converge even on cold keys that are never read after a lost hint or
silent partition.

- **Fixed-bucket Merkle tree (`Tree`):** Keys are hashed with SHA-256 modulo
  `DefaultBuckets` (`64`). Each leaf hashes the sorted `(key, value, ts, node,
  tombstone)` tuples in its bucket; internal nodes hash child pairs in a
  heap-indexed binary tree.
- **Scoped tree comparison (`SharedKeyFilter`):** When syncing with a peer, each
  side hashes only keys whose `N`-replica preference list on `ring.Ring`
  includes both nodes, preventing unrelated keys from being pushed in `N <
  cluster size` topologies (such as a 5-node cluster with `N=3`).
- **Bidirectional bucket sync (`SyncPeer`):** If the Merkle roots match
  (`GET /internal/merkle?peer=<id>`), sync returns immediately with zero key
  transfers. Otherwise, `Diff` walks only differing subtrees, fetches only
  differing leaf buckets (`GET /internal/merkle/bucket/{b}?peer=<id>`), pulls
  newer/missing remote entries locally via `PutVersioned`, and pushes
  newer/missing local entries to the peer via `PUT /internal/kv/{key}`.
  `cmd/distkv` runs `SyncPeer` periodically against `Alive` peers.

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

## Request flow

- **Write (implemented in `internal/replication` in M5):** the coordinator
  hashes the key on the ring to find `N` replicas, writes versioned entries to
  them, and returns success after `W` acknowledgements. Each entry carries a
  timestamp and node ID so replicas resolve conflicts with last-write-wins.
- **Read (implemented in `internal/replication` in M5, repaired in M6):** the
  coordinator asks preference replicas, returns the newest value after `R`
  successful responses, and repairs any replicas that returned missing or older
  versions in the background.
- **Durability:** before a replica acknowledges a write, the record is appended
  to its WAL. A torn or corrupt tail is detected on replay and discarded.

With `R + W > N`, reads and writes overlap in at least one replica, which gives
read-your-writes when there are no partitions. Under a partition, strict quorum
rejects minority-side requests (`503`) while majority-side writes converge via
hinted handoff and read repair; concurrent writes across partitions resolve via
last-write-wins (see [CAP and Consistency Trade-offs](#cap-and-consistency-trade-offs)).

## Component responsibilities

| Component | Responsibility | Milestone |
| --- | --- | --- |
| `internal/store` | Mutex-safe in-memory map (M1), WAL-backed durability, snapshots, compaction (M2), versioned LWW entries/tombstones (M5), directory lock (M7), and `SnapshotEntries` (M9). | M1, M2, M5, M7, M9 |
| `internal/wal` | Append-only log, fsync policy, CRC-checked replay and tail repair. | M2 |
| `internal/api` | `/kv/{key}`, `/health`, `/metrics`, `/ring`, `/internal/kv/{key}`, `/internal/merkle`, and HTTP peer clients. | M3, M7, M9 |
| `internal/ring` | Consistent hash ring with virtual nodes. | M4 |
| `internal/replication` | Quorum coordinator, read repair, and hinted handoff. | M5, M6 |
| `internal/failure` | Heartbeat-based `Alive`/`Suspect`/`Down` failure detector. | M6 |
| `internal/merkle` | Fixed-bucket SHA-256 Merkle tree and bidirectional anti-entropy sync. | M9 |
| `cmd/distkv` | Single-node and cluster node binary (`--id`, `--peers`, `--n`, `--w`, `--r`). | M0, M2, M3, M7, M9 |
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
