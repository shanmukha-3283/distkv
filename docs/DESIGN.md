# distkv design

> **Status: M2 WAL + recovery.** `internal/store` implements a mutex-safe
> in-memory map with optional durability through `internal/wal` and snapshots.
> The distributed architecture and request flow below remain the target
> design for later milestones in [PLAN.md](PLAN.md).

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
binary exposes this as `--fsync` along with `--data-dir`, opens/replays the
store, and exits until the HTTP API lands in M3.

**Limits.** A complete record with a bad CRC and later bytes fails startup
without truncating, but a corrupt length field in the middle (or a bad CRC in
the final record) still truncates from the first invalid record onward because
there is no resync marker. There is no file lock yet, so only one process
should use a data directory (M7). There is no group commit or background
compaction; M8 can measure whether either is worthwhile.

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
| `internal/api` | `/kv/{key}`, `/health`, `/metrics`, `/ring` handlers. | M3 |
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
