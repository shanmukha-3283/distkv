# distkv design

> **Status: M1 in-memory store.** `internal/store` implements a mutex-safe
> in-memory map. The architecture and request flow below remain the target
> design for later milestones in [PLAN.md](PLAN.md).

## Goal

Build a small Dynamo-style key-value store that keeps acknowledged writes
durable, stays available when a minority of replicas fail, and is simple enough
to explain line by line.

## Implemented in M1: in-memory store

`internal/store.Store` is a `map[string]string` guarded by a `sync.RWMutex`.
`Put` and `Delete` take the write lock; `Get` takes the read lock so concurrent
reads can proceed together. Each individual operation is atomic; a sequence of
calls is not a transaction. Values are immutable Go strings, so returning them
needs no defensive copy. Keys and values are opaque strings, including empty
ones; request-level key policy belongs to the HTTP layer.

A plain `sync.Mutex` would be simpler. `RWMutex` is used so reads do not block
each other, assuming a read-heavy workload. For tiny critical sections such as
one map lookup, a plain mutex may be faster; M8 can benchmark both variants
and record the result in `RESULTS.md`. The cost of `RWMutex` is slightly more
bookkeeping and a more careful explanation. The zero value of `Store` is
usable because `Put` creates the map under the write lock on first use.

The store keeps no timestamps or tombstones yet. Durability is added around it
in M2, and last-write-wins metadata arrives with replication in M5.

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
| `internal/store` | Mutex-safe in-memory map with `Put`, `Get`, `Delete` (M1); WAL and snapshots added in M2. | M1, M2 |
| `internal/wal` | Append-only log, fsync policy, CRC-checked replay, snapshots. | M2 |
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
