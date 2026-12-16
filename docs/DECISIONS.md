# Decisions log

One entry per milestone: what changed, why, trade-offs considered.

## M0 - Scaffold (2026-12-15)

- **What:** Added `go.mod` (module `distkv`, Go 1.22, standard library only),
  a Makefile with `build`, `test`, `lint`, `run`, `bench`, and `clean`, a
  placeholder `cmd/distkv` command with tests, GitHub Actions CI, a README
  skeleton, and the target architecture in `docs/DESIGN.md`.
- **Why:** Make the build, test, and verify workflow reproducible before any
  store code exists. The placeholder command lets `make build` and `make run`
  succeed without pretending that the node works.
- **Trade-offs:**
  - Used the neutral module path `distkv` instead of guessing a GitHub URL.
    Renaming is one `go mod edit -module` plus an import rewrite, and there
    are no imports yet.
  - CI reads the Go version from `go.mod` (1.22) rather than always using the
    newest release. This checks the oldest supported toolchain; newer
    toolchains are not tested in CI.
  - `make lint` wraps `gofmt -l .` because `gofmt` exits 0 even when it lists
    files that need formatting. CI therefore fails on unformatted code.
  - `make bench` runs benchmark-mode `go test` as a no-op placeholder. It does
    not prove any performance and will be replaced when `cmd/bench` arrives in
    M8.
  - No skeleton packages or interfaces were added ahead of their milestones,
    keeping M0 small and avoiding dead abstractions.

## M1 - Single-node store (2026-12-15)

- **What:** Added `internal/store`, a mutex-safe `map[string]string` with
  `New`, `Put`, `Get`, and `Delete`, plus table-driven semantics tests and
  concurrent access tests run under the race detector.
- **Why:** Provide the in-memory core that later milestones wrap with a WAL
  (M2), HTTP handlers (M3), and replication (M5) without building those pieces
  early.
- **Trade-offs:**
  - `Get` returns `(value, ok)` instead of using a sentinel so an empty value
    remains distinguishable from a missing key.
  - `Delete` returns whether the key existed, but deleting a missing key is
    still an idempotent no-op. The HTTP layer should not turn a false result
    into a failure, since retried deletes must remain safe.
  - `Put` returns no error because an in-memory map cannot fail. When M2 adds
    durability, it will need an error-returning write path; making that change
    then lets the compiler point at every caller.
  - Keys and values are opaque strings, including empty ones. Validating keys
    is the API layer's job; the store does not trim or normalize them.
  - A `sync.RWMutex` allows concurrent readers at the cost of slightly more
    bookkeeping than a plain `sync.Mutex`; for single-map lookups the plain
    mutex may be faster. This assumes a read-heavy workload, which M8 can
    benchmark against a `sync.Mutex` variant. Reads and writes are individually
    atomic, not transactional.
  - The zero value is usable via a lazy map initialization under the write
    lock; `New` is only a convenience.
  - No WAL, timestamps, tombstones, snapshots, or interfaces are included yet.
    Values will become timestamped entries when LWW replication needs them in
    M5, which is a localized change.

## M2 - WAL + recovery (2026-12-16)

- **What:** Added `internal/wal` (append-only log framed as big-endian uint32
  length, uint32 IEEE CRC32, payload; replay and tail truncation; `always` /
  `never` fsync policy; reset and close) and extended `internal/store` with
  `Open`, WAL-backed `Put`/`Delete`, `Compact` (snapshot then WAL truncation),
  and `Close`. The node binary now accepts `--data-dir` and `--fsync`, opens
  and replays the store, and exits. Tests cover exact framing, truncating the
  WAL at every byte boundary, corrupt CRC and length fields, mid-log corruption,
  sync-failure rollback, snapshot and truncation crash windows, corrupt
  snapshots, replay repair reporting, and concurrent durable reads, writes,
  deletes, and compaction.
- **Why:** An acknowledged write should survive a crash, and a torn tail should
  never block startup or leave garbage in the recovered state. Appending to
  the WAL before changing the map makes the default write path durable before
  success is returned; snapshots keep the log from growing forever.
- **Trade-offs:**
  - WAL payloads are JSON with base64 byte arrays for keys and values instead
    of raw strings. That preserves arbitrary bytes exactly and is simpler than
    a custom binary codec, at the cost of larger records.
  - A short header, short payload, invalid length, or trailing bad-CRC record
    ends the valid prefix; the suffix is truncated and fsynced, and the repair
    is exposed by `Store.ReplayResult()` (the binary warns on stderr). A
    complete record with a bad CRC and later bytes after it is treated as
    mid-log corruption and fails `Open` without truncating, protecting later
    records. A corrupt length field in the middle can still look like a torn
    tail and drop the suffix because there is no resync marker; this is a
    documented limitation with a test. Complete records with bad JSON,
    version, or operation (and corrupt snapshots) also fail `Open` instead of
    being skipped.
  - `always` is the default fsync policy. `never` avoids per-append fsync for
    speed but does not promise machine-crash durability. Tail repair, snapshot
    writes, directory syncs, and WAL reset always fsync.
  - Writers take a writer mutex and readers take only the map's `RWMutex`, so
    reads do not wait for fsync. `Compact` holds the writer mutex, copies the
    map while reads continue, and blocks writers while the snapshot is written
    and the WAL truncated. Compaction is manual, not size-triggered.
  - Compaction order is snapshot fsync, atomic rename, directory fsync, then
    WAL truncate and fsync. A crash between rename and truncation replays old
    absolute operations over the new snapshot; replay is idempotent, so this is
    safe. Any future non-idempotent record type must preserve this property.
  - `Put` now returns an error and `Delete` returns `(bool, error)`. In-memory
    stores still return nil errors; durable stores propagate WAL failures and
    leave the map unchanged. A WAL write or sync failure rolls the file back to
    its previous valid size and syncs the rollback before returning, so a
    reported-failed write does not replay after restart. The log is then
    poisoned until compaction resets it or the store is reopened; if rollback
    itself fails, the error reports that the record may replay and the outcome
    is uncertain.
  - Deleting a missing key writes no WAL record. M5 will need tombstones for
    replica repair, so deletes will be revisited.
  - `wal.Open` returns all valid payloads in memory during recovery, and every
    log byte is scanned from the start; compaction bounds that growth. No
    file lock guards a data directory yet (M7 should add one), and there is no
    group commit or background compaction (M8 can measure whether they help).

## M3 - HTTP API (2026-12-16)

- **What:** Added `internal/api` with `PUT/GET/DELETE /kv/{key}`, `GET /health`,
  and `GET /metrics`; table-driven handler tests, fake-store error tests,
  body-limit/413 tests, logged-error tests, `httptest` integration tests,
  concurrent request/scrape tests, and CLI lifecycle tests. `cmd/distkv` now
  serves HTTP on `--addr` (default `127.0.0.1:8080`), keeps
  `--data-dir`/`--fsync`, adds `--max-value-bytes` (default 1 MiB), prints the
  listening address, and shuts down on SIGINT/SIGTERM with bounded HTTP drain
  and bounded store close. `docs/PLAN.md` M3 is ticked and README/DESIGN
  describe the API.
- **Why:** M3 exposes the durable single-node store over HTTP with explicit
  status codes, raw byte values, safe resource bounds, useful server-side error
  logging, and simple counters that later milestones and benchmarks can build
  on.
- **Trade-offs:**
  - Values are raw request/response bytes (`application/octet-stream`), which
    preserves arbitrary data and is easy to use, but M5 will need timestamps
    and node IDs, requiring headers or a new envelope.
  - `PUT` returns `204`, missing `GET` returns `404`, missing `DELETE` returns
    `404`, `/kv/` returns `400` for GET/PUT/DELETE and `405` otherwise, and
    oversized PUT bodies return `413`. Returning `404` for a repeated `DELETE`
    is less idempotent for clients than `204`, but exposes whether a key was
    present.
  - `PUT` bodies are capped at 1 MiB by default via `http.MaxBytesReader` and
    `--max-value-bytes`. This prevents an unbounded upload from exhausting
    memory, at the cost of rejecting larger values and still holding the
    accepted body in memory/WAL. There is no streaming path yet.
  - Errors are small JSON objects with fixed messages; store failures return a
    generic `500` so WAL paths are not leaked, while the server logs the
    operation, key, and underlying error (never the value). The logger defaults
    to `log.Default()` and is injectable for tests.
  - Routing uses Go 1.22 method/path patterns and `PathValue`; `HEAD` is
    explicitly rejected with `405` on all routes, including `/kv/`. Keys are
    single decoded path segments: an escaped slash inside a key works, but a key
    that is exactly `/` cannot be represented because `/kv/` is the empty-key
    route; `.` and `..` also need escaping.
  - Metrics are fixed-order, label-free atomic counters. They avoid locks and
    unbounded label cardinality, but a scrape is not a cross-counter snapshot
    and `/metrics` counts its own request. The 5xx counter observes the final
    response status; bad KV requests counts 400/413.
  - There is no authentication or TLS. The default address is loopback-only
    (`127.0.0.1:8080`); binding a non-loopback address requires an explicit
    `--addr` and prints a warning. One process per data directory is assumed
    until a file lock arrives in M7.
  - `cmd/distkv` closes the store only after `Serve` returns and graceful
    shutdown completes. HTTP draining is bounded; if draining times out,
    connections are force-closed and cleanup still bounds waiting for the store
    close (a stuck WAL sync could otherwise hold its writer mutex). The first
    signal restores default signal handling, so a second signal can terminate a
    stuck process.
  - `GET`/`PUT`/`DELETE` request context cancellation and server read/write
    timeouts bound slow clients, but WAL fsyncs are not context-aware yet. The
    bounded close handles that during shutdown; making store writes
    cancellable is deferred.
  - `--id`, `--peers`, `--n`, `--r`, and `--w` remain unregistered until the
    milestones that use them; unknown flags fail with exit code 2.

## M4 - Consistent hashing ring (2026-12-16)

- **What:** Added `internal/ring` with `New`, `AddNode`, `RemoveNode`,
  `Lookup(key, n)`, and `Nodes`; SHA-1-derived ring positions, 100 vnodes per
  node by default, deterministic collision tie-break, and an `RWMutex` so
  concurrent lookups run in parallel and membership changes are serialized
  against them. Tests cover distinct replica lists, determinism and node-order
  independence, distribution balance (the test asserts relative standard
  deviation at most `0.25`), join/leave key movement, error paths including
  removing the last node, pinned hash/label positions, the zero value, and
  concurrent lookup/`Nodes` calls with add/remove churn.
- **Why:** M5 needs a simple, deterministic way to turn a key into an ordered
  list of `N` replicas. Virtual nodes give reasonable balance and make
  membership changes move only the affected keys, which is the property that
  keeps a Dynamo-style cluster from reshuffling all data when one node joins or
  leaves.
- **Trade-offs:**
  - SHA-1's first 8 bytes are used as a non-cryptographic hash. It has better
    avalanche behaviour than FNV, and the extra CPU cost is small because
    hashing happens per lookup and per vnode during a rebuild, not per network
    call. FNV remains an easy swap if M8 measures hashing as a bottleneck.
  - Membership changes rebuild and sort all vnode entries (`O(N × V log(N ×
    V))`) instead of inserting incrementally. Rebuilding is simpler, makes
    removal leak-free, and is cheap for 3 to 5 nodes; incremental structures
    would matter only at much larger scale.
  - The ring stores logical node IDs, not addresses. This keeps routing
    separate from transport configuration, at the cost of M5 having to map IDs
    to peer URLs.
  - `Lookup` returns an error when `n` exceeds the number of distinct nodes
    rather than returning a short list, so callers cannot mistake an
    under-replicated preference list for a full one. Empty rings and
    non-positive counts are also errors, never partial results.
  - Equal hash positions are ordered by node ID and then vnode index. This
    makes collisions deterministic across processes without requiring a
    consistent ordering of map iteration.
  - The ring has no health awareness and no concept of suspect/down nodes.
    M5/M6 must skip failed replicas and repair them; keeping health out of the
    ring avoids coupling membership changes to failure detection.
  - Membership is static per process. Dynamic discovery/gossip remains an M9
    stretch goal; M7 will pass a static peer list.
  - All nodes have equal weight. Per-node capacity or rack-awareness weighting
    is out of scope; a weighted ring would multiply vnode counts and add
    configuration that this project does not need.
  - The zero value is a valid empty ring with default vnodes. This matches Go
    conventions and avoids a nil-map panic, but `New` is still the clearest way
    to construct a configured ring.
  - The balance and key-movement tests use fixed thresholds (relative standard
    deviation at most `0.25`, join moved fraction in `[0.15, 0.35]`) as
    deterministic correctness bounds. They are not performance claims and are
    not recorded in `docs/RESULTS.md`. A pinned hash vector guards the vnode
    label format and hash function, since changing either would make
    mixed-version nodes disagree about ring positions.
  - No node flags or `/ring` HTTP endpoint were added in M4. The package is
    consumed by M5 first; exposing membership over HTTP can wait until the
    cluster milestone needs it.

## M5 - Replication and quorum (2026-12-16)

- **What:** Added `internal/replication` with `Coordinator` (`New`, `Put`,
  `Delete`, `Get`), `Config{N, W, R, Timeout}`, `DefaultConfig`
  (N=3, W=2, R=2), `DefaultTimeout` (2s), `Config.QuorumIntersects`, the
  `Replica` interface (`PutVersioned` returning `(applied bool, err error)`,
  and `GetVersioned`), sentinel errors `ErrInvalidConfig` and
  `ErrUnavailable`, and `store.ErrMixedOperations`/`store.ErrInvalidVersion`.
  Writes fan out to the ring's N preference replicas and
  return on the W-th real acknowledgement, canceling stragglers; reads fan out
  to N replicas and return the newest of the first R successful responses by
  LWW version. Missing replicas, replica errors, and `applied == false`
  stale/conflicting rejections count as failures; exact duplicate writes return
  `applied == true` without rewriting the WAL and count as acknowledgements.
  Ring errors are wrapped so `errors.Is` still works, and buffered results are
  drained before reporting a context timeout. An already-canceled parent
  returns its context error unchanged; cancellation after fan-out wraps
  `ErrUnavailable`. Extended `internal/store` with
  `Version{Timestamp, NodeID}` (higher timestamp, then higher node ID wins),
  `Entry{Value, Version, Tombstone}` with `Entry.Compare`, `PutVersioned`,
  `DeleteVersioned`, and `GetVersioned`. Stale and conflicting equal versions
  are rejected with no WAL write; identical equal entries are acknowledged as
  already present. Versioned mutations reject the zero `Version` with
  `ErrInvalidVersion` because it collides with legacy unversioned entries on
  reopen. Tombstones normalize `Value` to empty across writes, WAL
  replay, and snapshots. Raw `Put`/`Delete` and versioned mutations cannot be
  mixed: the first write selects a mode, the other mode returns
  `ErrMixedOperations`, and `Open` infers versioned mode from loaded entries.
  Legacy raw `put`/`delete` WAL records stay format version 1 and
  unconditional; versioned writes use format version 2 `putv`/`deletev`
  records, and replay accepts both versions but rejects mismatched op/version
  pairs. Snapshots moved to format version 2 with version/tombstone fields
  while still decoding legacy version 1 snapshots. Raw `Put`/`Get`/`Delete`
  remain unconditional wrappers for the M3 HTTP API and hide tombstones.
  Coordinator timestamps are wall-clock nanoseconds guarded by a mutex that
  forces strict monotonicity within the process even if the clock repeats or
  moves backwards, saturating at `math.MaxInt64`. Tests use in-process fake
  replicas with mutexes, gates, and started signals (plus short bounded
  deadlines and watchdog timers): dead/slow/partial failures, stale rejection
  quorum handling, identical duplicates, write and read timeouts, pre-flight
  and in-flight cancellation, LWW timestamp/node-ID/value/tombstone ordering,
  tombstones, missing replicas, config/ring errors, raw/versioned mixing,
  closed stores, replay/compaction durability, torn WAL tail, stale-WAL crash
  window, and concurrent operations under `-race`.
- **Why:** M5 turns the hash ring and single-node store into a Dynamo-style
  replication layer: writes survive minority failures via W acknowledgements,
  reads intersect writes when `W + R > N` and return the newest version, and
  versioned tombstones prevent a lagging replica from resurrecting a deleted
  key. Testing with in-process fakes isolates quorum and conflict logic
  before M6 adds failure detection and repair and M7 adds real peer
  transport.
- **Trade-offs:**
  - The coordinator sends reads to all N replicas but waits for R responses,
    costing N-R extra read RPCs. This avoids depending on M6 failure detection
    and keeps reads fast when one replica is slow or dead; later milestones
    can narrow fan-out if measurements justify it.
  - A write returns as soon as W replicas acknowledge, so a partial write can
    remain on slow replicas. That is safe because every write is versioned and
    older values cannot overwrite newer ones; M6 read repair and hinted
    handoff will converge lagging replicas. There is no retry loop in M5.
  - `PutVersioned` reports whether the replica holds the entry, and the
    coordinator treats `applied == false` as a failure instead of an
    acknowledgement. This prevents a lagging coordinator or clock from
    reporting success when W replicas did not accept the write; the cost is
    that stale writes fail with `ErrUnavailable` rather than attempting a
    read-modify-retry in M5. Identical duplicate writes still count as
    acknowledged, so retries can be added later without rewriting the WAL.
  - Last-write-wins with wall-clock timestamps plus node-ID tie-break is simple
    and explainable, but clock skew between coordinators can make a later
    real-time write lose to an earlier one. A full hybrid logical clock or
    vector clocks are deferred; M5 only guarantees strict monotonicity within
    one coordinator lifetime, and timestamps saturate at `math.MaxInt64` to
    avoid overflow.
  - Versioned writes are conditional on `Version.Compare`, but legacy raw
    `put`/`delete` records remain unconditional so M2/M3 callers and existing
    logs keep working. To stop raw mutations from erasing version/tombstone
    metadata, a store rejects mixing raw and versioned writes with
    `ErrMixedOperations`. This is a runtime mode rather than a separate type,
    which keeps the M3 API working but means M7 must route replicated HTTP
    mutations through versioned coordinator operations.
  - Version 2 WAL records let older binaries reject versioned entries as an
    unsupported operation version instead of an unknown op. Replay accepts v1
    and v2 but enforces matching ops, adding a small validation branch in
    exchange for clearer format evolution. Snapshots likewise use format
    version 2 and tolerate legacy version 1 files, allowing in-place upgrade.
    No tombstone garbage collection exists yet, so deleted keys occupy space
    indefinitely; GC needs a safe cluster-wide time bound and is deferred.
  - `Entry.Compare` provides one deterministic total order for reads,
    including a tombstone/value tie-break for invalid equal-version conflicts.
    Store writes still require a strictly newer `Version`, so M5 does not
    repair conflicting equal versions; M6 repair can treat exact duplicates as
    already applied.
  - `Config.QuorumIntersects` reports `W + R > N` without making `New` reject
    weaker configurations, since low quorums are useful for tests and explicit
    trade-offs. Callers need to check the method if they rely on
    read-your-writes. Likewise, pre-flight context cancellation returns the
    raw context error while post-fan-out cancellation is wrapped in
    `ErrUnavailable`; this matches Go cancellation idioms but means callers
    should check both errors when they want to distinguish cancellation.
  - `Get` treats missing keys and tombstones as successful responses for
    quorum counting, but picks the newest among responses received. A key
    present on only some replicas can still be returned if it is in the R
    responses; read repair in M6 closes replicas that lag behind.
  - M5 adds no peer HTTP transport, node CLI flags, `/ring` endpoint, or API
    wiring. Those stay in M7 so this milestone can be verified deterministically
    with in-process replicas.
  - Tests use injected gates and completion signals rather than sleep-based
    coordination; timeout tests use short real deadlines and watchdog timers
    bounded to a few seconds. They are correctness checks, not performance
    measurements, and no benchmark numbers are claimed.

## M6 - Failure detection and repair (2026-12-17)

- **What:** Added `internal/failure` (`Detector` with `Alive`, `Suspect`, and
  `Down` states, `Prober`/`ProbeFunc`, `ProbeOnce`, `Run`, `Evaluate`,
  `RecordHeartbeat`, `Subscribe`, `AddNode`/`RemoveNode`, and `Snapshot`) and
  extended `internal/replication` with `NewWithOptions` (`Options` for
  `Detector`, `DisableReadRepair`, `DisableHintedHandoff`, `MaxHintsPerNode`,
  and `HintReplayInterval`), `ErrNodeDown`, background read repair on `Get`,
  coalesced per-node `hintStore` for hinted handoff on `Put`/`Delete`,
  `FlushHints`, `NotifyNodeAlive`, `PendingHints`/`PendingHintsFor`,
  `WaitBackground`, and `Close`. Tests cover state transitions and recovery via
  an injected clock, probe timeouts, concurrent detector updates, read repair on
  stale/missing/straggler/tombstone replicas, hinted handoff convergence when a
  node goes `Down` and returns `Alive`, `Suspect` replay gating, failed-write
  non-hinting, per-node hint capacity caps, periodic replay, and concurrent
  churn under `-race`.
- **Why:** Quorum writes and reads tolerate minority failures, but without
  failure detection and repair a recovered replica stays stale until the next
  write to every key, and `Put`/`Get` waste timeouts on known-dead nodes.
  Heartbeats detect `Suspect` and `Down` peers, hinted handoff converges
  recovered nodes on writes they missed while down, and read repair heals any
  lagging replica discovered on reads.
- **Trade-offs:**
  - Failure detection is time-based (`SuspectTimeout` default 1.5s, `DownTimeout`
    default 3s, `Interval` 500ms, `ProbeTimeout` 300ms) rather than a Phi
    Accrual detector or SWIM gossip. A two-threshold timeout state machine is
    easy to explain and tune; a single missed probe only moves a node to
    `Suspect` once `SuspectTimeout` elapses, avoiding false positives from
    transient blips, while `RecordHeartbeat` / successful probes return any
    node to `Alive`.
  - `Coordinator` skips `Down` nodes on `Put`/`Delete`/`Get` (returning
    `ErrNodeDown` internally toward quorum counting) instead of probing them on
    every request, while still sending RPCs to `Suspect` nodes and only
    replaying queued hints when a node is `Alive`. Skipping `Down` nodes lets
    requests fail fast when fewer than `W` or `R` healthy nodes remain, at the
    cost that a node recovering between heartbeat rounds waits until its next
    successful heartbeat (up to `Interval`) before receiving traffic again.
  - Hints are queued in memory on the coordinator (`hintStore`) and keyed by
    `(targetNode, key)` keeping only the newest `store.Entry` up to
    `MaxHintsPerNode` (default 10,000), rather than writing a separate on-disk
    hint log or handing off to a 4th fallback node. Keeping hints on the
    coordinator works even in a 3-node cluster with `N=3` (where no 4th ring
    node exists) and requires no extra `Replica` RPC method, while coalescing
    keeps memory bounded across repeated overwrites/deletes. The trade-off is
    that hints held in memory are lost if the coordinator process itself
    crashes before replay; read repair and M9 Merkle-tree anti-entropy remain
    the backstop.
  - `Put` and `Delete` still require `W` acknowledgements from the `N`
    preference-list replicas (strict quorum) rather than counting a queued
    hint toward `W` (sloppy quorum). This preserves `W + R > N`
    read-your-writes guarantees when one node dies (needed for M7's zero
    acknowledged-write loss invariant), at the cost of rejecting writes with
    `ErrUnavailable` if two of three replicas are down.
  - Read repair runs asynchronously in a bounded background task after `Get`
    returns at `R` responses, collecting any remaining stragglers within the
    read timeout and sending `PutVersioned` (including tombstones) to stale or
    missing responders. Collecting stragglers in the background keeps client
    read latency bounded by the fastest `R` replicas while still repairing a
    slow `N`-th replica; `Close` cancels background tasks and waits for
    quiescence so tests and shutdowns do not leak goroutines.
  - Kept `replication.New` unchanged and added `NewWithOptions` so all M5 tests
    continue to run with read repair and hinted handoff enabled by default and
    zero permanent background goroutines unless `HintReplayInterval > 0`.
  - HTTP peer transport, cluster wiring, and `/ring` stay in M7 so M6's
    failure detection and convergence logic is verified deterministically
    in-process first.

## M7 - Cluster in Docker (2026-12-17)

- **What:** Added an exclusive `flock`-based data-directory lock (`LOCK`) in
  `internal/store` (`ErrLocked` on duplicate `Open`), extended `internal/api`
  with cluster-mode coordinator routing on `/kv/{key}` (`503` on
  `ErrUnavailable`), internal replica RPC endpoints `PUT/GET /internal/kv/{key}`,
  `GET /ring` (including optional `?key=` preference-list lookup), `LocalReplica`,
  `PeerReplica`, and `PeerProber` over HTTP + JSON. Wired `--id`, `--peers`,
  `--n`, `--w`, and `--r` into `cmd/distkv`, added a multi-stage `Dockerfile`,
  a 3-node `deploy/docker-compose.yml`, `scripts/chaos.sh`, and cluster
  integration tests in `internal/api/cluster_test.go` and
  `cmd/distkv/cluster_test.go` proving zero acknowledged-write loss and
  full convergence when a node is killed mid-load and restarted (`N=3, W=2, R=2`).
- **Why:** Connect the ring, quorum coordinator, failure detector, repair, and
  durable WAL into real multi-process nodes communicating over HTTP + JSON, and
  verify survival and convergence under node kills in both automated Go tests
  and a reproducible Docker Compose setup.
- **Trade-offs:**
  - Every node serves client endpoints (`/kv/{key}`, `/ring`, `/health`,
    `/metrics`) and internal replica endpoints (`/internal/kv/{key}`) on the
    same HTTP listener rather than running a separate internal port. One port
    keeps Compose config, `--addr`, and `--peers` minimal, at the cost of
    relying on network isolation (not built-in auth) to protect `/internal/kv`.
  - `PeerReplica` encodes values as base64 byte slices inside JSON envelopes
    (`Value []byte`), preserving arbitrary binary bytes including NUL and
    invalid UTF-8 without custom framing, at a ~33% payload size overhead.
  - The local node's own replica inside `Coordinator` uses `LocalReplica`
    directly against `*store.Store` rather than making a loopback HTTP call,
    avoiding serialization and socket overhead for local writes/reads.
  - Cluster `DELETE /kv/{key}` returns `204 No Content` unconditionally on
    quorum success (instead of `404` when missing, as single-node M3 does)
    because `Coordinator.Delete` writes a versioned tombstone without checking
    prior existence.
  - Static `--peers` (`id=url,...`) tolerates whether the local `--id` is
    included in `--peers` or omitted (when omitted, `--addr` is added), so all
    containers in Compose can share the same peer list string.
  - `store.Open` acquires a non-blocking `flock` on `<data-dir>/LOCK` on Unix
    systems (`!unix` platforms fall back to a no-op), preventing two `distkv`
    processes from corrupting the same WAL directory.

## M8 - Benchmarks and design documentation (2026-12-17)

- **What:** Added `cmd/bench` (HTTP load generator measuring throughput and
  min/mean/p50/p95/p99/max latencies across all, `PUT`, and `GET` requests,
  supporting both external `--urls` clusters and locally spawned `--nodes`
  clusters plus `--measure-recovery` node-kill convergence timing) with unit and
  `httptest` tests in `cmd/bench/main_test.go`. Updated `Makefile` (`build`
  compiles both `distkv` and `bench`, `bench` runs `build/bench`), measured
  1/3/5-node throughput, latencies, 3-node recovery time, and `-race` test
  counts in `docs/RESULTS.md`, and completed `docs/DESIGN.md` with CAP
  trade-offs, partition failure modes, and next steps.
- **Why:** Provide repeatable, honest latency/throughput and recovery
  measurements using real `distkv` processes, and document the system's
  consistency, partition behaviour, and future architecture clearly.
- **Trade-offs:**
  - `cmd/bench` uses standard-library `net/http` with a sized connection pool
    (`MaxIdleConnsPerHost: concurrency + 8`) and spawns `build/distkv`
    subprocesses in `--nodes` mode rather than embedding in-process servers.
    Using real OS processes avoids shared Go runtime locks/allocators skewing
    results, at the cost of requiring `make build` before `--nodes` runs.
  - Nearest-rank percentiles (`ceil(p * N) - 1`) over exact recorded durations
    require no histogram bucket tuning and are simple to explain, while holding
    one `time.Duration` slice per request in memory during the run.
  - Benchmark numbers in `docs/RESULTS.md` are recorded on loopback TCP on one
    host, so they capture serialization, WAL fsync, and HTTP fan-out overhead
    without real cross-host network RTT.

## M9 - Stretch: Merkle-tree anti-entropy (2026-12-17)

- **What:** Added `Store.SnapshotEntries` in `internal/store`, added
  `internal/merkle` (`Tree`, `BuildTree`, `TreeFromNodes`, `Diff`,
  `BucketEntries`, `SyncPeer` with `DefaultBuckets = 64` SHA-256 leaf buckets),
  added `GET /internal/merkle` and `GET /internal/merkle/bucket/{bucket}` in
  `internal/api` plus `PeerMerkleClient` and `SharedKeyFilter`, and wired a
  periodic background anti-entropy sync loop (`defaultAntiEntropyInterval = 5s`)
  into `cmd/distkv` skipping non-`Alive` peers. Added unit tests in
  `internal/merkle/tree_test.go` and `sync_test.go`, HTTP Merkle sync tests in
  `internal/api/cluster_test.go`, and an end-to-end cold-key convergence test
  (`TestClusterAntiEntropyConvergesColdKey`) in `cmd/distkv/cluster_test.go`.
- **Why:** Hinted handoff stores hints in memory and read repair only heals keys
  that clients read; Merkle-tree anti-entropy closes that gap by periodically
  comparing compact tree hashes with peers and reconciling only differing
  buckets so even cold keys recover after lost hints or silent partitions.
- **Trade-offs:**
  - Chose a fixed 64-bucket SHA-256 hash tree over full dynamic key-range
    splitting. With 64 buckets, the entire tree is ~4 KB (127 hashes × 32
    bytes), sends in one JSON response, and isolates diffs to ~1/64th of the
    keyspace without range-split coordination; the cost is that a differing
    bucket transfers all keys in that 1/64th slice.
  - Trees are built on demand from `SnapshotEntries()` scoped to keys whose
    `N`-replica preference list contains both the local and remote node
    (`SharedKeyFilter`). Building on demand avoids maintaining an incremental
    on-write tree inside `store`, at the cost of `O(K log K)` hashing per
    periodic sync round (every 5s), which is fine for small clusters and
    thousands of keys.
  - Chose Merkle-tree anti-entropy over SWIM gossip or single-key Raft so the
    cluster completes the full Dynamo anti-entropy story (quorum + hinted
    handoff + read repair + Merkle anti-entropy) using stdlib only.

