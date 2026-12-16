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

