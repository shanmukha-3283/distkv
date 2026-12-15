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

