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

