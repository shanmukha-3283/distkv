# distkv: a distributed, fault-tolerant key-value store (Go)

Dynamo-style store: consistent hashing, replication with quorum reads and writes, a write-ahead log for durability,
failure detection and read repair. Goal: prove "build distributed storage that is scalable, fault-tolerant, low cost,
and easy to manage" for an Amazon SDE internship. Owner is a student who must be able to explain every line.

## Stack
- Go 1.22+, standard library only for core logic (`net/http`, `encoding/json`, `sync`, `context`, `hash/fnv` or `crypto/sha1`)
- Allowed extras: `github.com/stretchr/testify` (tests), `golang.org/x/sync/errgroup`
- Docker + Docker Compose (3 to 5 node local cluster), Make, GitHub Actions CI
- Client API and node-to-node RPC: HTTP + JSON (gRPC is a stretch goal, ask first)

## Layout
```
cmd/distkv/        node binary (flags: --id --addr --peers --data-dir --n --r --w)
cmd/bench/         load generator (latency percentiles, throughput)
internal/wal/      append-only log, fsync policy, CRC per record, replay on start
internal/store/    in-memory map + WAL + snapshot/compaction
internal/ring/     consistent hash ring with virtual nodes
internal/replication/  coordinator: quorum read/write, read repair, hinted handoff
internal/failure/  heartbeat-based failure detector
internal/api/      HTTP handlers (PUT/GET/DELETE /kv/{key}, /health, /metrics, /ring)
deploy/docker-compose.yml
scripts/chaos.sh   kill/restart nodes during load
docs/              PLAN.md DESIGN.md DECISIONS.md RESULTS.md
```

## Design constraints
- Defaults: N=3 replicas, W=2, R=2. Configurable. State clearly that R+W>N gives read-your-writes under no partitions.
- Conflict resolution: last-write-wins using (hybrid) timestamp + node id tie-break. Vector clocks are a stretch.
- WAL record = length + CRC32 + payload. Truncated or corrupt tail must be detected and discarded safely on replay.
- All shared state guarded by `sync.RWMutex` or channels. `go test -race` must pass.
- Every network call has a context with timeout. No unbounded goroutines.

## Verify commands
```
gofmt -l . && go vet ./... && go test -race -count=1 ./...
```

## Working rules (apply to every task)
1. Read `docs/PLAN.md` first. Work on ONE milestone at a time, in order. Never start a later milestone early.
2. Every milestone ends with: code + tests passing + `docs/PLAN.md` checkbox ticked + a short entry in `docs/DECISIONS.md` (what, why, trade-offs).
3. Write tests alongside code, not after. Run the verify commands below before claiming anything is done.
4. Keep changes small and committable. After each milestone, propose a git commit message (Conventional Commits). Do not push.
5. Ask before adding any dependency not listed in the Stack section. Prefer the standard library.
6. **Never invent numbers.** Benchmarks, latency, throughput, test counts and coverage go in `docs/RESULTS.md` only after they are actually measured, with the command used and the machine description. Resume bullets may only use numbers from `docs/RESULTS.md`.
7. Never commit secrets, keys, `.env` files or AWS credentials. Never run destructive commands (`rm -rf` outside the project, `git push --force`, deleting cloud resources) without asking.
8. Explain trade-offs in plain language in `docs/DESIGN.md`. The owner must be able to defend every design choice in an interview, so prefer simple, explainable designs over clever ones.
9. When a step is ambiguous, state your assumption in one line and proceed with the simplest reasonable option.
