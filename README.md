# distkv

Target: a Dynamo-style distributed, fault-tolerant key-value store written in
Go. Planned features are consistent hashing, replication with quorum reads and
writes, a write-ahead log, failure detection, and repair.

> **Status: M2 WAL + recovery.** `internal/store` provides a mutex-safe
> in-memory store with optional durability through a CRC-checked WAL and
> snapshots (`internal/wal`). The node binary opens/replays the store and
> exits; the HTTP API and replication are not implemented yet. See
> [docs/PLAN.md](docs/PLAN.md) for the milestone order.

## Requirements

- Go 1.22 or newer
- GNU Make

## Development

| Command | What it does |
| --- | --- |
| `make build` | Builds the node binary at `build/distkv`. |
| `make test` | Runs all tests with the race detector. |
| `make lint` | Fails if `gofmt -l .` reports files, then runs `go vet ./...`. |
| `make run` | Opens/replays the store under `data/` and exits; serving arrives in M3. |
| `make bench` | Placeholder benchmark target; replaced when `cmd/bench` arrives in M8. |

The node binary accepts `--data-dir` (default `data`) and `--fsync` (`always`,
the default, or `never`). At M2 it validates flags, opens and replays the store,
then exits.

Run the verification commands directly:

```sh
gofmt -l . && go vet ./... && go test -race -count=1 ./...
```

Note that `gofmt -l .` exits successfully even when it lists unformatted files;
`make lint` and CI treat any listed file as a failure.

## Layout

Implemented: `internal/store` (in-memory map, snapshots, compaction) and
`internal/wal` (CRC-framed append-only log). Everything else below is planned.

```text
cmd/distkv/             node entrypoint (opens/replays storage, then exits)
cmd/bench/              load generator
internal/store/         in-memory map, snapshot/compaction, WAL integration
internal/wal/           append-only log with CRC and replay
internal/ring/          consistent hash ring with virtual nodes
internal/replication/   quorum coordinator, read repair, hinted handoff
internal/failure/       heartbeat-based failure detector
internal/api/           HTTP + JSON handlers
deploy/                 Docker Compose cluster
scripts/chaos.sh        kill/restart nodes during load
docs/                   PLAN, DESIGN, DECISIONS, RESULTS
```

## Documentation

- [docs/PLAN.md](docs/PLAN.md) - milestones and resume numbers to measure
- [docs/DESIGN.md](docs/DESIGN.md) - target architecture and trade-offs
- [docs/DECISIONS.md](docs/DECISIONS.md) - decisions log
- [docs/RESULTS.md](docs/RESULTS.md) - measured results only
