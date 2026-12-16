# distkv

Target: a Dynamo-style distributed, fault-tolerant key-value store written in
Go. Planned features are consistent hashing, replication with quorum reads and
writes, a write-ahead log, failure detection, and repair.

> **Status: M7 cluster in Docker.** `internal/store` provides a mutex-safe
> store with versioned LWW entries, tombstones, WAL/snapshot durability
> (`internal/wal`), and directory locking; `internal/ring` maps keys to ordered
> replica lists; `internal/failure` detects `Alive`/`Suspect`/`Down` peers via
> heartbeats; `internal/replication` provides quorum coordination with read
> repair and hinted handoff; and `internal/api` + `cmd/distkv` +
> `deploy/docker-compose.yml` run a 3-node HTTP+JSON cluster. Benchmarks
> (`cmd/bench`) remain planned in [docs/PLAN.md](docs/PLAN.md).

## Requirements

- Go 1.22 or newer
- GNU Make

## Development

| Command | What it does |
| --- | --- |
| `make build` | Builds the node binary at `build/distkv`. |
| `make test` | Runs all tests with the race detector. |
| `make lint` | Fails if `gofmt -l .` reports files, then runs `go vet ./...`. |
| `make run` | Serves HTTP on `127.0.0.1:8080` with storage under `data/`. |
| `make bench` | Placeholder benchmark target; replaced when `cmd/bench` arrives in M8. |

The node binary runs in single-node mode by default, accepting `--addr`
(default `127.0.0.1:8080`), `--data-dir` (default `data`), `--fsync` (`always`,
the default, or `never`), and `--max-value-bytes` (default 1 MiB). Passing
`--id` and `--peers` (`id=url,...`) enables replicated cluster mode with
`--n` (default `3`), `--w` (default `2`), and `--r` (default `2`), exposing
`/kv/{key}`, `/ring`, `/health`, `/metrics`, and internal `/internal/kv/{key}`.
An exclusive `LOCK` file prevents two processes from opening the same data
directory.

### Docker Compose Cluster & Chaos Test

```sh
docker compose -f deploy/docker-compose.yml up -d --build
./scripts/chaos.sh
docker compose -f deploy/docker-compose.yml down -v
```

Run the verification commands directly:

```sh
gofmt -l . && go vet ./... && go test -race -count=1 ./...
```

Note that `gofmt -l .` exits successfully even when it lists unformatted files;
`make lint` and CI treat any listed file as a failure.

## Layout

Implemented: `internal/store`, `internal/wal`, `internal/api`, `internal/ring`,
`internal/failure`, `internal/replication`, `cmd/distkv`, `Dockerfile`,
`deploy/docker-compose.yml`, and `scripts/chaos.sh`. Planned: `cmd/bench` (M8).

```text
cmd/distkv/             single-node and replicated cluster entrypoint
cmd/bench/              load generator (planned M8)
internal/store/         in-memory map, versioned entries, snapshots, WAL, dir lock
internal/wal/           append-only log with CRC and replay
internal/ring/          consistent hash ring with virtual nodes
internal/replication/   quorum coordinator, read repair, and hinted handoff
internal/failure/       heartbeat-based failure detector (Alive/Suspect/Down)
internal/api/           client/internal HTTP handlers, /ring, /metrics, peer client
deploy/                 Docker Compose 3-node cluster
scripts/chaos.sh        kill/restart node3 during load and verify convergence
docs/                   PLAN, DESIGN, DECISIONS, RESULTS
```

## Documentation

- [docs/PLAN.md](docs/PLAN.md) - milestones and resume numbers to measure
- [docs/DESIGN.md](docs/DESIGN.md) - target architecture and trade-offs
- [docs/DECISIONS.md](docs/DECISIONS.md) - decisions log
- [docs/RESULTS.md](docs/RESULTS.md) - measured results only
