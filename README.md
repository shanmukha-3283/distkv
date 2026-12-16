# distkv

Target: a Dynamo-style distributed, fault-tolerant key-value store written in
Go. Planned features are consistent hashing, replication with quorum reads and
writes, a write-ahead log, failure detection, and repair.

> **Status: M6 failure detection + repair.** `internal/store` provides a
> mutex-safe store with versioned LWW entries, tombstones, and optional
> durability through a CRC-checked WAL and snapshots (`internal/wal`);
> `internal/api` and `cmd/distkv` serve a single-node HTTP API (`/kv/{key}`,
> `/health`, `/metrics`); `internal/ring` maps keys to ordered replica lists;
> `internal/failure` detects `Alive`/`Suspect`/`Down` peers via heartbeats; and
> `internal/replication` provides a quorum coordinator with read repair and
> hinted handoff over in-process replicas. HTTP peer transport and the Docker
> cluster are not implemented yet. See [docs/PLAN.md](docs/PLAN.md) for the
> milestone order.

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

The node binary accepts `--addr` (default `127.0.0.1:8080`), `--data-dir`
(default `data`), `--fsync` (`always`, the default, or `never`), and
`--max-value-bytes` (default 1 MiB). It opens/replays the store, serves
`PUT/GET/DELETE /kv/{key}`, `GET /health`, and `GET /metrics`, and shuts down on
SIGINT/SIGTERM. Values are raw request/response bytes; missing reads and deletes
return `404`, oversized PUTs return `413`, and errors are JSON. Binding a
non-loopback address prints a warning; run one process per data directory.

Run the verification commands directly:

```sh
gofmt -l . && go vet ./... && go test -race -count=1 ./...
```

Note that `gofmt -l .` exits successfully even when it lists unformatted files;
`make lint` and CI treat any listed file as a failure.

## Layout

Implemented: `internal/store` (in-memory map, versioned entries and tombstones,
snapshots, compaction), `internal/wal` (CRC-framed append-only log),
`internal/api` (HTTP handlers and counters), `internal/ring` (consistent hash
ring with virtual nodes), `internal/failure` (heartbeat failure detector), and
`internal/replication` (quorum coordinator, read repair, and hinted handoff over
in-process replicas). Everything else below is planned.

```text
cmd/distkv/             node entrypoint and HTTP server lifecycle
cmd/bench/              load generator
internal/store/         in-memory map, snapshot/compaction, WAL integration
internal/wal/           append-only log with CRC and replay
internal/ring/          consistent hash ring with virtual nodes
internal/replication/   quorum coordinator, read repair, and hinted handoff
internal/failure/       heartbeat-based failure detector (Alive/Suspect/Down)
internal/api/           single-node HTTP handlers and plain counters
deploy/                 Docker Compose cluster
scripts/chaos.sh        kill/restart nodes during load
docs/                   PLAN, DESIGN, DECISIONS, RESULTS
```

## Documentation

- [docs/PLAN.md](docs/PLAN.md) - milestones and resume numbers to measure
- [docs/DESIGN.md](docs/DESIGN.md) - target architecture and trade-offs
- [docs/DECISIONS.md](docs/DECISIONS.md) - decisions log
- [docs/RESULTS.md](docs/RESULTS.md) - measured results only
