# distkv

[![CI](https://github.com/shanmukha-3283/distkv/actions/workflows/ci.yml/badge.svg)](https://github.com/shanmukha-3283/distkv/actions/workflows/ci.yml)

A Dynamo-style distributed, fault-tolerant key-value store written in Go using only the standard library for core storage, networking, and consensus/replication logic. Built around consistent hashing with virtual nodes, configurable quorum reads/writes (`N=3, W=2, R=2`), a CRC32-framed write-ahead log with snapshot compaction, heartbeat failure detection, hinted handoff, read repair, and Merkle-tree anti-entropy.

## Architecture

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
              internal/store  (in-memory map + snapshot + dir lock)
              internal/wal    (length + CRC32 + payload)

key -----------------> internal/ring ------> N distinct replicas (100 vnodes/node)
heartbeat -----------> internal/failure ---> Alive / Suspect / Down
down replica ---------> hinted handoff ----> coalesced replay on recovery
stale read response --> read repair -------> update lagging replicas
periodic sync -------> internal/merkle ----> 64-bucket SHA-256 anti-entropy
```

## Measured Highlights

Measured locally on Linux x86_64 (12-CPU Intel i5-13420H, loopback TCP, `25,000` mixed 50/50 `PUT`/`GET` requests, `concurrency=16`, `256`-byte values, `/tmp` `tmpfs` WAL):

| Configuration | Throughput | p50 Latency | p99 Latency |
| --- | --- | --- | --- |
| 1 node (single-node, `fsync=always`) | `54,396.7 ops/sec` | `231µs` | `1.098ms` |
| 3 nodes (`N=3, W=2, R=2`, `fsync=always`) | `16,102.3 ops/sec` | `795µs` | `3.844ms` |
| 5 nodes (`N=3, W=2, R=2`, `fsync=always`) | `13,669.1 ops/sec` | `898µs` | `5.169ms` |
| 3 nodes (`N=3, W=2, R=2`, `fsync=never`) | `16,803.6 ops/sec` | `755µs` | `3.701ms` |

- **Fault tolerance & recovery:** Killing 1 of 3 nodes (`N=3, W=2, R=2`) mid-load yielded **0 acknowledged writes lost** (`25` pre-kill + `25` during-kill) and **484ms** recovery to full replica convergence after restart.
- **Verification:** **151** top-level test functions (**318** passing test/subtest cases) across **9** Go packages, `go test -race` clean.

Full raw outputs, commands, and caveats are in [docs/RESULTS.md](docs/RESULTS.md).

## Quickstart

Requirements: Go 1.22+, GNU Make, and Docker / Docker Compose (for containerized cluster runs).

```sh
# 1. Lint, run all tests with -race, and build binaries
make lint && make test && make build

# 2. Run a 3-node benchmark + node-kill recovery measurement
make bench

# 3. Launch the 3-node Docker Compose cluster and run chaos tests
docker compose -f deploy/docker-compose.yml up -d --build
./scripts/chaos.sh
docker compose -f deploy/docker-compose.yml down -v
```

### Single-Node & Cluster CLI

Single-node mode starts by default on `127.0.0.1:8080`:

```sh
./build/distkv --addr 127.0.0.1:8080 --data-dir data --fsync always
```

Cluster mode enables quorum replication, `/ring`, internal replica RPCs, failure detection, hinted handoff, read repair, and Merkle anti-entropy:

```sh
./build/distkv \
  --id node1 \
  --addr 127.0.0.1:8081 \
  --data-dir data/node1 \
  --n 3 --w 2 --r 2 \
  --peers node1=http://127.0.0.1:8081,node2=http://127.0.0.1:8082,node3=http://127.0.0.1:8083
```

## HTTP API

| Endpoint | Description |
| --- | --- |
| `PUT /kv/{key}` | Store raw request body bytes (`204 No Content`, `413` over `--max-value-bytes`, `503` if quorum unavailable) |
| `GET /kv/{key}` | Read value bytes (`200 OK`, `404` if missing/deleted, `503` if quorum unavailable) |
| `DELETE /kv/{key}` | Delete key (`204 No Content`, writes LWW tombstone in cluster mode) |
| `GET /ring` | Inspect cluster membership, node health states, `pending_hints`, and optional `?key=` preference list |
| `GET /health` | Node liveness (`{"status":"ok"}`) |
| `GET /metrics` | Prometheus-style plain-text atomic counters |

## Repository Layout

```text
cmd/distkv/             node binary (single-node and replicated cluster modes)
cmd/bench/              HTTP load generator (throughput, p50/p95/p99, recovery timing)
internal/store/         mutex-safe map, LWW entries & tombstones, snapshots, flock guard
internal/wal/           CRC32-framed append-only log, fsync policies, tail repair
internal/ring/          consistent hash ring with virtual nodes
internal/replication/   quorum coordinator, read repair, coalesced hinted handoff
internal/failure/       heartbeat-based Alive/Suspect/Down failure detector
internal/merkle/        64-bucket SHA-256 Merkle tree and bidirectional anti-entropy sync
internal/api/           HTTP handlers, internal replica/Merkle RPCs, peer clients
deploy/                 3-node Docker Compose cluster definition
scripts/chaos.sh        kills and restarts a node under load to verify zero data loss
docs/                   DESIGN, DECISIONS, PLAN, RESULTS
```

## Documentation

- [docs/DESIGN.md](docs/DESIGN.md) — architecture, durability, CAP trade-offs, partition limits, and next steps
- [docs/DECISIONS.md](docs/DECISIONS.md) — milestone-by-milestone engineering decision log
- [docs/RESULTS.md](docs/RESULTS.md) — measured benchmarks, commands, and test counts
- [docs/PLAN.md](docs/PLAN.md) — project milestones (`M0`–`M9`)
