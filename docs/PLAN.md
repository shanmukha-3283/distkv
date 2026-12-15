# distkv plan

- [x] **M0 Scaffold**: `go mod init`, Makefile (`build test lint run bench`), GitHub Actions CI running verify commands, README skeleton, docs/DESIGN.md with the architecture diagram in text.
- [x] **M1 Single-node store**: in-memory map, `Put/Get/Delete`, mutex-safe. Unit tests including concurrent access under `-race`.
- [x] **M2 WAL + recovery**: append-only log with CRC, fsync policy flag, replay on startup, snapshot + log truncation. Tests: crash mid-write (truncate file bytes), corrupt CRC, replay equals pre-crash state.
- [ ] **M3 HTTP API**: `PUT/GET/DELETE /kv/{key}`, `/health`, `/metrics` (plain counters). Table-driven handler tests.
- [ ] **M4 Consistent hashing ring**: vnodes, `Lookup(key, n)` returns n distinct physical nodes. Tests: distribution balance (stddev), minimal key movement when a node joins or leaves.
- [ ] **M5 Replication + quorum**: coordinator writes to N replicas, succeeds on W acks, reads from R and returns newest by timestamp. Tests with in-process fake nodes: slow node, dead node, partial failure.
- [ ] **M6 Failure detection + repair**: heartbeat detector, mark nodes suspect/down, hinted handoff for down replicas, read repair on stale replica. Tests: node down then back up converges.
- [ ] **M7 Cluster in Docker**: 3 to 5 nodes in Compose, static peer list, `scripts/chaos.sh` kills a node during load. Integration test proves no acknowledged write is lost when one node dies (N=3, W=2).
- [ ] **M8 Benchmarks + docs**: `cmd/bench` with p50/p95/p99 and throughput for 1, 3, 5 nodes; record in docs/RESULTS.md. Finish DESIGN.md (CAP trade-offs, what breaks under partition, what you would do next: anti-entropy with Merkle trees, vector clocks, gRPC).
- [ ] **M9 Stretch**: Merkle-tree anti-entropy, dynamic membership via gossip, or a Raft-based single-key linearizable mode.

## Resume numbers to measure (only claim what you measure)
Throughput and p99 latency for 3 nodes, recovery time after a node kill, zero acknowledged-write loss in chaos test, test count, race-detector clean.
