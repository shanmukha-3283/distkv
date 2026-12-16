# Measured results

Only real, reproducible numbers measured locally with `cmd/bench` and `go test`.

## Test Environment

- **Date:** 2026-12-17
- **OS / Kernel:** Linux 7.0.0-48-generic x86_64
- **CPU:** 13th Gen Intel(R) Core(TM) i5-13420H (12 logical CPUs)
- **Memory:** 14 GiB RAM
- **Go toolchain:** `go1.27.5 linux/amd64` (module targets Go 1.22+)

## Test Suite (`-race`)

- **Command:** `go test -race -count=1 ./...` (counted with `-v`)
- **Result:** 9 Go packages passed (`cmd/bench`, `cmd/distkv`, `internal/api`, `internal/failure`, `internal/merkle`, `internal/replication`, `internal/ring`, `internal/store`, `internal/wal`)
- **Counts:** 151 top-level test functions (318 total passing test and subtest cases), 0 failed, 0 skipped, `-race` clean.

## Throughput and Latency (1, 3, and 5 Nodes)

All runs below used `build/bench` against locally spawned `build/distkv` processes over loopback TCP (`127.0.0.1`), with `concurrency=16`, `requests=5000`, `read_ratio=0.50` (50% `PUT`, 50% `GET` after pre-seeding `keys=5000`), `value_bytes=256`, and `N=3, W=2, R=2` for multi-node clusters (`1` node runs in single-node mode).

| Nodes | Sync Policy | Quorum | Succeeded | Throughput | p50 | p95 | p99 | PUT p99 | GET p99 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | `always` | single-node | 5000 / 5000 | 29,107.5 ops/sec | 457µs | 1.316ms | 1.996ms | 2.205ms | 1.823ms |
| 3 | `always` | `N=3, W=2, R=2` | 5000 / 5000 | 16,084.2 ops/sec | 766µs | 2.431ms | 3.795ms | 3.816ms | 3.795ms |
| 5 | `always` | `N=3, W=2, R=2` | 4999 / 5000 | 12,927.6 ops/sec | 908µs | 3.420ms | 5.360ms | 5.360ms | 5.357ms |
| 3 | `never` | `N=3, W=2, R=2` | 5000 / 5000 | 15,397.2 ops/sec | 813µs | 2.497ms | 4.170ms | 4.156ms | 4.220ms |

*Note on the `4999 / 5000` (1 failed) in the 5-node run:* Workers send concurrent `PUT`s across all 5 coordinators to random keys in `[0, 5000)`. When two coordinators concurrently assign timestamps to the same key and the lower-timestamp write arrives at replicas after the higher-timestamp write, the coordinator rejects the stale write (`503`) rather than retrying.

### Exact Commands and Raw Outputs

```sh
./build/bench --nodes 1 --fsync always --requests 5000 --concurrency 16 --read-ratio 0.5 --keys 5000 --value-bytes 256
```

```text
distkv bench: nodes=1 concurrency=16 requests=5000 read_ratio=0.50 value_bytes=256 fsync=always
  elapsed:    172ms
  succeeded:  5000 / 5000 (failed=0)
  throughput: 29107.5 ops/sec
  all  (n=5000): min=82µs p50=457µs p95=1.316ms p99=1.996ms max=3.864ms mean=542µs
  put  (n=2495): min=95µs p50=507µs p95=1.486ms p99=2.205ms max=3.864ms mean=608µs
  get  (n=2505): min=82µs p50=408µs p95=1.077ms p99=1.823ms max=3.307ms mean=476µs
```

```sh
./build/bench --nodes 3 --fsync always --n 3 --w 2 --r 2 --requests 5000 --concurrency 16 --read-ratio 0.5 --keys 5000 --value-bytes 256 --measure-recovery
```

```text
distkv bench: nodes=3 concurrency=16 requests=5000 read_ratio=0.50 value_bytes=256 fsync=always
  elapsed:    311ms
  succeeded:  5000 / 5000 (failed=0)
  throughput: 16084.2 ops/sec
  all  (n=5000): min=204µs p50=766µs p95=2.431ms p99=3.795ms max=5.808ms mean=986µs
  put  (n=2488): min=229µs p50=810µs p95=2.449ms p99=3.816ms max=5.808ms mean=1.022ms
  get  (n=2512): min=204µs p50=720µs p95=2.397ms p99=3.795ms max=5.591ms mean=949µs

Recovery measurement (kill node node3 -> restart):
  pre-kill acked writes:  25
  during-kill acked:      25
  acked writes lost:      0
  recovery to convergence:479ms
```

```sh
./build/bench --nodes 5 --fsync always --n 3 --w 2 --r 2 --requests 5000 --concurrency 16 --read-ratio 0.5 --keys 5000 --value-bytes 256
```

```text
distkv bench: nodes=5 concurrency=16 requests=5000 read_ratio=0.50 value_bytes=256 fsync=always
  elapsed:    387ms
  succeeded:  4999 / 5000 (failed=1)
  throughput: 12927.6 ops/sec
  all  (n=4999): min=217µs p50=908µs p95=3.42ms p99=5.36ms max=7.816ms mean=1.225ms
  put  (n=2482): min=241µs p50=934µs p95=3.495ms p99=5.36ms max=7.769ms mean=1.259ms
  get  (n=2517): min=217µs p50=871µs p95=3.388ms p99=5.357ms max=7.816ms mean=1.191ms
```

```sh
./build/bench --nodes 3 --fsync never --n 3 --w 2 --r 2 --requests 5000 --concurrency 16 --read-ratio 0.5 --keys 5000 --value-bytes 256
```

```text
distkv bench: nodes=3 concurrency=16 requests=5000 read_ratio=0.50 value_bytes=256 fsync=never
  elapsed:    325ms
  succeeded:  5000 / 5000 (failed=0)
  throughput: 15397.2 ops/sec
  all  (n=5000): min=188µs p50=813µs p95=2.497ms p99=4.17ms max=6.396ms mean=1.031ms
  put  (n=2511): min=215µs p50=850µs p95=2.56ms p99=4.156ms max=6.396ms mean=1.071ms
  get  (n=2489): min=188µs p50=772µs p95=2.372ms p99=4.22ms max=5.802ms mean=992µs
```

## Chaos Recovery Summary (Measured)

- **3-node kill & restart (`N=3, W=2, R=2`, `fsync=always`, via `build/bench --measure-recovery`):**
  - 25 pre-kill acknowledged writes + 25 during-kill acknowledged writes = 50 total acknowledged writes.
  - **0 acknowledged writes lost** (`acked writes lost: 0`).
  - **Recovery time to full replica convergence:** `479ms` from `node3` process restart to `/health` OK, `/ring` `alive` with `pending_hints == 0`, and all 50 keys verified directly on `node3`'s `/internal/kv/{key}` replica store. (An earlier 1,000-request run measured `483ms`.)
- **Automated Go chaos test (`cmd/distkv` `TestClusterZeroAcknowledgedWriteLossOnNodeKill`):**
  - Passed under `-race`, verifying 0 acknowledged-write loss across live writes and deletes during `n3` termination and full replica convergence after restart.
