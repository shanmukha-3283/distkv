# Measured results

Only real, reproducible numbers measured locally with `cmd/bench` and `go test`.

## Test Environment

- **Date:** 2026-12-17
- **OS / Kernel:** Linux 7.0.0-48-generic x86_64
- **CPU:** 13th Gen Intel(R) Core(TM) i5-13420H (12 logical CPUs)
- **Memory:** 14 GiB RAM
- **Filesystem for spawned `--nodes` data dirs:** `/tmp` (`tmpfs`, so `fsync` measures syscall overhead without physical disk flush latency)
- **Go toolchain:** `go1.27.5 linux/amd64` (module targets Go 1.22+)

## Test Suite (`-race`)

- **Command:** `go test -race -count=1 ./...` (counted with `-v`)
- **Result:** 9 Go packages passed (`cmd/bench`, `cmd/distkv`, `internal/api`, `internal/failure`, `internal/merkle`, `internal/replication`, `internal/ring`, `internal/store`, `internal/wal`)
- **Counts:** 151 top-level test functions (318 total passing test and subtest cases), 0 failed, 0 skipped, `-race` clean.

## Throughput and Latency (1, 3, and 5 Nodes)

All runs below used `build/bench` against locally spawned `build/distkv` processes over loopback TCP (`127.0.0.1`), with `concurrency=16`, `requests=25000`, `read_ratio=0.50` (50% `PUT`, 50% `GET` after pre-seeding `keys=10000`), `value_bytes=256`, and `N=3, W=2, R=2` for multi-node clusters (`1` node runs in single-node mode).

| Nodes | Sync Policy | Quorum | Succeeded | Throughput | p50 | p95 | p99 | PUT p99 | GET p99 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | `always` | single-node | 25000 / 25000 | 54,396.7 ops/sec | 231µs | 725µs | 1.098ms | 1.200ms | 982µs |
| 3 | `always` | `N=3, W=2, R=2` | 24997 / 25000 | 16,102.3 ops/sec | 795µs | 2.230ms | 3.844ms | 3.952ms | 3.686ms |
| 5 | `always` | `N=3, W=2, R=2` | 24999 / 25000 | 13,669.1 ops/sec | 898µs | 2.941ms | 5.169ms | 5.272ms | 5.088ms |
| 3 | `never` | `N=3, W=2, R=2` | 24998 / 25000 | 16,803.6 ops/sec | 755µs | 2.207ms | 3.701ms | 3.850ms | 3.497ms |

*Note on the 1–3 failed requests in multi-node runs:* Workers distribute concurrent `PUT`s across all coordinators over the same `keys=10000` keyspace. When two coordinators concurrently assign timestamps to the same key and the lower-timestamp write reaches replicas after the higher-timestamp write, replicas reject the stale version (`applied=false`) and the coordinator returns `503` rather than retrying.

### Exact Commands and Raw Outputs

```sh
./build/bench --nodes 1 --fsync always --requests 25000 --concurrency 16 --read-ratio 0.5 --keys 10000 --value-bytes 256
```

```text
distkv bench: nodes=1 concurrency=16 requests=25000 read_ratio=0.50 value_bytes=256 fsync=always
  elapsed:    460ms
  succeeded:  25000 / 25000 (failed=0)
  throughput: 54396.7 ops/sec
  all  (n=25000): min=51µs p50=231µs p95=725µs p99=1.098ms max=2.059ms mean=290µs
  put  (n=12576): min=51µs p50=272µs p95=805µs p99=1.2ms max=2.059ms mean=334µs
  get  (n=12424): min=51µs p50=197µs p95=605µs p99=982µs max=2.052ms mean=246µs
```

```sh
./build/bench --nodes 3 --fsync always --n 3 --w 2 --r 2 --requests 25000 --concurrency 16 --read-ratio 0.5 --keys 10000 --value-bytes 256 --measure-recovery
```

```text
distkv bench: nodes=3 concurrency=16 requests=25000 read_ratio=0.50 value_bytes=256 fsync=always
  elapsed:    1.552s
  succeeded:  24997 / 25000 (failed=3)
  throughput: 16102.3 ops/sec
  all  (n=24997): min=182µs p50=795µs p95=2.23ms p99=3.844ms max=8.759ms mean=986µs
  put  (n=12579): min=182µs p50=831µs p95=2.3ms p99=3.952ms max=8.759ms mean=1.029ms
  get  (n=12418): min=188µs p50=758µs p95=2.135ms p99=3.686ms max=8.103ms mean=942µs

Recovery measurement (kill node node3 -> restart):
  pre-kill acked writes:  25
  during-kill acked:      25
  acked writes lost:      0
  recovery to convergence:484ms
```

```sh
./build/bench --nodes 5 --fsync always --n 3 --w 2 --r 2 --requests 25000 --concurrency 16 --read-ratio 0.5 --keys 10000 --value-bytes 256
```

```text
distkv bench: nodes=5 concurrency=16 requests=25000 read_ratio=0.50 value_bytes=256 fsync=always
  elapsed:    1.829s
  succeeded:  24999 / 25000 (failed=1)
  throughput: 13669.1 ops/sec
  all  (n=24999): min=178µs p50=898µs p95=2.941ms p99=5.169ms max=10.513ms mean=1.164ms
  put  (n=12589): min=236µs p50=926µs p95=3.01ms p99=5.272ms max=10.513ms mean=1.198ms
  get  (n=12410): min=178µs p50=869µs p95=2.86ms p99=5.088ms max=9.342ms mean=1.13ms
```

```sh
./build/bench --nodes 3 --fsync never --n 3 --w 2 --r 2 --requests 25000 --concurrency 16 --read-ratio 0.5 --keys 10000 --value-bytes 256
```

```text
distkv bench: nodes=3 concurrency=16 requests=25000 read_ratio=0.50 value_bytes=256 fsync=never
  elapsed:    1.488s
  succeeded:  24998 / 25000 (failed=2)
  throughput: 16803.6 ops/sec
  all  (n=24998): min=159µs p50=755µs p95=2.207ms p99=3.701ms max=10.968ms mean=946µs
  put  (n=12581): min=159µs p50=789µs p95=2.316ms p99=3.85ms max=10.968ms mean=991µs
  get  (n=12417): min=172µs p50=726µs p95=2.098ms p99=3.497ms max=6.509ms mean=901µs
```

## Chaos Recovery Summary (Measured)

- **3-node kill & restart (`N=3, W=2, R=2`, `fsync=always`, via `build/bench --measure-recovery`):**
  - 25 pre-kill acknowledged writes + 25 during-kill acknowledged writes = 50 total acknowledged writes.
  - **0 acknowledged writes lost** (`acked writes lost: 0`).
  - **Recovery time to full replica convergence:** `484ms` from `node3` process restart to `/health` OK, `/ring` `alive` with `pending_hints == 0`, and all 50 keys verified directly on `node3`'s `/internal/kv/{key}` replica store.
- **Automated Go chaos test (`cmd/distkv` `TestClusterZeroAcknowledgedWriteLossOnNodeKill`):**
  - Passed under `-race`, verifying 0 acknowledged-write loss across live writes and deletes during `n3` termination and full replica convergence after restart.
