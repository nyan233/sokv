# go-ycsb embedded KV comparison

This standalone Go 1.25 module runs **PingCAP go-ycsb's unmodified core workload, generators, client and HDR measurements**, with local bindings for sokv, bbolt, Badger and Pebble. It imports no relational database drivers and starts no external service or profiling server. The parent module's dependencies are unchanged.

Pinned versions: go-ycsb `f030f9942393` (2025-12-31), bbolt `v1.5.0`, Badger `v4.9.6`, Pebble `v2.1.7`; sokv is the parent checkout via `replace ../..`. Full dependency checksums are in `go.sum`. These bindings deliberately do not use upstream's legacy Bolt v1 / Badger v1 adapters.

## Build and test

```sh
go test -race ./...
go vet ./...
go build -o ./ycsb-kv ./cmd/ycsb-kv
```

The native sokv backend must work on the host. Darwin amd64/arm64 supports `CGO_ENABLED=0` through native AIO syscalls; race testing itself still requires cgo. Tests retain temporary databases; there is no automatic test-directory cleanup. The database libraries still perform normal internal WAL/SST reclamation within their dedicated database directories.

## Run the complete comparison

```sh
python3 run_suite.py --binary ./ycsb-kv --output /path/to/new-results-directory
```

The output directory must not exist. The script loads 20,000 records once per engine, closes them, and copies each engine's base image into a fresh directory for every sample. It runs A/B/C/F at 1/8/32 callers and GOMAXPROCS=8, with three repetitions, rotating engine/workload order. Mixed workloads have 4,096 logical operations per sample; C has 500,000. All cases run sequentially. Every sample includes a full row-shape validation/read warm-up before timing and a complete validation after closing and reopening. It does not clear the system page cache or run SSD steady-state conditioning. This is a small, warmed dataset comparison, not a cache-miss/NVMe saturation test.

Parameters: `--records`, `--operations`, `--read-operations`, `--threads`, `--repeats`, `--engines`, `--gomaxprocs`, `--workloads`. `--base-from` reuses a previous suite baseline only when its binary hash and record count match. For larger or sustained runs, increase the operation counts and dataset explicitly. No sample is silently dropped; a failed operation or failed close/reopen validation stops the suite. All copied databases, logs, commands, successful JSON summaries and histogram output remain available. `results.json` is updated after each case, with `samples.csv` produced at completion. `python3 summarize.py /path/to/results.json` prints throughput medians/ranges and per-run p99 medians.

A longer A-only confirmation reuses the same baseline without loading again:

```sh
python3 run_suite.py --binary ./ycsb-kv --output /path/to/new-long-results --base-from /path/to/first-results --workloads a --threads 8 --repeats 1 --operations 65536
```

Individual calls use the familiar load/run form:

```sh
./ycsb-kv load sokv -P workloads/workloada -p dir=/path/to/new-db
./ycsb-kv run sokv -P workloads/workloada -p dir=/path/to/new-db -p threadcount=8 -p verify_before_run=true -summary /path/to/new-summary.json
./ycsb-kv verify sokv -P workloads/workloada -p dir=/path/to/new-db
```

`load` refuses an existing directory; `run` and `verify` require one. `-P` and `-p` are repeatable. `dropdata`, batch execution and in-client time-based warm-up are rejected by this runner. A separate full-record warm-up avoids contaminating operation counts. Paths chosen with `-summary` must be new. Only adapter-owned single-record work is retried; application callbacks are never part of this harness.

## Operation semantics

All engines store one identical, canonical binary row per key: a length-prefixed table namespace plus the YCSB key; sorted field names and length-prefixed values. The supplied workloads use hashed keys, uniform requests, ten 100-byte fields, reads of all fields, and updates of one field. Upstream's checked-in A/B/C/F files also currently specify `uniform`, despite comments mentioning Zipfian. Set `requestdistribution=zipfian` explicitly to test skew. The unmodified upstream generator seeds each client from time, so runs have the same distribution, not identical operation traces.

| Workload | Logical operation mix |
| --- | --- |
| A | 50% Read, 50% Update |
| B | 95% Read, 5% Update |
| C | 100% Read |
| F | 50% Read, 50% Read followed by Update |

Read creates a fresh engine read scope. Update atomically reads/merges/writes the whole row, preserving other fields. sokv uses a pessimistic transaction and GetForUpdate; Badger uses an update transaction. Both retry only their explicit conflict errors, at most 128 attempts, checking cancellation; retry time is included in the operation latency and retry counts are reported. bbolt uses DB.Update (single writer, without DB.Batch). Pebble has no user transaction API: its binding adds 4096 striped mutation mutexes around Get/Set/Delete and uses normal concurrent reads. Stripe collisions are part of its measured adapter cost. This does not give Pebble multi-key transactions.

F follows upstream behavior: **Read and Update are two separate calls, not one atomic read-modify-write transaction**. The Update's field merge is atomic, but the preceding F Read is not protected. This benchmark does not compare multi-key transaction isolation or write-skew protection.

Scan is supported by every binding and covered by correctness tests. sokv currently materializes the entire `[start,end)` range before the adapter truncates it to `count`; the others use bounded iteration. This round does not benchmark workload E or claim equivalent efficient scan support. D/latest-key growth and large transactions are also outside the measured matrix.

## Durability, caching and measurement limits

| Engine | Write setting | Darwin path inspected for this run |
| --- | --- | --- |
| sokv | Normal durable Commit; WAL group commit remains enabled | F_FULLFSYNC |
| bbolt | NoSync=false; ordinary DB.Update | os.File.Sync → Go 1.25 F_FULLFSYNC, with ENOTSUP fallback |
| Badger | SyncWrites=true | mmap WAL MS_SYNC; not asserted equivalent to F_FULLFSYNC |
| Pebble | Set/Delete with pebble.Sync; WAL enabled | os.File.Sync → Go 1.25 F_FULLFSYNC, with ENOTSUP fallback |

All engines have synchronous writes enabled, but **Badger's macOS durability path is not normalized to sokv's device-cache flush**. A faster Badger result cannot be attributed solely to its data structure. Native code references: [Go's Darwin Sync](https://github.com/golang/go/blob/go1.25.0/src/internal/poll/fd_fsync_darwin.go), [bbolt Sync](https://github.com/etcd-io/bbolt/blob/v1.5.0/boltsync_unix.go), [Badger SyncWrites](https://github.com/dgraph-io/badger/blob/v4.9.6/options.go), [Ristretto mmap sync](https://github.com/dgraph-io/ristretto/blob/v2.2.0/z/mmap_darwin.go), [Pebble Darwin file wrapper](https://github.com/cockroachdb/pebble/blob/v2.1.7/vfs/default_unix.go).

The historical report used four data I/O workers plus one for each WAL bank/control file, requested QD 256 (Darwin native depth capped at 16/worker), 200 µs group-commit delay, 100 ms flush interval, and normal automatic vacuum/WAL retention. The current binding uses the instance-wide CPU-based worker default and QD 256; set `-p sokv.io_workers=4 -p sokv.queue_depth=256` to select four workers for the whole instance. This is a different resource layout from the historical revision; reproducing that report requires its recorded checkout. Each binding owns an independent sokv instance; its raw page budget is configured by `cache_mib` (32 MiB for this matrix), including values above the process default. Closing the binding closes that instance. Badger and Pebble block caches are also configured to 32 MiB, with other options left at their pinned-version defaults; bbolt uses mmap/system caching. These are **not equal total-memory budgets**: decoded pages, MVCC metadata, memtables, index caches and the OS page cache are additional. sokv bypasses the system data cache; the other engines retain their normal cached/mapped access. No claim of equal cold-cache physical I/O is made.

The primary throughput is **successful logical workload operations / client wall time**, excluding opening, validation/warm-up and closing. All timed writes wait for their engine's configured durability barrier. Upstream `TOTAL` counts DB calls; in F it counts Read and Update separately and must not be used as logical transaction throughput. Reported read/update/F p99 values are upstream HDR values in microseconds, including adapter serialization and conflict retries. They are not device I/O latency or an open-loop service-level measurement. The upstream measurement collector has a shared mutex; it can limit fast parallel read tests. Small mixed-workload samples are initial comparisons, not long-running compaction/GC stability tests.

Core library sources were not tuned in response to the comparison. See [the result report](../../docs/ycsb-kv-results.md) for the observed machine, counts and limitations.
