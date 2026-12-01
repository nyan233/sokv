# Configurable native I/O workers — 2026-12-01

Data-file I/O now defaults to four workers and a requested queue depth of 256 per worker. Both settings are configurable. This adds native concurrency; it does not establish that 4 × 256 is optimal for any particular SSD. The disk format remains v05.

```go
Config{
    RootDir:         "./data",
    Name:            "example",
    BufferPoolPages: 4096,
    IOWorkers:       4,
    QueueDepth:      256,
}
```

`IOWorkers=0` selects 4; valid explicit values are 1–64. `QueueDepth=0` selects 256; valid explicit values are 1–1024. IOWorkers applies to the data file. Each of the two WAL banks and the control file retains one worker, with the same configured QueueDepth: the default database therefore has seven native worker loops, not four total. WAL publication and group commit still preserve their existing ordering.

## Platform behavior

| Platform | Data-file native implementation | Default maximum native data I/O in flight |
| --- | --- | ---: |
| Linux amd64/arm64 | Four independent io_uring SQ/CQ pairs, sharing one exclusively locked O_DIRECT file descriptor | 4 × 256 = 1024 |
| Darwin with cgo | Four POSIX AIO submission/completion loops, shared F_NOCACHE file; each window capped at 16 | 4 × 16 = 64 |
| Windows | One exclusive NO_BUFFERING/OVERLAPPED handle, one IOCP, one submission driver and four completion threads | Shared window of 1024 |

Linux/Darwin workers are Go goroutines and are not pinned to OS threads or CPUs. Windows completion consumers are pinned because IOCP associates completion threads with the port. Worker configuration does not set kernel worker-thread counts or NVMe hardware queues. Windows uses one shared port because a file handle associates with one completion port; see [Microsoft's IOCP documentation](https://learn.microsoft.com/en-us/windows/win32/fileio/i-o-completion-ports).

A common bounded admission queue holds Workers × QueueDepth additional requests. Native in-flight depth excludes those waiting requests. Busy Linux/Darwin workers refill after completions; a newly queued request cannot yet interrupt a native completion wait when that worker has spare slots. Idle workers can receive immediately. There is no read-priority scheduler or queue/CPU affinity policy.

Sync and Truncate exclusively close admission, wait for every accepted request across all workers, then perform one file-level operation before reopening admission. Workers never take that gate during completion. Close drains workers before releasing rings/handles; it does not force durability or combine individual I/O errors. Callers still check each Future and Sync. Windows port failure detaches outstanding operations under the map mutex, then cancels/drains outside it before unpinning buffers.

## Measurement method

Native measurements used macOS arm64, Apple M1 Pro, Go 1.25.0, `GOMAXPROCS=8`, without race detection or profiling during the final samples. The actual Darwin AIO window was 16 for one worker and 64 for four, regardless of whether requested depth was 64 or 256. Read-only sysctl inspection reported `kern.aiomax=1024`, `kern.aioprocmax=256`, `kern.aiothreads=4`; no system settings were changed. These results do **not** measure Linux io_uring, a depth increase from 64 to 256, NVMe hardware-queue utilization, or a sustained device performance ceiling.

The baseline is commit `6c0490a` in `/private/tmp/sokv-multiqueue-baseline.MkA4qY`. It received only the identical benchmark file adapted to the old one-worker API. Final cases were old 1 × 64, new 1 × 64, and new 4 × 256. Each workload ran five sequential rounds, reversing case order on odd rounds. No other tests/builds were started alongside these measurements. Raw cases shared one prefilled file; KV read cases shared one checkpointed database. KV write cases each created a new database. Initialization and reopen are excluded from timings.

- Raw random read: 256 MiB file, 8 KiB aligned operations, 1024 callers, 300,000 operations per sample.
- Raw random write: same offsets/content/file, 1024 callers, 50,000 operations per sample, including the final durable Sync. This is not one durable force per individual write.
- KV random Get: 4096 keys with 4 KiB values, about 32 MiB of value pages and a 2 MiB buffer pool; 128 callers, each with one Begin snapshot, 300,000 Gets per sample. Cache misses are about 0.95 per Get. Returned key identity and value length are checked.
- KV durable write: 32 callers, disjoint keys, 4 KiB values, 256 frames, 4096 one-key transactions per sample, 200 µs group-commit delay. No conflict retries or disabled durability. Final DB Close/checkpoint is outside timing; commits still wait for WAL durability.

The fixed-size file/working set and short runs do not establish steady-state SSD garbage-collection behavior. No latency percentiles or CPU-efficiency claim is made.

## Results

Five-round throughput medians (higher is better):

| Workload | Old 1 × 64 | New 1 × 64 | New 4 × 256 | New default vs old |
| --- | ---: | ---: | ---: | ---: |
| 8 KiB random read, IOPS | 102,047 | 101,380 | 112,599 | +10.3% |
| 8 KiB random write + final Sync, IOPS | 32,500 | 32,475 | 32,499 | ≈0.0% |
| Cache-miss-heavy Get/s | 61,103 | 36,547 | 69,119 | +13.1% |
| Durable one-key commit/s | 3,080 | 3,108 | 3,068 | -0.4% |

Observed minimum–maximum across the same five rounds:

| Workload | Old 1 × 64 | New 1 × 64 | New 4 × 256 |
| --- | ---: | ---: | ---: |
| 8 KiB random read, IOPS | 95,843–105,795 | 100,436–105,753 | 111,684–115,069 |
| 8 KiB random write + final Sync, IOPS | 32,144–33,345 | 31,734–32,842 | 32,040–34,323 |
| Cache-miss-heavy Get/s | 32,301–70,089 | 26,230–68,378 | 19,048–77,972 |
| Durable one-key commit/s | 3,066–3,091 | 3,064–3,124 | 3,034–3,087 |

Every final sample is retained in [io-workers-samples.csv](io-workers-samples.csv); no samples were discarded. Raw random read improved by about 10% on this host. Random write and durable transaction throughput were effectively flat. The Get median rose by 13.1%, but its wide overlapping ranges and reversals in earlier A/B runs do **not** establish a repeatable end-to-end read improvement. The new one-worker Get median was also lower than the old one despite near-equal raw I/O results. This variability remains unresolved; the change should not be described as a proven overall KV speedup.

Exploratory profiles showed substantial Darwin AIO/Go scheduling time; most recorded mutex wait was in buffer-pool miss handling. Profiling itself changed the relative ranking, so these are leads rather than a demonstrated root cause. Removing OS-thread pinning and moving completion bookkeeping ahead of notification did not establish a reproducible fix. The latter change was reverted; Linux/Darwin retain conventional unpinned Go worker loops. No speculative buffer-pool rewrite was made. The benchmark now provides an identical-fixture comparison for follow-up on the target platform.

The durable-write workload still uses the existing WAL coordinator and group commit; adding data-file workers cannot by itself remove those serialization and force costs. Linux NVMe measurements are still required before claiming benefits from QD 256 or four io_uring instances.

## Reproduction

The research-tagged benchmarks support all four configurations: 1 × 64, 1 × 256, 4 × 64, 4 × 256. On a Linux NVMe host, this matrix separates the requested depth change from worker scaling. Use an isolated benchmark directory and a sufficiently large native AIO/resource allowance; opening fails if the required native backend cannot initialize.

```sh
go test -tags research -run '^$' -bench '^BenchmarkIOScalingRaw$/read$' -benchtime=300000x -count=5 -cpu=8
go test -tags research -run '^$' -bench '^BenchmarkIOScalingRaw$/write$' -benchtime=50000x -count=5 -cpu=8
go test -tags research -run '^$' -bench '^BenchmarkIOScalingKVRead$' -benchtime=300000x -count=5 -cpu=8
go test -tags research -run '^$' -bench '^BenchmarkIOScalingKVWrite$' -benchtime=4096x -count=5 -cpu=8
```

Benchmarks retain their files and log their locations with `-v`; they never delete fixtures. `SOKV_IO_RAW_FIXTURE` selects a raw file generated by this benchmark and `SOKV_IO_READ_FIXTURE` selects its checkpointed KV directory. Do not point them at unrelated files. These variables permit identical fixtures for old/new binaries. The raw-write case overwrites the selected raw fixture with deterministic benchmark content. Keep competing database processes and test/build workloads off the measurement host.

The final interleaving harness, binaries, profiles, exploratory samples and fixtures are retained under `/private/tmp/sokv-multiqueue.MkA4qY` and the paths in its `final-fixtures.json`. Experimental completion-notification reordering was reverted; profiles and short exploratory samples are not mixed into the final table.
