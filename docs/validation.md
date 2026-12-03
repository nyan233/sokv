# Validation record — v05

Executed on macOS / arm64, Apple M1 Pro, Go 1.25.0, with module language target Go 1.23. Commands use an isolated build cache, readonly modules and disabled VCS stamping. No dependency download was required.

## SQL driver — 2026-12-03

Added the independent `github.com/nyan233/sokv/sql` package with a `database/sql` connector borrowing an existing KV database. There are no new dependencies or engine/format changes. The SQL subset, table-level write protection, snapshot isolation, whole-transaction execution-error rollback policy and full-table materialization limits are documented in [sql/README.md](../sql/README.md).

All functional tests use the public `database/sql` API. Coverage includes DDL/DML, parameters and prepared statements, defaults and constraints, typed INTEGER/BLOB persistence, simultaneous UPDATE assignment, NULL logic, numeric overflow and exact mixed numeric comparison, rollback of partially applied multi-row statements and prior statements, begin-time snapshots and own writes, readonly/isolation handling, two pools sharing one KV, independent table writers, same-table and stale-DROP conflicts, transactional DROP/recreate with old readers, context deadlines during lock waits, and concurrent pool/prepared-statement use. A child process exits without Close after committed DML and checkpointed but uncommitted DROP/CREATE/INSERT; two successive reopens verify committed rows survive and loser DDL/DML are undone. Tests retain their artifact directories.

The cancellation test initially exposed loss of the statement's DeadlineExceeded identity when its callback canceled the underlying transaction. The driver now preserves the statement context error along with the storage error. Parser regression checks also reject quoted strings used as operators and a trailing identifier named `eof`; multi-statement input cannot be silently accepted.

With `CGO_ENABLED=0`, `go test -tags research -count=1 -timeout=3m ./...` passed (engine 11.453 s, direct I/O 0.537 s, SQL 1.620 s). `go vet -tags research ./...` passed. With `CGO_ENABLED=1` for the race tool, the complete research-tagged race suite passed (engine 18.270 s, direct I/O 1.692 s, SQL 4.293 s). The YCSB module's tests passed with cgo disabled (bindings 0.915 s). A 10-second, two-worker parser/scalar-evaluator fuzz run passed after 94,241 executions; it is a bounded smoke test, not exhaustive SQL verification.

Every root package's tests, including research-tagged tests, cross-compiled with cgo disabled for Darwin arm64/amd64, Linux arm64/amd64 and Windows amd64. Binaries and cross-build logs remain in `/private/tmp/sokv-sql-validation-dt995ocy`. Only Darwin arm64 was executed; there was no new performance measurement or physical power-cut test. Implementation worktree: `/private/tmp/sokv-sql-layer`, branch `codex/sql-layer`. Main and its pre-existing local changes remain untouched.

## Darwin AIO without cgo — 2026-12-02

The Darwin amd64/arm64 backend now calls native AIO through Go `syscall.Syscall` and has no `import "C"`, C allocation or cgo build requirement. F_NOCACHE, F_FULLFSYNC, worker counts and the 16-request native window are unchanged. The raw syscall ABI and libSystem compatibility tradeoff are documented in [storage-design.md](storage-design.md).

On macOS 27.0.1 / arm64, an independent `CGO_ENABLED=0` probe submitted, waited for and reaped an AIO write with exact offset/content verification. SDK C static assertions checked the aiocb/sigevent sizes and offsets for both arm64 and x86_64; this was a development check, not a build dependency. Probe artifacts remain in `/private/tmp/sokv-darwin-aio-probe-bq6fnb26`. Native Go tests verify the ABI, a request kept registered across GC, exactly-once reaping, nonzero offsets/EOF, rejected submissions, and an accepted read into a PROT_NONE mapping reporting EFAULT on completion while subsequent reads still succeed.

With `CGO_ENABLED=0`, the full research-tagged engine suite passed (engine: 10.492 seconds; direct I/O: 0.411 seconds), as did `go vet -tags research ./...` and the YCSB module's tests (bindings: 1.520 seconds). The same Go backend passed the full race suite (engine: 17.995 seconds; direct I/O: 1.478 seconds); the race tool itself requires `CGO_ENABLED=1`. Existing multi-worker, close/reopen, transaction, MVCC, ARIES and crash/repeated-recovery coverage all ran. CI now also runs the Darwin suite without cgo.

Tests for every root package, including research benchmarks, cross-compiled with cgo disabled for Darwin amd64/arm64, Linux amd64/arm64 and Windows amd64. Only Darwin arm64 was executed. Build artifacts remain in `/private/tmp/sokv-darwin-syscall-validation-x_3zhu2w`. These are correctness checks, not new I/O/YCSB performance measurements. Main and its existing changes remain untouched.

## Legacy implementation removal — 2026-12-01

With the owner's explicit deletion instruction, removed all 24 files marked `//go:build ignore` (4,418 lines): the prototype B-tree/B+tree, mmap storage helpers, old cache/freelist/transaction/cursor code, encryption scaffolding and their obsolete tests/benchmarks. The current typed facade, codecs, B-link/MVCC/ARIES engine, native I/O, research benchmarks and YCSB bindings remain in use. Removed the old `MaxPageCacheSize` and unused `MaxFreeListPageCacheSize` configuration fields; callers now configure `BufferPoolPages` directly. No legacy build-ignore files or imports of `internal/sys` remain. `go mod tidy -diff` found no dependency changes.

`go test -race -tags research -count=1 -timeout 5m ./...` passed (engine: 16.351 seconds; direct I/O: 1.476 seconds), as did `go vet -tags research ./...`. The YCSB module's complete race suite passed (bindings: 2.045 seconds). All root-package tests, including research benchmarks, cross-compiled for Linux amd64/arm64 and Windows amd64; native execution was Darwin only. Cross-build artifacts remain in `/private/tmp/sokv-cleanup-validation-q2r0c6_q`. Main and its pre-existing local changes are untouched; no database/test artifacts were deleted.

## Synchronous direct writes — 2026-12-01

Linux now opens every database file with O_DIRECT | O_SYNC and no longer calls fdatasync after completed writes. Windows adds FILE_FLAG_WRITE_THROUGH to NO_BUFFERING | OVERLAPPED and removes FlushFileBuffers. File.Sync still fences all queues; callers continue checking every Future before advancing durable WAL or clearing dirty pages. Darwin retains F_FULLFSYNC. Retired-bank truncation no longer adds a durability call because the already-durable control record selects the replacement bank. The disk format and transaction interface are unchanged.

`go test -race -count=1 -timeout 5m ./...` passed on Darwin (engine: 15.438 seconds; direct I/O: 1.436 seconds), as did `go vet -tags research ./...`. The WAL-tail test now replaces a corrupt multi-block tail with a shorter durable append and verifies both the replacement record and the exact file size after a second reopen. Existing tests cover all-worker admission barriers, independent worker progress, 512-request close/reopen, group commit, ARIES recovery and seven WAL/vacuum crash boundaries, including publication before retirement. The Linux native ring test additionally checks the descriptor's actual O_DIRECT and full O_SYNC flags via F_GETFL.

Every package's tests, including research benchmarks, cross-compiled for Linux amd64, Linux arm64 and Windows amd64. These platforms were not executed; the O_SYNC flag assertion therefore remains a compiled, unexecuted test here. Binaries are retained under `/private/tmp/sokv-sync-validation-p0fpv_2t`. There was no power-cut test or new performance measurement; historical YCSB and I/O results describe their recorded revisions. Sources and the standalone-truncation/directory limits are documented in [storage-design.md](storage-design.md).

Implementation: `/private/tmp/sokv-synchronous-direct-io`, branch `codex/synchronous-direct-io`, based on the YCSB comparison branch at `46bc521`. Main and its existing changes are untouched. Test files and artifacts were retained.

## Embedded KV YCSB comparison — 2026-12-01

The isolated Go 1.25 module in `benchmarks/ycsb` passed `go test -race -count=1 -timeout 3m ./...` (bindings: 2.180 seconds) and `go vet ./...`. Native adapter tests cover record byte ownership, projection, preservation of fields during concurrent same-key updates, namespace-safe ordered scans, deletion, cancellation, reopen and truncated row rejection. Upstream go-ycsb deterministic-value smoke workloads A/B/C/F passed for sokv, bbolt, Badger and Pebble. No storage engine source or root module dependency was changed.

The three-round matrix completed 144 verified samples and 18,442,368 timed logical operations without errors. Four additional 65,536-operation A samples also passed. Every sample was closed, reopened and its complete initial key set checked for record shape. This is not a physical power-cut test. Durability/cache differences, raw samples, p99 and reproducible commands are in [ycsb-kv-results.md](ycsb-kv-results.md); native execution was Darwin only. Data and logs remain under `/private/tmp/sokv-ycsb-results` and `/private/tmp/sokv-ycsb-long-a`.

## Configurable I/O workers — 2026-12-01

The final multi-worker implementation passed `go test -race -count=1 -timeout 3m ./...` (engine: 15.001 seconds; direct I/O: 1.583 seconds) and `go vet -tags research ./...`. Tests for every package, including research benchmarks, cross-compiled for Linux amd64, Linux arm64 and Windows amd64 with cgo disabled. Only Darwin native I/O was executed; Linux/Windows runtime behavior remains unverified here. Artifacts are retained in `/private/tmp/sokv-multiqueue.MkA4qY`.

Deterministic queue tests hold one worker while an independent request finishes on another, then verify that Sync and Truncate wait across all workers and exclude later admissions until the file operation finishes. A failed force releases admission. Native tests submit 512 writes, force before waiting on Futures, close/reopen, submit 512 reads and close before waiting; every buffer is checked. Engine tests cover defaults of four workers / requested depth 256, explicit settings, commit and reopen under a different worker count. A Linux-specific test checks independent ring descriptors sharing one exclusively locked file; it was cross-compiled, not executed. The existing transaction/MVCC/ARIES/vacuum/crash suite passed with the new defaults.

Five-round, identical-fixture old/new I/O and KV benchmarks are recorded in [io-workers-results.md](io-workers-results.md), with every final sample in [io-workers-samples.csv](io-workers-samples.csv). On Darwin the four native windows are capped at 16 each. Raw random read improved about 10%; raw write and durable commit throughput were flat. KV read results varied widely, so no repeatable overall KV speedup or Linux NVMe/QD-256 benefit is claimed. Exploratory profiles and unsuccessful experiments were retained separately; no speculative performance fix or temporary instrumentation remains in production code. Format v05 is unchanged.

## NVMe-oriented layout/cache update — 2026-12-01

The complete implementation passed `go test -race -count=1 -timeout 3m ./...` (engine: 15.833 seconds, direct I/O: 1.480 seconds). After adding the isolated WAL-pressure regression, it and the clean-victim progress test passed with race detection (2.036 seconds). `go vet -tags research ./...` passed. Every package's tests, including research benchmarks, cross-compiled for Linux amd64, Linux arm64 and Windows amd64 with cgo disabled. These cross builds do not validate native kernel behavior. Output and binaries are retained in `/private/tmp/sokv-nvme-optimized.U9LRtn`.

New tests verify resident reads while the pool metadata mutex is held; a clean victim remains available while the flush gate is held; distinct live slots share one page; an old snapshot prevents slot reuse; an eligible slot can be reused without damaging its neighbor and survives reopen; restart removes orphan slots on a live page; empty values and the 2 KiB storage boundary; exact packed-page run-codec round trips and malformed-length rejection; packed WAL random access across 4 KiB boundaries; a torn successor block preserves the durable prefix; online rotation retains the full block containing the requested LSN; transaction preparation avoids unnecessary force; and log-buffer pressure alone drains an uncommitted stream.

The queue protocol test holds a slow request while another finishes, admits a replacement, then verifies no request passes a queued Sync until the older requests have completed. Native Darwin tests verify aligned I/O and Close draining a continuously refilled queue. The unchanged crash/CLR/repeated-undo, snapshot/concurrency-mode, WAL-publication, and tiny-cache mixed writer/reader/vacuum tests all ran in the full race suite. Existing tests that assumed one page per small version now assert reclaimed slots or use larger values when page eviction is the behavior under test.

Benchmark methodology, raw medians, limitations and reproduction commands are recorded in [nvme-optimization-results.md](nvme-optimization-results.md). Resident reads and fixed-work write/space probes show improvements on this host. Continuous raw AIO throughput did **not** show a stable gain; the mechanism is implemented but no NVMe speedup is claimed. Full page images, the transaction visibility contract and durability barriers remain enabled. The new format is v05 and is incompatible with v04.

## Per-transaction concurrency update — 2026-12-01

The selectable Pessimistic/Optimistic implementation passed `go test -race -count=1 -timeout 5m ./...` (engine package: 42.609 seconds), `go vet ./...`, and compilation of every package's tests for Linux amd64, Linux arm64 and Windows amd64 with cgo disabled. Native execution was on macOS only. Cross-compiled binaries are retained in `/private/tmp/sokv-concurrency-build.LNuv2m`.

New tests exercise both modes' own writes/deletes, Scan overlay and byte ownership, overflow/reopen, early versus commit-time conflicts, missing-key dependencies, all four mixed-mode write-skew combinations, unprotected scans, blind writes and missing-key delete intents, ABA through vacuum, and callback non-replay. A paused commit proves dependency locks survive the interval from validation to publication while independent writes and snapshot reads still complete. Cancellation after acquiring some commit locks verifies release of partial acquisitions.

An optimistic transaction with 200 private writes leaves WAL unchanged; vacuum can advance WAL retention while that transaction still reads its old snapshot. A cancellation after the first shared update has been flushed and checkpointed verifies ARIES undo, lock release and reopen. Subprocess crashes before materialization, after one materialized update, and after commit each pass two successive reopen/recovery checks. The existing concurrent writer/reader/vacuum test now alternates pessimistic and optimistic writers under a 16-page cache and background flushing; it passed in the full race run. These are correctness checks, not a large-transaction memory or throughput benchmark.

## Earlier v04 baseline validation

| Check | Result | Scope |
| --- | --- | --- |
| `go test -race -count=1 -timeout 180s ./...` | PASS | Native Darwin F_NOCACHE/POSIX AIO, all engine/direct-I/O tests |
| `go test -race -run 'TestVacuumColdPagePublication\|TestVacuumConcurrentSnapshotsAndWriters' -count=6 -timeout 120s` | PASS | Deterministic cold-page regression plus six concurrent writer/reader/vacuum rounds |
| Snapshot/progress/compressed-redo focused tests | PASS | Own writes, stale snapshot conflicts, readers bypass writer latches, independent leaves, writes during WAL copy |
| `go vet ./...` | PASS | Implementation, tests and typed example |
| `go test -c`, Linux amd64 / arm64, cgo disabled | PASS | Compilation only |
| `go test -c`, Windows amd64, cgo disabled | PASS | Compilation only |

The transaction contract changed from SQL isolation selectors to one Begin-snapshot model. Tests explicitly allow concurrent updates on different keys after cross-reading old values, preserve Begin range results across later inserts, expose own uncommitted inserts/updates/deletes, and reject writes to keys changed after Begin. Older read transactions retain their values across multiple commits and vacuum without preventing vacuum from completing.

Progress tests deliberately hold a leaf writer latch and the checkpoint writer barrier while a reader completes Get. Another test holds one leaf latch while a writer updates a different leaf. A WAL-copy hook pauses bulk copying while a new writer begins, updates and commits; restart confirms its update survived the final catch-up/publication.

A concurrency run exposed a cold-page publication window: freezing an existing version used the fresh-page cache path after eviction, briefly exposing an uninitialized decoded view. `TestVacuumColdPagePublication` first reproduced the error deterministically (under one second), then passed after freezing was changed to load/pin the existing view before atomically replacing it. The original concurrent workload passed six repeated race-enabled runs afterward. Diagnostic error context remains useful in ordinary failures; no temporary debug logging remains.

Crash/recovery tests cover rollback after STEAL, partial CLR undo, interrupted B-link parent propagation, page reuse, checksummed control-slot publication, missing mandatory checkpoints, bank-generation mismatches and seven vacuum phases. The partial-copy case uses incompressible payloads exceeding one 1 MiB copy chunk. Readonly transactions do not survive a process crash; restart sweeps unreachable orphan pages before reopening the database.

The compression test checks exact full-image round trips for sparse and random data, 4 KiB WAL alignment and an 8 KiB sparse page represented by one 4 KiB log frame. This verifies encoded size/correctness, not NVMe throughput. No v04 device-throughput or tail-latency claim is made. Earlier benchmark smoke runs belonged to the pre-v04 implementation.

Linux/Windows native tests are defined in CI but were not run or observed from this machine. No physical power-cut or device-cache-fault validation was performed. The implementation worktree is `/private/tmp/sokv-blink-aries-mvcc`, branch `codex/blink-aries-mvcc`; main and its existing uncommitted files were not modified. Test artifacts are retained; no repository files or old test databases are deleted.
