# Validation record

Environment actually exercised: macOS / arm64, Apple M1 Pro, Go 1.25.0. The module language target remains Go 1.23. Commands used an isolated Go build cache, readonly module resolution, and disabled VCS stamping. No network dependency download was required.

| Check | Result | Scope |
| --- | --- | --- |
| `go test -race -count=1 -timeout 120s ./...` | PASS | Actual Darwin F_NOCACHE + POSIX AIO; engine and direct-I/O tests |
| `go test -race -run '^TestConcurrentWritersSplitAndScan$' -count=3 -timeout 60s` | PASS | Prior `edc8f6f` baseline: concurrent splits and flushing; v03 adds automatic vacuum to this test |
| `go test -race -run 'TestFailedWAL\|TestVacuumTornControl' -count=1 -timeout 30s` | PASS | Publication failure, torn control, bank generation mismatch, mandatory checkpoint corruption |
| `go test -race -run 'TestAutomaticVacuum\|TestConcurrentWritersSplitAndScan\|TestVacuumConcurrent' -count=1 -timeout 60s` | PASS | Final background scheduling: two writers/two scanners with vacuum; multi-level splits with automatic reclamation |
| `go vet ./...` | PASS | Active implementation and example |
| `go test -c`, Linux amd64, cgo disabled | PASS | Test executable compilation only |
| `go test -c`, Linux arm64, cgo disabled | PASS | Test executable compilation only |
| `go test -c`, Windows amd64, cgo disabled | PASS | Test executable compilation only |
| `go test -run '^$' -bench '^BenchmarkBLink' -benchtime=100x` | PASS | Prior `edc8f6f` benchmark smoke runs; not a v03 performance measurement |

The v03 reclamation tests additionally cover committed-head freezing, tombstone removal, overflow/history page reuse across five checkpoint/restart cycles, idle readers, active-writer rollback, concurrent statement snapshots with vacuum and a small buffer pool, time/size automatic triggers, control publication failure, and seven process-crash phases (after freezing, data force, checkpoint force, partial bank copy, new-bank force, control publication, and subsequent page reuse). Control tests reject a generation mismatch and loss of the mandatory published checkpoint, and recover through a torn control slot. A no-active-writer vacuum is checked to retain one WAL checkpoint and truncate the inactive bank to zero bytes.

The native tests cover read-committed visibility, own writes, serializable point and predicate locking, write-skew prevention, lock-wait cancellation, rollback after STEAL, normal reopen, overflow values, concurrent writers, multi-level and variable-key splits, group commit, exclusive opens, background flush/checkpoint races, statement snapshot consistency, torn WAL tails, interior WAL corruption, partial initialization, panic rollback, process crashes, interrupted CLR undo, and interrupted B-link parent propagation.

A stress run exposed a wait cycle between a pool-wide flush pin set and a splitter holding a leaf latch while allocating a sibling. The flusher now skips busy latches both when taking images and when marking them clean; skipped/newer images remain dirty. The simultaneous split/flush test remains enabled as a regression check.

Linux and Windows native runtime results have **not** been obtained on this machine. The checked-in CI matrix is intended to run them; it was not triggered or observed in this task. There is no claim of physical power-cut validation, media fault tolerance beyond the documented CRC/WAL behavior, or a measured NVMe throughput target.

The isolated implementation worktree is `/private/tmp/sokv-blink-aries-mvcc` on `codex/blink-aries-mvcc`. The original main worktree and its existing uncommitted files were not changed.

Tests deliberately retain their new temporary database directories and print those paths. They do not delete repository files or existing test databases.
