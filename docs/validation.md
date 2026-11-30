# Validation record

Environment actually exercised: macOS / arm64, Apple M1 Pro, Go 1.25.0. The module language target remains Go 1.23. Commands used an isolated Go build cache, readonly module resolution, and disabled VCS stamping. No network dependency download was required.

| Check | Result | Scope |
| --- | --- | --- |
| `go test -race -count=1 -timeout 120s ./...` | PASS | Actual Darwin F_NOCACHE + POSIX AIO; engine and direct-I/O tests |
| `go test -race -run '^TestConcurrentWritersSplitAndScan$' -count=3 -timeout 60s` | PASS | Concurrent multi-level splits with background flushing |
| `go vet ./...` | PASS | Active implementation and example |
| `go test -c`, Linux amd64, cgo disabled | PASS | Test executable compilation only |
| `go test -c`, Linux arm64, cgo disabled | PASS | Test executable compilation only |
| `go test -c`, Windows amd64, cgo disabled | PASS | Test executable compilation only |
| `go test -run '^$' -bench '^BenchmarkBLink' -benchtime=100x` | PASS | Read and group-commit benchmark smoke runs; too short for performance conclusions |

The native tests cover read-committed visibility, own writes, serializable point and predicate locking, write-skew prevention, lock-wait cancellation, rollback after STEAL, normal reopen, overflow values, concurrent writers, multi-level and variable-key splits, group commit, exclusive opens, background flush/checkpoint races, statement snapshot consistency, torn WAL tails, interior WAL corruption, partial initialization, panic rollback, process crashes, interrupted CLR undo, and interrupted B-link parent propagation.

A stress run exposed a wait cycle between a pool-wide flush pin set and a splitter holding a leaf latch while allocating a sibling. The flusher now skips busy latches both when taking images and when marking them clean; skipped/newer images remain dirty. The simultaneous split/flush test remains enabled as a regression check.

Linux and Windows native runtime results have **not** been obtained on this machine. The checked-in CI matrix is intended to run them; it was not triggered or observed in this task. There is no claim of physical power-cut validation, media fault tolerance beyond the documented CRC/WAL behavior, or a measured NVMe throughput target.

Tests deliberately retain their new temporary database directories and print those paths. They do not delete repository files or existing test databases.
