# Validation record — v04

Executed on macOS / arm64, Apple M1 Pro, Go 1.25.0, with module language target Go 1.23. Commands use an isolated build cache, readonly modules and disabled VCS stamping. No dependency download was required.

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
