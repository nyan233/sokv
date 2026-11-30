# Storage engine design

The engine exposes byte-oriented `DB` / `Transaction` interfaces and a typed codec facade. The persistent format is version 03 and intentionally incompatible with v02 and the original prototype. The library uses one process per database, native uncached asynchronous I/O, 16 KiB pages, and 4 KiB alignment. It targets SSD workloads; no HDD seek scheduling is implemented.

## Module responsibilities

| Module | Interface / responsibility | Invariants hidden by the implementation |
| --- | --- | --- |
| `internal/directio` | aligned asynchronous reads/writes and barriers | buffer lifetime, native submission/completion, exclusive handles, no buffered fallback |
| `wal.go` / `wal_files.go` | append, flush through LSN, record lookup, bank rotation | CRC framing, monotonically increasing LSN, group commit, torn-tail handling, durable control publication |
| `buffer.go` | pin/unpin, log page change, flush | bounded CLOCK frames, one loader per page, immutable decoded page views, WAL-before-data, dirty recLSN |
| `blink.go` | key/head lookup, replacement, scanning | high keys, sibling navigation, page latches, redo-only structural actions |
| `transactions.go` / `locking.go` | visibility, commit, rollback, isolation | immutable version chains, commit publication, strict locks, wait-die |
| `engine.go` | open/recover/checkpoint/close | lifecycle barriers, winner/loser analysis, restart redo/undo |
| `vacuum.go` | version and WAL reclamation | statement quiescence, active undo retention, frozen visibility, reachability and page reuse |

## Concurrency and isolation

A leaf entry maps a byte key to a version-page chain, immutable while statements execute. Version pages contain the creator transaction ID, the previous version head, a tombstone bit, the value length, and overflow links. Commit state lives in the transaction table, rebuilt from WAL/checkpoints after restart. A transaction publishes its commit timestamp and committed state together under the state latch, only after its commit record is durable.

Read committed takes a fresh timestamp per `Get` or `Scan`. Visibility accepts the reader's own versions or committed versions whose timestamp is at most that statement timestamp. History remains reachable for the lifetime of executing statements, so a scan can finish against its chosen timestamp while later transactions commit. Frozen versions are visible independently of transaction-table entries; they become frozen only after every earlier statement snapshot has ended.

Serializable adds shared key locks for point reads, exclusive key locks for writes, and a whole-index shared predicate lock for scans. Key writers conflict with predicate readers. All locks survive to transaction end. This prevents read/write cycles and phantoms, at the cost of coarse range concurrency. Wait-die compares transaction IDs: older transactions wait; younger conflicting transactions fail and must roll back. Lock waits occur outside the checkpoint operation barrier.

A transaction serializes its own calls with a mutex. This does not serialize different transactions. B-link reads use page read latches. Updates use short leaf write latches. Only split/parent propagation uses the structural mutex.

## B-link structural operations

1. Locate a page using parent separators. At each level, follow the right sibling while the key is at or above the page's exclusive high key.
2. On a split, log and install the new right page first.
3. Log the left page with its new high key and right link.
4. Release the child latch, then propagate the separator into its parent. Internal-page splits follow the same protocol.
5. Root changes are published through a logged metadata page.

The sibling-link step makes the key space reachable before parent propagation finishes. Structural operations are redo-only system actions, independent of the user transaction's undo chain. Logical user undo re-finds the key, so it remains correct after movement to another page. Restart walks sibling chains to complete missing parent separators before admitting transactions.

Reachable tree pages are not merged or recycled. Unreachable pages, including orphan allocations and obsolete versions, are recycled only at the exclusive statement barrier. No reader can retain a page reference across that barrier.

## ARIES and durability

The implementation uses page-oriented redo (full page after-images) and logical key/head undo. Records carry LSN, transaction ID, prevLSN, page ID, and, for CLRs, undoNextLSN. A leaf update additionally stores its key and old/new version heads. Allocation, version materialization and tree structure changes are system records; orphaned pages are reclaimed by a later vacuum after rollback.

- **Write ahead:** a page with pageLSN L may reach the device only after WAL flush(L) succeeds.
- **STEAL:** uncommitted pages may be evicted or flushed. Undo is therefore required after a crash.
- **NO-FORCE:** commit forces the commit log record, not every modified data page.
- **Group commit:** the WAL writer combines pending aligned records, writes them as a contiguous batch and issues one durability barrier. Multiple commit waiters are released by that barrier.
- **Buffer Pool batching:** the background flusher copies dirty images, forces the maximum WAL LSN, submits independent writes concurrently, and issues a data barrier. A concurrently modified frame stays dirty. Dirty victim eviction currently forces its individual write.
- **Failure:** storage failures poison the database. An error after submission of a commit record has an indeterminate outcome until restart recovery.

A checkpoint briefly excludes transaction operations while capturing transaction state and dirty recLSNs. It does not force dirty pages, and the background flusher can continue; its page state is fuzzy. Checkpoints are stored as single CRC-protected WAL frames. A separate forced vacuum checkpoint enables log recycling. The earliest active writer Begin LSN pins a contiguous suffix, so loser prevLSN traversal always has its inputs. Only record metadata and disk offsets remain indexed in memory after durability; page images are loaded on demand for undo/redo. Unflushed WAL has 8 MiB backpressure (a single large checkpoint may exceed that limit).

Restart phases:

1. **Analysis:** restore the latest complete checkpoint and scan subsequent records to recover transaction and dirty-page tables.
2. **Redo:** from the minimum dirty recLSN, repeat logged page changes, including loser changes and CLRs. Skip intact pages already at or beyond the record's pageLSN. Full after-images can reconstruct a dirty page whose checksum fails.
3. **Undo:** visit loser chains in descending LSN order. Apply logical inverse head changes and log redo-only CLRs with undoNextLSN. Follow undoNextLSN over already compensated actions after repeated crashes. End records mark completed aborts.

Interior WAL corruption is an error. An incomplete final frame, or a checksum-invalid final frame, is treated as a torn tail. Final-frame corruption after a previously successful device barrier cannot be distinguished from a torn write by this format; the durability contract relies on the storage device honoring barriers. The checkpoint named by a published control record is mandatory and cannot be discarded as a torn tail. All four database files must be backed up together while the database is quiescent.

## Reclamation protocol

`Vacuum()` takes the same exclusive operation barrier as checkpoints. Lock waits remain outside it. It waits for running statements, not transaction lifetimes: read committed has statement snapshots, and serializable transactions retain their key/predicate locks. Maintenance never acquires those record locks. The background worker runs it every minute or when the active WAL reaches the configured threshold, with a maximum attempt frequency of once per second unless a shorter explicit interval is configured. A negative interval disables automatic reclamation.

1. For a committed leaf head, remove a tombstone or log a redo-only rewrite that sets the frozen bit and severs its predecessor link. Preserve the creator ID for overflow-chain validation. If the head belongs to an active writer, retain its entire version chain, including committed predecessors needed by readers and logical undo.
2. Mark from the metadata root through branch children, sibling links, leaf heads, version predecessors and overflow links. Unmarked page IDs form a reusable free list. Keep transaction state referenced by unfrozen versions and all active states; prune unreferenced terminal states.
3. Force all data pages, then append and force a checkpoint containing the pruned transaction table, empty dirty table, page high-water mark and free list. Do not expose the free list to allocators until persistence succeeds.
4. Retain the WAL suffix starting at the earliest active writer's Begin LSN, or only the new checkpoint if there are no active writers. Copy aligned chunks into the inactive WAL bank, starting after a 4 KiB bank header, then force that bank. No LSNs are renumbered.
5. Publish `(generation, bank, first LSN, checkpoint LSN)` to the alternating 4 KiB control slot with a CRC and force the control file. Swap the in-memory log index to the new bank; truncate and sync the retired bank. Files are reused, never deleted.
6. Install the new transaction/free-page tables before releasing the barrier. Future allocations pop free IDs before extending the data file. Each reuse writes a complete page image with a new, globally increasing pageLSN. Fuzzy checkpoints also capture the remaining free list. Restart removes pages allocated by post-checkpoint log records from that list.

Each bank header carries the same generation tuple as its control record. On open, select the newest valid control slot and require an exact bank-header match. A crash during copying or a torn control write leaves the old bank authoritative; after successful publication the new bank is authoritative. The older bank is not a fallback for corruption of an already-selected bank. The named checkpoint must exist even if it is the final log frame. Recovery finishes before truncating any inactive bank left by an interrupted rotation.

Failure during maintenance poisons the DB. Waiting statements recheck that state after acquiring the barrier; pending commits and rollbacks cannot append to a potentially obsolete bank. Reopen resolves which publication survived and applies normal ARIES recovery.

Reclamation is stop-statements, not incremental background GC. It needs memory proportional to reachable pages and allocated page IDs, and copies the retained WAL suffix. Long-lived writers can pin an arbitrarily large suffix. Data-file length stays at its allocated high-water mark; free pages are reused internally. Reachable tree pages are not merged. Short WAL frames after the last mandatory checkpoint retain the ordinary torn-tail durability limitation described above.

## Native I/O contracts

Linux uses the stable io_uring SQE/CQE ABI via `x/sys/unix`, and `O_DIRECT` file descriptors. Requests in a batch remain pinned until completion. Unsupported architectures, disabled io_uring, or unsupported direct I/O are errors. No goroutine-wrapped `ReadAt` fallback is advertised as native async I/O.

Windows uses exclusive `CreateFile` handles with `FILE_FLAG_NO_BUFFERING | FILE_FLAG_OVERLAPPED`, associates them with IOCP, and retains both the buffer and OVERLAPPED structure until the completion packet arrives.

Darwin uses `F_NOCACHE` and libc POSIX AIO via cgo; cgo is required. This is Darwin's uncached path, not Linux `O_DIRECT`. `F_FULLFSYNC` is used for the storage barrier. Alignment is enforced uniformly even where an OS permits a looser request.

## Validation and remaining work

Tests exercise multi-level splits, byte-weighted split balance, concurrent writers, statement snapshots under commits/checkpoints/flushes, serializable write skew and phantoms, wait cancellation, STEAL rollback, overflow values, typed panic rollback, exclusive opens, group commit, torn tails, interior corruption, process crash recovery, partial CLR recovery, and interrupted parent propagation.

Tests additionally exercise page reuse across checkpoints/restarts, active-writer undo across recycling, idle readers, concurrent scans during vacuum, automatic triggers, failed publication, torn control records, mismatched generations, missing published checkpoints, and process exits at each rotation phase. Before sustained production workloads, add incremental reclamation, smaller redo records, finer range locks, performance benchmarks on actual devices, and platform-specific fault injection. macOS execution and cross-compilation results must not be presented as Linux/Windows runtime or power-failure validation.

## Primary references

- [Lehman and Yao, Efficient Locking for Concurrent Operations on B-Trees](https://www.csd.uoc.gr/~hy460/pdf/p650-lehman.pdf): B-link high keys and sibling navigation.
- [Mohan et al., ARIES](https://db.csail.mit.edu/madden/html/aries.pdf): analysis/redo/undo, dirty-page tracking, CLRs and logical undo.
- [Linux io_uring UAPI](https://github.com/torvalds/linux/blob/master/include/uapi/linux/io_uring.h) and [Jens Axboe's io_uring design](https://www.kernel.dk/io_uring.pdf): native submission/completion layout and ownership.
- [Apple aio_read](https://developer.apple.com/library/archive/documentation/System/Conceptual/ManPages_iPhoneOS/man2/aio_read.2.html) and [fcntl](https://developer.apple.com/library/archive/documentation/System/Conceptual/ManPages_iPhoneOS/man2/fcntl.2.html): AIO lifetime, F_NOCACHE and F_FULLFSYNC.
- [Microsoft file buffering](https://learn.microsoft.com/windows/win32/fileio/file-buffering) and [ReadFile](https://learn.microsoft.com/windows/win32/api/fileapi/nf-fileapi-readfile): uncached alignment and OVERLAPPED ownership.
