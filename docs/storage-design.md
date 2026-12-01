# Storage engine design

The v05 format uses fixed 8 KiB pages, 4 KiB direct-I/O alignment and CRC32C. It is incompatible with v02/v03/v04 and the prototype. A database consists of `.data`, `.wal`, `.wal.alt` and `.control`; back up all four files while quiescent. One process owns a database. Native async implementations use Linux io_uring/O_DIRECT, Darwin POSIX AIO/F_NOCACHE and Windows overlapped I/O/IOCP with NO_BUFFERING.

## Transaction contract

There is one snapshot model, with no SQL isolation-level selector. `Begin(ctx, readOnly)` captures the current committed clock and defaults to pessimistic conflict control. `BeginWithOptions(ctx, TransactionOptions{Concurrency: Optimistic})` selects optimistic control per transaction; both modes can coexist in one DB. Every later Get/Scan sees the Begin snapshot plus the transaction's own uncommitted inserts, updates and tombstones. Other transactions' later commits remain invisible. Closing the transaction releases its snapshot, even if it never performed a read.

Readers acquire neither transaction key locks nor page writer latches. Each buffer frame atomically publishes an immutable decoded page view. A writer constructs and logs a replacement before publishing it; existing readers may finish with the previous view. Resident lookups use a concurrent directory and do not pin/unpin, acquire the pool mutex, or allocate a notification channel. Eviction removes the directory entry without mutating its Go-owned view; frames are never repurposed for another page ID. Epochs protect logical page/slot reuse. A cache miss still needs pinning and I/O, and capacity or storage barriers can cause waits. This is not a claim of end-to-end lock freedom.

Pessimistic transactions acquire exclusive key locks on Put/Delete/GetForUpdate. Optimistic transactions keep a private write set, coalesce repeated changes to a key, and overlay it on Get/Scan results. GetForUpdate registers a dependency in optimistic mode, without acquiring a key lock at read time. Ordinary Get/Scan never register dependencies in either mode. GetForUpdate requires a writable transaction and protects missing point keys as well as present ones; it does not protect a range.

At optimistic Commit, collect the union of protected and written keys, acquire their locks in byte order, and validate every head before applying any private write. Validation rejects a committed head newer than Begin, including blind writes and deletion intents for absent keys. It compares commit versions, not value equality: changing a value back or inserting then deleting still conflicts. The registered Begin snapshot prevents vacuum from discarding the newer head/tombstone or freezing away its commit timestamp before validation. A transaction with protected reads but no writes still validates them.

Both modes share a 64-shard lock table and hold acquired locks through commit publication or completed rollback. This closes the gap between validation and publication, including mixed-mode conflicts and vacuum. Wait-die breaks multi-key cycles: an older transaction can wait, a younger conflicting writer returns ErrConflict; context cancellation interrupts waiting. A pessimistic transaction also validates the head against Begin after acquiring each key lock. No checkpoint barrier is held while waiting for keys. Different-key writers can execute concurrently. Changes in one leaf serialize briefly on its page latch; writers descend through immutable parent views without latching those parents. Structural changes still use one structural mutex.

ErrConflict dooms the transaction. Commit rolls it back and closes it; after an earlier operation fails, the caller must Close/Rollback or Commit to release resources. The caller decides whether to start a new transaction. The library never replays user callbacks or rolls back external side effects. The typed facade exposes the same choice through TxOption.Concurrency and Tx.GetForUpdate.

This remains snapshot isolation with optional explicit point-read protection, not automatic SQL serializability. Transactions updating different keys can both commit after ordinary cross-reads (write skew). Protecting the cross-key dependencies with GetForUpdate makes at least one conflicting transaction fail in either mode. No range read locks block concurrent insertion: an old scan simply does not see later commits, and two transactions may each insert into the same previously empty range.

Optimistic preparation consumes memory proportional to the final private values and explicit dependencies; there is no total write-set cap or spill path yet. Commit requires sorting and per-key locking/validation, then applies writes and forces WAL while retaining those locks. It is not constant-time validation or a guarantee of short lock duration for large commits.

## Modules and page publication

| Module | Responsibility |
| --- | --- |
| `internal/directio` | aligned buffers, native submission/completion, exclusive handles, durability barriers |
| `pages.go`, `buffer.go` | fixed disk pages, immutable atomic views, bounded CLOCK cache, WAL-before-data |
| `blink.go`, `versions.go` | high keys/right siblings, logical key/head updates, split propagation, packed-version allocation |
| `transactions.go`, `optimistic.go`, `locking.go`, `epochs.go` | Begin snapshots, private writes, explicit dependencies, conflict control, reader lifetime |
| `wal.go`, `wal_blocks.go`, `wal_sparse.go`, `wal_files.go`, `wal_recycle.go` | compressed full-image redo, group force, bank publication and recycling |
| `vacuum.go`, `engine.go` | online version pruning, delayed reuse, checkpoints, ARIES restart |

A leaf entry maps a key to a version reference: `(physicalPageID << 8) | slot`. Slot zero identifies a dedicated version page; one-based stable slots identify small versions in a shared 8 KiB page. Each version retains the 32-byte creator/predecessor/value-length/deletion/frozen header. Values up to 2 KiB use shared pages; larger values use dedicated version/overflow pages. Overflow links remain physical page IDs.

A packed page stores a uint16 slot count, uint16 offset/length pairs, then compacted live records. Compaction never renumbers slots. Sixteen allocator shards, selected by transaction ID, track free bytes in 64-byte size classes; lookup scans a bounded number of classes. Allocation and slot release hold the owning shard mutex and then the page latch. Freezing holds the page latch and replaces only that slot in the current page image, preserving concurrent changes to neighbors. Allocator metadata is rebuilt during restart and scales with partially free pages, independently of the Buffer Pool size. Page-level WAL and immutable-view publication remain unchanged; packed appends still copy/log the full shared page. Decoded Go slices do not change the fixed size of disk nodes.

Freezing a reachable version must pin/load its existing page, then atomically replace its view. Using a fresh-allocation cache path here would briefly publish an empty frame on a cache miss. A deterministic cold-page publication regression test covers this distinction.

## B-link structure and merging

Splitting logs and publishes the new right page, then the left high key/right link, then propagates the parent separator. Searches follow right links when the key exceeds a stale parent's child boundary. Parent propagation is repaired on restart; structural changes are redo-only system actions. User undo searches by key, so moving a key between leaves does not invalidate undo.

Nodes are fixed-size but contain variable-length keys and a variable entry count. Splits balance encoded byte occupancy. Leaf/internal node merging is not implemented: adjacent sparse nodes are not combined after deletion, and the root does not shrink. Version/overflow pages can be reclaimed independently. A merge implementation would need logged parent/sibling changes and deferred retirement of old nodes for concurrent readers.

## ARIES and WAL

Page changes use full after-images with pageLSN, plus logical key/head undo and transaction prevLSN. CLRs carry undoNextLSN. Restart performs analysis, redo from dirty-page recLSNs, and descending-LSN loser undo. Structural actions and version materialization are redo-only. Full redo images can reconstruct torn dirty pages without relying on a delta base.

Packed-version page images use a byte-run codec: each segment contains uint16 literal/run lengths, an optional run byte, and literal bytes; runs shorter than eight bytes remain literal. Decoding reconstructs exactly 8 KiB, including the original pageLSN and CRC, and rejects out-of-bounds or empty segments. This avoids repeated Huffman construction for each small append. Other full images and checkpoint payloads use DEFLATE BestSpeed. Both codecs fall back to raw bytes when encoding would grow the payload. Logical records have exact lengths and CRC32C, and are packed into aligned blocks with another CRC32C covering the block. Normal blocks target at most 64 KiB; a large checkpoint can occupy a larger bounded block (maximum 128 MiB). Block headers record the first LSN, record count and used bytes. Undo seeks directly to a record's smallest covering aligned extent and validates its record checksum.

Append alone does not force WAL. Commit/checkpoint, data-page writeback, or 8 MiB of pending/in-flight aligned blocks requests a force; append backpressure wakes the writer before waiting. GroupCommitDelay applies to these requests. The writer needs no page latch, so it can drain while an appender holds one. A single large checkpoint may exceed the pressure threshold, within the 128 MiB block bound.

The WAL writer seals pending blocks before issuing I/O. Later appends always use new blocks, even if the last durable block has padding. A torn append therefore cannot damage a prior acknowledged commit by rewriting its block. Recovery accepts the valid block prefix; recycling retains the entire block containing the earliest required LSN. Small forced batches still cost at least 4 KiB. Full-page images remain expensive, particularly as a packed page fills; this change does not implement delta redo.

Commit forces its WAL record, not data pages (NO-FORCE). The buffer pool may flush uncommitted pages (STEAL), but first forces WAL through the highest captured pageLSN. CLOCK selects only clean victims. At 75% dirty capacity or on a miss without a clean victim, a shared cleaner snapshots dirty pages, submits their writes, and issues one data-file Sync. Dirty frames stay mapped/pinned until that batch finishes; only images whose pageLSN is unchanged are marked clean. Busy latches are skipped to avoid a flusher/splitter pin cycle. A periodic flush remains available for low-pressure dirty pages. Notification channels are allocated only when a waiter exists. Dirty-page capture continues to see frames during writeback.

Native I/O concurrency is configurable with `Config.IOWorkers` (default 4, range 1–64) and `QueueDepth` (default 256 per worker, range 1–1024). IOWorkers applies to the data file; WAL banks and the control file each retain one worker using the configured QueueDepth. Linux creates a separate io_uring SQ/CQ pair for each data worker, all referencing the same exclusively locked file descriptor. Setup failure closes every already-created ring; normal shutdown closes the file only after every ring/worker has drained. Linux/Darwin workers are independently scheduled Go submission/completion loops, without OS-thread or CPU affinity. This does not configure kernel worker counts or guarantee a specific NVMe hardware-queue mapping.

A bounded common admission channel holds up to Workers × QueueDepth requests. Workers consume it independently; native windows add up to at most the same configured total on Linux. Darwin has a per-worker window capped at 16. Windows retains a single exclusively opened file handle and IOCP, a submission driver, Workers dedicated completion threads, and a bounded total window of Workers × QueueDepth. Pending OVERLAPPED entries are published under a mutex before issuing I/O, so another thread can safely process immediate completions. Fatal port errors cancel and drain operations before releasing their pinned buffers.

Sync and Truncate acquire the file admission gate exclusively, wait for all accepted requests across every queue, and perform one file operation while later admissions remain excluded. WaitGroup Add runs under shared admission, so it cannot race a zero-count barrier Wait. Completion paths never acquire that gate. Close closes admission, drains all workers, then releases native resources; it does not imply Sync or aggregate per-request errors. Callers must check each Future and the barrier result.

Busy Linux/Darwin workers replenish after completion events. A newly queued request cannot yet interrupt their native completion waits, even if slots are free; idle workers can receive it immediately. There is no read-priority scheduler. Foreground cache misses can wait behind writeback or the file durability barrier. The common admission mutex/channel and per-request allocation/pinning remain potential software bottlenecks. See [io-workers-results.md](io-workers-results.md) for measured scaling and platform limits.

Optimistic Begin and private updates append no WAL. After successful validation, Commit writes logBegin before materializing any shared version, then uses the same update/CLR/commit machinery as pessimistic transactions. An operation-sized checkpoint barrier covers each materialized update, so checkpoints and WAL recycling can occur between updates of a large commit while retaining its undo chain. Validation failure discards private state; cancellation or failure after partial application undoes the applied updates. A durability failure after submitting logCommit remains ErrCommitUnknown and requires reopening/recovery. Both concurrency modes use the same v05 version and WAL encodings.

A checkpoint briefly excludes writer operations while recording transaction states, dirty-page recLSNs and the remaining free list. Existing reader operations do not take that barrier. Reader closure can make checkpoint transaction information conservatively stale; restart safely ends such no-write transactions.

## Online MVCC reclamation

1. Register a maintenance epoch and capture the oldest live Begin snapshot. Scan the B-link tree without excluding writers.
2. For each key, try a short exclusive key lock; skip keys owned by writers. Freeze a committed head only if its commit clock is no newer than the oldest snapshot. Sever its predecessor chain, or remove a sufficiently old committed tombstone. A new head newer than the oldest snapshot retains its complete history.
3. Retire detached version slots and dedicated version/overflow pages with the current reader epoch. Do not reuse them until all transactions/maintenance readers at or before that epoch have finished. Rolled-back versions enter the same retirement path. Candidate terminal transaction states are collected from observed live version references and retired with the same grace period.
4. For eligible packed slots, log the full page with those slots cleared, then make the space available to its allocator shard. Reuse logs a later full image; WAL-before-data orders both. An entirely empty packed page is removed from the shard. Append and force a bounded reclaim record before publishing reusable whole-page IDs to the allocator. Allocation uses free pages before extending the data file. Checkpoints persist the current free list; analysis replays subsequent reclaim/allocation records in order.
5. Restart, before admitting transactions, sweeps unreachable orphan allocations and orphan slots on live packed pages, rebuilds slot-space metadata and persists the resulting free list. This restart sweep is offline; runtime pruning does not globally stop readers or writers.

Long-lived snapshots hold back version reclamation. Read-only and still-private optimistic transactions do not hold back WAL recycling because they have no undo chains; their snapshot versions live in data pages. Pessimistic transactions and optimistic commits that have started materializing writes pin their undo log chains. Runtime GC currently scans the tree and materializes a key list, so its work/memory can be substantial on large databases; bounded incremental scheduling remains an open improvement. Data-file length is not reduced; space is reused internally.

## Online WAL recycling

After an online data flush, a fuzzy checkpoint establishes a conservative retention LSN: the minimum of its own LSN, dirty-page recLSNs, and every active writer's Begin LSN. The transaction table persists that first LSN directly; retention does not traverse an undo chain or perform its record reads while holding the writer barrier. New writes after capture are automatically in the retained suffix. Round retention down to the first record in its packed block. If this retains the existing first LSN, rotation is skipped instead of copying the same large suffix again.

Copy the durable immutable suffix in 1 MiB chunks to the inactive bank while writers keep appending to the source. Catch up until at most 256 KiB remains. Then take the writer barrier, force/copy the tail, sync the new bank, and publish its generation/bank/first-LSN/mandatory-checkpoint tuple to the alternating CRC-protected control slot. Switch the in-memory index, release the barrier and truncate/sync the retired bank. Existing readers do not wait on this writer barrier. The barrier bounds copied bytes, not elapsed storage latency or index-copy CPU time.

On open, choose the newest valid control slot and require an exact bank-header match. A torn publication leaves the old slot/bank authoritative. After successful publication the new bank is authoritative; corruption of its named mandatory checkpoint is fatal, not a permissible torn tail. Incomplete final blocks after that checkpoint use ordinary torn-tail recovery. Files are reused, never deleted. An ambiguous publication failure poisons the database before releasing the writer barrier, so waiting commits cannot append to an obsolete bank.

## Validation limits

Tests cover Begin snapshots across commits/vacuum, own writes/deletes, stale-writer conflicts, different-key and different-leaf progress, reads while page/checkpoint writer latches are deliberately held, writes during paused bulk WAL copying, cold-page publication, compressed redo round trips, bounded-cache concurrency, rollback, torn tails, control corruption, interrupted splits and seven reclamation crash phases. Physical power cuts and device-cache faults are not simulated. Linux/Windows cross-compilation is not native runtime validation, and no measured NVMe throughput target is claimed.

Mode-specific tests cover mixed-mode write skew with and without explicit protection, missing-key dependencies, blind-write conflicts, unprotected range insertion, ABA across vacuum, private-write WAL retention, a paused validation/publication interval, lock-wait cancellation, rollback after a partially applied optimistic commit has been flushed/checkpointed, callback non-replay, and crash/repeated recovery before, during and after optimistic materialization. The concurrent snapshot/writer/vacuum workload alternates both transaction modes.

## Primary references

- [Lehman and Yao, Efficient Locking for Concurrent Operations on B-Trees](https://www.csd.uoc.gr/~hy460/pdf/p650-lehman.pdf)
- [Mohan et al., ARIES](https://db.csail.mit.edu/madden/html/aries.pdf)
- [Linux io_uring UAPI](https://github.com/torvalds/linux/blob/master/include/uapi/linux/io_uring.h)
- [Apple aio_read](https://developer.apple.com/library/archive/documentation/System/Conceptual/ManPages_iPhoneOS/man2/aio_read.2.html)
- [Microsoft file buffering](https://learn.microsoft.com/windows/win32/fileio/file-buffering)
