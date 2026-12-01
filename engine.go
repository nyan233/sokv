package sokv

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/nyan233/sokv/internal/directio"
)

var (
	ErrClosed        = errors.New("sokv: database is closed")
	ErrTxClosed      = errors.New("sokv: transaction is closed")
	ErrReadOnly      = errors.New("sokv: read-only transaction")
	ErrInvalidKey    = errors.New("sokv: key must contain 1..1024 bytes")
	ErrorKeyNotFound = errors.New("sokv: key not found")
)

// Config creates a new-format database in RootDir/Name.{data,wal,wal.alt,control}. Old prototype
// files are not migrated or overwritten. All data and WAL I/O bypasses OS caching.
type Config struct {
	RootDir         string
	Name            string
	BufferPoolPages int
	// IOWorkers controls data-file submission/completion workers (default 4).
	// WAL banks and the control file each retain one worker.
	IOWorkers int
	// QueueDepth is the requested maximum in-flight I/O per worker (default 256),
	// including the single workers for WAL banks and the control file.
	// The Darwin backend caps each native window at 16.
	QueueDepth       int
	GroupCommitDelay time.Duration
	FlushInterval    time.Duration
	// VacuumInterval defaults to one minute; a negative value disables automatic reclamation.
	VacuumInterval time.Duration
	// MaxWALBytes triggers earlier reclamation; active writers may pin a larger log.
	MaxWALBytes int64
	// Compatibility knobs: converted to page counts if BufferPoolPages is unset.
	MaxPageCacheSize         int
	MaxFreeListPageCacheSize int
}
type txState struct {
	State  string
	Last   uint64
	First  uint64 // Begin LSN; retention must not walk an active undo chain under a writer barrier
	Commit uint64
}
type checkpoint struct {
	Transactions  map[uint64]txState
	Dirty         map[uint64]uint64
	NextTx, Clock uint64
	NextPage      uint64
	FreePages     []uint64
}

type DB struct {
	config   Config
	wal      *wal
	walFiles *walFiles
	// vacuumHook is a crash-test seam, set only before admitting maintenance.
	vacuumHook    func(string)
	pool          *bufferPool
	tree          *blinkTree
	locks         *lockManager
	checkpointMu  sync.RWMutex
	maintenanceMu sync.Mutex
	readEpoch     uint64
	readers       map[uint64]uint64
	retired       []retiredPage
	retiredStates []retiredState
	stateMu       sync.Mutex
	states        map[uint64]txState
	nextTx, clock uint64
	closing       bool
	fatal         error
	active        sync.WaitGroup
	closeOnce     sync.Once
	closeErr      error
	stop, stopped chan struct{}
}

func Open(config Config) (db *DB, err error) {
	if config.RootDir == "" {
		config.RootDir = "."
	}
	if config.Name == "" {
		config.Name = "sokv"
	}
	if filepath.Base(config.Name) != config.Name || config.Name == "." || config.Name == ".." {
		return nil, errors.New("invalid database name")
	}
	if config.BufferPoolPages == 0 {
		config.BufferPoolPages = 1024
		if config.MaxPageCacheSize > 0 {
			config.BufferPoolPages = max(16, config.MaxPageCacheSize/PageSize)
		}
	}
	if config.BufferPoolPages < 16 {
		return nil, errors.New("BufferPoolPages must be at least 16")
	}
	if config.QueueDepth == 0 {
		config.QueueDepth = directio.DefaultQueueDepth
	}
	if config.IOWorkers == 0 {
		config.IOWorkers = directio.DefaultWorkers
	}
	if err := (directio.Options{Workers: config.IOWorkers, QueueDepth: config.QueueDepth}).Validate(); err != nil {
		return nil, err
	}
	if config.GroupCommitDelay == 0 {
		config.GroupCommitDelay = 200 * time.Microsecond
	}
	if config.FlushInterval == 0 {
		config.FlushInterval = 100 * time.Millisecond
	}
	if config.VacuumInterval == 0 {
		config.VacuumInterval = time.Minute
	}
	if config.MaxWALBytes == 0 {
		config.MaxWALBytes = 64 * 1024 * 1024
	}
	if config.MaxWALBytes < 0 {
		return nil, errors.New("negative MaxWALBytes")
	}
	if config.GroupCommitDelay < 0 || config.FlushInterval < 0 {
		return nil, errors.New("negative duration")
	}
	if err = os.MkdirAll(config.RootDir, 0700); err != nil {
		return nil, err
	}
	data, err := directio.OpenWithOptions(filepath.Join(config.RootDir, config.Name+".data"), directio.Options{Workers: config.IOWorkers, QueueDepth: config.QueueDepth})
	if err != nil {
		return nil, err
	}
	size, err := data.Size()
	if err != nil {
		data.Close()
		return nil, err
	}
	files, err := openWALFiles(filepath.Join(config.RootDir, config.Name), config.QueueDepth, size == 0)
	if err != nil {
		data.Close()
		return nil, err
	}
	w, err := openWAL(files.banks[files.anchor.Bank], files.anchor, config.GroupCommitDelay)
	if err != nil {
		data.Close()
		files.close()
		return nil, err
	}
	db = &DB{config: config, wal: w, walFiles: files, locks: newLockManager(), states: make(map[uint64]txState), stop: make(chan struct{}), stopped: make(chan struct{})}
	db.pool = newBufferPool(data, w, config.BufferPoolPages)
	db.tree = &blinkTree{pool: db.pool, compare: bytes.Compare}
	if err = db.recover(); err == nil {
		err = files.reclaimInactive()
	}
	if err != nil {
		db.pool.stopCleaner()
		w.close()
		files.close()
		data.Close()
		return nil, err
	}
	go db.background()
	return db, nil
}
func (db *DB) background() {
	defer close(db.stopped)
	period := db.config.FlushInterval
	if db.config.VacuumInterval > 0 {
		period = min(period, db.config.VacuumInterval, time.Second)
	}
	ticker := time.NewTicker(period)
	lastVacuum := time.Now()
	lastFlush := lastVacuum
	defer ticker.Stop()
	for {
		select {
		case <-db.stop:
			return
		case <-ticker.C:
			if db.config.VacuumInterval > 0 && time.Since(lastVacuum) >= min(db.config.VacuumInterval, time.Second) {
				db.wal.mu.Lock()
				size := db.wal.nextOffset
				db.wal.mu.Unlock()
				if time.Since(lastVacuum) >= db.config.VacuumInterval || size >= db.config.MaxWALBytes {
					_, err := db.Vacuum()
					if err != nil {
						if !errors.Is(err, ErrClosed) {
							db.poison(err)
						}
						return
					}
					lastVacuum = time.Now()
					lastFlush = lastVacuum // Vacuum already forced all dirty pages.
				}
			}
			if time.Since(lastFlush) >= db.config.FlushInterval {
				if err := db.pool.flush(); err != nil {
					db.poison(err)
					return
				}
				lastFlush = time.Now()
			}
		}
	}
}
func (db *DB) poison(err error) {
	db.stateMu.Lock()
	if db.fatal == nil {
		db.fatal = err
	}
	db.stateMu.Unlock()
}
func (db *DB) status(id uint64) txState {
	db.stateMu.Lock()
	defer db.stateMu.Unlock()
	return db.states[id]
}
func (db *DB) setLast(id, lsn uint64) {
	db.stateMu.Lock()
	s := db.states[id]
	if s.First == 0 {
		s.First = lsn
	}
	s.Last = lsn
	db.states[id] = s
	db.stateMu.Unlock()
}

func (db *DB) Begin(ctx context.Context, readOnly bool) (*Transaction, error) {
	return db.BeginWithOptions(ctx, TransactionOptions{ReadOnly: readOnly})
}

// BeginWithOptions starts a fixed-snapshot transaction with the selected conflict
// strategy. Strategies may be mixed within a DB. Neither mode retries user code.
func (db *DB) BeginWithOptions(ctx context.Context, options TransactionOptions) (*Transaction, error) {
	if options.Concurrency != Pessimistic && options.Concurrency != Optimistic {
		return nil, fmt.Errorf("sokv: invalid concurrency mode %d", options.Concurrency)
	}
	readOnly := options.ReadOnly
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !readOnly && options.Concurrency == Pessimistic {
		db.checkpointMu.RLock()
		defer db.checkpointMu.RUnlock()
	}
	db.stateMu.Lock()
	if db.closing {
		db.stateMu.Unlock()
		return nil, ErrClosed
	}
	if db.fatal != nil {
		e := db.fatal
		db.stateMu.Unlock()
		return nil, e
	}
	if db.nextTx >= vacuumOwner-1 {
		db.stateMu.Unlock()
		return nil, errors.New("transaction IDs exhausted")
	}
	db.nextTx++
	id := db.nextTx
	db.states[id] = txState{State: "active"}
	db.active.Add(1)
	db.readEpoch++
	epoch, snapshot := db.readEpoch, db.clock
	if db.readers == nil {
		db.readers = make(map[uint64]uint64)
	}
	db.readers[epoch] = snapshot
	db.stateMu.Unlock()
	tx := &Transaction{db: db, id: id, ctx: ctx, readOnly: readOnly, snapshot: snapshot, epoch: epoch, concurrency: options.Concurrency}
	if !readOnly && options.Concurrency == Pessimistic {
		lsn, e := db.wal.add(logRecord{Kind: logBegin, Tx: id})
		if e != nil {
			db.leaveRead(epoch)
			db.active.Done()
			db.poison(e)
			return nil, e
		}
		tx.last = lsn
		db.setLast(id, lsn)
	}
	return tx, nil
}

// Checkpoint captures transaction and dirty-page tables at a short operation
// barrier. It does not force dirty data pages (a fuzzy, no-force checkpoint).
func (db *DB) Checkpoint() error {
	db.checkpointMu.Lock()
	defer db.checkpointMu.Unlock()
	db.stateMu.Lock()
	if db.closing {
		db.stateMu.Unlock()
		return ErrClosed
	}
	if db.fatal != nil {
		e := db.fatal
		db.stateMu.Unlock()
		return e
	}
	c := checkpoint{Transactions: maps.Clone(db.states), NextTx: db.nextTx, Clock: db.clock}
	db.stateMu.Unlock()
	c.Dirty = db.pool.dirtyTable()
	c.NextPage = db.tree.next.Load()
	db.tree.freeMu.Lock()
	c.FreePages = slices.Clone(db.tree.free)
	db.tree.freeMu.Unlock()
	b, e := json.Marshal(c)
	if e != nil {
		return e
	}
	lsn, e := db.wal.add(logRecord{Kind: logCheckpoint, Data: b})
	if e != nil {
		return e
	}
	return db.wal.flush(lsn)
}

// Close refuses new transactions and waits for existing transactions to finish.
func (db *DB) Close() error {
	db.closeOnce.Do(func() {
		db.stateMu.Lock()
		db.closing = true
		db.stateMu.Unlock()
		db.active.Wait()
		close(db.stop)
		<-db.stopped
		db.maintenanceMu.Lock()
		defer db.maintenanceMu.Unlock()
		db.checkpointMu.Lock()
		defer db.checkpointMu.Unlock()
		db.pool.stopCleaner()
		db.closeErr = errors.Join(db.pool.flush(), db.wal.close(), db.walFiles.close(), db.pool.file.Close())
		db.stateMu.Lock()
		db.closeErr = errors.Join(db.closeErr, db.fatal)
		db.stateMu.Unlock()
	})
	return db.closeErr
}

type Stats struct {
	FreePages                                                                       int
	WALBytes                                                                        int64
	WALGeneration, FirstLSN, LastLSN                                                uint64
	CachedPages, BufferCapacity                                                     int
	CacheHits, CacheMisses, Evictions, TreeSplits, LogRecords, DurableLSN, LogSyncs uint64
	DirtyPages                                                                      int64
	DemandFlushes, DirtyEvictionWaits                                               uint64
}

func (db *DB) Stats() Stats {
	db.checkpointMu.RLock()
	defer db.checkpointMu.RUnlock()
	db.pool.mu.Lock()
	s := Stats{CachedPages: len(db.pool.frames), BufferCapacity: db.pool.capacity, CacheHits: db.pool.hits + db.pool.readHits.Load(), CacheMisses: db.pool.misses, Evictions: db.pool.evictions}
	s.DirtyPages, s.DemandFlushes, s.DirtyEvictionWaits = db.pool.dirtyCount.Load(), db.pool.demandFlushes.Load(), db.pool.dirtyWaits
	db.pool.mu.Unlock()
	db.wal.mu.Lock()
	s.LogRecords = uint64(len(db.wal.records))
	s.FirstLSN, s.LastLSN = db.wal.base, db.wal.last
	s.WALBytes = db.wal.nextOffset
	s.WALGeneration = db.walFiles.anchor.Generation
	s.DurableLSN = db.wal.durable
	s.LogSyncs = db.wal.syncs
	db.wal.mu.Unlock()
	s.TreeSplits = db.tree.splitCount.Load()
	db.tree.freeMu.Lock()
	s.FreePages = len(db.tree.free)
	db.tree.freeMu.Unlock()
	return s
}

func (db *DB) recover() error {
	records := db.wal.metadata()
	size, e := db.pool.file.Size()
	if e != nil {
		return e
	}
	next := uint64((size + PageSize - 1) / PageSize)
	dirty := make(map[uint64]uint64)
	start := 0
	free := make(map[uint64]bool)
	for i, r := range records {
		if r.Kind == logSystem || r.Kind == logUpdate || r.Kind == logCLR {
			next = max(next, r.Page+1)
		}
		if r.Kind == logCheckpoint {
			r, e = db.wal.record(r.LSN)
			if e != nil {
				return e
			}
			var c checkpoint
			if e = json.Unmarshal(r.Data, &c); e != nil {
				return fmt.Errorf("%w: checkpoint", ErrCorrupt)
			}
			db.states = c.Transactions
			db.nextTx = c.NextTx
			db.clock = c.Clock
			dirty = c.Dirty
			start = i + 1
			next = max(next, c.NextPage)
			clear(free)
			for _, id := range c.FreePages {
				if id == 0 || id >= c.NextPage || free[id] {
					return fmt.Errorf("%w: checkpoint free list", ErrCorrupt)
				}
				free[id] = true
			}
		}
	}
	if db.states == nil {
		db.states = make(map[uint64]txState)
	}
	if dirty == nil {
		dirty = make(map[uint64]uint64)
	}
	db.tree.next.Store(max(next, 1))
	// Analysis: reconstruct winners/losers and the dirty page table.
	for _, r := range records[start:] {
		if r.Kind == logReclaim {
			record, err := db.wal.record(r.LSN)
			if err != nil {
				return err
			}
			if len(record.Data)%8 != 0 {
				return ErrCorrupt
			}
			for off := 0; off < len(record.Data); off += 8 {
				id := binary.LittleEndian.Uint64(record.Data[off:])
				if id == 0 || id >= next || free[id] {
					return ErrCorrupt
				}
				free[id] = true
			}
		}
		db.nextTx = max(db.nextTx, r.Tx)
		if r.Kind == logSystem || r.Kind == logUpdate || r.Kind == logCLR {
			delete(free, r.Page)
			if _, ok := dirty[r.Page]; !ok {
				dirty[r.Page] = r.LSN
			}
		}
		if r.Tx == 0 {
			continue
		}
		s := db.states[r.Tx]
		s.Last = r.LSN
		switch r.Kind {
		case logBegin:
			s.State = "active"
			s.First = r.LSN
		case logCommit:
			db.clock++
			s.State = "committed"
			s.Commit = db.clock
		case logAbort:
			s.State = "aborting"
		case logEnd:
			if s.State != "committed" {
				s.State = "aborted"
			}
		}
		db.states[r.Tx] = s
	}
	// Redo repeats history, including losers and compensation log records.
	var redo uint64
	for _, lsn := range dirty {
		if redo == 0 || lsn < redo {
			redo = lsn
		}
	}
	for _, r := range records {
		if r.LSN < redo || (r.Kind != logSystem && r.Kind != logUpdate && r.Kind != logCLR) {
			continue
		}
		recLSN, ok := dirty[r.Page]
		if !ok || r.LSN < recLSN {
			continue
		}
		r, e = db.wal.record(r.LSN)
		if e != nil {
			return e
		}
		if len(r.Data) != PageSize {
			return ErrCorrupt
		}
		pg, e := decodePage(r.Data, r.Page)
		if e != nil || pg.lsn != r.LSN {
			return ErrCorrupt
		}
		f, e := db.pool.pin(r.Page, false)
		if errors.Is(e, errMissingPage) || errors.Is(e, ErrCorrupt) {
			f, e = db.pool.pin(r.Page, true)
		}
		if e != nil {
			return e
		}
		f.mu.Lock()
		old := f.decoded.Load()
		if old == nil || old.lsn < r.LSN {
			copy(f.data, r.Data)
			f.decoded.Store(pg)
			db.pool.resident.Store(f.id, f)
			if !f.dirty.Load() {
				f.recLSN = r.LSN
				db.pool.dirtyCount.Add(1)
			}
			f.dirty.Store(true)
		}
		f.mu.Unlock()
		db.pool.unpin(f)
	}
	if len(records) == 0 {
		if size != 0 {
			return fmt.Errorf("%w: data file without its WAL", ErrCorrupt)
		}
		root, e := db.tree.alloc()
		if e != nil {
			return e
		}
		if e = db.tree.newPage(&diskPage{kind: pageLeaf, id: root}); e != nil {
			return e
		}
		if e = db.tree.setRoot(root); e != nil {
			return e
		}
	} else {
		meta, e := db.tree.loadPage(0)
		// The first leaf can be durable before the metadata initialization record.
		// No user transaction is admitted until both records have been forced.
		if (errors.Is(e, errMissingPage) || errors.Is(e, ErrCorrupt)) && len(records) == 1 && records[0].Kind == logSystem && records[0].Page == 1 {
			leaf, loadErr := db.tree.loadPage(1)
			if loadErr != nil {
				return loadErr
			}
			if leaf.kind != pageLeaf || len(leaf.keys) != 0 {
				return ErrCorrupt
			}
			if e = db.tree.setRoot(1); e != nil {
				return e
			}
			meta, e = db.tree.loadPage(0)
		}
		if e != nil {
			return e
		}
		if meta.kind != pageMeta || len(meta.payload) != 8 {
			return ErrCorrupt
		}
		db.tree.root.Store(binary.LittleEndian.Uint64(meta.payload))
	}
	db.tree.free = slices.Sorted(maps.Keys(free))
	// Finish interrupted structural actions before admitting new transactions.
	if e = db.tree.repairSplits(); e != nil {
		return e
	}
	// Undo losers in descending LSN order. Each CLR has an undoNextLSN, so a crash
	// during restart never causes a compensated action to be undone twice.
	undo := make(map[uint64]uint64)
	for id, s := range db.states {
		if s.State == "active" || s.State == "aborting" {
			undo[id] = s.Last
		}
	}
	for len(undo) > 0 {
		var id, lsn uint64
		for tx, next := range undo {
			if id == 0 || next > lsn {
				id, lsn = tx, next
			}
		}
		s := db.states[id]
		if lsn == 0 {
			end, e := db.wal.add(logRecord{Kind: logEnd, Tx: id, Prev: s.Last})
			if e != nil {
				return e
			}
			s.Last = end
			s.State = "aborted"
			db.states[id] = s
			delete(undo, id)
			continue
		}
		r, e := db.wal.record(lsn)
		if e != nil {
			return e
		}
		next := r.Prev
		if r.Kind == logCLR {
			next = r.UndoNext
		} else if r.Kind == logUpdate {
			clr, _, e := db.tree.change(r.Key, r.Before, logRecord{Kind: logCLR, Tx: id, Prev: s.Last, UndoNext: r.Prev})
			if e != nil {
				return e
			}
			s.Last = clr
			db.states[id] = s
		}
		undo[id] = next
	}
	db.wal.mu.Lock()
	last := db.wal.last
	db.wal.mu.Unlock()
	if e = db.wal.flush(last); e != nil {
		return e
	}
	if e = db.pool.flush(); e != nil {
		return e
	}
	// Restart has no readers/writers: sweep orphan allocations left by a crash.
	marked, creators, e := db.reachablePages()
	if e != nil {
		return e
	}
	oldFree := slices.Clone(db.tree.free)
	pruned := false
	db.tree.free = nil
	for id := uint64(1); id < db.tree.next.Load(); id++ {
		if !marked[id] {
			db.tree.free = append(db.tree.free, id)
		}
	}
	for id, state := range db.states {
		if (state.State == "committed" || state.State == "aborted") && !creators[id] {
			delete(db.states, id)
			pruned = true
		}
	}
	if pruned || !slices.Equal(oldFree, db.tree.free) {
		_, e = db.vacuumCheckpoint()
	}
	return e
}
