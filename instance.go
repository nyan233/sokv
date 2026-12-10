package sokv

import (
	"cmp"
	"errors"
	"fmt"
	"path/filepath"
	"sync"

	"github.com/nyan233/sokv/internal/directio"
)

const DefaultBufferPoolPages = 16384

var ErrAlreadyOpen = errors.New("sokv: database already open in this instance")

// InstanceConfig controls resources shared by all file databases in an instance.
type InstanceConfig struct {
	// BufferPoolPages is the total page budget, not a budget per database.
	// Zero selects 16384 pages (128 MiB of raw page data), allocated on demand.
	// Decoded views, WAL buffers and transaction state require additional memory.
	BufferPoolPages int
	// BufferPoolPolicy selects page replacement. Empty uses S3-FIFO. CLOCK
	// is also supported; all share the same pin and durability protocol.
	BufferPoolPolicy BufferPoolPolicy
	// IOWorkers is the number of native I/O workers shared by all files.
	// Zero uses the logical CPU count reported by runtime.NumCPU.
	IOWorkers int
	// QueueDepth is the requested native queue depth per worker. Zero uses 256.
	// The Darwin backend caps its native window at 16 per worker.
	QueueDepth int
}

// Instance owns a shared buffer pool manager and native I/O engine. Transactions and
// durability remain local to each DB; cross-database transactions are not offered.
// Use NewInstance or DefaultInstance; the zero value is not initialized.
type Instance struct {
	mu                sync.Mutex
	bufferPoolManager *bufferPoolManager
	ioOptions         directio.Options
	ioEngine          *directio.Engine // created at the first Open that needs native I/O
	databases         map[string]*DB   // nil reserves a path while Open is running
	opening           sync.WaitGroup
	closed            bool
	closeOnce         sync.Once
	closeErr          error
}

// NewInstance creates an independent resource budget. Close the instance when
// finished; Close waits for its file databases' active transactions to finish.
func NewInstance(config InstanceConfig) (*Instance, error) {
	if config.BufferPoolPages == 0 {
		config.BufferPoolPages = DefaultBufferPoolPages
	}
	if config.BufferPoolPages < 16 {
		return nil, errors.New("BufferPoolPages must be at least 16")
	}
	policy := config.BufferPoolPolicy
	if policy == "" {
		policy = BufferS3FIFO
	}
	if !policy.valid() {
		return nil, fmt.Errorf("unknown BufferPoolPolicy %q", policy)
	}
	opts := directio.Options{
		QueueDepth: cmp.Or(config.QueueDepth, directio.DefaultQueueDepth),
		Workers:    cmp.Or(config.IOWorkers, directio.DefaultWorkers()),
	}
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	m := newBufferPoolManager(config.BufferPoolPages)
	m.policy = policy
	return &Instance{bufferPoolManager: m, ioOptions: opts, databases: make(map[string]*DB)}, nil
}

var defaultInstance = sync.OnceValue(func() *Instance {
	i, _ := NewInstance(InstanceConfig{})
	return i
})

// DefaultInstance returns the process default. Package Open uses this instance.
// Closing a file DB does not close the instance. Closing the default instance
// itself is permanent; use NewInstance for independently managed lifetimes.
func DefaultInstance() *Instance { return defaultInstance() }

// Open creates or opens a file database within the instance's shared budget.
// Config.BufferPoolPages optionally caps this file's share; it reserves no pages
// and cannot exceed the instance budget. A path has one live DB handle per instance.
func (i *Instance) Open(config Config) (*DB, error) {
	if i == nil || i.bufferPoolManager == nil {
		return nil, ErrClosed
	}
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
		config.BufferPoolPages = i.bufferPoolManager.capacity
	}
	if config.BufferPoolPages < 16 || config.BufferPoolPages > i.bufferPoolManager.capacity {
		return nil, fmt.Errorf("BufferPoolPages must be in [16,%d]; configure NewInstance for a larger shared budget", i.bufferPoolManager.capacity)
	}
	root, err := filepath.Abs(config.RootDir)
	if err != nil {
		return nil, err
	}
	if resolved, err := filepath.EvalSymlinks(root); err == nil {
		root = resolved
	}
	config.RootDir = root
	path := filepath.Join(root, config.Name)
	i.mu.Lock()
	if i.closed {
		i.mu.Unlock()
		return nil, ErrClosed
	}
	if _, exists := i.databases[path]; exists {
		i.mu.Unlock()
		return nil, ErrAlreadyOpen
	}
	i.databases[path] = nil
	i.opening.Add(1)
	i.mu.Unlock()
	defer i.opening.Done()
	db, err := openDatabase(config, i)
	i.mu.Lock()
	if err != nil {
		delete(i.databases, path)
		i.mu.Unlock()
		return nil, err
	}
	db.instance, db.path = i, path
	if i.closed {
		i.mu.Unlock()
		err := db.Close()
		i.mu.Lock()
		delete(i.databases, path)
		i.mu.Unlock()
		return nil, errors.Join(ErrClosed, err)
	}
	i.databases[path] = db
	i.mu.Unlock()
	return db, nil
}

func (i *Instance) openIOEngine() (*directio.Engine, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.closed {
		return nil, ErrClosed
	}
	if i.ioEngine == nil {
		engine, err := directio.NewEngine(i.ioOptions)
		if err != nil {
			return nil, err
		}
		i.ioEngine = engine
	}
	return i.ioEngine, nil
}

// Close refuses new Opens and transactions on every owned DB, then drains them.
// Closing one instance does not affect the default or other instances.
func (i *Instance) Close() error {
	if i == nil || i.bufferPoolManager == nil {
		return nil
	}
	i.closeOnce.Do(func() {
		i.mu.Lock()
		i.closed = true
		dbs := make([]*DB, 0, len(i.databases))
		for _, db := range i.databases {
			if db != nil {
				db.stateMu.Lock()
				db.closing = true
				db.stateMu.Unlock()
				dbs = append(dbs, db)
			}
		}
		i.mu.Unlock()
		i.opening.Wait() // an overlapping Open closes its own DB before returning
		for _, db := range dbs {
			i.closeErr = errors.Join(i.closeErr, db.Close())
		}
		if i.ioEngine != nil {
			i.closeErr = errors.Join(i.closeErr, i.ioEngine.Close())
		}
		i.bufferPoolManager.close()
	})
	return i.closeErr
}

// InstanceStats describes shared resource settings and currently attached file databases.
// Counter fields aggregate the currently attached databases, not closed handles.
type InstanceStats struct {
	OpenDatabases, BufferCapacity, CachedPages int
	BufferPoolPolicy                           BufferPoolPolicy
	IOWorkers, QueueDepth                      int
	DirtyPages                                 int64
	CacheHits, CacheMisses, Evictions          uint64
}

func (i *Instance) Stats() InstanceStats {
	var s InstanceStats
	if i == nil || i.bufferPoolManager == nil {
		return s
	}
	s.IOWorkers, s.QueueDepth = i.ioOptions.Workers, i.ioOptions.QueueDepth
	s.BufferPoolPolicy = i.bufferPoolManager.policy
	i.mu.Lock()
	for _, db := range i.databases {
		if db != nil {
			s.OpenDatabases++
		}
	}
	i.mu.Unlock()
	i.bufferPoolManager.mu.Lock()
	s.BufferCapacity, s.CachedPages = i.bufferPoolManager.capacity, len(i.bufferPoolManager.frames)
	s.DirtyPages = i.bufferPoolManager.dirtyCount.Load()
	for p := range i.bufferPoolManager.pools {
		s.CacheHits += p.hits + p.readHits.Load() + p.pinHits.Load()
		s.CacheMisses += p.misses
		s.Evictions += p.evictions
	}
	i.bufferPoolManager.mu.Unlock()
	return s
}
