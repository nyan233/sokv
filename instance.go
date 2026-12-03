package sokv

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
)

const DefaultBufferPoolPages = 16384

var ErrAlreadyOpen = errors.New("sokv: database already open in this instance")

// InstanceConfig controls resources shared by all file databases in an instance.
type InstanceConfig struct {
	// BufferPoolPages is the total page budget, not a budget per database.
	// Zero selects 16384 pages (128 MiB of raw page data), allocated on demand.
	// Decoded views, WAL buffers and transaction state require additional memory.
	BufferPoolPages int
}

// Instance owns a shared page cache and its file databases. Transactions and
// durability remain local to each DB; cross-database transactions are not offered.
// Use NewInstance or DefaultInstance; the zero value is not initialized.
type Instance struct {
	mu        sync.Mutex
	cache     *pageCache
	databases map[string]*DB // nil reserves a path while Open is running
	opening   sync.WaitGroup
	closed    bool
	closeOnce sync.Once
	closeErr  error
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
	return &Instance{cache: newPageCache(config.BufferPoolPages), databases: make(map[string]*DB)}, nil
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
	if i == nil || i.cache == nil {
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
		config.BufferPoolPages = i.cache.capacity
	}
	if config.BufferPoolPages < 16 || config.BufferPoolPages > i.cache.capacity {
		return nil, fmt.Errorf("BufferPoolPages must be in [16,%d]; configure NewInstance for a larger shared budget", i.cache.capacity)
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
	db, err := openDatabase(config, i.cache)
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

// Close refuses new Opens and transactions on every owned DB, then drains them.
// Closing one instance does not affect the default or other instances.
func (i *Instance) Close() error {
	if i == nil || i.cache == nil {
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
		i.cache.close()
	})
	return i.closeErr
}

// InstanceStats describes the shared cache and currently attached file databases.
// Counter fields aggregate the currently attached databases, not closed handles.
type InstanceStats struct {
	OpenDatabases, BufferCapacity, CachedPages int
	DirtyPages                                 int64
	CacheHits, CacheMisses, Evictions          uint64
}

func (i *Instance) Stats() InstanceStats {
	var s InstanceStats
	if i == nil || i.cache == nil {
		return s
	}
	i.mu.Lock()
	for _, db := range i.databases {
		if db != nil {
			s.OpenDatabases++
		}
	}
	i.mu.Unlock()
	i.cache.mu.Lock()
	s.BufferCapacity, s.CachedPages = i.cache.capacity, len(i.cache.clock)
	s.DirtyPages = i.cache.dirtyCount.Load()
	for p := range i.cache.pools {
		s.CacheHits += p.hits + p.readHits.Load()
		s.CacheMisses += p.misses
		s.Evictions += p.evictions
	}
	i.cache.mu.Unlock()
	return s
}
