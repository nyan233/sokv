package sqladapter

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/mattn/go-sqlite3"
	"github.com/nyan233/sokv"
	sokvsql "github.com/nyan233/sokv/sql"
)

type Config struct {
	Backend, Dir, Name                         string
	CachePages, Clients, IOWorkers, QueueDepth int
}

type Store struct {
	reader, writer            *sql.DB
	readPrepare, writePrepare func() (*statements, error)
	engine                    *sokv.DB
	instance                  *sokv.Instance
	Settings                  map[string]any
}

var driverSequence atomic.Uint64

func Open(cfg Config) (_ *Store, err error) {
	if cfg.Clients < 1 || cfg.CachePages < 16 {
		return nil, errors.New("clients must be positive and cache-pages at least 16")
	}
	if err := os.MkdirAll(cfg.Dir, 0700); err != nil {
		return nil, err
	}
	s := &Store{Settings: map[string]any{"backend": cfg.Backend, "page_bytes": 8192, "cache_budget_bytes": int64(cfg.CachePages) * 8192, "reader_connections": cfg.Clients, "writer_connections": cfg.Clients, "encryption": false}}
	defer func() {
		if err != nil {
			err = errors.Join(err, s.Close())
		}
	}()
	switch cfg.Backend {
	case "sokv":
		s.instance, err = sokvsql.NewInstance(sokv.InstanceConfig{BufferPoolPages: cfg.CachePages, IOWorkers: cfg.IOWorkers, QueueDepth: cfg.QueueDepth})
		if err != nil {
			return nil, err
		}
		s.engine, err = s.instance.Open(sokv.Config{RootDir: cfg.Dir, Name: cfg.Name})
		if err != nil {
			return nil, err
		}
		s.reader, s.writer = sql.OpenDB(sokvsql.NewConnector(s.engine)), sql.OpenDB(sokvsql.NewConnector(s.engine))
		workers := cfg.IOWorkers
		if workers == 0 {
			workers = runtime.NumCPU()
		}
		s.Settings["io_workers"], s.Settings["requested_queue_depth"] = workers, cfg.QueueDepth
		s.Settings["buffer_policy"], s.Settings["maintenance"] = "CLOCK", "engine defaults: 100ms flush, 1min vacuum, 64MiB WAL trigger"
		s.Settings["durability"] = "native synchronous direct writes; F_FULLFSYNC on Darwin"
	case "sqlite":
		// SQLite's page caches are private to connections. Their configured sum
		// is bounded by the same page budget, including both read and write pools.
		cacheKiB := cfg.CachePages * 8 / (2 * cfg.Clients)
		if cacheKiB < 1 {
			return nil, errors.New("SQLite cache budget too small for connection count")
		}
		path, err := filepath.Abs(filepath.Join(cfg.Dir, cfg.Name+".sqlite"))
		if err != nil {
			return nil, err
		}
		newPool := func(readOnly bool) (*sql.DB, error) {
			name := fmt.Sprintf("tpcc-sqlite-%d", driverSequence.Add(1))
			sql.Register(name, &sqlite3.SQLiteDriver{ConnectHook: func(conn *sqlite3.SQLiteConn) error {
				for _, pragma := range []string{
					"PRAGMA page_size=8192", "PRAGMA journal_mode=WAL", "PRAGMA synchronous=FULL",
					"PRAGMA fullfsync=ON", "PRAGMA checkpoint_fullfsync=ON", "PRAGMA wal_autocheckpoint=1000",
					"PRAGMA mmap_size=0", fmt.Sprintf("PRAGMA cache_size=-%d", cacheKiB),
				} {
					if _, err := conn.Exec(pragma, nil); err != nil {
						return err
					}
				}
				if readOnly {
					_, err := conn.Exec("PRAGMA query_only=ON", nil)
					return err
				}
				return nil
			}})
			q := url.Values{"mode": {"rwc"}, "cache": {"private"}, "_busy_timeout": {"5000"}, "_txlock": {"immediate"}}
			if readOnly {
				q.Set("_txlock", "deferred")
			}
			uri := url.URL{Scheme: "file", Path: path, RawQuery: q.Encode()}
			return sql.Open(name, uri.String())
		}
		s.writer, err = newPool(false)
		if err != nil {
			return nil, err
		}
		if err = s.writer.Ping(); err != nil {
			return nil, err
		}
		s.reader, err = newPool(true)
		if err != nil {
			return nil, err
		}
		var version string
		if err = s.writer.QueryRow("SELECT sqlite_version()").Scan(&version); err != nil {
			return nil, err
		}
		s.Settings["sqlite_version"], s.Settings["driver"] = version, "mattn/go-sqlite3 v1.14.53 (bundled C SQLite)"
		s.Settings["busy_timeout_ms"], s.Settings["write_begin"], s.Settings["read_begin"] = 5000, "IMMEDIATE", "DEFERRED + query_only"
		s.Settings["cache_budget_scope"] = "sum of private connection cache_size upper bounds; OS page cache is additional"
		for _, pair := range []struct {
			name string
			want int64
		}{{"page_size", 8192}, {"synchronous", 2}, {"fullfsync", 1}, {"checkpoint_fullfsync", 1}, {"wal_autocheckpoint", 1000}, {"mmap_size", 0}, {"cache_size", -int64(cacheKiB)}} {
			var got int64
			if err = s.writer.QueryRow("PRAGMA " + pair.name).Scan(&got); err != nil {
				return nil, err
			}
			if got != pair.want {
				return nil, fmt.Errorf("SQLite %s=%d, want %d", pair.name, got, pair.want)
			}
			s.Settings[pair.name] = got
		}
		var mode string
		if err = s.writer.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil {
			return nil, err
		}
		if mode != "wal" {
			return nil, fmt.Errorf("SQLite journal_mode=%s", mode)
		}
		s.Settings["journal_mode"] = mode
	default:
		return nil, fmt.Errorf("unknown backend %q", cfg.Backend)
	}
	for _, pool := range []*sql.DB{s.reader, s.writer} {
		pool.SetMaxOpenConns(cfg.Clients)
		pool.SetMaxIdleConns(cfg.Clients)
		if err = pool.Ping(); err != nil {
			return nil, err
		}
	}
	s.readPrepare = sync.OnceValues(func() (*statements, error) { return prepareStatements(s.reader) })
	s.writePrepare = sync.OnceValues(func() (*statements, error) { return prepareStatements(s.writer) })
	return s, nil
}

func (s *Store) Retryable(err error) bool {
	if errors.Is(err, sokv.ErrConflict) {
		return true
	}
	var sqliteError sqlite3.Error
	return errors.As(err, &sqliteError) && sqliteError.Code == sqlite3.ErrBusy
}

func (s *Store) Stats() map[string]any {
	stats := map[string]any{"reader_pool": s.reader.Stats(), "writer_pool": s.writer.Stats()}
	if s.engine != nil {
		stats["sokv"] = s.engine.Stats()
	}
	return stats
}

// FinishLoad is outside timed phases. Compact historical MVCC versions or
// checkpoint SQLite's seed WAL before creating clean per-run copies.
func (s *Store) FinishLoad(ctx context.Context) error {
	if s.engine != nil {
		_, err := s.engine.Vacuum()
		return err
	}
	_, err := s.writer.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)")
	return err
}

func (s *Store) Close() error {
	var errs []error
	if s.reader != nil {
		errs = append(errs, s.reader.Close())
	}
	if s.writer != nil {
		errs = append(errs, s.writer.Close())
	}
	if s.instance != nil {
		errs = append(errs, s.instance.Close())
	}
	return errors.Join(errs...)
}
