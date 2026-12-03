package bindings

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"

	"github.com/magiconair/properties"
	"github.com/nyan233/sokv"
)

type sokvStore struct {
	instance *sokv.Instance
	db       *sokv.DB
	retries  *atomic.Uint64
}

func openSOKV(p *properties.Properties, retries *atomic.Uint64) (store, error) {
	instance, err := sokv.NewInstance(sokv.InstanceConfig{
		BufferPoolPages: p.GetInt("cache_mib", 32) * 1024 * 1024 / sokv.PageSize,
		IOWorkers:       p.GetInt("sokv.io_workers", 0),
		QueueDepth:      p.GetInt("sokv.queue_depth", 0),
	})
	if err != nil {
		return nil, err
	}
	db, err := instance.Open(sokv.Config{RootDir: p.GetString("dir", ""), Name: "ycsb"})
	if err != nil {
		return nil, errors.Join(err, instance.Close())
	}
	return &sokvStore{instance: instance, db: db, retries: retries}, nil
}
func (s *sokvStore) close() error { return s.instance.Close() }
func (s *sokvStore) get(ctx context.Context, key []byte) ([]byte, error) {
	tx, err := s.db.Begin(ctx, true)
	if err != nil {
		return nil, err
	}
	defer tx.Close()
	v, ok, err := tx.Get(key)
	if err == nil && !ok {
		err = ErrNotFound
	}
	return v, err
}
func (s *sokvStore) mutate(ctx context.Context, key []byte, change func([]byte) ([]byte, error)) error {
	for attempt := 0; attempt < 128; attempt++ {
		err := func() error {
			tx, err := s.db.Begin(ctx, false)
			if err != nil {
				return err
			}
			defer tx.Close()
			old, _, err := tx.GetForUpdate(key)
			if err != nil {
				return err
			}
			value, err := change(old)
			if err != nil {
				return err
			}
			if value == nil {
				_, _, err = tx.Delete(key)
			} else {
				_, err = tx.Put(key, value)
			}
			if err != nil {
				return err
			}
			return tx.Commit()
		}()
		if !errors.Is(err, sokv.ErrConflict) {
			return err
		}
		s.retries.Add(1)
		if err := ctx.Err(); err != nil {
			return err
		}
		runtime.Gosched()
	}
	return errors.New("sokv: exceeded 128 conflict attempts")
}
func (s *sokvStore) scan(ctx context.Context, start, end []byte, count int) ([][]byte, error) {
	tx, err := s.db.Begin(ctx, true)
	if err != nil {
		return nil, err
	}
	defer tx.Close()
	// sokv currently materializes the entire range. Preserve correct semantics,
	// disclose the cost, and do not pretend this is a native LIMIT cursor.
	rows, err := tx.Scan(start, end)
	if err != nil {
		return nil, err
	}
	out := make([][]byte, 0, min(count, len(rows)))
	for _, row := range rows[:min(count, len(rows))] {
		out = append(out, row.Value)
	}
	return out, nil
}
