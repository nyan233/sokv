package bindings

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"sync/atomic"

	"github.com/dgraph-io/badger/v4"
	"github.com/magiconair/properties"
)

type badgerStore struct {
	db      *badger.DB
	retries *atomic.Uint64
}

func openBadger(p *properties.Properties, retries *atomic.Uint64) (store, error) {
	opts := badger.DefaultOptions(p.GetString("dir", "")).WithSyncWrites(true).WithBlockCacheSize(int64(p.GetInt("cache_mib", 32)) * 1024 * 1024).WithLogger(nil)
	db, err := badger.Open(opts)
	if err != nil {
		return nil, err
	}
	return &badgerStore{db, retries}, nil
}
func (s *badgerStore) close() error { return s.db.Close() }
func (s *badgerStore) get(ctx context.Context, key []byte) (out []byte, err error) {
	if err = ctx.Err(); err != nil {
		return
	}
	err = s.db.View(func(tx *badger.Txn) error {
		item, err := tx.Get(key)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		out, err = item.ValueCopy(nil)
		return err
	})
	return
}
func (s *badgerStore) mutate(ctx context.Context, key []byte, change func([]byte) ([]byte, error)) error {
	for attempt := 0; attempt < 128; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := s.db.Update(func(tx *badger.Txn) error {
			var old []byte
			item, err := tx.Get(key)
			if err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
				return err
			}
			if err == nil {
				old, err = item.ValueCopy(nil)
				if err != nil {
					return err
				}
			}
			v, err := change(old)
			if err != nil {
				return err
			}
			if v == nil {
				return tx.Delete(key)
			}
			return tx.Set(key, v)
		})
		if !errors.Is(err, badger.ErrConflict) {
			return err
		}
		s.retries.Add(1)
		runtime.Gosched()
	}
	return errors.New("badger: exceeded 128 conflict attempts")
}
func (s *badgerStore) scan(ctx context.Context, start, end []byte, count int) (out [][]byte, err error) {
	err = s.db.View(func(tx *badger.Txn) error {
		it := tx.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Seek(start); it.Valid() && len(out) < count; it.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			item := it.Item()
			if end != nil && bytes.Compare(item.Key(), end) >= 0 {
				break
			}
			v, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			out = append(out, v)
		}
		return nil
	})
	return
}
