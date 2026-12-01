package bindings

import (
	"bytes"
	"context"
	"errors"
	"hash/fnv"
	"sync"

	"github.com/cockroachdb/pebble/v2"
	"github.com/magiconair/properties"
)

type pebbleStore struct {
	db    *pebble.DB
	locks [4096]sync.Mutex
}

func openPebble(p *properties.Properties) (store, error) {
	cache := pebble.NewCache(int64(p.GetInt("cache_mib", 32)) * 1024 * 1024)
	defer cache.Unref()
	db, err := pebble.Open(p.GetString("dir", ""), &pebble.Options{Cache: cache})
	if err != nil {
		return nil, err
	}
	return &pebbleStore{db: db}, nil
}
func (s *pebbleStore) close() error { return s.db.Close() }
func (s *pebbleStore) get(ctx context.Context, key []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	v, c, err := s.db.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	out := bytes.Clone(v)
	return out, c.Close()
}
func (s *pebbleStore) mutate(ctx context.Context, key []byte, change func([]byte) ([]byte, error)) error {
	// Pebble has no user transactions. Serialize same-stripe mutations to make
	// field merging atomic; reads still use Pebble's normal concurrent Get.
	h := fnv.New64a()
	h.Write(key)
	lock := &s.locks[h.Sum64()%uint64(len(s.locks))]
	lock.Lock()
	defer lock.Unlock()
	old, err := s.get(ctx, key)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	v, err := change(old)
	if err != nil {
		return err
	}
	if v == nil {
		return s.db.Delete(key, pebble.Sync)
	}
	return s.db.Set(key, v, pebble.Sync)
}
func (s *pebbleStore) scan(ctx context.Context, start, end []byte, count int) (out [][]byte, err error) {
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	for valid := it.First(); valid && len(out) < count; valid = it.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		out = append(out, bytes.Clone(it.Value()))
	}
	return out, it.Error()
}
