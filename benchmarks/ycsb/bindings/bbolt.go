package bindings

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"time"

	"github.com/magiconair/properties"
	bolt "go.etcd.io/bbolt"
)

type boltStore struct{ db *bolt.DB }

var bucket = []byte("rows")

func openBolt(p *properties.Properties) (store, error) {
	dir := p.GetString("dir", "")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	db, err := bolt.Open(filepath.Join(dir, "ycsb.db"), 0600, &bolt.Options{Timeout: time.Second, NoSync: false})
	if err != nil {
		return nil, err
	}
	if err = db.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucketIfNotExists(bucket); return err }); err != nil {
		db.Close()
		return nil, err
	}
	return &boltStore{db}, nil
}
func (s *boltStore) close() error { return s.db.Close() }
func (s *boltStore) get(ctx context.Context, key []byte) (out []byte, err error) {
	if err = ctx.Err(); err != nil {
		return
	}
	err = s.db.View(func(tx *bolt.Tx) error {
		v := tx.Bucket(bucket).Get(key)
		if v == nil {
			return ErrNotFound
		}
		out = bytes.Clone(v)
		return nil
	})
	return
}
func (s *boltStore) mutate(ctx context.Context, key []byte, change func([]byte) ([]byte, error)) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		b := tx.Bucket(bucket)
		v, err := change(b.Get(key))
		if err != nil {
			return err
		}
		if v == nil {
			return b.Delete(key)
		}
		return b.Put(key, v)
	})
}
func (s *boltStore) scan(ctx context.Context, start, end []byte, count int) (out [][]byte, err error) {
	err = s.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(bucket).Cursor()
		for k, v := c.Seek(start); k != nil && (end == nil || bytes.Compare(k, end) < 0) && len(out) < count; k, v = c.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			out = append(out, bytes.Clone(v))
		}
		return nil
	})
	return
}
