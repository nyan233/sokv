package sokv

import (
	"context"
	"errors"
	"sync"
)

// BTreeDisk is the typed facade over the concurrent B-link/MVCC engine.
// Keys are ordered by their encoded bytes; the codec must preserve the desired order.
type BTreeDisk[K, V any] struct {
	mu       sync.Mutex
	instance *Instance
	config   Config
	key      Codec[K]
	value    Codec[V]
	db       *DB
}

func NewBTreeDisk[K, V any](c Config, k Codec[K], v Codec[V]) *BTreeDisk[K, V] {
	return NewBTreeDiskWithInstance(DefaultInstance(), c, k, v)
}

// NewBTreeDiskWithInstance uses the supplied instance's shared resources.
// The caller retains ownership of the instance; closing the tree closes its file DB.
func NewBTreeDiskWithInstance[K, V any](instance *Instance, c Config, k Codec[K], v Codec[V]) *BTreeDisk[K, V] {
	return &BTreeDisk[K, V]{instance: instance, config: c, key: k, value: v}
}
func (b *BTreeDisk[K, V]) Init() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.db != nil {
		return errors.New("already initialized")
	}
	if b.key == nil || b.value == nil {
		return errors.New("nil codec")
	}
	db, e := b.instance.Open(b.config)
	if e == nil {
		b.db = db
	}
	return e
}
func (b *BTreeDisk[K, V]) engine() (*DB, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.db == nil {
		return nil, ErrClosed
	}
	return b.db, nil
}
func (b *BTreeDisk[K, V]) Close() error {
	db, e := b.engine()
	if e != nil {
		return e
	}
	return db.Close()
}

// Vacuum reclaims version history, reusable pages, and the obsolete WAL prefix.
func (b *BTreeDisk[K, V]) Vacuum() (VacuumStats, error) {
	db, err := b.engine()
	if err != nil {
		return VacuumStats{}, err
	}
	return db.Vacuum()
}

type TxOption struct {
	IsWriteTx   bool
	Context     context.Context
	Concurrency ConcurrencyMode
}
type Tx[K, V any] struct {
	raw   *Transaction
	key   Codec[K]
	value Codec[V]
}

func (b *BTreeDisk[K, V]) CreateTx(opt *TxOption) (*Tx[K, V], error) {
	if opt == nil {
		opt = &TxOption{}
	}
	db, e := b.engine()
	if e != nil {
		return nil, e
	}
	tx, e := db.BeginWithOptions(opt.Context, TransactionOptions{ReadOnly: !opt.IsWriteTx, Concurrency: opt.Concurrency})
	if e != nil {
		return nil, e
	}
	return &Tx[K, V]{tx, b.key, b.value}, nil
}
func (b *BTreeDisk[K, V]) BeginTx(fn func(*Tx[K, V]) error, opt *TxOption) (err error) {
	tx, e := b.CreateTx(opt)
	if e != nil {
		return e
	}
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Close()
			panic(p)
		}
		if err != nil {
			err = errors.Join(err, tx.Close())
		}
	}()
	if err = fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}
func (b *BTreeDisk[K, V]) BeginWriteTx(fn func(*Tx[K, V]) error) error {
	return b.BeginTx(fn, &TxOption{IsWriteTx: true})
}
func (b *BTreeDisk[K, V]) BeginOnlyReadTx(fn func(*Tx[K, V]) error) error {
	return b.BeginTx(fn, &TxOption{})
}
func (tx *Tx[K, V]) Get(key K) (value V, found bool, err error) {
	k, e := tx.key.Marshal(&key)
	if e != nil {
		return value, false, e
	}
	v, ok, e := tx.raw.Get(k)
	if e != nil || !ok {
		return value, ok, e
	}
	e = tx.value.Unmarshal(v, &value)
	return value, true, e
}

// GetForUpdate protects this encoded key according to the transaction's mode.
func (tx *Tx[K, V]) GetForUpdate(key K) (value V, found bool, err error) {
	k, e := tx.key.Marshal(&key)
	if e != nil {
		return value, false, e
	}
	v, ok, e := tx.raw.GetForUpdate(k)
	if e != nil || !ok {
		return value, ok, e
	}
	e = tx.value.Unmarshal(v, &value)
	return value, true, e
}
func (tx *Tx[K, V]) Put(key K, value V) (bool, error) {
	k, e := tx.key.Marshal(&key)
	if e != nil {
		return false, e
	}
	v, e := tx.value.Marshal(&value)
	if e != nil {
		return false, e
	}
	return tx.raw.Put(k, v)
}
func (tx *Tx[K, V]) Del(key K) (value V, found bool, err error) {
	k, e := tx.key.Marshal(&key)
	if e != nil {
		return value, false, e
	}
	v, ok, e := tx.raw.Delete(k)
	if e != nil || !ok {
		return value, ok, e
	}
	e = tx.value.Unmarshal(v, &value)
	return value, true, e
}
func (tx *Tx[K, V]) Range(start K, fn func(K, V) bool) error {
	k, e := tx.key.Marshal(&start)
	if e != nil {
		return e
	}
	rows, e := tx.raw.Scan(k, nil)
	if e != nil {
		return e
	}
	for _, row := range rows {
		var key K
		var value V
		if e = tx.key.Unmarshal(row.Key, &key); e != nil {
			return e
		}
		if e = tx.value.Unmarshal(row.Value, &value); e != nil {
			return e
		}
		if !fn(key, value) {
			break
		}
	}
	return nil
}
func (tx *Tx[K, V]) MinKey() (key K, err error) {
	rows, e := tx.raw.Scan(nil, nil)
	if e != nil {
		return key, e
	}
	if len(rows) == 0 {
		return key, ErrorKeyNotFound
	}
	err = tx.key.Unmarshal(rows[0].Key, &key)
	return key, err
}
func (tx *Tx[K, V]) MaxKey() (key K, err error) {
	rows, e := tx.raw.Scan(nil, nil)
	if e != nil {
		return key, e
	}
	if len(rows) == 0 {
		return key, ErrorKeyNotFound
	}
	err = tx.key.Unmarshal(rows[len(rows)-1].Key, &key)
	return key, err
}
func (tx *Tx[K, V]) Commit() error   { return tx.raw.Commit() }
func (tx *Tx[K, V]) Rollback() error { return tx.raw.Rollback() }
func (tx *Tx[K, V]) Close() error    { return tx.raw.Close() }
