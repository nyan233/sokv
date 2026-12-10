package sokv

import (
	"context"
	"errors"
	"sync"
)

// BTreeDisk provides callback transactions over the B-link/MVCC engine.
// Keys and values are byte slices; keys are ordered lexicographically.
type BTreeDisk struct {
	mu       sync.Mutex
	instance *Instance
	config   Config
	db       *DB
}

func NewBTreeDisk(c Config) *BTreeDisk {
	return NewBTreeDiskWithInstance(DefaultInstance(), c)
}

// NewBTreeDiskWithInstance uses the supplied instance's shared resources.
// The caller retains ownership of the instance; closing the tree closes its file DB.
func NewBTreeDiskWithInstance(instance *Instance, c Config) *BTreeDisk {
	return &BTreeDisk{instance: instance, config: c}
}
func (b *BTreeDisk) Init() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.db != nil {
		return errors.New("already initialized")
	}
	db, e := b.instance.Open(b.config)
	if e == nil {
		b.db = db
	}
	return e
}
func (b *BTreeDisk) engine() (*DB, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.db == nil {
		return nil, ErrClosed
	}
	return b.db, nil
}
func (b *BTreeDisk) Close() error {
	db, e := b.engine()
	if e != nil {
		return e
	}
	return db.Close()
}

// Vacuum reclaims version history, reusable pages, and the obsolete WAL prefix.
func (b *BTreeDisk) Vacuum() (VacuumStats, error) {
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
type Tx struct {
	raw *Transaction
}

func (b *BTreeDisk) CreateTx(opt *TxOption) (*Tx, error) {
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
	return &Tx{raw: tx}, nil
}
func (b *BTreeDisk) BeginTx(fn func(*Tx) error, opt *TxOption) (err error) {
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
func (b *BTreeDisk) BeginWriteTx(fn func(*Tx) error) error {
	return b.BeginTx(fn, &TxOption{IsWriteTx: true})
}
func (b *BTreeDisk) BeginOnlyReadTx(fn func(*Tx) error) error {
	return b.BeginTx(fn, &TxOption{})
}
func (tx *Tx) Get(key []byte) ([]byte, bool, error) {
	return tx.raw.Get(key)
}

// GetForUpdate protects this key according to the transaction's mode.
func (tx *Tx) GetForUpdate(key []byte) ([]byte, bool, error) {
	return tx.raw.GetForUpdate(key)
}
func (tx *Tx) Put(key, value []byte) (bool, error) {
	return tx.raw.Put(key, value)
}
func (tx *Tx) Del(key []byte) ([]byte, bool, error) {
	return tx.raw.Delete(key)
}
func (tx *Tx) Range(start []byte, fn func([]byte, []byte) bool) error {
	rows, e := tx.raw.Scan(start, nil)
	if e != nil {
		return e
	}
	for _, row := range rows {
		if !fn(row.Key, row.Value) {
			break
		}
	}
	return nil
}
func (tx *Tx) MinKey() ([]byte, error) {
	rows, e := tx.raw.Scan(nil, nil)
	if e != nil {
		return nil, e
	}
	if len(rows) == 0 {
		return nil, ErrorKeyNotFound
	}
	return rows[0].Key, nil
}
func (tx *Tx) MaxKey() ([]byte, error) {
	rows, e := tx.raw.Scan(nil, nil)
	if e != nil {
		return nil, e
	}
	if len(rows) == 0 {
		return nil, ErrorKeyNotFound
	}
	return rows[len(rows)-1].Key, nil
}
func (tx *Tx) Commit() error   { return tx.raw.Commit() }
func (tx *Tx) Rollback() error { return tx.raw.Rollback() }
func (tx *Tx) Close() error    { return tx.raw.Close() }
