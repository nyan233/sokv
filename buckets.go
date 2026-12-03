package sokv

import (
	"encoding/binary"
	"errors"
)

var (
	ErrBucketExists      = errors.New("sokv: bucket already exists")
	ErrBucketNotFound    = errors.New("sokv: bucket not found")
	ErrIncompatibleValue = errors.New("sokv: key has a different value type")
)

// Bucket is a transaction-scoped handle to a named tree. A bucket and an
// ordinary value share the naming rules and namespace of their parent tree.
type Bucket struct {
	tx     *Transaction
	parent *Bucket
	tree   *blinkTree
	name   string
}

// Bucket returns a child visible at the transaction snapshot, including own writes.
// A missing name returns (nil, nil). An ordinary value returns ErrIncompatibleValue.
func (tx *Transaction) Bucket(name []byte) (*Bucket, error) { return tx.findBucket(nil, name) }
func (b *Bucket) Bucket(name []byte) (*Bucket, error)       { return b.tx.findBucket(b, name) }

// CreateBucket creates an empty child tree. Names are nonempty byte strings of
// at most MaxKeySize bytes. An existing child returns ErrBucketExists.
func (tx *Transaction) CreateBucket(name []byte) (*Bucket, error) {
	return tx.createBucket(nil, name, false)
}
func (b *Bucket) CreateBucket(name []byte) (*Bucket, error) { return b.tx.createBucket(b, name, false) }

// CreateBucketIfNotExists returns the existing child or creates an empty one.
func (tx *Transaction) CreateBucketIfNotExists(name []byte) (*Bucket, error) {
	return tx.createBucket(nil, name, true)
}
func (b *Bucket) CreateBucketIfNotExists(name []byte) (*Bucket, error) {
	return b.tx.createBucket(b, name, true)
}

// DeleteBucket removes a child, including all its descendants, in this transaction.
// A missing name returns ErrBucketNotFound.
func (tx *Transaction) DeleteBucket(name []byte) error { return tx.deleteBucket(nil, name) }
func (b *Bucket) DeleteBucket(name []byte) error       { return b.tx.deleteBucket(b, name) }

// BucketNames returns only the names of immediate children, in byte order.
func (tx *Transaction) BucketNames() ([][]byte, error) { return tx.bucketNames(nil) }
func (b *Bucket) BucketNames() ([][]byte, error)       { return b.tx.bucketNames(b) }

func (b *Bucket) Get(key []byte) ([]byte, bool, error) { return b.tx.getValue(b, key, false) }
func (b *Bucket) GetForUpdate(key []byte) ([]byte, bool, error) {
	return b.tx.getValue(b, key, true)
}
func (b *Bucket) Put(key, value []byte) (bool, error) {
	_, found, err := b.tx.writeValue(b, key, value, false)
	return found, err
}
func (b *Bucket) Delete(key []byte) ([]byte, bool, error) { return b.tx.writeValue(b, key, nil, true) }
func (b *Bucket) Scan(start, end []byte) ([]KeyValue, error) {
	return b.tx.scanValues(b, start, end, entryValue)
}

func (tx *Transaction) bucketNames(parent *Bucket) ([][]byte, error) {
	rows, err := tx.scanValues(parent, nil, nil, entryBucket)
	if err != nil {
		return nil, err
	}
	names := make([][]byte, len(rows))
	for i := range rows {
		names[i] = rows[i].Key
	}
	return names, nil
}

func (tx *Transaction) bucketTree(b *Bucket) (*blinkTree, error) {
	if b == nil {
		return tx.db.tree, nil
	}
	for p := b; p != nil; p = p.parent {
		if tx.deletedTrees[p.tree.meta] {
			return nil, ErrBucketNotFound
		}
	}
	return b.tree, nil
}

func (tx *Transaction) findBucket(parent *Bucket, name []byte) (*Bucket, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.check(); err != nil {
		return nil, err
	}
	if err := validKey(name); err != nil {
		return nil, err
	}
	tree, err := tx.bucketTree(parent)
	if err != nil {
		return nil, err
	}
	value, err := tx.readEntry(tree, name, tx.snapshot)
	if err != nil {
		return nil, err
	}
	return tx.childBucket(parent, name, value)
}

func (tx *Transaction) childBucket(parent *Bucket, name []byte, value treeEntry) (*Bucket, error) {
	switch value.kind {
	case entryMissing:
		return nil, nil
	case entryBucket:
		tree, err := tx.db.treeFor(binary.LittleEndian.Uint64(value.data))
		if err != nil {
			return nil, err
		}
		return &Bucket{tx: tx, parent: parent, tree: tree, name: string(name)}, nil
	default:
		return nil, ErrIncompatibleValue
	}
}

func (tx *Transaction) createBucket(parent *Bucket, name []byte, allowExisting bool) (*Bucket, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	tree, value, err := tx.bucketEntryForWrite(parent, name)
	if err != nil {
		return nil, err
	}
	if value.kind == entryBucket && !allowExisting {
		return nil, ErrBucketExists
	}
	if value.kind != entryMissing {
		return tx.childBucket(parent, name, value)
	}
	tx.db.checkpointMu.RLock()
	child, err := tx.db.makeBucketTree()
	tx.db.checkpointMu.RUnlock()
	if err != nil {
		return nil, tx.fail(err)
	}
	write := pendingWrite{value: binary.LittleEndian.AppendUint64(nil, child.meta), kind: entryBucket}
	if _, err := tx.writeEntry(tree, name, write); err != nil {
		return nil, err
	}
	return &Bucket{tx: tx, parent: parent, tree: child, name: string(name)}, nil
}

func (tx *Transaction) deleteBucket(parent *Bucket, name []byte) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	tree, value, err := tx.bucketEntryForWrite(parent, name)
	if err != nil {
		return err
	}
	child, err := tx.childBucket(parent, name, value)
	if err != nil {
		return err
	}
	if child == nil {
		return ErrBucketNotFound
	}
	if err := tx.guardBucket(child, bucketExclusive); err != nil {
		return err
	}
	if _, err := tx.writeEntry(tree, name, pendingWrite{kind: entryBucket, deleted: true}); err != nil {
		return err
	}
	if tx.deletedTrees == nil {
		tx.deletedTrees = make(map[uint64]bool)
	}
	tx.deletedTrees[child.tree.meta] = true
	tx.db.bucketSweep.Store(true)
	return nil
}

func (tx *Transaction) bucketEntryForWrite(parent *Bucket, name []byte) (*blinkTree, treeEntry, error) {
	tree, err := tx.writableTree(parent, name)
	if err != nil {
		return nil, treeEntry{}, err
	}
	if tx.concurrency == Pessimistic {
		if err := tx.lock(recordKey{tree.meta, string(name)}); err != nil {
			return nil, treeEntry{}, err
		}
		if err := tx.check(); err != nil {
			return nil, treeEntry{}, err
		}
		if _, err := tx.validatedHead(tree, name); err != nil {
			return nil, treeEntry{}, tx.fail(err)
		}
	}
	value, err := tx.readEntry(tree, name, tx.snapshot)
	if err != nil {
		return nil, treeEntry{}, tx.fail(err)
	}
	return tree, value, nil
}
