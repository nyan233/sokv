package sokv

import (
	"bytes"
	"encoding/binary"
)

// treeFor loads the current root from the metadata page. One tree object per
// page keeps its root publication and structural latch shared by all handles.
func (db *DB) treeFor(id uint64) (*blinkTree, error) {
	if id == 0 {
		return db.tree, nil
	}
	if id >= db.tree.next.Load() {
		return nil, ErrCorrupt
	}
	db.treesMu.Lock()
	defer db.treesMu.Unlock()
	if t := db.trees[id]; t != nil {
		return t, nil
	}
	p, err := db.tree.loadPage(id)
	if err != nil {
		return nil, err
	}
	root, err := treeRoot(p, db.tree.next.Load())
	if err != nil {
		return nil, err
	}
	t := &blinkTree{treeStorage: db.tree.treeStorage, meta: id, compare: bytes.Compare}
	t.root.Store(root)
	db.storeTreeLocked(t)
	return t, nil
}

func treeRoot(p *diskPage, next uint64) (uint64, error) {
	if p.kind != pageMeta || len(p.payload) != 8 || p.level != 0 || p.right != 0 || len(p.keys) != 0 || len(p.high) != 0 {
		return 0, ErrCorrupt
	}
	root := binary.LittleEndian.Uint64(p.payload)
	if root == 0 || root == p.id || root >= next {
		return 0, ErrCorrupt
	}
	return root, nil
}

func (db *DB) storeTreeLocked(t *blinkTree) {
	if db.trees == nil {
		db.trees = make(map[uint64]*blinkTree)
	}
	db.trees[t.meta] = t
}

// makeBucketTree writes an empty leaf and metadata as redo-only actions. The
// transactional catalog entry is published separately by the parent tree.
// The caller holds the operation checkpoint barrier.
func (db *DB) makeBucketTree() (*blinkTree, error) {
	// An interrupted or rolled-back create may leave structural pages behind.
	db.bucketSweep.Store(true)
	meta, err := db.tree.alloc()
	if err != nil {
		return nil, err
	}
	id, err := db.tree.alloc()
	if err != nil {
		return nil, err
	}
	t := &blinkTree{treeStorage: db.tree.treeStorage, meta: meta, compare: bytes.Compare}
	if err := t.newPage(&diskPage{kind: pageLeaf, id: id}); err != nil {
		return nil, err
	}
	if err := t.setRoot(id); err != nil {
		return nil, err
	}
	db.treesMu.Lock()
	db.storeTreeLocked(t)
	db.treesMu.Unlock()
	return t, nil
}
