package sokv

// Transaction and maintenance epochs protect encoded version/overflow references.
// A detached slot or page can be reused only after every reader <= E has finished.
type retiredPage struct{ id, epoch uint64 }
type retiredState struct{ id, epoch uint64 }

func (db *DB) enterRead() (uint64, uint64) {
	db.stateMu.Lock()
	defer db.stateMu.Unlock()
	db.readEpoch++
	id := db.readEpoch
	if db.readers == nil {
		db.readers = make(map[uint64]uint64)
	}
	db.readers[id] = db.clock
	return id, db.clock
}
func (db *DB) leaveRead(id uint64) { db.stateMu.Lock(); delete(db.readers, id); db.stateMu.Unlock() }
func (db *DB) horizon() uint64 {
	db.stateMu.Lock()
	defer db.stateMu.Unlock()
	h := db.clock
	for _, snapshot := range db.readers {
		h = min(h, snapshot)
	}
	return h
}
func (db *DB) retire(pages []uint64) {
	db.stateMu.Lock()
	defer db.stateMu.Unlock()
	for _, id := range pages {
		db.retired = append(db.retired, retiredPage{id, db.readEpoch})
	}
}
