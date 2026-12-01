package sokv

import (
	"testing"
	"time"
)

func TestResidentReadersBypassBufferMetadataLock(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	writer := beginTest(t, db, false)
	putTest(t, writer, []byte("key"), []byte("value"))
	must(t, writer.Commit())
	reader := beginTest(t, db, true)
	db.pool.mu.Lock()
	done := make(chan error, 1)
	go func() {
		_, _, err := reader.Get([]byte("key"))
		done <- err
	}()
	select {
	case err := <-done:
		db.pool.mu.Unlock()
		must(t, err)
	case <-time.After(time.Second):
		db.pool.mu.Unlock()
		t.Fatal("resident reader waited for buffer metadata lock")
	}
	must(t, reader.Close())
	must(t, db.Close())
}

func TestCleanVictimDoesNotWaitForDirtyFlush(t *testing.T) {
	c := testConfig(artifactDir(t))
	c.BufferPoolPages = 16
	db := openTest(t, c)
	must(t, db.pool.flush())
	// Hold the actual flushing gate: dirty-page writeback cannot complete.
	// Existing clean pages must still be eligible victims for a foreground miss.
	db.pool.flushMu.Lock()
	locked := true
	defer func() {
		if locked {
			db.pool.flushMu.Unlock()
		}
	}()
	addPage := func() error {
		id, err := db.tree.alloc()
		if err != nil {
			return err
		}
		f, err := db.pool.pin(id, true)
		if err != nil {
			return err
		}
		f.mu.Lock()
		_, err = db.pool.logPage(f, &diskPage{kind: pageVersion, id: id, payload: make([]byte, 32)}, logRecord{Kind: logSystem})
		f.mu.Unlock()
		db.pool.unpin(f)
		return err
	}
	for db.Stats().CachedPages < c.BufferPoolPages {
		must(t, addPage())
	}
	done := make(chan error, 1)
	go func() { done <- addPage() }()
	select {
	case err := <-done:
		must(t, err)
	case <-time.After(time.Second):
		t.Fatal("foreground miss waited for dirty flush despite clean victims")
	}
	if db.Stats().Evictions == 0 {
		t.Fatal("fixture did not require eviction")
	}
	db.pool.flushMu.Unlock()
	locked = false
	must(t, db.Close())
}
