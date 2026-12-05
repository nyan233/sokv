package sokv

import (
	"bytes"
	"testing"
	"time"
)

func TestEvictedPageViewsRemainImmutable(t *testing.T) {
	c := testConfig(artifactDir(t))
	c.BufferPoolPages = 16
	db := openTest(t, c)
	defer func() { must(t, db.Close()) }()
	var ids []uint64
	var views []*diskPage
	for i := range 64 {
		id, err := db.tree.alloc()
		must(t, err)
		payload := bytes.Repeat([]byte{byte(i)}, 7000)
		must(t, db.tree.newPage(&diskPage{kind: pageVersion, id: id, payload: payload}))
		view, err := db.pool.view(id)
		must(t, err)
		ids, views = append(ids, id), append(views, view)
		if i%8 == 7 {
			must(t, db.pool.flush())
		}
	}
	for range 2 {
		for i, id := range ids {
			view, err := db.pool.view(id)
			must(t, err)
			want := bytes.Repeat([]byte{byte(i)}, 7000)
			if view.id != id || !bytes.Equal(view.payload, want) || !bytes.Equal(views[i].payload, want) {
				t.Fatalf("eviction or reload changed page %d or its retained view", id)
			}
			views = append(views, view) // Retain disk-decoded views across later reuse too.
		}
	}
	for i, view := range views {
		if !bytes.Equal(view.payload, bytes.Repeat([]byte{byte(i % len(ids))}, 7000)) {
			t.Fatalf("later refill mutated retained view %d", i)
		}
	}
	if db.Stats().Evictions < 64 {
		t.Fatal("fixture did not exercise repeated eviction")
	}
}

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
