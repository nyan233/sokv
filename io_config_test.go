package sokv

import "testing"

func TestIOWorkerConfiguration(t *testing.T) {
	c := testConfig(artifactDir(t))
	c.QueueDepth = 0
	db := openTest(t, c)
	if db.config.IOWorkers != 4 || db.config.QueueDepth != 256 {
		t.Fatalf("defaults: workers=%d depth=%d", db.config.IOWorkers, db.config.QueueDepth)
	}
	tx := beginTest(t, db, false)
	putTest(t, tx, []byte("key"), []byte("value"))
	must(t, tx.Commit())
	must(t, db.Close())
	c.IOWorkers = 2
	c.QueueDepth = 128
	db = openTest(t, c)
	if db.config.IOWorkers != 2 || db.config.QueueDepth != 128 {
		t.Fatal("explicit I/O configuration ignored")
	}
	tx = beginTest(t, db, true)
	getTest(t, tx, []byte("key"), []byte("value"))
	must(t, tx.Close())
	must(t, db.Close())
}
