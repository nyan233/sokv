package sokv

import (
	"runtime"
	"testing"
)

func TestIOWorkerConfiguration(t *testing.T) {
	defaults, err := NewInstance(InstanceConfig{})
	must(t, err)
	if s := defaults.Stats(); s.IOWorkers != runtime.NumCPU() || s.QueueDepth != 256 || defaults.ioEngine != nil {
		t.Fatalf("default resources: %+v, initialized engine=%t", s, defaults.ioEngine != nil)
	}
	must(t, defaults.Close())
	for _, config := range []InstanceConfig{{IOWorkers: -1}, {QueueDepth: 1025}} {
		if _, err := NewInstance(config); err == nil {
			t.Fatalf("accepted invalid I/O configuration %+v", config)
		}
	}
	instance, err := NewInstance(InstanceConfig{IOWorkers: 2, QueueDepth: 128})
	must(t, err)
	t.Cleanup(func() { must(t, instance.Close()) })
	if s := instance.Stats(); s.IOWorkers != 2 || s.QueueDepth != 128 {
		t.Fatalf("explicit resources: %+v", s)
	}
	c := testConfig(artifactDir(t))
	db, err := instance.Open(c)
	must(t, err)
	engine := instance.ioEngine
	if engine == nil {
		t.Fatal("opening the first database did not initialize I/O")
	}
	c2 := c
	c2.Name = "other"
	other, err := instance.Open(c2)
	must(t, err)
	if instance.ioEngine != engine {
		t.Fatal("opening a second database recreated the shared I/O engine")
	}
	tx := beginTest(t, db, false)
	putTest(t, tx, []byte("key"), []byte("value"))
	must(t, tx.Commit())
	must(t, db.Close())
	tx = beginTest(t, other, false)
	putTest(t, tx, []byte("key"), []byte("other value"))
	must(t, tx.Commit())
	db, err = instance.Open(c)
	must(t, err)
	tx = beginTest(t, db, true)
	getTest(t, tx, []byte("key"), []byte("value"))
	must(t, tx.Close())
	must(t, instance.Close())
}
