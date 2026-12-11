package sokv

import (
	"context"
	"errors"
	"testing"
)

func TestWALActiveWritersFollowSharedWrites(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	defer func() { must(t, db.Close()) }()
	check := func(want int64) {
		t.Helper()
		if got := db.wal.writers.Load(); got != want {
			t.Fatalf("materialized writers=%d, want %d", got, want)
		}
	}
	a, b := beginTest(t, db, false), beginTest(t, db, false)
	defer a.Close()
	defer b.Close()
	check(0)
	_, _, err := a.GetForUpdate([]byte("a"))
	must(t, err)
	check(0)
	putTest(t, a, []byte("a"), []byte("one"))
	putTest(t, a, []byte("a"), []byte("two"))
	check(1)
	putTest(t, b, []byte("b"), []byte("three"))
	check(2)
	conflict := beginTest(t, db, false)
	_, _, err = conflict.GetForUpdate([]byte("a"))
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("expected conflict, got %v", err)
	}
	must(t, conflict.Close())
	check(2)
	must(t, a.Commit())
	check(1)
	must(t, b.Rollback())
	check(0)
	optimistic, err := db.BeginWithOptions(context.Background(), TransactionOptions{Concurrency: Optimistic})
	must(t, err)
	defer optimistic.Close()
	putTest(t, optimistic, []byte("private"), []byte("value"))
	check(0)
	optimistic.commitHook = func(phase string) {
		if phase == "applied" {
			check(1)
		}
	}
	must(t, optimistic.Commit())
	check(0)
}
