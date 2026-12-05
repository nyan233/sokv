package sokv

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestBucketProtectionIncludesDescendants(t *testing.T) {
	for _, mode := range []ConcurrencyMode{Pessimistic, Optimistic} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			db := openTest(t, testConfig(artifactDir(t)))
			t.Cleanup(func() { must(t, db.Close()) })
			seed := beginTest(t, db, false)
			t.Cleanup(func() { _ = seed.Close() })
			parent, err := seed.CreateBucket([]byte("parent"))
			must(t, err)
			_, err = parent.CreateBucket([]byte("child"))
			must(t, err)
			must(t, seed.Commit())
			begin := func() *Transaction {
				tx, err := db.BeginWithOptions(context.Background(), TransactionOptions{Concurrency: mode})
				must(t, err)
				t.Cleanup(func() { _ = tx.Close() })
				return tx
			}
			writer, stale := begin(), begin()
			child := requireBucket(t, requireBucket(t, writer, "parent"), "child")
			_, err = child.Put([]byte("k"), []byte("v"))
			must(t, err)
			blocked := begin()
			if err := requireBucket(t, blocked, "parent").ProtectExclusive(); !errors.Is(err, ErrConflict) {
				t.Fatalf("parent bypassed descendant writer: %v", err)
			}
			must(t, blocked.Close())
			must(t, writer.Commit())
			if err := requireBucket(t, stale, "parent").ProtectExclusive(); !errors.Is(err, ErrConflict) {
				t.Fatalf("parent missed descendant commit: %v", err)
			}
			must(t, stale.Close())
			old := begin()
			ddl := begin()
			must(t, requireBucket(t, ddl, "parent").ProtectExclusive())
			putTest(t, ddl, []byte("schema"), []byte("new"))
			blocked = begin()
			if err := requireBucket(t, requireBucket(t, blocked, "parent"), "child").Protect(); !errors.Is(err, ErrConflict) {
				t.Fatalf("descendant bypassed exclusive ancestor: %v", err)
			}
			must(t, blocked.Close())
			must(t, ddl.Commit())
			if err := requireBucket(t, requireBucket(t, old, "parent"), "child").Protect(); !errors.Is(err, ErrConflict) {
				t.Fatalf("descendant used stale exclusive epoch: %v", err)
			}
			must(t, old.Close())
			read := beginTest(t, db, true)
			t.Cleanup(func() { _ = read.Close() })
			expectBucketValue(t, requireBucket(t, requireBucket(t, read, "parent"), "child"), "k", "v")
			if err := requireBucket(t, read, "parent").Protect(); !errors.Is(err, ErrReadOnly) {
				t.Fatalf("read-only guard: %v", err)
			}
			must(t, read.Close())
		})
	}
}
