package sokv

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
)

func TestBucketsShareInstanceBufferPool(t *testing.T) {
	i := testInstance(t, 128)
	db := instanceFile(t, i, instanceConfig(t, "bucket-pools"))
	tx := beginTest(t, db, false)
	a, err := tx.CreateBucket([]byte("a"))
	must(t, err)
	b, err := tx.CreateBucket([]byte("b"))
	must(t, err)
	must(t, tx.Commit())
	if a.tree.pool != b.tree.pool || a.tree.pool != db.pool || a.tree.pool.bufferPoolManager != i.bufferPoolManager {
		t.Fatal("bucket does not share the file/instance buffer pool")
	}
	if a.tree.pool.policy != BufferS3FIFO {
		t.Fatal("KV must default to S3-FIFO")
	}
	must(t, db.pool.flush())
	// Maintenance/recovery access through the default pool must pin the exact
	// same frame and page latch as bucket access, even on concurrent misses.
	must(t, db.pool.flush())
	id := b.tree.root.Load()
	f, err := b.tree.pool.pin(id, false)
	must(t, err)
	g, err := db.pool.pin(id, false)
	must(t, err)
	if f != g {
		t.Fatal("duplicate physical page frame")
	}
	db.pool.unpin(g)
	b.tree.pool.unpin(f)
}

func TestBucketPoolPoliciesBudgetAndReopen(t *testing.T) {
	for _, policy := range bufferPolicies {
		t.Run(string(policy), func(t *testing.T) {
			i, err := NewInstance(InstanceConfig{BufferPoolPages: 64, BufferPoolPolicy: policy, IOWorkers: 2})
			must(t, err)
			defer func() { must(t, i.Close()) }()
			c := instanceConfig(t, "many-tables")
			c.BufferPoolPages = 32
			db := instanceFile(t, i, c)
			tx := beginTest(t, db, false)
			for table := range 8 {
				_, err := tx.CreateBucket([]byte(fmt.Sprint(table)))
				must(t, err)
			}
			must(t, tx.Commit())
			var wg sync.WaitGroup
			for table := range 8 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for batch := range 8 {
						tx, err := db.Begin(context.Background(), false)
						if err != nil {
							t.Error(err)
							return
						}
						b, err := tx.Bucket([]byte(fmt.Sprint(table)))
						if err == nil {
							for row := range 8 {
								_, err = b.Put([]byte(fmt.Sprint(batch*8+row)), bytes.Repeat([]byte{byte(table)}, 512))
								if err != nil {
									break
								}
							}
						}
						if err == nil {
							err = tx.Commit()
						}
						_ = tx.Close()
						if err != nil {
							t.Error(err)
							return
						}
						if db.Stats().CachedPages > 32 || i.Stats().CachedPages > 64 {
							t.Error("hard budget exceeded")
							return
						}
					}
				}()
			}
			wg.Wait()
			must(t, db.Close())
			if i.Stats().CachedPages != 0 {
				t.Fatal("closed file retained bucket frames")
			}
			db, err = i.Open(c)
			must(t, err)
			read := beginTest(t, db, true)
			for table := range 8 {
				b, err := read.Bucket([]byte(fmt.Sprint(table)))
				must(t, err)
				rows, err := b.Scan(nil, nil)
				must(t, err)
				if len(rows) != 64 {
					t.Fatalf("table %d: %d rows", table, len(rows))
				}
				for _, r := range rows {
					if !bytes.Equal(r.Value, bytes.Repeat([]byte{byte(table)}, 512)) {
						t.Fatal("reopen value mismatch")
					}
				}
			}
			must(t, read.Close())
		})
	}
}
