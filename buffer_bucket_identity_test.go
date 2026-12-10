package sokv

import (
	"sync"
	"testing"
)

func TestBucketPoolsDeduplicateColdLoads(t *testing.T) {
	for _, policy := range bufferPolicies {
		t.Run(string(policy), func(t *testing.T) {
			i, err := NewInstance(InstanceConfig{BufferPoolPages: 32, BufferPoolPolicy: policy, IOWorkers: 2})
			must(t, err)
			defer func() { must(t, i.Close()) }()
			db := instanceFile(t, i, instanceConfig(t, "identity"))
			tx := beginTest(t, db, false)
			a, err := tx.CreateBucket([]byte("a"))
			must(t, err)
			b, err := tx.CreateBucket([]byte("b"))
			must(t, err)
			must(t, tx.Commit())
			var first uint64
			for n := range 80 {
				id, err := a.tree.alloc()
				must(t, err)
				if n == 0 {
					first = id
				}
				must(t, a.tree.newPage(&diskPage{kind: pageLeaf, id: id}))
				if n%8 == 7 {
					must(t, db.pool.flush())
				}
			}
			if _, ok := db.pool.resident.Load(first); ok {
				t.Fatal("fixture must evict the target")
			}
			before := db.Stats().CacheMisses
			pools := []*bufferPool{db.pool, a.tree.pool, b.tree.pool}
			start, release := make(chan struct{}), make(chan struct{})
			results := make(chan *frame, 24)
			errs := make(chan error, 24)
			var wg sync.WaitGroup
			for n := range 24 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					p := pools[n%len(pools)]
					f, err := p.pin(first, false)
					results <- f
					errs <- err
					<-release
					if err == nil {
						p.unpin(f)
					}
				}()
			}
			close(start)
			var expected *frame
			for range 24 {
				f := <-results
				err := <-errs
				if err != nil {
					t.Error(err)
					continue
				}
				if expected == nil {
					expected = f
				}
				if f != expected {
					t.Error("concurrent miss produced multiple frames")
				}
			}
			close(release)
			wg.Wait()
			if db.Stats().CacheMisses-before != 1 {
				t.Fatal("cold physical page loaded more than once")
			}
		})
	}
}

func TestBucketVersionReadsUseSharedFilePool(t *testing.T) {
	i := testInstance(t, 32)
	db := instanceFile(t, i, instanceConfig(t, "version-owner"))
	tx := beginTest(t, db, false)
	_, err := tx.CreateBucket([]byte("table"))
	must(t, err)
	must(t, tx.Commit())
	tx = beginTest(t, db, false)
	bucket, err := tx.Bucket([]byte("table"))
	must(t, err)
	for _, key := range []string{"packed", "overflow"} {
		size := 1024
		if key == "overflow" {
			size = 20000
		}
		_, err = bucket.Put([]byte(key), make([]byte, size))
		must(t, err)
	}
	must(t, tx.Commit())
	refs := make([]uint64, 0, 2)
	for _, key := range []string{"packed", "overflow"} {
		head, err := bucket.tree.head([]byte(key))
		must(t, err)
		refs = append(refs, head>>versionSlotBits)
	}
	for _, mode := range []string{"get", "update-read", "scan", "page", "reverse"} {
		t.Run(mode, func(t *testing.T) {
			config := db.config
			must(t, db.Close())
			var reopenErr error
			db, reopenErr = i.Open(config)
			must(t, reopenErr)
			for _, id := range refs {
				if _, ok := db.pool.resident.Load(id); ok {
					t.Fatal("fixture did not evict version")
				}
			}
			read := beginTest(t, db, mode != "update-read")
			defer read.Close()
			b, err := read.Bucket([]byte("table"))
			must(t, err)
			switch mode {
			case "get", "update-read":
				for _, key := range []string{"packed", "overflow"} {
					if mode == "get" {
						_, _, err = b.Get([]byte(key))
					} else {
						_, _, err = b.GetForUpdate([]byte(key))
					}
					must(t, err)
				}
			case "scan":
				_, err = b.Scan(nil, nil)
				must(t, err)
			case "page":
				_, _, err = b.ScanPage(nil, nil, 10)
				must(t, err)
			case "reverse":
				_, _, err = b.ScanPageReverse(nil, nil, 10)
				must(t, err)
			}
			for _, id := range refs {
				value, ok := db.pool.resident.Load(id)
				if !ok || value.(*frame).owner != db.pool {
					t.Fatal("version read did not use the shared file pool")
				}
			}
		})
	}
}
