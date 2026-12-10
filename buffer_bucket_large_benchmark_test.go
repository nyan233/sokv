//go:build research

package sokv

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const largeBucketCount = 1000
const largeSeedRows = 1536
const largeValueBytes = 1024

func largeName(table int) []byte { return []byte(fmt.Sprintf("table_%04d", table)) }
func largeKey(row uint64) []byte { return binary.BigEndian.AppendUint64(nil, row) }
func largeValue(table int, row uint64, mark byte) []byte {
	value := bytes.Repeat([]byte{byte(table)}, largeValueBytes)
	value[0] = mark
	binary.LittleEndian.PutUint64(value[1:], row)
	binary.LittleEndian.PutUint64(value[9:], uint64(table))
	return value
}
func largeConfig(dir string, pages int) Config {
	c := testConfig(dir)
	c.BufferPoolPages = pages
	c.MaxWALBytes = 1 << 60
	return c
}

func TestPrepareLargeBucketSeed(t *testing.T) {
	dir := os.Getenv("SOKV_LARGE_SEED")
	if dir == "" {
		return
	}
	const pages = 131072
	i, err := NewInstance(InstanceConfig{BufferPoolPages: pages, BufferPoolPolicy: BufferS3FIFO, IOWorkers: 4, QueueDepth: 256})
	must(t, err)
	db, err := i.Open(largeConfig(dir, pages))
	must(t, err)
	start := time.Now()
	tx := beginTest(t, db, false)
	for table := range largeBucketCount {
		_, err := tx.CreateBucket(largeName(table))
		must(t, err)
	}
	must(t, tx.Commit())
	var wg sync.WaitGroup
	var completed atomic.Int64
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for table := w; table < largeBucketCount; table += 8 {
				for batch := range largeSeedRows / 256 {
					tx, err := db.Begin(context.Background(), false)
					if err != nil {
						t.Error(err)
						return
					}
					bucket, err := tx.Bucket(largeName(table))
					if err == nil {
						for n := range 256 {
							row := uint64(batch*256 + n)
							_, err = bucket.Put(largeKey(row), largeValue(table, row, 0))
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
				}
				if n := completed.Add(1); n%100 == 0 {
					t.Logf("seed tables=%d/%d elapsed=%s", n, largeBucketCount, time.Since(start))
				}
			}
		}()
	}
	wg.Wait()
	if t.Failed() {
		_ = i.Close()
		return
	}
	must(t, db.pool.flush())
	size, err := db.pool.file.Size()
	must(t, err)
	t.Logf("seed rows=%d data_bytes=%d cached_pages=%d elapsed=%s", largeBucketCount*largeSeedRows, size, i.Stats().CachedPages, time.Since(start))
	must(t, i.Close())
}

type largeMetrics struct {
	Policy                                                    string `json:"policy"`
	Pages, Buckets, Workers, Transactions, RowsPerTransaction int
	SeedRows, Writes                                          int
	OpenSeconds, WarmSeconds, WriteSeconds, RowsPerSecond     float64
	TransactionP50Millis, TransactionP99Millis                float64
	Before, After                                             Stats
	DataBytes                                                 int64
	PeakCachedPages                                           int64
	PeakHeapAlloc, PeakHeapSys                                uint64
}

func largeOperation(w, serial, n, workers int) (table int, row uint64, mark byte) {
	table = (w + serial*workers) % largeBucketCount
	if n%2 == 0 {
		row = uint64((w/8)*384 + (serial*64+n)%384)
		mark = 1
	} else {
		row = largeSeedRows + uint64(w)*1000000000 + uint64(serial*64+n)
		mark = 2
	}
	return
}

func TestLargeBucketWorkload(t *testing.T) {
	dir := os.Getenv("SOKV_LARGE_DIR")
	if dir == "" {
		return
	}
	pages, err := strconv.Atoi(os.Getenv("SOKV_LARGE_PAGES"))
	must(t, err)
	policy := BufferPoolPolicy(os.Getenv("SOKV_BUFFER_POLICY"))
	i, err := NewInstance(InstanceConfig{BufferPoolPages: pages, BufferPoolPolicy: policy, IOWorkers: 4, QueueDepth: 256})
	must(t, err)
	start := time.Now()
	db, err := i.Open(largeConfig(dir, pages))
	must(t, err)
	result := largeMetrics{Policy: string(policy), Pages: pages, Buckets: largeBucketCount, Workers: 32, Transactions: 8192, RowsPerTransaction: 64, SeedRows: largeBucketCount * largeSeedRows, OpenSeconds: time.Since(start).Seconds()}
	if result.Pages < 131072 {
		t.Fatal("large fixture requires at least 1 GiB")
	}
	t.Logf("opened in %.3fs; warming all tables", result.OpenSeconds)
	// Read and validate every seed row through the ordinary Bucket API. All
	// threads get the identical data; warming is outside write measurements.
	start = time.Now()
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tx, err := db.Begin(context.Background(), true)
			if err != nil {
				t.Error(err)
				return
			}
			defer tx.Close()
			for table := w; table < largeBucketCount; table += 8 {
				bucket, err := tx.Bucket(largeName(table))
				if err != nil {
					t.Error(err)
					return
				}
				rows, err := bucket.Scan(nil, nil)
				if err != nil {
					t.Error(err)
					return
				}
				if len(rows) != largeSeedRows {
					t.Errorf("seed table %d rows=%d", table, len(rows))
					return
				}
				for n, row := range rows {
					if !bytes.Equal(row.Key, largeKey(uint64(n))) || !bytes.Equal(row.Value, largeValue(table, uint64(n), 0)) {
						t.Errorf("invalid seed table %d row %d", table, n)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	if t.Failed() {
		_ = i.Close()
		return
	}
	result.WarmSeconds = time.Since(start).Seconds()
	result.Before = db.Stats()
	t.Logf("warm seconds=%.3f cached_pages=%d; writing", result.WarmSeconds, result.Before.CachedPages)
	// The update key regions are disjoint among callers sharing a table. Half
	// of the operations update seed rows; half insert new unique keys.
	var peakPages atomic.Int64
	var peakAlloc, peakSys atomic.Uint64
	done, sampled := make(chan struct{}), make(chan struct{})
	peakPages.Store(int64(result.Before.CachedPages))
	go func() {
		defer close(sampled)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				stats := i.Stats()
				if int64(stats.CachedPages) > peakPages.Load() {
					peakPages.Store(int64(stats.CachedPages))
				}
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				if m.HeapAlloc > peakAlloc.Load() {
					peakAlloc.Store(m.HeapAlloc)
				}
				if m.HeapSys > peakSys.Load() {
					peakSys.Store(m.HeapSys)
				}
			}
		}
	}()
	profile := os.Getenv("SOKV_BUCKET_MUTEX")
	if profile != "" {
		runtime.SetMutexProfileFraction(1)
	}
	samples := make([][]float64, result.Workers)
	start = time.Now()
	for w := range result.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for serial := 0; serial < result.Transactions/result.Workers; serial++ {
				began := time.Now()
				tx, err := db.Begin(context.Background(), false)
				if err != nil {
					t.Error(err)
					return
				}
				table, _, _ := largeOperation(w, serial, 0, result.Workers)
				bucket, err := tx.Bucket(largeName(table))
				if err == nil {
					for n := range result.RowsPerTransaction {
						_, row, mark := largeOperation(w, serial, n, result.Workers)
						_, err = bucket.Put(largeKey(row), largeValue(table, row, mark))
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
				samples[w] = append(samples[w], float64(time.Since(began))/float64(time.Millisecond))
			}
		}()
	}
	wg.Wait()
	result.WriteSeconds = time.Since(start).Seconds()
	close(done)
	<-sampled
	if profile != "" {
		runtime.SetMutexProfileFraction(0)
		f, err := os.Create(profile)
		must(t, err)
		must(t, pprof.Lookup("mutex").WriteTo(f, 0))
		must(t, f.Close())
	}
	result.Writes = result.Transactions * result.RowsPerTransaction
	result.RowsPerSecond = float64(result.Writes) / result.WriteSeconds
	result.After = db.Stats()
	result.PeakCachedPages = max(peakPages.Load(), int64(result.After.CachedPages))
	result.PeakHeapAlloc = peakAlloc.Load()
	result.PeakHeapSys = peakSys.Load()
	if result.PeakCachedPages > int64(pages) {
		t.Error("page budget exceeded")
	}
	latencies := make([]float64, 0, result.Transactions)
	for _, s := range samples {
		latencies = append(latencies, s...)
	}
	slices.Sort(latencies)
	if len(latencies) != result.Transactions {
		t.Error("not all transactions committed")
	} else {
		result.TransactionP50Millis = latencies[(len(latencies)-1)/2]
		result.TransactionP99Millis = latencies[(len(latencies)-1)*99/100]
	}
	t.Logf("writes=%d duration=%.3fs rows/s=%.0f; verifying", result.Writes, result.WriteSeconds, result.RowsPerSecond)
	// Verify every distinct modified key and each table's physical row count.
	expected := make([]map[uint64]byte, largeBucketCount)
	inserts := make([]int, largeBucketCount)
	for table := range expected {
		expected[table] = make(map[uint64]byte)
	}
	for w := range result.Workers {
		for serial := range result.Transactions / result.Workers {
			for n := range result.RowsPerTransaction {
				table, row, mark := largeOperation(w, serial, n, result.Workers)
				if mark == 2 {
					inserts[table]++
				}
				expected[table][row] = mark
			}
		}
	}
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tx, err := db.Begin(context.Background(), true)
			if err != nil {
				t.Error(err)
				return
			}
			defer tx.Close()
			for table := w; table < largeBucketCount; table += 8 {
				bucket, err := tx.Bucket(largeName(table))
				if err != nil {
					t.Error(err)
					return
				}
				heads, err := bucket.tree.scan(nil, nil)
				if err != nil {
					t.Error(err)
					return
				}
				if len(heads) != largeSeedRows+inserts[table] {
					t.Errorf("row count table %d: %d", table, len(heads))
				}
				for row, mark := range expected[table] {
					value, found, err := bucket.Get(largeKey(row))
					if err != nil || !found || !bytes.Equal(value, largeValue(table, row, mark)) {
						t.Errorf("value mismatch table %d row %d: %v", table, row, err)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	result.DataBytes, err = db.pool.file.Size()
	must(t, err)
	data, err := json.MarshalIndent(result, "", "  ")
	must(t, err)
	must(t, os.WriteFile(os.Getenv("SOKV_LARGE_RESULT"), append(data, '\n'), 0600))
	must(t, i.Close())
}
