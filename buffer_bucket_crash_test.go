package sokv

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"testing"
)

func TestBucketPoolCrashHelper(t *testing.T) {
	dir := os.Getenv("SOKV_BUCKET_CRASH_DIR")
	if dir == "" {
		return
	}
	i, err := NewInstance(InstanceConfig{BufferPoolPages: 32, BufferPoolPolicy: BufferPoolPolicy(os.Getenv("SOKV_BUCKET_CRASH_POLICY")), IOWorkers: 2})
	must(t, err)
	c := testConfig(dir)
	c.BufferPoolPages = 32
	db, err := i.Open(c)
	must(t, err)
	for table := range 8 {
		tx := beginTest(t, db, false)
		b, err := tx.CreateBucket([]byte(fmt.Sprint(table)))
		must(t, err)
		for row := range 32 {
			_, err = b.Put([]byte(fmt.Sprint(row)), bytes.Repeat([]byte{byte(table)}, 1024))
			must(t, err)
		}
		must(t, tx.Commit())
	}
	loser := beginTest(t, db, false)
	for table := range 8 {
		b, err := loser.Bucket([]byte(fmt.Sprint(table)))
		must(t, err)
		for row := 16; row < 48; row++ {
			_, err = b.Put([]byte(fmt.Sprint(row)), bytes.Repeat([]byte("bad"), 1024))
			must(t, err)
		}
	}
	must(t, db.pool.flush())
	must(t, db.Checkpoint())
	os.Exit(23)
}

func TestBucketPoolCrashRecovery(t *testing.T) {
	for _, policy := range bufferPolicies {
		t.Run(string(policy), func(t *testing.T) {
			dir := artifactDir(t)
			cmd := exec.Command(os.Args[0], "-test.run=^TestBucketPoolCrashHelper$")
			cmd.Env = append(os.Environ(), "SOKV_BUCKET_CRASH_DIR="+dir, "SOKV_BUCKET_CRASH_POLICY="+string(policy))
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 23 {
				t.Fatalf("crash: %v\n%s", err, out)
			}
			i, err := NewInstance(InstanceConfig{BufferPoolPages: 32, BufferPoolPolicy: policy, IOWorkers: 2})
			must(t, err)
			defer func() { must(t, i.Close()) }()
			c := testConfig(dir)
			c.BufferPoolPages = 32
			for range 2 {
				db, err := i.Open(c)
				must(t, err)
				read := beginTest(t, db, true)
				for table := range 8 {
					b, err := read.Bucket([]byte(fmt.Sprint(table)))
					must(t, err)
					if b == nil {
						t.Fatal("committed table missing")
					}
					for row := range 48 {
						value, found, err := b.Get([]byte(fmt.Sprint(row)))
						must(t, err)
						if row < 32 {
							if !found || !bytes.Equal(value, bytes.Repeat([]byte{byte(table)}, 1024)) {
								t.Fatal("committed value lost")
							}
						} else if found {
							t.Fatal("loser row survived")
						}
					}
				}
				must(t, read.Close())
				must(t, db.Close())
			}
		})
	}
}
