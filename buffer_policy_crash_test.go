package sokv

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"unsafe"
)

func TestPolicyCrashHelper(t *testing.T) {
	dir := os.Getenv("SOKV_POLICY_CRASH_DIR")
	if dir == "" {
		return
	}
	i, err := NewInstance(InstanceConfig{BufferPoolPages: 32, IOWorkers: 2, BufferPoolPolicy: BufferPoolPolicy(os.Getenv("SOKV_POLICY_CRASH_POLICY"))})
	must(t, err)
	c := testConfig(dir)
	c.BufferPoolPages = 32
	db, err := i.Open(c)
	must(t, err)
	for batch := range 4 {
		tx := beginTest(t, db, false)
		for n := batch * 64; n < (batch+1)*64; n++ {
			putTest(t, tx, []byte(fmt.Sprintf("key/%04d", n)), bytes.Repeat([]byte{byte(n)}, 2048))
		}
		must(t, tx.Commit())
	}
	loser := beginTest(t, db, false)
	for n := 128; n < 384; n++ {
		putTest(t, loser, []byte(fmt.Sprintf("key/%04d", n)), bytes.Repeat([]byte("bad"), 1024))
	}
	// Force STEAL with more dirty data than the buffer budget, then persist a
	// checkpoint containing the loser. Exit without rollback or clean close.
	must(t, db.pool.flush())
	must(t, db.Checkpoint())
	os.Exit(23)
}

func TestPolicyCrashRecovery(t *testing.T) {
	for _, policy := range bufferPolicies {
		t.Run(string(policy), func(t *testing.T) {
			dir := artifactDir(t)
			cmd := exec.Command(os.Args[0], "-test.run=^TestPolicyCrashHelper$")
			cmd.Env = append(os.Environ(), "SOKV_POLICY_CRASH_DIR="+dir, "SOKV_POLICY_CRASH_POLICY="+string(policy))
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 23 {
				t.Fatalf("crash helper: %v\n%s", err, out)
			}
			i, err := NewInstance(InstanceConfig{BufferPoolPages: 32, IOWorkers: 2, BufferPoolPolicy: policy})
			must(t, err)
			defer func() { must(t, i.Close()) }()
			c := testConfig(dir)
			c.BufferPoolPages = 32
			for range 2 {
				db, err := i.Open(c)
				must(t, err)
				tx := beginTest(t, db, true)
				for n := range 384 {
					value, found, err := tx.Get([]byte(fmt.Sprintf("key/%04d", n)))
					must(t, err)
					if n < 256 {
						if !found || !bytes.Equal(value, bytes.Repeat([]byte{byte(n)}, 2048)) {
							t.Fatalf("committed value %d lost or overwritten", n)
						}
					} else if found {
						t.Fatalf("loser insert %d survived recovery", n)
					}
				}
				must(t, tx.Close())
				must(t, db.Close())
			}
		})
	}
}

func TestPolicyMetadataSizes(t *testing.T) {
	// Static sizes exclude separately allocated maps, page bytes and decoded data.
	t.Logf("frame=%d manager=%d filePool=%d index=%d ghostEntry=%d ghostKey=%d", unsafe.Sizeof(frame{}), unsafe.Sizeof(bufferPoolManager{}), unsafe.Sizeof(bufferPool{}), unsafe.Sizeof(lfuIndex{}), unsafe.Sizeof(ghostEntry{}), unsafe.Sizeof(ghostKey{}))
}
