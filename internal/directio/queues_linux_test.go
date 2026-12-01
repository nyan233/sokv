//go:build linux && (amd64 || arm64)

package directio

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestLinuxIndependentRingsShareExclusiveFile(t *testing.T) {
	dir, err := os.MkdirTemp("", "sokv-rings-")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("artifacts: %s", dir)
	path := filepath.Join(dir, "rings.data")
	f, err := OpenWithOptions(path, Options{Workers: 4, QueueDepth: 256})
	if err != nil {
		t.Fatal(err)
	}
	linux := f.b.(*linuxFile)
	flags, err := unix.FcntlInt(linux.file.Fd(), unix.F_GETFL, 0)
	if err != nil {
		t.Fatal(err)
	}
	if flags&(unix.O_DIRECT|unix.O_SYNC) != unix.O_DIRECT|unix.O_SYNC {
		t.Fatalf("file flags %#x do not enable both O_DIRECT and full O_SYNC", flags)
	}
	if len(linux.queues) != 4 {
		t.Fatal("worker count did not create independent rings")
	}
	seen := make(map[int]bool)
	for _, q := range linux.queues {
		if seen[q.ring] || q.p.sqEntries < 256 || q.file != linux.file {
			t.Fatal("invalid native ring/file ownership")
		}
		seen[q.ring] = true
	}
	if duplicate, err := Open(path, 64); err == nil {
		duplicate.Close()
		t.Fatal("multiple rings lost the exclusive file lock")
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f, err = Open(path, 64)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}
