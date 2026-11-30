package directio

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestNativeAlignedAsyncIO(t *testing.T) {
	dir, e := os.MkdirTemp("", "sokv-io-test-")
	if e != nil {
		t.Fatal(e)
	}
	t.Logf("artifacts: %s", dir)
	f, e := Open(filepath.Join(dir, "direct.data"), 32)
	if e != nil {
		t.Fatal(e)
	}
	const count = 32
	futures := make([]Future, count)
	buffers := make([][]byte, count)
	for i := range count {
		buffers[i] = Aligned(16384)
		for j := range buffers[i] {
			buffers[i][j] = byte(i + 1)
		}
		futures[i] = f.WriteAt(buffers[i], int64(i)*16384)
	}
	for _, future := range futures {
		n, e := future.Wait()
		if e != nil || n != 16384 {
			t.Fatalf("write n=%d err=%v", n, e)
		}
	}
	if e = f.Sync(); e != nil {
		t.Fatal(e)
	}
	for i := range count {
		buffers[i] = Aligned(16384)
		futures[i] = f.ReadAt(buffers[i], int64(i)*16384)
	}
	for i, future := range futures {
		n, e := future.Wait()
		if e != nil || n != 16384 || !bytes.Equal(buffers[i], bytes.Repeat([]byte{byte(i + 1)}, 16384)) {
			t.Fatalf("read %d n=%d err=%v", i, n, e)
		}
	}
	if _, e = f.WriteAt(Aligned(4096), 1).Wait(); e == nil {
		t.Fatal("accepted unaligned offset")
	}
	if e = f.Close(); e != nil {
		t.Fatal(e)
	}
	if _, e = f.ReadAt(Aligned(4096), 0).Wait(); e == nil {
		t.Fatal("accepted I/O after close")
	}
}
