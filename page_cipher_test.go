package sokv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/nyan233/sokv/internal/directio"
)

// Public test material, never a suggested production key.
func cipherTestKey() []byte { return bytes.Repeat([]byte{0x93}, 32) }

func cipherTestConfig(dir string) Config {
	c := testConfig(dir)
	c.EncryptionKey = cipherTestKey()
	return c
}

func TestPageCipherFullCapacityAndAuthentication(t *testing.T) {
	c, err := newPageCipher(cipherTestKey(), [32]byte{1})
	must(t, err)
	payload := make([]byte, PageSize-pageHeaderSize)
	for i := range payload {
		payload[i] = byte(i)
	}
	for _, p := range []*diskPage{
		{kind: pageOverflow, id: 71, lsn: 91, right: 72, payload: payload},
		{kind: pageBranch, id: 71, lsn: 92, level: 4, high: []byte("z"), keys: [][]byte{[]byte("a"), []byte("b")}, refs: []uint64{5, 6, 7}},
	} {
		plain, err := encodePage(p)
		must(t, err)
		sealed := bytes.Clone(plain)
		must(t, c.sealPage(sealed, p.id))
		if len(sealed) != PageSize || bytes.Contains(sealed, payload[:64]) {
			t.Fatal("invalid encrypted page")
		}
		again := bytes.Clone(plain)
		must(t, c.sealPage(again, p.id))
		if bytes.Equal(again, sealed) {
			t.Fatal("page rewrite reused its nonce")
		}
		for _, at := range []int{0, 8, 19, 20, PageSize / 2, PageSize - 1} {
			bad := bytes.Clone(sealed)
			bad[at] ^= 1
			if err := c.openPage(bad, p.id); !errors.Is(err, ErrEncryptionAuth) || !errors.Is(err, ErrCorrupt) {
				t.Fatalf("tamper %d: %v", at, err)
			}
		}
		if err := c.openPage(bytes.Clone(sealed), p.id+1); !errors.Is(err, ErrEncryptionAuth) {
			t.Fatalf("page relocation: %v", err)
		}
		other, err := newPageCipher(cipherTestKey(), [32]byte{2})
		must(t, err)
		if err := other.openPage(bytes.Clone(sealed), p.id); !errors.Is(err, ErrEncryptionAuth) {
			t.Fatalf("cross-database substitution: %v", err)
		}
		wrong, err := newPageCipher(bytes.Repeat([]byte{1}, 32), c.salt)
		must(t, err)
		if err := wrong.openPage(bytes.Clone(sealed), p.id); !errors.Is(err, ErrEncryptionAuth) {
			t.Fatalf("wrong page key: %v", err)
		}
		must(t, c.openPage(sealed, p.id))
		if !bytes.Equal(sealed, plain) {
			t.Fatal("page round trip changed header or payload")
		}
		_, err = decodePage(sealed, p.id)
		must(t, err)
	}
}

func TestEncryptedWALPackingAndRandomAccess(t *testing.T) {
	c, err := newPageCipher(cipherTestKey(), [32]byte{3})
	must(t, err)
	f, err := directio.Open(filepath.Join(artifactDir(t), "packed.wal"), 8)
	must(t, err)
	a := walAnchor{Generation: 1, Base: 1}
	header, err := (&walFiles{cipher: c}).header(bankMagic, a)
	must(t, err)
	must(t, writeAligned(f, header, 0))
	b := logBlock{first: 1, overhead: encryptedWALOverhead}
	for i := range 100 {
		b.append(encodeRecord(logRecord{Kind: logUpdate, LSN: uint64(i + 1), Tx: 7, Key: bytes.Repeat([]byte{byte(i)}, 173), Data: []byte{byte(i + 1)}}))
	}
	plain := directio.Aligned(b.size())
	b.encode(plain)
	encoded := directio.Aligned(len(plain))
	copy(encoded, plain)
	must(t, c.sealWAL(encoded))
	for _, at := range []int{0, 8, 12, 16, 28, 32, len(encoded) - 1} {
		bad := bytes.Clone(encoded)
		bad[at] ^= 1
		if err := c.openWALBlock(bad); !errors.Is(err, ErrEncryptionAuth) {
			t.Fatalf("WAL tamper %d: %v", at, err)
		}
	}
	roundTrip := bytes.Clone(encoded)
	must(t, c.openWALBlock(roundTrip))
	if !bytes.Equal(roundTrip, plain) {
		t.Fatal("WAL round trip mismatch")
	}
	must(t, writeAligned(f, encoded, walBankHeaderSize))
	must(t, f.Sync())
	w, err := openWAL(f, a, 0, c)
	must(t, err)
	defer func() { must(t, w.close()) }()
	for i := range 100 {
		r, err := w.record(uint64(i + 1))
		must(t, err)
		if !bytes.Equal(r.Key, bytes.Repeat([]byte{byte(i)}, 173)) || !bytes.Equal(r.Data, []byte{byte(i + 1)}) {
			t.Fatalf("wrong WAL record %d", i)
		}
	}
}

func storageBytes(t testing.TB, c Config) map[string][]byte {
	t.Helper()
	out := make(map[string][]byte)
	for _, suffix := range []string{".data", ".wal", ".wal.alt", ".control"} {
		b, err := os.ReadFile(filepath.Join(c.RootDir, c.Name+suffix))
		must(t, err)
		out[suffix] = b
	}
	return out
}

func assertRejectedWithoutWrites(t *testing.T, c Config, want error) {
	t.Helper()
	before := storageBytes(t, c)
	db, err := Open(c)
	if db != nil {
		_ = db.Close()
		t.Fatal("invalid key/mode accepted")
	}
	if !errors.Is(err, want) {
		t.Fatalf("open: got %v, want %v", err, want)
	}
	for suffix, after := range storageBytes(t, c) {
		if !bytes.Equal(before[suffix], after) {
			t.Fatalf("failed open modified %s", suffix)
		}
	}
}

func TestEncryptedOpenKeysAndBootstrap(t *testing.T) {
	bad := cipherTestConfig(filepath.Join(artifactDir(t), "not-created"))
	bad.EncryptionKey = []byte("password")
	if _, err := Open(bad); !errors.Is(err, ErrEncryptionKey) {
		t.Fatal(err)
	}
	if _, err := os.Stat(bad.RootDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("invalid key created database directory")
	}
	c := cipherTestConfig(artifactDir(t))
	db := openTest(t, c)
	clear(c.EncryptionKey) // Open owns a copy; the caller can clear its buffer.
	if db.config.EncryptionKey != nil {
		t.Fatal("raw key retained in DB config")
	}
	w := beginTest(t, db, false)
	putTest(t, w, []byte("secret-key"), []byte("secret-value"))
	must(t, w.Commit())
	must(t, db.Close())
	assertRejectedWithoutWrites(t, c, ErrEncryptionAuth)
	c.EncryptionKey = nil
	assertRejectedWithoutWrites(t, c, ErrEncryptionKeyRequired)
	c.EncryptionKey = cipherTestKey()
	db = openTest(t, c)
	r := beginTest(t, db, true)
	getTest(t, r, []byte("secret-key"), []byte("secret-value"))
	must(t, r.Close())
	must(t, db.Close())
	plain := testConfig(artifactDir(t))
	db = openTest(t, plain)
	must(t, db.Close())
	plain.EncryptionKey = cipherTestKey()
	assertRejectedWithoutWrites(t, plain, ErrEncryptionMode)

	// Interrupted creation has a durable bank header but no published control.
	boot := cipherTestConfig(artifactDir(t))
	engine := fixtureIOEngine(t)
	pc, err := newPageCipher(boot.EncryptionKey, [32]byte{29})
	must(t, err)
	header, err := (&walFiles{cipher: pc}).header(bankMagic, walAnchor{Generation: 1, Base: 1})
	must(t, err)
	for suffix, content := range map[string][]byte{".data": nil, ".control": nil, ".wal": header, ".wal.alt": nil} {
		f, err := engine.Open(filepath.Join(boot.RootDir, boot.Name+suffix))
		must(t, err)
		if len(content) != 0 {
			must(t, writeAligned(f, content, 0))
			must(t, f.Sync())
		}
		must(t, f.Close())
	}
	boot.EncryptionKey = nil
	assertRejectedWithoutWrites(t, boot, ErrEncryptionKeyRequired)
	boot.EncryptionKey = bytes.Repeat([]byte{1}, 32)
	assertRejectedWithoutWrites(t, boot, ErrEncryptionAuth)
	boot.EncryptionKey = cipherTestKey()
	db = openTest(t, boot)
	if db.walFiles.cipher.salt != pc.salt {
		t.Fatal("bootstrap changed database salt")
	}
	must(t, db.Close())
}

func TestEncryptedBucketsMVCCAndEviction(t *testing.T) {
	c := cipherTestConfig(artifactDir(t))
	c.BufferPoolPages = 32
	db := openTest(t, c)
	t.Cleanup(func() { must(t, db.Close()) })
	seed := beginTest(t, db, false)
	for i := range 4 {
		_, err := seed.CreateBucket([]byte(fmt.Sprintf("table-%d", i)))
		must(t, err)
	}
	putTest(t, seed, []byte("shared"), []byte("old"))
	must(t, seed.Commit())
	r := beginTest(t, db, true)
	w := beginTest(t, db, false)
	putTest(t, w, []byte("shared"), []byte("new"))
	getTest(t, w, []byte("shared"), []byte("new"))
	getTest(t, r, []byte("shared"), []byte("old"))
	must(t, w.Commit())
	getTest(t, r, []byte("shared"), []byte("old"))
	must(t, r.Close())
	value := bytes.Repeat([]byte("encrypted-message-body-"), 400)
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 20 {
				tx, err := db.Begin(nil, false)
				if err != nil {
					errs <- err
					return
				}
				bucket, err := tx.Bucket([]byte(fmt.Sprintf("table-%d", i)))
				if err == nil {
					_, err = bucket.Put([]byte(fmt.Sprintf("message-%03d", j)), value)
				}
				if err == nil {
					err = tx.Commit()
				} else {
					_ = tx.Close()
				}
				if err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		must(t, err)
	}
	loser := beginTest(t, db, false)
	putTest(t, loser, []byte("shared"), []byte("uncommitted-secret"))
	must(t, db.pool.flush()) // durable undo must authenticate full WAL blocks
	must(t, loser.Rollback())
	_, err := db.Vacuum()
	must(t, err)
	if db.walFiles.anchor.Generation < 2 {
		t.Fatal("encrypted WAL did not rotate")
	}
	if db.pool.evictions == 0 {
		t.Fatal("test did not evict encrypted pages")
	}
	must(t, db.Close())
	for suffix, b := range storageBytes(t, c) {
		for _, secret := range []string{"encrypted-message-body-", "message-000", "uncommitted-secret", "table-0"} {
			if bytes.Contains(b, []byte(secret)) {
				t.Fatalf("plaintext %q in %s", secret, suffix)
			}
		}
	}
	db = openTest(t, c)
	r = beginTest(t, db, true)
	getTest(t, r, []byte("shared"), []byte("new"))
	for i := range 4 {
		bucket := requireBucket(t, r, fmt.Sprintf("table-%d", i))
		rows, err := bucket.Scan(nil, nil)
		must(t, err)
		if len(rows) != 20 {
			t.Fatalf("bucket rows: %d", len(rows))
		}
		for _, row := range rows {
			if !bytes.Equal(row.Value, value) {
				t.Fatal("wrong encrypted overflow value")
			}
		}
	}
	must(t, r.Close())
}

func TestEncryptedCrashRecovery(t *testing.T) {
	const marker = "SOKV_CIPHER_CRASH_DIR"
	if dir := os.Getenv(marker); dir != "" {
		db := openTest(t, cipherTestConfig(dir))
		w := beginTest(t, db, false)
		putTest(t, w, []byte("keep"), []byte("committed-encrypted-value"))
		b, err := w.CreateBucket([]byte("table"))
		must(t, err)
		_, err = b.Put([]byte("row"), []byte("bucket-value"))
		must(t, err)
		must(t, w.Commit())
		phase := os.Getenv("SOKV_CIPHER_CRASH_PHASE")
		switch {
		case phase == "winner":
		case phase == "loser" || phase == "partial-undo":
			loser := beginTest(t, db, false)
			putTest(t, loser, []byte("keep"), []byte("uncommitted-value"))
			putTest(t, loser, []byte("new"), []byte("uncommitted-insert"))
			must(t, db.pool.flush())
			must(t, db.Checkpoint())
			if phase == "partial-undo" {
				r, err := db.wal.record(loser.last)
				must(t, err)
				clr, _, err := db.tree.change(r.Key, r.Before, logRecord{Kind: logCLR, Tx: loser.id, Prev: loser.last, UndoNext: r.Prev})
				must(t, err)
				must(t, db.wal.flush(clr))
				must(t, db.pool.flush())
			}
		case strings.HasPrefix(phase, "vacuum-"):
			db.vacuumHook = func(at string) {
				if at == strings.TrimPrefix(phase, "vacuum-") {
					os.Exit(83)
				}
			}
			_, err := db.Vacuum()
			must(t, err)
			t.Fatal("vacuum crash boundary not reached")
		default:
			db.restartHook = func(at string) {
				if at == phase {
					os.Exit(83)
				}
			}
			must(t, db.Close())
			t.Fatal("close crash boundary not reached")
		}
		os.Exit(83)
	}
	for _, phase := range []string{"winner", "loser", "partial-undo", "before-data-sync", "data-synced", "checkpoint-synced", "bank-synced", "published", "vacuum-data-synced", "vacuum-bank-synced", "vacuum-published"} {
		t.Run(phase, func(t *testing.T) {
			c := cipherTestConfig(artifactDir(t))
			cmd := exec.Command(os.Args[0], "-test.run=^TestEncryptedCrashRecovery$")
			cmd.Env = append(os.Environ(), marker+"="+c.RootDir, "SOKV_CIPHER_CRASH_PHASE="+phase)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 83 {
				t.Fatalf("crash helper: %v\n%s", err, out)
			}
			for range 2 {
				db := openTest(t, c)
				r := beginTest(t, db, true)
				getTest(t, r, []byte("keep"), []byte("committed-encrypted-value"))
				expectBucketValue(t, requireBucket(t, r, "table"), "row", "bucket-value")
				_, ok, err := r.Get([]byte("new"))
				must(t, err)
				if ok {
					t.Fatal("uncommitted insert survived")
				}
				must(t, r.Close())
				must(t, db.Close())
			}
		})
	}
}

func TestEncryptedTamperingFailsClosed(t *testing.T) {
	for _, kind := range []string{"page", "wal-tag", "wal-length", "control", "bank"} {
		t.Run(kind, func(t *testing.T) {
			c := cipherTestConfig(artifactDir(t))
			db := openTest(t, c)
			w := beginTest(t, db, false)
			putTest(t, w, []byte("key"), []byte("value"))
			must(t, w.Commit())
			must(t, db.Close())
			bank := ".wal"
			if db.walFiles.anchor.Bank == 1 {
				bank += ".alt"
			}
			suffix := bank
			if kind == "page" {
				suffix = ".data"
			}
			if kind == "control" {
				suffix = ".control"
			}
			path := filepath.Join(c.RootDir, c.Name+suffix)
			b, err := os.ReadFile(path)
			must(t, err)
			switch kind {
			case "page":
				b[PageSize-1] ^= 1 // metadata page is loaded at Open
			case "wal-tag":
				b[len(b)-1] ^= 1
			case "wal-length":
				binary.LittleEndian.PutUint32(b[walBankHeaderSize+8:], uint32(len(b)+directio.Alignment))
			case "control":
				for pos := 0; pos < len(b); pos += directio.Alignment {
					b[pos+99] ^= 1
				}
			case "bank":
				b[99] ^= 1
			}
			must(t, os.WriteFile(path, b, 0600))
			assertRejectedWithoutWrites(t, c, ErrEncryptionAuth)
		})
	}
}

func TestEncryptedFilesShareInstanceBudget(t *testing.T) {
	instance, err := NewInstance(InstanceConfig{BufferPoolPages: 48, IOWorkers: 2})
	must(t, err)
	t.Cleanup(func() { must(t, instance.Close()) })
	dir := artifactDir(t)
	configs := make([]Config, 3)
	dbs := make([]*DB, 3)
	values := make([][]byte, 3)
	for i := range dbs {
		configs[i] = testConfig(dir)
		configs[i].Name = fmt.Sprintf("file-%d", i)
		configs[i].BufferPoolPages = 0
		if i != 2 {
			configs[i].EncryptionKey = bytes.Repeat([]byte{byte(i + 1)}, 32)
		}
		dbs[i], err = instance.Open(configs[i])
		must(t, err)
		values[i] = bytes.Repeat([]byte{byte(61 + i)}, PageSize+17)
		for start := 0; start < 32; start += 4 {
			w := beginTest(t, dbs[i], false)
			for j := start; j < start+4; j++ {
				putTest(t, w, []byte(fmt.Sprintf("row-%02d", j)), values[i])
			}
			must(t, w.Commit())
		}
		must(t, dbs[i].pool.flush())
	}
	if instance.bufferPoolManager.capacity != 48 {
		t.Fatal("shared budget changed")
	}
	for round := range 2 {
		for i, db := range dbs {
			r := beginTest(t, db, true)
			for j := range 32 {
				getTest(t, r, []byte(fmt.Sprintf("row-%02d", j)), values[i])
			}
			must(t, r.Close())
			if round == 0 {
				must(t, db.Close())
				dbs[i], err = instance.Open(configs[i])
				must(t, err)
			}
		}
	}
}
