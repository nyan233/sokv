package sokv

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestPackedVersionSnapshotReclaimAndSlotReuse(t *testing.T) {
	c := testConfig(artifactDir(t))
	db := openTest(t, c)
	writer := beginTest(t, db, false)
	putTest(t, writer, []byte("changed"), []byte("old"))
	putTest(t, writer, []byte("stable"), []byte("neighbor"))
	old, err := db.tree.head([]byte("changed"))
	must(t, err)
	stable, err := db.tree.head([]byte("stable"))
	must(t, err)
	if old&versionSlotMask == 0 || old>>versionSlotBits != stable>>versionSlotBits || old == stable {
		t.Fatal("small values did not share distinct stable slots")
	}
	must(t, writer.Commit())
	reader := beginTest(t, db, true)
	writer = beginTest(t, db, false)
	putTest(t, writer, []byte("changed"), []byte("new"))
	must(t, writer.Commit())
	_, err = db.Vacuum()
	must(t, err)
	getTest(t, reader, []byte("changed"), []byte("old"))
	getTest(t, reader, []byte("stable"), []byte("neighbor"))
	_, err = db.tree.loadVersion(old)
	must(t, err)
	must(t, reader.Close())
	stats, err := db.Vacuum()
	must(t, err)
	if stats.ReclaimedSlots != 1 {
		t.Fatalf("expected one retired slot, got %+v", stats)
	}
	// Use the allocator shard owning the freed slot, leaving the neighbor live.
	page, err := db.tree.loadPage(old >> versionSlotBits)
	must(t, err)
	slots, err := versionSlots(page)
	must(t, err)
	if len(slots[int(old&versionSlotMask)-1]) != 0 {
		t.Fatal("detached slot not cleared after reader grace period")
	}
	for {
		writer = beginTest(t, db, false)
		if writer.id%uint64(len(db.tree.versions)) == uint64(page.level) {
			break
		}
		must(t, writer.Close())
	}
	putTest(t, writer, []byte("reused"), []byte("replacement"))
	got, err := db.tree.head([]byte("reused"))
	must(t, err)
	if got != old {
		t.Fatalf("freed slot not reused: got %d want %d", got, old)
	}
	getTest(t, writer, []byte("stable"), []byte("neighbor"))
	must(t, writer.Commit())
	must(t, db.Close())
	db = openTest(t, c)
	reader = beginTest(t, db, true)
	getTest(t, reader, []byte("changed"), []byte("new"))
	getTest(t, reader, []byte("stable"), []byte("neighbor"))
	getTest(t, reader, []byte("reused"), []byte("replacement"))
	must(t, reader.Close())
	must(t, db.Close())
}

func TestPackedVersionRestartRemovesOrphanSlot(t *testing.T) {
	c := testConfig(artifactDir(t))
	db := openTest(t, c)
	writer := beginTest(t, db, false)
	putTest(t, writer, []byte("live"), []byte("committed"))
	live, err := db.tree.head([]byte("live"))
	must(t, err)
	// Simulate an allocation logged before its leaf reference is published.
	record := make([]byte, 32)
	binary.LittleEndian.PutUint64(record, writer.id)
	record = append(record, []byte("orphan")...)
	orphan, err := db.tree.writeSmallVersion(writer.id, record)
	must(t, err)
	if orphan>>versionSlotBits != live>>versionSlotBits {
		t.Fatal("fixture must share the live page")
	}
	must(t, writer.Commit())
	// Capture the interrupted-allocation WAL, without a clean Close marker.
	crash := testConfig(artifactDir(t))
	writeDeltaFixture(t, crash, walRecords(t, db.wal), nil)
	must(t, db.Close())
	db = openTest(t, crash)
	p, err := db.tree.loadPage(live >> versionSlotBits)
	must(t, err)
	slots, err := versionSlots(p)
	must(t, err)
	if len(slots[int(orphan&versionSlotMask)-1]) != 0 {
		t.Fatal("restart retained unreachable packed version")
	}
	reader := beginTest(t, db, true)
	getTest(t, reader, []byte("live"), []byte("committed"))
	must(t, reader.Close())
	must(t, db.Close())
}

func TestVersionPackingBoundaryAndEmptyValues(t *testing.T) {
	c := testConfig(artifactDir(t))
	db := openTest(t, c)
	writer := beginTest(t, db, false)
	for _, size := range []int{0, 1, smallVersionLimit, smallVersionLimit + 1, 2 * PageSize} {
		key := binary.LittleEndian.AppendUint64(nil, uint64(size))
		value := bytes.Repeat([]byte{byte(size)}, size)
		putTest(t, writer, key, value)
		getTest(t, writer, key, value)
		ref, err := db.tree.head(key)
		must(t, err)
		if (ref&versionSlotMask != 0) != (size <= smallVersionLimit) {
			t.Fatalf("unexpected storage class at value size %d", size)
		}
	}
	must(t, writer.Commit())
	must(t, db.Close())
	db = openTest(t, c)
	reader := beginTest(t, db, true)
	for _, size := range []int{0, 1, smallVersionLimit, smallVersionLimit + 1, 2 * PageSize} {
		getTest(t, reader, binary.LittleEndian.AppendUint64(nil, uint64(size)), bytes.Repeat([]byte{byte(size)}, size))
	}
	must(t, reader.Close())
	must(t, db.Close())
}
