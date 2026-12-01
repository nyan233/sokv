package sokv

import (
	"bytes"
	"encoding/binary"
	"math/rand/v2"
	"testing"
)

func TestPackedPageImageCodec(t *testing.T) {
	rng := rand.New(rand.NewPCG(13, 29))
	for round := range 80 {
		data := make([]byte, PageSize)
		for i := range data {
			data[i] = byte(rng.Uint32())
		}
		for pos := round; pos+8 < len(data); pos += 193 {
			fill, count := byte(round), min(8+round, len(data)-pos)
			for i := range count {
				data[pos+i] = fill
			}
		}
		if round < 2 {
			data = bytes.Repeat([]byte{byte(round)}, PageSize)
		}
		packed := encodePageRuns(data)
		decoded, err := decodePageRuns(packed, PageSize)
		must(t, err)
		if !bytes.Equal(decoded, data) {
			t.Fatalf("page image mismatch at round %d", round)
		}
	}
	page, err := encodePage(&diskPage{kind: pageVersions, id: 23, payload: packVersions([][]byte{make([]byte, 132)})})
	must(t, err)
	encoded := encodeRecord(logRecord{Kind: logSystem, LSN: 7, Page: 23, Data: page})
	if encoded[25] != 2 {
		t.Fatal("packed version page missed its fast full-image codec")
	}
	record, err := decodeRecord(encoded)
	must(t, err)
	if !bytes.Equal(page, record.Data) {
		t.Fatal("WAL changed reconstructed page/checksum/LSN")
	}
	for _, bad := range [][]byte{nil, {0}, {0, 0, 0, 0}, {0, 0, 0xff, 0xff, 0}, {8, 0, 0, 0}, {0, 0, 0, 32}} {
		if _, err := decodePageRuns(bad, PageSize); err == nil {
			t.Fatalf("accepted malformed run data %x", bad)
		}
	}
	if _, err := decodePageRuns(encodePageRuns(page), PageSize+1); err == nil {
		t.Fatal("accepted invalid reconstructed length")
	}
	// A checksum-valid record must still reject a run exceeding the page bound.
	bad := binary.LittleEndian.AppendUint16(nil, 0)
	bad = binary.LittleEndian.AppendUint16(bad, PageSize+1)
	bad = append(bad, 0)
	if _, err := decodePageRuns(bad, PageSize); err == nil {
		t.Fatal("accepted oversized run")
	}
}

func TestTransactionPreparationDefersWALForce(t *testing.T) {
	c := testConfig(artifactDir(t))
	c.BufferPoolPages = 2048
	db := openTest(t, c)
	before := db.Stats()
	tx := beginTest(t, db, false)
	for i := range 100 {
		putTest(t, tx, binary.LittleEndian.AppendUint64(nil, uint64(i)), []byte("small"))
	}
	if db.Stats().LogSyncs != before.LogSyncs {
		t.Fatal("preparation forced WAL without pressure or a durability request")
	}
	must(t, tx.Commit())
	after := db.Stats()
	if after.DurableLSN <= before.DurableLSN || after.LogSyncs != before.LogSyncs+1 {
		t.Fatal("Commit did not group pending records into one durable force")
	}
	must(t, db.Close())
	db = openTest(t, c)
	reader := beginTest(t, db, true)
	for i := range 100 {
		getTest(t, reader, binary.LittleEndian.AppendUint64(nil, uint64(i)), []byte("small"))
	}
	must(t, reader.Close())
	must(t, db.Close())
}
