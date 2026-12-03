package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
)

const (
	FactTables = 62
	TableCount = 64
)

type Layout struct {
	PayloadBytes int    `json:"nominal_payload_bytes"`
	Seed         uint64 `json:"seed"`
}

type Fixture struct {
	Layout Layout            `json:"layout"`
	Rows   [FactTables]int64 `json:"rows_per_fact_table"`
}

type Request struct {
	Kind     Operation
	Table    int
	Key      int64
	Sequence uint64
}

func (f Fixture) payloadBytes() int64 {
	var size int64
	for table, count := range f.Rows {
		size += count * int64(payloadBytesForTable(f.Layout, table))
	}
	return size
}

func (f Fixture) totalRows() int64 {
	var rows int64
	for _, count := range f.Rows {
		rows += count
	}
	return rows
}

const journalFrame = 512

var journalMagic = []byte("SOLLOAD1")
var journalCRC = crc32.MakeTable(crc32.Castagnoli)

type batchIntent struct {
	Table int   `json:"table"`
	First int64 `json:"first"`
	Count int   `json:"count"`
}

type journalRecord struct {
	Event           string        `json:"event"`
	Name            string        `json:"name,omitempty"`
	Layout          *Layout       `json:"layout,omitempty"`
	Batch           *batchIntent  `json:"batch,omitempty"`
	RunID           int           `json:"run_id,omitempty"`
	FrozenRows      int64         `json:"frozen_rows,omitempty"`
	Witness         *writeWitness `json:"witness,omitempty"`
	MaintenanceDebt int64         `json:"maintenance_debt,omitempty"`
}

type journal struct {
	file            *os.File
	offset          int64
	name            string
	fixture         Fixture
	schema          bool
	pending         *batchIntent
	usedRunIDs      map[int]bool
	lastRunID       int
	frozenRows      int64
	witnesses       []writeWitness
	maintenanceDebt int64
}

// The journal records intent before each SQL batch and completion after its
// commit. An incomplete final frame can be overwritten after checking the
// last primary key in the pending batch. Older frames must still validate.
func openJournal(path string, writable bool) (*journal, error) {
	flags := os.O_RDONLY
	if writable {
		flags = os.O_RDWR | os.O_CREATE
	}
	file, err := os.OpenFile(path, flags, 0600)
	if err != nil {
		return nil, err
	}
	j := &journal{file: file, usedRunIDs: make(map[int]bool)}
	if err := j.read(); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return j, nil
}

func (j *journal) read() error {
	info, err := j.file.Stat()
	if err != nil {
		return err
	}
	var frame [journalFrame]byte
	for j.offset+journalFrame <= info.Size() {
		if _, err := j.file.ReadAt(frame[:], j.offset); err != nil {
			return err
		}
		n := int(binary.LittleEndian.Uint32(frame[8:]))
		if !bytes.Equal(frame[:8], journalMagic) || n < 1 || n > journalFrame-16 ||
			binary.LittleEndian.Uint32(frame[12:]) != crc32.Checksum(frame[16:16+n], journalCRC) {
			if j.offset+journalFrame == info.Size() {
				return nil // Recoverable torn tail.
			}
			return fmt.Errorf("invalid load journal frame at %d", j.offset)
		}
		var record journalRecord
		if err := json.Unmarshal(frame[16:16+n], &record); err != nil {
			return err
		}
		if err := j.apply(record); err != nil {
			return err
		}
		j.offset += journalFrame
	}
	return nil
}

func (j *journal) write(record journalRecord) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	if len(data) > journalFrame-16 {
		return errors.New("load journal entry is too large")
	}
	var frame [journalFrame]byte
	copy(frame[:8], journalMagic)
	binary.LittleEndian.PutUint32(frame[8:], uint32(len(data)))
	binary.LittleEndian.PutUint32(frame[12:], crc32.Checksum(data, journalCRC))
	copy(frame[16:], data)
	n, err := j.file.WriteAt(frame[:], j.offset)
	if err != nil {
		return err
	}
	if n != len(frame) {
		return io.ErrShortWrite
	}
	if err := j.file.Sync(); err != nil {
		return err
	}
	if err := j.apply(record); err != nil {
		return err
	}
	j.offset += journalFrame
	return nil
}

func (j *journal) apply(r journalRecord) error {
	switch r.Event {
	case "fixture":
		if j.offset != 0 || r.Name == "" || r.Layout == nil {
			return errors.New("invalid fixture frame")
		}
		j.name, j.fixture.Layout = r.Name, *r.Layout
	case "schema":
		if j.name == "" || j.schema {
			return errors.New("invalid schema frame")
		}
		j.schema = true
	case "intent":
		b := r.Batch
		if !j.schema || j.pending != nil || b == nil || b.Table < 0 || b.Table >= FactTables ||
			b.First != j.fixture.Rows[b.Table]+1 || b.Count < 1 || b.Count > 256 {
			return errors.New("invalid batch intent")
		}
		j.pending = b
	case "commit":
		if j.pending == nil {
			return errors.New("commit journal entry has no batch intent")
		}
		j.fixture.Rows[j.pending.Table] += int64(j.pending.Count)
		j.pending = nil
	case "run":
		if !j.schema || j.pending != nil || r.RunID < 1 || j.usedRunIDs[r.RunID] {
			return errors.New("duplicate or invalid benchmark run ID")
		}
		j.usedRunIDs[r.RunID] = true
		j.lastRunID = max(j.lastRunID, r.RunID)
	case "vacuum":
		if j.pending != nil || r.FrozenRows < j.frozenRows || r.FrozenRows != j.fixture.totalRows() {
			return errors.New("invalid vacuum watermark")
		}
		j.frozenRows = r.FrozenRows
		j.maintenanceDebt = 0
	case "witness":
		if !j.usedRunIDs[r.RunID] || r.Witness == nil {
			return errors.New("write witness is missing its benchmark run")
		}
		j.witnesses = append(j.witnesses, *r.Witness)
	case "run_growth":
		if !j.usedRunIDs[r.RunID] || r.MaintenanceDebt < j.maintenanceDebt {
			return errors.New("invalid maintenance debt")
		}
		j.maintenanceDebt = r.MaintenanceDebt
	default:
		return fmt.Errorf("unknown load journal event %q", r.Event)
	}
	return nil
}

func (j *journal) allocateRunID(id int) (int, error) {
	if id == 0 {
		id = j.lastRunID + 1
	}
	if id < 1 || id >= 1<<19 || j.usedRunIDs[id] {
		return 0, fmt.Errorf("run ID %d is outside 1–524287 or already used", id)
	}
	return id, j.write(journalRecord{Event: "run", RunID: id})
}
