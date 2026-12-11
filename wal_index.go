package sokv

// The retained WAL index grows in fixed-size chunks. Appending under wal.mu
// never copies an ever-growing history. Rotation drops whole chunks and keeps
// at most one partially used head chunk; no encoded record payloads live here.
const logIndexChunkSize = 512

type logIndexEntry struct {
	record   logRecord
	location logLocation
}

type logIndex struct {
	chunks        []*[logIndexChunkSize]logIndexEntry
	start, length int
}

func (index *logIndex) at(n int) *logIndexEntry {
	if n < 0 || n >= index.length {
		panic("WAL index out of bounds")
	}
	n += index.start
	return &index.chunks[n/logIndexChunkSize][n%logIndexChunkSize]
}

func (index *logIndex) append(record logRecord, location logLocation) {
	n := index.start + index.length
	if n/logIndexChunkSize == len(index.chunks) {
		index.chunks = append(index.chunks, new([logIndexChunkSize]logIndexEntry))
	}
	index.chunks[n/logIndexChunkSize][n%logIndexChunkSize] = logIndexEntry{logMetadata(record), location}
	index.length++
}

func (index *logIndex) retain(from int, offsetDelta int64) {
	if from < 0 || from > index.length {
		panic("invalid WAL retention boundary")
	}
	index.start += from
	index.length -= from
	drop := index.start / logIndexChunkSize
	clear(index.chunks[:drop])
	index.chunks = index.chunks[drop:]
	index.start %= logIndexChunkSize
	for n := range index.length {
		index.at(n).location.offset += offsetDelta
	}
}

func (index *logIndex) metadata() []logRecord {
	records := make([]logRecord, index.length)
	for n := range records {
		records[n] = index.at(n).record
	}
	return records
}
