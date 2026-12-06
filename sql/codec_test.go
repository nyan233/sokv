package sql

import (
	"bytes"
	"database/sql/driver"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/nyan233/sokv"
)

func codecSchema() *schema {
	return &schema{Version: sqlStorageVersion, Primary: 0, Columns: []column{
		{Name: "id", Kind: "INTEGER", NotNull: true},
		{Name: "text", Kind: "TEXT"},
		{Name: "real", Kind: "REAL"},
		{Name: "boolean", Kind: "BOOLEAN"},
		{Name: "blob", Kind: "BLOB"},
	}}
}
func codecMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestBinaryRowRoundTripAndOwnership(t *testing.T) {
	s := codecSchema()
	for _, row := range [][]driver.Value{
		{int64(math.MinInt64), "中文\x00\n\"\\", math.Copysign(0, -1), true, []byte{0, 255, 1}},
		{int64(math.MaxInt64), "", math.MaxFloat64, false, []byte{}},
		{int64(0), nil, nil, nil, nil},
		{int64(1), "positive", math.SmallestNonzeroFloat64, true, bytes.Repeat([]byte{1, 2, 255}, 5000)},
	} {
		encoded, err := encodeRow(s, slices.Clone(row))
		codecMust(t, err)
		got, err := decodeRow(s, encoded)
		codecMust(t, err)
		if !reflect.DeepEqual(got, row) {
			t.Fatalf("got %#v, want %#v", got, row)
		}
		if v, ok := row[2].(float64); ok && math.Float64bits(got[2].(float64)) != math.Float64bits(v) {
			t.Fatal("REAL bit pattern changed")
		}
		clear(encoded)
		if !reflect.DeepEqual(got, row) {
			t.Fatal("decoded values alias the input record")
		}
		if blob, ok := got[4].([]byte); ok && len(blob) > 0 {
			blob[0] ^= 0xff
			if bytes.Equal(blob, row[4].([]byte)) {
				t.Fatal("BLOB aliases original input")
			}
		}
	}
	// Explicit NULL and empty BLOB remain distinct even when defaults are used.
	row := []driver.Value{int64(1), nil, nil, nil, []byte(nil)}
	encoded, err := encodeRow(s, row)
	codecMust(t, err)
	got, err := decodeRow(s, encoded)
	codecMust(t, err)
	if got[4] != nil {
		t.Fatalf("nil BLOB should normalize to NULL: %#v", got[4])
	}
}

func TestBinaryRowGoldenAndNullBitmap(t *testing.T) {
	s := &schema{Version: sqlStorageVersion, Primary: 0, Columns: []column{{Name: "id", Kind: "INTEGER", NotNull: true}, {Name: "name", Kind: "TEXT"}, {Name: "blob", Kind: "BLOB"}}}
	encoded, err := encodeRow(s, []driver.Value{int64(-2), nil, []byte{0, 255}})
	codecMust(t, err)
	if got := hex.EncodeToString(encoded); got != "534b5202030002feffffffffffffff0200000000ff" {
		t.Fatalf("format changed: %s", got)
	}
	wide := &schema{Version: sqlStorageVersion, Primary: 0, Columns: make([]column, 256)}
	values := make([]driver.Value, 256)
	for i := range wide.Columns {
		wide.Columns[i] = column{Kind: "INTEGER"}
		if i%3 == 0 {
			values[i] = int64(i)
		}
	}
	encoded, err = encodeRow(wide, values)
	codecMust(t, err)
	got, err := decodeRow(wide, encoded)
	codecMust(t, err)
	if !reflect.DeepEqual(got, values) {
		t.Fatal("NULL bitmap crossed byte/256-column boundary incorrectly")
	}
}

func TestBinarySchemaDefaults(t *testing.T) {
	s := codecSchema()
	s.Indexes = []indexSchema{{name: "by_text", columns: []int{1}}, {name: "by_real_blob", columns: []int{2, 4}, unique: true}}
	s.Columns[1].HasDefault = true
	s.Columns[1].Default = nil
	s.Columns[2].HasDefault = true
	s.Columns[2].Default = math.Copysign(0, -1)
	s.Columns[3].HasDefault = true
	s.Columns[3].Default = false
	s.Columns[4].HasDefault = true
	s.Columns[4].Default = []byte{}
	encoded, err := encodeSchema(s)
	codecMust(t, err)
	decoded, err := decodeSchema(encoded)
	codecMust(t, err)
	if !reflect.DeepEqual(decoded, s) {
		t.Fatalf("schema round trip: %#v", decoded)
	}
	if decoded.Columns[0].HasDefault || !decoded.Columns[1].HasDefault || decoded.Columns[1].Default != nil {
		t.Fatal("absent default and DEFAULT NULL confused")
	}
	if !math.Signbit(decoded.Columns[2].Default.(float64)) {
		t.Fatal("default negative zero lost")
	}
	clear(encoded)
	if !reflect.DeepEqual(decoded, s) {
		t.Fatal("decoded schema aliases input")
	}
	bad := *s
	bad.Columns = slices.Clone(s.Columns)
	bad.Columns[0].HasDefault = true
	if _, err := encodeSchema(&bad); !errors.Is(err, ErrConstraint) {
		t.Fatalf("NOT NULL DEFAULT NULL: %v", err)
	}
	bad.Columns = slices.Clone(s.Columns)
	bad.Columns[1].Name = "id"
	if _, err := encodeSchema(&bad); !errors.Is(err, ErrConstraint) {
		t.Fatalf("duplicate columns: %v", err)
	}
}

func TestBinaryDecoderRejectsMalformedRecords(t *testing.T) {
	s := codecSchema()
	s.Indexes = []indexSchema{{name: "by_text_real", columns: []int{1, 2}, unique: true}}
	row, err := encodeRow(s, []driver.Value{int64(7), "text", 1.25, true, []byte{1, 2}})
	codecMust(t, err)
	catalog, err := encodeSchema(s)
	codecMust(t, err)
	for i := range len(row) {
		if _, err := decodeRow(s, row[:i]); !errors.Is(err, sokv.ErrCorrupt) {
			t.Fatalf("row prefix %d: %v", i, err)
		}
	}
	for i := range len(catalog) {
		if _, err := decodeSchema(catalog[:i]); !errors.Is(err, sokv.ErrCorrupt) {
			t.Fatalf("schema prefix %d: %v", i, err)
		}
	}
	for _, data := range [][]byte{append(bytes.Clone(row), 0), func() []byte { b := bytes.Clone(row); b[6] |= 0x80; return b }(), func() []byte { b := bytes.Clone(row); b[6] |= 1; return b }(), func() []byte { b := bytes.Clone(row); binary.LittleEndian.PutUint32(b[15:], math.MaxUint32); return b }(), func() []byte { b := bytes.Clone(row); b[19] = 255; return b }(), func() []byte {
		b := bytes.Clone(row)
		binary.LittleEndian.PutUint64(b[23:], math.Float64bits(math.Inf(1)))
		return b
	}(), func() []byte { b := bytes.Clone(row); b[31] = 2; return b }()} {
		if _, err := decodeRow(s, data); !errors.Is(err, sokv.ErrCorrupt) {
			t.Fatalf("accepted bad row %x: %v", data, err)
		}
	}
	for _, data := range [][]byte{append(bytes.Clone(catalog), 0), func() []byte { b := bytes.Clone(catalog); b[6] = 255; return b }(), func() []byte { b := bytes.Clone(catalog); b[8] = 255; return b }(), func() []byte { b := bytes.Clone(catalog); b[11] = 0xff; return b }(), func() []byte { b := bytes.Clone(catalog); b[12] = 0x80; return b }()} {
		if _, err := decodeSchema(data); !errors.Is(err, sokv.ErrCorrupt) {
			t.Fatalf("accepted bad schema %x: %v", data, err)
		}
	}
	if _, err := decodeSchema([]byte(`{"Version":1,"Columns":[],"Primary":0}`)); !errors.Is(err, ErrStorageFormat) {
		t.Fatal(err)
	}
	if _, err := decodeRow(s, []byte(`[7,"text",1.25,true,"AQI="]`)); !errors.Is(err, ErrStorageFormat) {
		t.Fatal(err)
	}
	unknown := bytes.Clone(row)
	unknown[3] = 99
	if _, err := decodeRow(s, unknown); !errors.Is(err, ErrStorageFormat) {
		t.Fatal(err)
	}
	legacy := bytes.Clone(catalog)
	legacy[3] = 2
	if _, err := decodeSchema(legacy); !errors.Is(err, ErrStorageFormat) {
		t.Fatal(err)
	}
	for _, change := range []func([]byte){
		func(data []byte) { data[len(data)-7] = 2 }, // Unsupported uniqueness flag.
		func(data []byte) { binary.LittleEndian.PutUint16(data[len(data)-6:], 0) },
		func(data []byte) { binary.LittleEndian.PutUint16(data[len(data)-2:], 1) }, // Repeated ordinal.
		func(data []byte) { binary.LittleEndian.PutUint16(data[len(data)-2:], 5) },
	} {
		data := bytes.Clone(catalog)
		change(data)
		if _, err := decodeSchema(data); !errors.Is(err, sokv.ErrCorrupt) {
			t.Fatalf("accepted invalid index descriptor: %v", err)
		}
	}
}

func TestBinaryRowSizeLimit(t *testing.T) {
	s := &schema{Version: sqlStorageVersion, Primary: 0, Columns: []column{{Name: "id", Kind: "INTEGER", NotNull: true}, {Name: "blob", Kind: "BLOB"}}}
	blob := make([]byte, sokv.MaxValueSize-19)
	blob[len(blob)-1] = 255
	data, err := encodeRow(s, []driver.Value{int64(1), blob})
	codecMust(t, err)
	if len(data) != sokv.MaxValueSize {
		t.Fatal(len(data))
	}
	decoded, err := decodeRow(s, data)
	codecMust(t, err)
	if !bytes.Equal(decoded[1].([]byte), blob) {
		t.Fatal("maximum BLOB round trip")
	}
	if _, err := encodeRow(s, []driver.Value{int64(1), append(blob, 0)}); !errors.Is(err, ErrConstraint) {
		t.Fatal(err)
	}
	if _, err := encodeRow(s, nil); !errors.Is(err, ErrConstraint) {
		t.Fatal(err)
	}
}

func TestAutoIncrementSchemaVersionCompatibility(t *testing.T) {
	// Fixed catalog emitted by v3: one NOT NULL INTEGER primary key named id.
	legacy := []byte{'S', 'K', 'S', 3, 1, 0, 0, 0, 2, 'i', 'd', 1, 1, 0, 0}
	s, err := decodeSchema(legacy)
	codecMust(t, err)
	if s.Version != sqlStorageVersion || s.Primary != 0 || s.Columns[0].AutoIncrement {
		t.Fatalf("legacy catalog changed meaning: %+v", s)
	}
	s.Columns[0].AutoIncrement = true
	encoded, err := encodeSchema(s)
	codecMust(t, err)
	decoded, err := decodeSchema(encoded)
	codecMust(t, err)
	if encoded[3] != sqlStorageVersion || !reflect.DeepEqual(s, decoded) {
		t.Fatalf("AUTO_INCREMENT catalog round trip: %+v", decoded)
	}
	for _, change := range []func([]byte){
		func(data []byte) { data[3] = 3 }, // Old catalog cannot carry new flags.
		func(data []byte) { data[12] |= 16 },
		func(data []byte) { data[11] = 3 }, // TEXT cannot auto increment.
	} {
		data := bytes.Clone(encoded)
		change(data)
		if _, err := decodeSchema(data); !errors.Is(err, sokv.ErrCorrupt) {
			t.Fatalf("accepted invalid auto-increment descriptor: %v", err)
		}
	}
}

func evolvedCodecSchema() *schema {
	s := codecSchema()
	s.layout()
	s.Bucket = "original_table"
	stamp := time.Date(2026, 12, 6, 1, 2, 3, 123456789, time.UTC)
	s.Columns = append(s.Columns, column{Name: "created", Kind: "TIMESTAMP", HasDefault: true, Default: stamp})
	s.Slots = append(s.Slots, len(s.Physical))
	s.Physical = append(s.Physical, column{Kind: "TIMESTAMP", Default: stamp})
	return s
}

func TestBinaryEvolvedSchemaAndOldRow(t *testing.T) {
	s := evolvedCodecSchema()
	catalog, err := encodeSchema(s)
	codecMust(t, err)
	decoded, err := decodeSchema(catalog)
	codecMust(t, err)
	if !reflect.DeepEqual(decoded, s) {
		t.Fatal("layout/default changed")
	}
	values := []driver.Value{int64(1), "old", 0.5, false, []byte{0}}
	row, err := encodeRow(codecSchema(), values)
	codecMust(t, err)
	got, err := decodeRow(decoded, row)
	codecMust(t, err)
	if !reflect.DeepEqual(got, append(values, s.Columns[5].Default)) {
		t.Fatal(got)
	}
	for i := range len(catalog) {
		if _, err := decodeSchema(catalog[:i]); !errors.Is(err, sokv.ErrCorrupt) {
			t.Fatalf("layout prefix %d: %v", i, err)
		}
	}
}

func FuzzBinaryStorage(f *testing.F) {
	s := codecSchema()
	evolved := evolvedCodecSchema()
	row, _ := encodeRow(s, []driver.Value{int64(math.MinInt64), "测试", 0.5, true, []byte{0, 255}})
	catalog, _ := encodeSchema(s)
	layoutCatalog, _ := encodeSchema(evolved)
	timestampRow, _ := encodeRow(evolved, []driver.Value{int64(1), "new", 0.5, true, []byte{}, time.Time{}})
	f.Add(row)
	f.Add(catalog)
	f.Add(layoutCatalog)
	f.Add(timestampRow)
	f.Add([]byte("SKR\x02"))
	f.Add([]byte("SKS\x03"))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 65536 {
			return
		}
		if row, err := decodeRow(s, data); err == nil {
			encoded, err := encodeRow(s, row)
			codecMust(t, err)
			if !bytes.Equal(encoded, data) {
				t.Fatal("noncanonical row accepted")
			}
		}
		if row, err := decodeRow(evolved, data); err == nil {
			encoded, err := encodeRow(evolved, row)
			codecMust(t, err)
			decoded, err := decodeRow(evolved, encoded)
			codecMust(t, err)
			if !reflect.DeepEqual(decoded, row) {
				t.Fatal("evolved row did not round trip")
			}
		}
		if schema, err := decodeSchema(data); err == nil {
			encoded, err := encodeSchema(schema)
			codecMust(t, err)
			if data[3] == sqlStorageVersion && !bytes.Equal(encoded, data) {
				t.Fatal("noncanonical schema accepted")
			}
		}
	})
}
