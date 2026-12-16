package part

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestStampsSpellBackAsParsed(t *testing.T) {
	t.Parallel()
	for _, v := range []string{
		"2024-11-21T16:25:48.470Z", "2024-02-29T00:00:00Z", "1999-12-31T23:59:59.999999+02:00",
		"0001-01-01T00:00:00.1Z", "2261-12-31T23:59:59.123456789-11:30", "1969-07-20T20:17:40.000Z",
	} {
		frac, zone, ok := stampLayout([]byte(v))
		if !ok {
			t.Fatalf("%s is no stamp", v)
		}
		x, ok := parseStamp([]byte(v), frac, zone)
		if !ok {
			t.Fatalf("%s does not parse", v)
		}
		s := stampSpeller{frac: frac, zone: zone}
		out := make([]byte, len(v))
		if s.put(out, x); string(out) != v {
			t.Fatalf("%s spells back as %s", v, out)
		}
	}
	for _, v := range []string{
		"2023-02-29T00:00:00Z", "2024-13-01T00:00:00Z", "2024-11-21T24:00:00Z", "2024-11-21T16:25:60Z",
		"2024-11-21 16:25:48Z", "9999-12-31T23:59:59.123456789Z",
	} {
		frac, zone, ok := stampLayout([]byte(v))
		if _, parsed := parseStamp([]byte(v), frac, zone); ok && parsed {
			t.Fatalf("%s parses", v)
		}
	}
}

// stampDocs returns rows documents some seconds apart whose key holds the
// time the row was made at in milliseconds and whose stamp holds that time
// as RFC 3339, a few of them in other layouts, long before or no times.
func stampDocs(rows int, r *rand.Rand) []string {
	docs := make([]string, 0, rows)
	us := int64(1732206349000000)
	for i := 0; i < rows; i++ {
		us += r.Int63n(3000000)
		made := us - r.Int63n(60e6)
		at := time.UnixMicro(made).UTC()
		stamp := at.Format("2006-01-02T15:04:05.000Z")
		switch r.Intn(100) {
		case 0:
			stamp = at.Format("2006-01-02T15:04:05Z")
		case 1:
			stamp = at.Format("2006-01-02T15:04:05.000000+00:00")
		case 2:
			stamp = at.Add(-400 * 24 * time.Hour).Format("2006-01-02T15:04:05.000Z")
		case 3:
			stamp = "not a time"
		}
		key := timedKey("234567abcdefghijklmnopqrstuvwxyz", 5, 13, uint64(made)<<10|uint64(r.Intn(32)))
		docs = append(docs, fmt.Sprintf(`{"us":%d,"key":%q,"stamp":%q}`, us, key, stamp))
	}

	return docs
}

func TestStampsRoundTripAndFollowTheirKeys(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(9))
	docs := stampDocs(9000, r)
	p, err := Open(encodeNDJSON(t, []byte(strings.Join(docs, "\n")+"\n"), 4096, Options{}, "us"))
	if err != nil {
		t.Fatal(err)
	}
	got, _ := readAll(t, p)
	for i := range docs {
		if !sameJSON(t, got[i], docs[i]) {
			t.Fatalf("row %d\n got  %s\n want %s", i, got[i], docs[i])
		}
	}
	var u Usage
	if err := p.AddUsage(&u, anyPath); err != nil {
		t.Fatal(err)
	}
	c := u.Columns[ColumnKey{"stamp", vec.KindString}]
	if c.Encodings["timed"] == nil || c.Sections["unparsed"] != nil {
		t.Fatalf("stamps: encodings %v, sections %v", c.Encodings, c.Sections)
	}
	t.Logf("stamps: %.2f bytes a value", float64(c.ChunkBytes)/float64(c.Values))
	var b Block
	id, _ := p.PathID("stamp")
	for i := 0; i < p.NumBlocks(); i++ {
		if err := p.OpenBlock(i, &b); err != nil {
			t.Fatal(err)
		}
		ref, _ := b.Column(id, vec.KindString)
		var v timedValues
		chunk, _ := b.timedChunk(ref)
		if ref.enc != encTimed {
			continue
		}
		if _, ok := readTimedHead(chunk, ref.Count, &v, false); !ok || v.form != formStamp || v.refKind != refColumn {
			t.Fatalf("block %d: stamps of form %d follow reference %d", i, v.form, v.refKind)
		}
	}
}

// canonicalDocs returns rows whose time is in ns, and stamps written as a
// load writes them: the row time, the row time in milliseconds, a time of
// its own, a sparse one, and a few that are not canonical.
func canonicalDocs(rows int, r *rand.Rand) []string {
	base := time.Date(2025, 9, 23, 0, 0, 0, 0, time.UTC).UnixNano()
	times := make([]int64, rows)
	for i := range times {
		ns := base + int64(i)*7_919_011 + r.Int63n(1_000)
		// Some rows fall on whole seconds and milliseconds, whose stamps
		// are shorter.
		switch i % 97 {
		case 0:
			ns -= ns % 1e9
		case 1:
			ns -= ns % 1e6
		}
		times[i] = ns
	}
	// A part holds its rows in the order of their times.
	slices.Sort(times)
	var docs []string
	for i, ns := range times {
		at := string(timestamp.AppendRFC3339(nil, ns))
		ms := string(timestamp.AppendRFC3339(nil, ns-ns%1e6))
		other := string(timestamp.AppendRFC3339(nil, ns-r.Int63n(86400e9)))
		doc := fmt.Sprintf(`{"ts":%d,"Timestamp":%q,"TimestampTime":%q,"seen":%q`, ns, at, ms, other)
		if i%3 == 0 {
			doc += fmt.Sprintf(`,"sparse":%q`, at)
		}
		if i%101 == 0 {
			// A padded fraction and a zone are not canonical.
			doc += `,"odd":"2025-09-23T00:00:00.120Z"`
		}

		docs = append(docs, doc+"}")
	}

	return docs
}

func TestCanonicalStampsCostNextToNothing(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(11))
	docs := canonicalDocs(20000, r)
	p, err := Open(encodeNDJSON(t, []byte(strings.Join(docs, "\n")+"\n"), 4096, Options{}, "ts"))
	if err != nil {
		t.Fatal(err)
	}
	got, times := readAll(t, p)
	for i, doc := range docs {
		var want map[string]any
		dec := json.NewDecoder(strings.NewReader(doc))
		dec.UseNumber()
		if err := dec.Decode(&want); err != nil {
			t.Fatal(err)
		}
		if at, _ := want["ts"].(json.Number).Int64(); times[i] != at {
			t.Fatalf("row %d at %d, want %d", i, times[i], at)
		}
		text, _ := json.Marshal(want)
		if !sameJSON(t, got[i], string(text)) {
			t.Fatalf("row %d\n got  %s\n want %s", i, got[i], text)
		}
	}
	var u Usage
	if err := p.AddUsage(&u, anyPath); err != nil {
		t.Fatal(err)
	}
	for path, most := range map[string]float64{"Timestamp": 0.1, "TimestampTime": 0.1, "sparse": 0.2, "seen": 6} {
		c := u.Columns[ColumnKey{path, vec.KindString}]
		perValue := float64(c.ChunkBytes) / float64(c.Values)
		if c.Encodings["timed"] == nil || perValue > most {
			t.Fatalf("%s: encodings %v, %.3f bytes a value, want timed under %.1f", path, c.Encodings, perValue, most)
		}
		t.Logf("%s: %.3f bytes a value", path, perValue)
	}
	checkCanonicalReads(t, p)
}

// checkCanonicalReads decodes the stamps of every block whole, by row and
// a few rows at a time, and requires the same strings each way.
func checkCanonicalReads(t *testing.T, p *Part) {
	t.Helper()
	var b Block
	for i := 0; i < p.NumBlocks(); i++ {
		if err := p.OpenBlock(i, &b); err != nil {
			t.Fatal(err)
		}
		for _, path := range []string{"Timestamp", "TimestampTime", "sparse", "seen"} {
			id, _ := p.PathID(path)
			ref, ok := b.Column(id, vec.KindString)
			if !ok {
				t.Fatalf("block %d has no %s", i, path)
			}
			var byValue, byRow, picked vec.Column
			if err := b.DecodeValues(ref, &byValue); err != nil {
				t.Fatal(err)
			}
			if err := b.Decode(ref, &byRow); err != nil {
				t.Fatal(err)
			}
			if size := b.dataSize(ref); size != 0 && int(size) != len(byValue.Data) {
				t.Fatalf("block %d %s: %d bytes, the chunk says %d", i, path, len(byValue.Data), size)
			}
			var rows []uint32
			for row := 3; row < b.Rows; row += 61 {
				rows = append(rows, uint32(row))
			}
			if err := b.DecodeRows(ref, rows, &picked); err != nil {
				t.Fatal(err)
			}
			for _, row := range rows {
				if byRow.IsValid(int(row)) != picked.IsValid(int(row)) ||
					byRow.IsValid(int(row)) && !bytes.Equal(byRow.Bytes(int(row)), picked.Bytes(int(row))) {
					t.Fatalf("block %d %s row %d: %q whole, %q picked", i, path, row, byRow.Bytes(int(row)), picked.Bytes(int(row)))
				}
			}
		}
	}
}

func TestDigits8SpellsEveryNumber(t *testing.T) {
	t.Parallel()
	var out [8]byte
	for n := uint64(0); n < 1e8; n += 1 + n%7919 {
		binary.LittleEndian.PutUint64(out[:], digits8(n)|asciiDigits)
		if want := fmt.Sprintf("%08d", n); string(out[:]) != want {
			t.Fatalf("%d: %s, want %s", n, out[:], want)
		}
	}
}

// Stamps of three fraction digits stay in their fixed layout, whose
// values that end in zero no canonical layout takes, though a sample of
// them may hold none.
func TestFixedStampsKeepTheirLayout(t *testing.T) {
	t.Parallel()
	base := time.Date(2025, 9, 23, 0, 0, 0, 0, time.UTC)
	var docs []string
	for i := range 8192 {
		ms := i*7 + 1
		if i%640 == 0 {
			ms = i * 10
		}
		at := base.Add(time.Duration(ms) * time.Millisecond)
		docs = append(docs, fmt.Sprintf(`{"ts":%d,"stamp":%q}`, at.UnixNano(), at.Format("2006-01-02T15:04:05.000Z")))
	}
	p, err := Open(encodeNDJSON(t, []byte(strings.Join(docs, "\n")+"\n"), 4096, Options{}, "ts"))
	if err != nil {
		t.Fatal(err)
	}
	got, _ := readAll(t, p)
	var b Block
	id, _ := p.PathID("stamp")
	for i := 0; i < p.NumBlocks(); i++ {
		if err := p.OpenBlock(i, &b); err != nil {
			t.Fatal(err)
		}
		ref, _ := b.Column(id, vec.KindString)
		chunk, _ := b.timedChunk(ref)
		var v timedValues
		if _, ok := readTimedHead(chunk, ref.Count, &v, false); ref.enc != encTimed || !ok || v.form != formStamp || v.frac != 3 || len(v.excIndex) != 0 {
			t.Fatalf("block %d: encoding %d, form %d, fraction %d, %d exceptions", i, ref.enc, v.form, v.frac, len(v.excIndex))
		}
	}
	for i, doc := range docs {
		var want map[string]any
		if err := json.Unmarshal([]byte(doc), &want); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(got[i], want["stamp"].(string)) {
			t.Fatalf("row %d: %s, want %s", i, got[i], want["stamp"])
		}
	}
}

func TestCanonicalStampsSpellBackAsParsed(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(12))
	for range 200000 {
		ns := r.Int63n(9e18) - 4e18
		switch r.Intn(4) {
		case 0:
			ns -= ns % 1e9
		case 1:
			ns -= ns % 1e3
		}
		text := timestamp.AppendRFC3339(nil, ns)
		if got, ok := parseCanonical(text, 9); ok != (len(text) <= maxCanonical) || ok && got != ns {
			t.Fatalf("%s: %d %v, want %d", text, got, ok, ns)
		}
		if len(text) > maxCanonical {
			continue
		}
		// At a precision of p digits the stamp spells the time cut to it.
		p := r.Intn(10)
		cut := ns - ((ns%pow10[9-p])+pow10[9-p])%pow10[9-p]
		want := timestamp.AppendRFC3339(nil, cut)
		x, ok := parseCanonical(want, p)
		sp := stampSpeller{frac: p, zone: []byte("Z")}
		var out [maxCanonical]byte
		if n := sp.putCanonical(out[:], x); !ok || string(out[:n]) != string(want) {
			t.Fatalf("%s at %d digits: parsed %v, spelled %s", want, p, ok, out[:n])
		}
	}
	for _, s := range []string{"2025-09-23T00:00:00.120Z", "2025-09-23T00:00:00.0Z", "2025-09-23T00:00:00+00:00", "2025-09-23 00:00:00Z", "2025-02-30T00:00:00Z"} {
		if _, ok := parseCanonical([]byte(s), 9); ok {
			t.Fatalf("%s parsed as canonical", s)
		}
	}
	// Beyond the years of nanoseconds in an int64, coarser stamps hold.
	sp := stampSpeller{frac: 3, zone: []byte("Z")}
	for _, s := range []string{"0001-01-01T00:00:00Z", "9999-12-31T23:59:59.999Z", "1500-06-15T12:00:00.5Z"} {
		x, ok := parseCanonical([]byte(s), 3)
		var out [maxCanonical]byte
		if n := sp.putCanonical(out[:], x); !ok || string(out[:n]) != s {
			t.Fatalf("%s: parsed %v, spelled %s", s, ok, out[:n])
		}
	}
}

// BenchmarkCanonicalStamps decodes nanosecond stamps that follow the row
// times.
func BenchmarkCanonicalStamps(b *testing.B) {
	docs := canonicalDocs(65536, rand.New(rand.NewSource(13)))
	p, err := Open(encodeNDJSON(b, []byte(strings.Join(docs, "\n")+"\n"), 16384, Options{}, "ts"))
	if err != nil {
		b.Fatal(err)
	}
	id, _ := p.PathID("Timestamp")
	var bl Block
	var col vec.Column
	values := 0
	for b.Loop() {
		for i := 0; i < p.NumBlocks(); i++ {
			if err := p.OpenBlock(i, &bl); err != nil {
				b.Fatal(err)
			}
			ref, _ := bl.Column(id, vec.KindString)
			if err := bl.DecodeValues(ref, &col); err != nil {
				b.Fatal(err)
			}
			values += col.Rows
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(values), "ns/value")
}
