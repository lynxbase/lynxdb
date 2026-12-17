package part

import (
	"encoding/binary"
	"testing"
)

// A writer writes the plain version unless it may give the part
// dictionaries, and a part of that version has none.
func TestWritersNameTheVersionOfTheirDictionaries(t *testing.T) {
	t.Parallel()
	docs := accountDocs(400, 40, 7, 5)
	for _, tc := range []struct {
		opts Options
		want uint32
	}{{Options{}, plainVersion}, {Options{Dictionary: true}, formatVersion}} {
		p := buildPart(t, docs, 128, tc.opts)
		written := p.data
		head, trailer := binary.LittleEndian.Uint32(written[4:]), binary.LittleEndian.Uint32(written[len(written)-8:])
		if head != tc.want || trailer != tc.want {
			t.Fatalf("a writer with %+v writes version %d and ends on %d, want %d", tc.opts, head, trailer, tc.want)
		}
		checkDocs(t, p, docs)
		if tc.want == plainVersion && p.Shares() {
			t.Fatal("a part of the plain version has a dictionary")
		}
	}
}

func TestOpenRefusesOtherVersions(t *testing.T) {
	t.Parallel()
	data := buildPart(t, accountDocs(50, 5, 0, 0), 128, Options{}).data
	for _, version := range []uint32{prevPlainVersion - 1, formatVersion + 1} {
		other := append([]byte(nil), data...)
		binary.LittleEndian.PutUint32(other[4:], version)
		binary.LittleEndian.PutUint32(other[len(other)-8:], version)
		if _, err := Open(other); err != ErrCorrupt {
			t.Fatalf("a part of version %d: %v", version, err)
		}
	}
	// The trailer names the version of the header.
	for _, header := range []uint32{formatVersion, prevPlainVersion, prevFormatVersion} {
		mixed := append([]byte(nil), data...)
		binary.LittleEndian.PutUint32(mixed[4:], header)
		if _, err := Open(mixed); err != ErrCorrupt {
			t.Fatalf("a part whose header names %d and trailer names %d: %v", header, plainVersion, err)
		}
	}
}
