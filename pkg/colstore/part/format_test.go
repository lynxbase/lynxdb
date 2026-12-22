package part

import (
	"encoding/binary"
	"errors"
	"testing"
)

// Every LXPT v1 writer writes formatVersion (1) in both the header and the
// 64-byte trailer, and sets IncompatPartDict only when the part carries shared
// dictionaries.
func TestWritersEmitLXPTV1(t *testing.T) {
	t.Parallel()
	docs := accountDocs(400, 40, 7, 5)
	for _, tc := range []struct {
		name     string
		opts     Options
		wantDict bool
	}{
		{"plain", Options{}, false},
		{"dict", Options{Dictionary: true}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := buildPart(t, docs, 128, tc.opts)
			written := p.data
			headMagic := binary.LittleEndian.Uint32(written[0:])
			headVer := binary.LittleEndian.Uint32(written[4:])
			tr := written[len(written)-trailerSize:]
			trVer := binary.LittleEndian.Uint32(tr[trailerVersionOffset:])
			trMagic := binary.LittleEndian.Uint32(tr[trailerMagicOffset:])
			if headMagic != fileMagic || headVer != formatVersion || trMagic != fileMagic || trVer != formatVersion {
				t.Fatalf("header=(%#x,v%d) trailer=(%#x,v%d), want (%#x,v%d)",
					headMagic, headVer, trMagic, trVer, fileMagic, formatVersion)
			}
			checkDocs(t, p, docs)
			if !tc.wantDict && p.Shares() {
				t.Fatal("a plain part has a dictionary")
			}
			if p.Shares() != (p.IncompatFlags()&IncompatPartDict != 0) {
				t.Fatalf("Shares=%v disagrees with IncompatPartDict (%#x)", p.Shares(), p.IncompatFlags())
			}
			if p.CompatFlags()&CompatColumnKinds == 0 {
				t.Fatalf("CompatColumnKinds missing: compatFlags=%#x", p.CompatFlags())
			}
		})
	}
}

func TestOpenRefusesOtherVersionsAndSkipsOffsetZero(t *testing.T) {
	t.Parallel()
	data := buildPart(t, accountDocs(50, 5, 0, 0), 128, Options{}).data

	// Valid magic + valid trailerCRC with version != 1 returns ErrUnsupportedVersion.
	for _, version := range []uint32{0, 2, 36, 37} {
		other := append([]byte(nil), data...)
		tr := other[len(other)-trailerSize:]
		binary.LittleEndian.PutUint32(tr[trailerVersionOffset:], version)
		binary.LittleEndian.PutUint32(tr[trailerCRCOffset:], trailerChecksum(tr))
		if _, err := Open(other); !errors.Is(err, ErrUnsupportedVersion) {
			t.Fatalf("version %d with valid trailerCRC: got %v, want ErrUnsupportedVersion", version, err)
		}
	}

	// Corrupted version without updated trailerCRC returns ErrCorrupt.
	corrupt := append([]byte(nil), data...)
	binary.LittleEndian.PutUint32(corrupt[len(corrupt)-trailerSize+trailerVersionOffset:], 2)
	if _, err := Open(corrupt); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("version flip without trailerCRC: got %v, want ErrCorrupt", err)
	}

	// Open never reads offset [0, 8), so mutating the header bytes does not fail Open.
	mutHead := append([]byte(nil), data...)
	for i := range headerSize {
		mutHead[i] ^= 0xff
	}
	if _, err := Open(mutHead); err != nil {
		t.Fatalf("mutating offset-0 header failed Open: %v", err)
	}
}
