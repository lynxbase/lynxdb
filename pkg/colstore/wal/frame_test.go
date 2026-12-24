package wal

import (
	"bytes"
	"errors"
	"testing"
)

func TestFrameRoundTripAllCodecs(t *testing.T) {
	codecs := []Codec{CodecNone, CodecLZ4, CodecZstd}
	recs := []Record{
		{
			Index: "logs",
			AtNS:  1700000000123456789,
			Text:  false,
			Since: 1699900000000000000,
			Lines: bytes.Repeat([]byte(`{"msg":"hello world","level":"info","service":"api","code":200}`+"\n"), 16),
		},
		{
			Index: "metrics",
			AtNS:  1700000000999999999,
			Text:  true,
			Since: 0,
			Lines: []byte("plain log line one\nplain log line two\n"),
		},
	}
	seqs := []uint64{100, 101}

	for _, codec := range codecs {
		frame, err := EncodeFrame(nil, codec, seqs, recs, 1700000001000000000)
		if err != nil {
			t.Fatalf("codec=%d EncodeFrame: %v", codec, err)
		}
		hdr, err := DecodeFrameHeader(frame)
		if err != nil {
			t.Fatalf("codec=%d DecodeFrameHeader: %v", codec, err)
		}
		if hdr.Magic != FrameMagic || hdr.Version != FrameVersion {
			t.Fatalf("codec=%d unexpected header magic/ver: %+v", codec, hdr)
		}
		if hdr.FirstWALSeq != 100 || hdr.LastWALSeq != 101 {
			t.Fatalf("codec=%d unexpected seq bounds: %+v", codec, hdr)
		}

		var gotSeqs []uint64
		var gotRecs []Record
		valid, err := DecodeFrames(frame, false, func(_ FrameHeader, seq uint64, rec Record) error {
			gotSeqs = append(gotSeqs, seq)
			cp := rec
			cp.Lines = append([]byte(nil), rec.Lines...)
			gotRecs = append(gotRecs, cp)
			return nil
		})
		if err != nil {
			t.Fatalf("codec=%d DecodeFrames: %v", codec, err)
		}
		if valid != len(frame) {
			t.Fatalf("codec=%d valid=%d want %d", codec, valid, len(frame))
		}
		if len(gotRecs) != len(recs) {
			t.Fatalf("codec=%d got %d records want %d", codec, len(gotRecs), len(recs))
		}
		for i := range recs {
			if gotSeqs[i] != seqs[i] || gotRecs[i].Index != recs[i].Index ||
				gotRecs[i].AtNS != recs[i].AtNS || gotRecs[i].Text != recs[i].Text ||
				gotRecs[i].Since != recs[i].Since || !bytes.Equal(gotRecs[i].Lines, recs[i].Lines) {
				t.Fatalf("codec=%d record %d mismatch:\n got=%+v\nwant=%+v", codec, i, gotRecs[i], recs[i])
			}
		}
	}
}

func TestFrameTornTailCleanTruncation(t *testing.T) {
	rec1 := Record{Index: "a", AtNS: 1, Lines: []byte(`{"n":1}` + "\n")}
	rec2 := Record{Index: "b", AtNS: 2, Lines: bytes.Repeat([]byte(`{"n":2,"pad":"abcdef"}`+"\n"), 20)}
	rec3 := Record{Index: "c", AtNS: 3, Lines: bytes.Repeat([]byte(`{"n":3,"pad":"ghijkl"}`+"\n"), 20)}

	f1, err := EncodeFrame(nil, CodecLZ4, []uint64{1}, []Record{rec1}, 10)
	if err != nil {
		t.Fatal(err)
	}
	f2, err := EncodeFrame(nil, CodecLZ4, []uint64{2}, []Record{rec2}, 20)
	if err != nil {
		t.Fatal(err)
	}
	f3, err := EncodeFrame(nil, CodecLZ4, []uint64{3}, []Record{rec3}, 30)
	if err != nil {
		t.Fatal(err)
	}

	full := append(append(append([]byte(nil), f1...), f2...), f3...)
	prefixLen := len(f1) + len(f2)

	// Cut inside frame 3 header, payload, and trailer.
	cutPoints := []int{
		prefixLen + 1,
		prefixLen + 20,
		prefixLen + frameHeaderSize - 1,
		prefixLen + frameHeaderSize,
		prefixLen + frameHeaderSize + 5,
		len(full) - 4,
		len(full) - 1,
	}
	for _, cut := range cutPoints {
		truncated := full[:cut]
		var seqs []uint64
		valid, err := DecodeFrames(truncated, true, func(_ FrameHeader, seq uint64, _ Record) error {
			seqs = append(seqs, seq)
			return nil
		})
		if err != nil {
			t.Fatalf("cut=%d unexpected error: %v", cut, err)
		}
		if valid != prefixLen {
			t.Fatalf("cut=%d valid=%d want %d", cut, valid, prefixLen)
		}
		if len(seqs) != 2 || seqs[0] != 1 || seqs[1] != 2 {
			t.Fatalf("cut=%d got seqs %v want [1 2]", cut, seqs)
		}

		// With allowTornTail=false (e.g. S3 object), truncation must return ErrCorrupt.
		if _, err := DecodeFrames(truncated, false, nil); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("cut=%d strict mode err=%v want ErrCorrupt", cut, err)
		}
	}

	// Trailing zero-filled preallocation blocks after valid frames truncate cleanly.
	withZeros := append(append([]byte(nil), full[:prefixLen]...), make([]byte, 4096)...)
	valid, err := DecodeFrames(withZeros, true, nil)
	if err != nil {
		t.Fatalf("zero tail unexpected error: %v", err)
	}
	if valid != prefixLen {
		t.Fatalf("zero tail valid=%d want %d", valid, prefixLen)
	}
}

func TestFrameMiddleCorruptionReturnsErrCorrupt(t *testing.T) {
	makeFrame := func(seq uint64) []byte {
		f, err := EncodeFrame(nil, CodecLZ4, []uint64{seq}, []Record{
			{Index: "logs", AtNS: int64(seq), Lines: bytes.Repeat([]byte(`{"k":"value"}`+"\n"), 16)},
		}, int64(seq))
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	f1, f2, f3 := makeFrame(1), makeFrame(2), makeFrame(3)
	full := append(append(append([]byte(nil), f1...), f2...), f3...)

	// Flip a bit in frame 2 header, frame 2 payload, and frame 2 trailer.
	flipOffsets := []int{
		len(f1) + 0,                   // magic
		len(f1) + 12,                  // FirstWALSeq
		len(f1) + 41,                  // HeaderCRC32C
		len(f1) + frameHeaderSize + 3, // compressed payload
		len(f1) + len(f2) - 2,         // PayloadCRC32C
	}
	for _, off := range flipOffsets {
		corrupt := append([]byte(nil), full...)
		corrupt[off] ^= 0x01
		_, err := DecodeFrames(corrupt, true, nil)
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("flip at offset %d: err=%v want ErrCorrupt", off, err)
		}
	}
}
