package manifest

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"reflect"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

func makeTestPartEntry(i int) PartEntry {
	var sum [32]byte
	if i%5 == 0 {
		sum = sha256.Sum256([]byte(fmt.Sprintf("part-%d", i)))
	}

	return PartEntry{
		PartID:    uint64(i + 1),
		Key:       fmt.Sprintf("parts/%s.part", NewULIDAt(1700000000000+uint64(i))),
		ETag:      fmt.Sprintf("%016x%016x", uint64(i)*0x9e3779b97f4a7c15, uint64(i+7)*0xbf58476d1ce4e5b9),
		SHA256:    sum,
		Location:  Location(i % 3),
		Size:      uint64(1<<20 + i*4096),
		Run:       uint64(i/4 + 1),
		Tier:      i % 4,
		Partition: int64(i%10 - 5),
		Rows:      uint64(100000 + i*17),
		RawBytes:  uint64(50<<20 + i*1024),
		MinTime:   1700000000000000000 + int64(i)*1_000_000_000,
		MaxTime:   1700000000000000000 + int64(i+1)*1_000_000_000,
		Tail: TailHint{
			FooterOff: uint64(900000 + i*100),
			FooterLen: uint64(16384 + i),
			DirsOff:   uint64(850000 + i*100),
			DirsLen:   uint64(50000),
		},
	}
}

func TestLXMFCodecRoundTripRawAndZstd(t *testing.T) {
	t.Parallel()

	wid := NewUUIDv7()
	nonce := NewUUIDv7()

	for _, compress := range []bool{false, true} {
		name := "raw"
		if compress {
			name = "zstd"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			parts := make([]PartEntry, 128)
			for i := range parts {
				parts[i] = makeTestPartEntry(i)
				if parts[i].Location == LocationS3 {
					parts[i].TimeFolds = "\x01\x02ts\x11\x03msg\xff"
				}
			}
			parts[2].Impacts = &ImpactRef{ETag: "impact-tag", Size: 32768, Tail: 4096}
			parts[5].DeferredIndexes = true
			parts[127].DeferredIndexes = true
			want := DeltaRecord{
				Seq:             512,
				ParentSeq:       511,
				WriterEpoch:     7,
				WriterID:        wid,
				CommitNonce:     nonce,
				CommittedAtMs:   1735000000123,
				WALWatermarkSeq: 4096,
				GCWatermarkSeq:  256,
				NextRunID:       99,
				IsCheckpoint:    compress,
				IsFenceOnly:     false,
				Add:             parts,
				Remove: []RetiredEntry{
					{Key: "parts/old1.part", Location: LocationS3, Size: 123456, RetiredAtMs: 1734999999000, RetiredAtSeq: 512},
				},
				PendingGC: []RetiredEntry{
					{Key: "parts/pending1.part", Location: LocationS3, Size: 654321, RetiredAtMs: 1734990000000, RetiredAtSeq: 500},
				},
				PurgedGCKeys: []string{"parts/purged0.part", "parts/purged1.part"},
				Extensions: []Extension{
					{Tag: ExtTagLoadLedgerEntry, Value: []byte(`{"uri":"s3://b/f.parquet","etag":"abc","rows":500}`)},
					{Tag: ExtTagDeleteMeta, Value: []byte{0x01, 0x02, 0x03, 0x04}},
				},
			}

			buf, err := EncodeRecord(nil, &want, compress)
			if err != nil {
				t.Fatalf("EncodeRecord: %v", err)
			}
			got, err := DecodeRecord(buf)
			if err != nil {
				t.Fatalf("DecodeRecord: %v", err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, want)
			}
		})
	}
}

func TestLXMFCodecExtensionsOptionalVsMandatory(t *testing.T) {
	t.Parallel()

	// Optional unknown tag (even: bit0 == 0) must be skipped by length without error.
	recOpt := DeltaRecord{
		Seq:         1,
		WriterEpoch: 1,
		Extensions: []Extension{
			{Tag: ExtTagLoadLedgerEntry, Value: []byte("load-1")},
			{Tag: 4, Value: []byte("future-optional-payload")},
			{Tag: ExtTagDeleteMeta, Value: []byte("del-1")},
			{Tag: 100, Value: []byte("another-optional")},
		},
	}
	raw, err := EncodeRecord(nil, &recOpt, false)
	if err != nil {
		t.Fatalf("EncodeRecord optional: %v", err)
	}
	got, err := DecodeRecord(raw)
	if err != nil {
		t.Fatalf("DecodeRecord optional: %v", err)
	}
	if len(got.Extensions) != 2 || got.Extensions[0].Tag != ExtTagLoadLedgerEntry || got.Extensions[1].Tag != ExtTagDeleteMeta {
		t.Fatalf("unexpected decoded extensions: %+v", got.Extensions)
	}

	// Mandatory unknown tag (odd: bit0 == 1) must fail with ErrUnsupportedExtension.
	recMand := DeltaRecord{
		Seq:         2,
		ParentSeq:   1,
		WriterEpoch: 1,
		Extensions: []Extension{
			{Tag: 3, Value: []byte("mandatory-future-feature")},
		},
	}
	rawMand, err := EncodeRecord(nil, &recMand, true)
	if err != nil {
		t.Fatalf("EncodeRecord mandatory: %v", err)
	}
	if _, err := DecodeRecord(rawMand); !errors.Is(err, ErrUnsupportedExtension) {
		t.Fatalf("DecodeRecord mandatory: got %v, want ErrUnsupportedExtension", err)
	}
}

func TestLXMFCodecWALCommittedSeqsRoundTrip(t *testing.T) {
	t.Parallel()

	rec := DeltaRecord{
		Seq:             1,
		WriterEpoch:     1,
		WALWatermarkSeq: 100,
		Extensions:      []Extension{EncodeWALCommittedSeqs([]uint64{105, 102, 105, 110})},
	}
	raw, err := EncodeRecord(nil, &rec, false)
	if err != nil {
		t.Fatalf("EncodeRecord: %v", err)
	}
	got, err := DecodeRecord(raw)
	if err != nil {
		t.Fatalf("DecodeRecord: %v", err)
	}
	above := DecodeWALCommittedSeqs(got.Extensions, got.WALWatermarkSeq)
	for _, want := range []uint64{102, 105, 110} {
		if _, ok := above[want]; !ok {
			t.Fatalf("decoded WAL committed seqs %v missing %d", above, want)
		}
	}
	if len(above) != 3 {
		t.Fatalf("decoded WAL committed seqs len = %d want 3 (%v)", len(above), above)
	}

	snap, _, _, err := ParseLog(raw)
	if err != nil {
		t.Fatalf("ParseLog: %v", err)
	}
	aboveSnap := DecodeWALCommittedSeqs(snap.Extensions, snap.WALWatermarkSeq)
	if len(aboveSnap) != 3 {
		t.Fatalf("ParseLog WAL committed seqs = %v want 3 entries", aboveSnap)
	}
}

func TestLXMFCodecBitFlipCorruptionDetection(t *testing.T) {
	t.Parallel()

	for _, compress := range []bool{false, true} {
		rec := DeltaRecord{
			Seq:           42,
			ParentSeq:     41,
			WriterEpoch:   3,
			WriterID:      NewUUIDv7(),
			CommitNonce:   NewUUIDv7(),
			CommittedAtMs: 1735000000000,
			IsCheckpoint:  compress,
			Add:           []PartEntry{makeTestPartEntry(0), makeTestPartEntry(1)},
		}
		buf, err := EncodeRecord(nil, &rec, compress)
		if err != nil {
			t.Fatalf("EncodeRecord(compress=%v): %v", compress, err)
		}

		// Flip every byte in the encoded record and verify deterministic ErrCorrupt.
		for i := range buf {
			corrupt := bytes.Clone(buf)
			corrupt[i] ^= 0x01
			if _, err := DecodeRecord(corrupt); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("compress=%v byte %d/%d flip: got %v, want ErrCorrupt", compress, i, len(buf), err)
			}
		}

		// Reject trailing bytes past record boundary.
		if _, err := DecodeRecord(append(bytes.Clone(buf), 0x00)); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("trailing byte: got %v, want ErrCorrupt", err)
		}

		// Reject truncated record at every cut.
		for cut := 0; cut < len(buf); cut += max(1, len(buf)/32) {
			if _, err := DecodeRecord(buf[:cut]); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("cut at %d/%d: got %v, want ErrCorrupt", cut, len(buf), err)
			}
		}
	}
}

func TestLXMFCodecCorruptVarintCountNoOOM(t *testing.T) {
	t.Parallel()

	// Craft a valid-CRC record whose added_count claims 1<<40 entries in 16 bytes.
	payload := binary.AppendUvarint(nil, 1<<40)
	var hdr [HeaderSize]byte
	binary.LittleEndian.PutUint32(hdr[offMagic:], MagicLXMF)
	binary.LittleEndian.PutUint16(hdr[offVersion:], VersionV1)
	binary.LittleEndian.PutUint32(hdr[offPayloadLen:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[offHeaderCRC:], crc32.Checksum(hdr[:offHeaderCRC], castagnoli))

	buf := append(hdr[:], payload...)
	buf = binary.LittleEndian.AppendUint32(buf, crc32.Checksum(payload, castagnoli))

	if _, err := DecodeRecord(buf); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("huge added_count: got %v, want ErrCorrupt", err)
	}
}

func TestLXMFCodecMemoryPoolBounded(t *testing.T) {
	t.Parallel()

	parts := make([]PartEntry, 200)
	for i := range parts {
		parts[i] = makeTestPartEntry(i)
	}
	rec := DeltaRecord{
		Seq:          1,
		WriterEpoch:  1,
		IsCheckpoint: true,
		Add:          parts,
	}

	tinyPool := mem.NewBytePool("manifest-test", 1024)
	if _, err := EncodeRecordWithPool(nil, &rec, true, tinyPool); err == nil {
		t.Fatal("EncodeRecordWithPool succeeded despite tiny BytePool limit")
	}

	bigPool := mem.NewBytePool("manifest-test", 16<<20)
	encoded, err := EncodeRecordWithPool(nil, &rec, true, bigPool)
	if err != nil {
		t.Fatalf("EncodeRecordWithPool with sufficient pool: %v", err)
	}
	if bigPool.Used() != 0 {
		t.Fatalf("BytePool leaked %d bytes after encode", bigPool.Used())
	}

	if _, err := DecodeRecordWithPool(encoded, tinyPool); err == nil {
		t.Fatal("DecodeRecordWithPool succeeded despite tiny BytePool limit")
	}
	decoded, err := DecodeRecordWithPool(encoded, bigPool)
	if err != nil {
		t.Fatalf("DecodeRecordWithPool: %v", err)
	}
	if len(decoded.Add) != len(parts) {
		t.Fatalf("decoded %d parts, want %d", len(decoded.Add), len(parts))
	}
	if bigPool.Used() != 0 {
		t.Fatalf("BytePool leaked %d bytes after decode", bigPool.Used())
	}
}

func TestULIDMonotonicAndValid(t *testing.T) {
	t.Parallel()

	prev := ""
	for range 1000 {
		u := NewULIDAt(1735000000000)
		if !IsValidULID(u) {
			t.Fatalf("generated invalid ULID %q", u)
		}
		if prev != "" && u <= prev {
			t.Fatalf("ULID not strictly monotonic: %q <= %q", u, prev)
		}
		prev = u
	}
	if IsValidULID("too-short") || IsValidULID("80000000000000000000000000") || IsValidULID("0123456789ABCDEFGHJKMNPQRI") {
		t.Fatal("IsValidULID accepted invalid input")
	}
}

func TestLXMF50kCheckpointSizeBudget(t *testing.T) {
	t.Parallel()
	const n = 50000
	const maxCompressedBytes = 2560 << 10 // 2.5 MiB hard acceptance gate

	// Use cryptographically random 128-bit MD5-like S3 ETags and random ULIDs
	// plus varied sizes/timestamps to reflect worst-case production entropy.
	parts := make([]PartEntry, n)
	randBuf := make([]byte, n*16)
	_, _ = rand.Read(randBuf)
	for i := range n {
		p := makeTestPartEntry(i)
		p.SHA256 = [32]byte{}
		p.Location = LocationS3
		p.ETag = hex.EncodeToString(randBuf[i*16 : (i+1)*16])
		parts[i] = p
	}
	rec := DeltaRecord{
		Seq:          512,
		ParentSeq:    511,
		WriterEpoch:  4,
		IsCheckpoint: true,
		Add:          parts,
	}
	comp, err := EncodeRecord(nil, &rec, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("50k random-ETag/random-ULID S3 checkpoint: %d bytes (%.2f MiB)", len(comp), float64(len(comp))/(1<<20))
	if len(comp) > maxCompressedBytes {
		t.Fatalf("50k Zstd checkpoint size %d bytes (%.2f MiB) exceeds 2.5 MiB gate",
			len(comp), float64(len(comp))/(1<<20))
	}
	got, err := DecodeRecord(comp)
	if err != nil {
		t.Fatalf("DecodeRecord 50k: %v", err)
	}
	if len(got.Add) != n || got.Add[0] != parts[0] || got.Add[n-1] != parts[n-1] {
		t.Fatalf("50k round-trip mismatch: got %d parts", len(got.Add))
	}
}

func TestLXMFCodecPartKeyBoundsRoundTrip(t *testing.T) {
	t.Parallel()

	for _, compress := range []bool{false, true} {
		name := "raw"
		if compress {
			name = "zstd"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			parts := make([]PartEntry, 96)
			for i := range parts {
				p := makeTestPartEntry(i)
				if i%3 != 0 {
					p.KeyBounds = &PartKeyBounds{
						FirstKey: fmt.Sprintf("\x04svc-%03d\x00\x00", i),
						LastKey:  fmt.Sprintf("\x04svc-%03d-z\x00\x00", i),
					}
				}
				parts[i] = p
			}
			want := DeltaRecord{
				Seq:           10,
				ParentSeq:     9,
				WriterEpoch:   2,
				WriterID:      NewUUIDv7(),
				CommitNonce:   NewUUIDv7(),
				CommittedAtMs: 1735000000000,
				IsCheckpoint:  compress,
				Add:           parts,
				Extensions: []Extension{
					{Tag: ExtTagLoadLedgerEntry, Value: []byte("load-meta")},
				},
			}
			buf, err := EncodeRecord(nil, &want, compress)
			if err != nil {
				t.Fatalf("EncodeRecord: %v", err)
			}
			got, err := DecodeRecord(buf)
			if err != nil {
				t.Fatalf("DecodeRecord: %v", err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("round-trip mismatch:\ngot[1]:  %+v\nwant[1]: %+v", got.Add[1], want.Add[1])
			}
		})
	}
}

func FuzzLXMFCodec(f *testing.F) {
	rec := DeltaRecord{
		Seq:         1,
		WriterEpoch: 1,
		Add:         []PartEntry{makeTestPartEntry(0)},
		Extensions:  []Extension{{Tag: ExtTagLoadLedgerEntry, Value: []byte("uri")}},
	}
	raw, _ := EncodeRecord(nil, &rec, false)
	zstdRec, _ := EncodeRecord(nil, &rec, true)
	f.Add(raw)
	f.Add(zstdRec)
	f.Add([]byte("LXMF"))

	f.Fuzz(func(t *testing.T, data []byte) {
		decoded, err := DecodeRecord(data)
		if err != nil {
			return
		}
		reencoded, err := EncodeRecord(nil, &decoded, false)
		if err != nil {
			t.Fatalf("re-encode failed for valid decoded record: %v", err)
		}
		decoded2, err := DecodeRecord(reencoded)
		if err != nil {
			t.Fatalf("decode of re-encoded record failed: %v", err)
		}
		if !reflect.DeepEqual(decoded, decoded2) {
			t.Fatalf("fuzz round-trip mismatch")
		}
	})
}
