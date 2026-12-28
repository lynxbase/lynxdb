package catalog

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"hash/crc32"
	"math"
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestDVMetadataValidation(t *testing.T) {
	ctx := context.Background()
	store := objstore.NewMemStore()
	defer store.Close()
	a, b := roaring64.New(), roaring64.New()
	a.AddMany([]uint64{0, 1, 599, 600, 1199})
	b.AddMany([]uint64{0, 2, 600, 701, 1199})
	raw, off, err := EncodePuffinDeletionVectors([]PuffinDeletionVectorEntry{
		{ReferencedDataFile: "s3://lake/a", SnapshotID: -1, SequenceNumber: -1, Bitmap: a},
		{ReferencedDataFile: "s3://lake/b", SnapshotID: -1, SequenceNumber: -1, Bitmap: b},
	})
	if err != nil {
		t.Fatal(err)
	}
	if off[0][1] != off[1][1] {
		t.Fatal("fixture must have equal-sized blobs")
	}
	putMemBytes(t, store, "d.puffin", raw)
	ref := DeletionVectorRef{FilePath: "s3://lake/d.puffin", ReferencedDataFile: "s3://lake/a", ContentOffset: off[0][0], ContentSizeInBytes: off[0][1], Cardinality: 5}
	cache := NewMetadataCache(DefaultIcebergMetaCacheBytes, nil, nil)
	for _, warm := range []bool{false, true} {
		if warm {
			got, err := LoadDeletionVector(ctx, store, "lake", "", cache, &ref, nil)
			if err != nil || !got.Equals(a) {
				t.Fatalf("valid vector: %v, %v", got, err)
			}
		}
		for _, tc := range []struct {
			name   string
			mutate func(*DeletionVectorRef)
		}{
			{"cardinality", func(r *DeletionVectorRef) { r.Cardinality++ }},
			{"length", func(r *DeletionVectorRef) { r.ContentSizeInBytes++ }},
			{"wrong target", func(r *DeletionVectorRef) { r.ContentOffset = off[1][0] }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				bad := ref
				tc.mutate(&bad)
				var c *MetadataCache
				if warm {
					c = cache
				}
				_, err := LoadDeletionVector(ctx, store, "lake", "", c, &bad, nil)
				if !errors.Is(err, ErrInvalidDeletionVector) {
					t.Fatalf("warm=%v wanted invalid vector, got %v", warm, err)
				}
			})
		}
	}
}

func rewriteDVFooter(t *testing.T, raw []byte, edit func(*lxidx.PuffinFileMetadata)) []byte {
	t.Helper()
	meta, start, err := lxidx.ParsePuffinFooterFromTail(raw, 0, int64(len(raw)))
	if err != nil {
		t.Fatal(err)
	}
	edit(&meta)
	jsonBytes, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	out := append(bytes.Clone(raw[:start]), lxidx.PuffinMagic...)
	out = append(out, jsonBytes...)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(jsonBytes)))
	out = binary.LittleEndian.AppendUint32(out, 0)
	out = append(out, lxidx.PuffinMagic...)
	return out
}

func TestDVFooterValidation(t *testing.T) {
	ctx := context.Background()
	bm := roaring64.New()
	bm.AddMany([]uint64{1, 2})
	raw, off, err := EncodePuffinDeletionVectors([]PuffinDeletionVectorEntry{{ReferencedDataFile: "s3://lake/a", SnapshotID: -1, SequenceNumber: -1, Bitmap: bm}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		edit func(*lxidx.PuffinFileMetadata)
	}{
		{"missing-reference", func(m *lxidx.PuffinFileMetadata) { delete(m.Blobs[0].Properties, "referenced-data-file") }},
		{"missing-cardinality", func(m *lxidx.PuffinFileMetadata) { delete(m.Blobs[0].Properties, "cardinality") }},
		{"bad-cardinality", func(m *lxidx.PuffinFileMetadata) { m.Blobs[0].Properties["cardinality"] = "-1" }},
		{"wrong-cardinality", func(m *lxidx.PuffinFileMetadata) { m.Blobs[0].Properties["cardinality"] = "3" }},
		{"unsupported-codec", func(m *lxidx.PuffinFileMetadata) { m.Blobs[0].CompressionCodec = "zstd" }},
		{"compressed-DV", func(m *lxidx.PuffinFileMetadata) { m.Blobs[0].CompressionCodec = "lz4" }},
		{"offset-in-footer", func(m *lxidx.PuffinFileMetadata) { m.Blobs[0].Offset += m.Blobs[0].Length }},
		{"length-crosses-footer", func(m *lxidx.PuffinFileMetadata) { m.Blobs[0].Length++ }},
		{"overflow-range", func(m *lxidx.PuffinFileMetadata) {
			m.Blobs[0].Offset = math.MaxInt64
			m.Blobs[0].Length = math.MaxInt64
		}},
		{"overlap", func(m *lxidx.PuffinFileMetadata) {
			b := m.Blobs[0]
			b.Properties = map[string]string{"referenced-data-file": "s3://lake/b", "cardinality": "2"}
			m.Blobs = append(m.Blobs, b)
		}},
		{"duplicate", func(m *lxidx.PuffinFileMetadata) { m.Blobs = append(m.Blobs, m.Blobs[0]) }},
		{"wrong-blob-type", func(m *lxidx.PuffinFileMetadata) { m.Blobs[0].Type = "other" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := objstore.NewMemStore()
			defer store.Close()
			putMemBytes(t, store, "d.puffin", rewriteDVFooter(t, raw, tc.edit))
			ref := DeletionVectorRef{FilePath: "s3://lake/d.puffin", ReferencedDataFile: "s3://lake/a", ContentOffset: off[0][0], ContentSizeInBytes: off[0][1], Cardinality: 2}
			if tc.name == "wrong-cardinality" {
				ref.Cardinality = 3
			}
			budget := mem.NewBudget(1<<20, nil)
			_, err := LoadDeletionVector(ctx, store, "lake", "", NewMetadataCache(DefaultIcebergMetaCacheBytes, nil, nil), &ref, budget)
			if !errors.Is(err, ErrInvalidDeletionVector) {
				t.Fatalf("expected invalid DV, got %v", err)
			}
			if budget.Used() != 0 {
				t.Fatalf("leaked %d bytes", budget.Used())
			}
		})
	}
	for _, mut := range []func([]byte){func(b []byte) { b[0] = 'X' }, func(b []byte) { b[len(b)-1] = 'X' }, func(b []byte) { binary.LittleEndian.PutUint32(b[len(b)-12:], math.MaxUint32) }} {
		corrupt := bytes.Clone(raw)
		mut(corrupt)
		if _, err := ReadPuffinDeletionVectors(corrupt, "lake"); !errors.Is(err, ErrInvalidDeletionVector) {
			t.Fatalf("full Puffin expected error, got %v", err)
		}
	}
}

func TestDVFrameValidation(t *testing.T) {
	bm := roaring64.New()
	bm.Add(1)
	raw, err := EncodeDeletionVectorV1(bm)
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{append(bytes.Clone(raw), 0), raw[:len(raw)-1]} {
		if _, err := ParseDeletionVectorV1(bad); !errors.Is(err, ErrInvalidDeletionVector) {
			t.Fatalf("truncated/trailing frame: %v", err)
		}
	}
	// Recompute CRC on a vector with trailing bytes after a valid bitmap.
	bad := append(bytes.Clone(raw[:len(raw)-4]), 0)
	binary.BigEndian.PutUint32(bad[:4], uint32(len(bad)-4))
	bad = binary.BigEndian.AppendUint32(bad, crc32.ChecksumIEEE(bad[4:]))
	if _, err := ParseDeletionVectorV1(bad); !errors.Is(err, ErrInvalidDeletionVector) {
		t.Fatalf("trailing roaring bytes: %v", err)
	}
	bad = bytes.Clone(raw)
	binary.LittleEndian.PutUint64(bad[8:16], math.MaxUint64)
	binary.BigEndian.PutUint32(bad[len(bad)-4:], crc32.ChecksumIEEE(bad[4:len(bad)-4]))
	if _, err := ParseDeletionVectorV1(bad); !errors.Is(err, ErrInvalidDeletionVector) {
		t.Fatalf("oversized roaring bucket count: %v", err)
	}
}

func TestDVLegacyAndTaskValidation(t *testing.T) {
	ctx := context.Background()
	store := objstore.NewMemStore()
	defer store.Close()
	bm := roaring64.New()
	bm.Add(1)
	raw, off, err := EncodePuffinDeletionVectors([]PuffinDeletionVectorEntry{{ReferencedDataFile: "s3://lake/a", Bitmap: bm}})
	if err != nil {
		t.Fatal(err)
	}
	putMemBytes(t, store, "d.puffin", raw)
	cat := IcebergCatalog{Store: store, Bucket: "lake"}
	df := rawDeleteFile{filePath: "s3://lake/d.puffin", fileFormat: "PUFFIN", content: icebergFileContentPosDeletes, contentOffset: off[0][0], contentSizeInBytes: off[0][1], referencedDataFile: "s3://lake/a", recordCount: 1}
	for _, tc := range []struct {
		name      string
		mutate    func(*rawDeleteFile)
		duplicate bool
	}{
		{"valid", func(*rawDeleteFile) {}, false},
		{"count", func(d *rawDeleteFile) { d.recordCount++ }, false},
		{"missing-reference", func(d *rawDeleteFile) { d.referencedDataFile = "" }, false},
		{"missing-range", func(d *rawDeleteFile) { d.contentSizeInBytes = 0 }, false},
		{"duplicate", func(*rawDeleteFile) {}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := df
			tc.mutate(&bad)
			dels := []rawDeleteFile{bad}
			if tc.duplicate {
				dels = append(dels, bad)
			}
			files := []LakeFile{{URI: "s3://lake/a", RecordCount: 2}}
			err := cat.attachDeletes(ctx, "lake", files, dels, nil, 1)
			if tc.name == "valid" {
				if err != nil || !files[0].PositionalDeletes.Equals(bm) {
					t.Fatalf("valid legacy DV: %v", err)
				}
				return
			}
			if !errors.Is(err, ErrInvalidDeletionVector) {
				t.Fatalf("expected invalid DV, got %v", err)
			}
		})
	}
	ref := DeletionVectorRef{FilePath: df.filePath, ReferencedDataFile: df.referencedDataFile, ContentOffset: df.contentOffset, ContentSizeInBytes: df.contentSizeInBytes, Cardinality: 1}
	task := FileScanTask{DataFilePath: ref.ReferencedDataFile, RecordCount: 1, DeletionVector: &ref}
	if _, err := LoadPositionDeletes(ctx, store, "lake", "", nil, []FileScanTask{task}, nil); !errors.Is(err, ErrInvalidDeletionVector) {
		t.Fatalf("out-of-range row: %v", err)
	}
	task.DataFilePath = "s3://lake/b"
	if _, err := LoadPositionDeletes(ctx, store, "lake", "", nil, []FileScanTask{task}, nil); !errors.Is(err, ErrInvalidDeletionVector) {
		t.Fatalf("task target mismatch: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	budget := mem.NewBudget(1<<20, nil)
	if _, err := LoadDeletionVector(cancelled, store, "lake", "", nil, &ref, budget); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
	if budget.Used() != 0 {
		t.Fatalf("leaked %d bytes", budget.Used())
	}
}

func TestDVLargeFooterBoundedRangesAndCache(t *testing.T) {
	ctx := context.Background()
	rawStore := objstore.NewMemStore()
	defer rawStore.Close()
	store := &countingStore{Store: rawStore}
	bm := roaring64.New()
	bm.Add(1)
	raw, off, err := EncodePuffinDeletionVectors([]PuffinDeletionVectorEntry{{ReferencedDataFile: "s3://lake/a", Bitmap: bm}})
	if err != nil {
		t.Fatal(err)
	}
	raw = rewriteDVFooter(t, raw, func(m *lxidx.PuffinFileMetadata) {
		m.Properties = map[string]string{"padding": string(bytes.Repeat([]byte{'a'}, 70<<10))}
	})
	putMemBytes(t, rawStore, "d.puffin", raw)
	ref := DeletionVectorRef{FilePath: "s3://lake/d.puffin", ReferencedDataFile: "s3://lake/a", ContentOffset: off[0][0], ContentSizeInBytes: off[0][1], Cardinality: 1}
	mc := NewMetadataCache(DefaultIcebergMetaCacheBytes, nil, nil)
	budget := mem.NewBudget(1<<20, nil)
	for i := 0; i < 2; i++ {
		got, err := LoadDeletionVector(ctx, store, "lake", "", mc, &ref, budget)
		if err != nil || !got.Equals(bm) {
			t.Fatalf("load %d: %v", i, err)
		}
		if store.getRanges.Load() != 4 || store.heads.Load() != 1 || store.gets.Load() != 0 {
			t.Fatalf("expected 1 head, suffix+header+long-footer+blob ranges, no whole GETs; got heads=%d ranges=%d gets=%d", store.heads.Load(), store.getRanges.Load(), store.gets.Load())
		}
		if budget.Used() != 0 {
			t.Fatalf("budget leak: %d", budget.Used())
		}
	}
	// A too-small budget must fail before allocating/reading the 64 KiB suffix.
	tiny := mem.NewBudget(1024, nil)
	_, err = LoadDeletionVector(ctx, store, "lake", "", nil, &ref, tiny)
	if err == nil || tiny.Used() != 0 {
		t.Fatalf("expected clean budget error: %v (used %d)", err, tiny.Used())
	}
	if store.getRanges.Load() != 4 {
		t.Fatalf("range fetched despite denied budget")
	}
}

// Mutate the object between footer and exact blob GET. The object's ETag
// acquired by HEAD must be passed as a precondition to the blob range.
type mutatingDVStore struct {
	objstore.Store
	replace                func()
	blobOffset, blobLength int64
}

func (s mutatingDVStore) GetRange(ctx context.Context, key string, r objstore.ByteRange, dst []byte, opts objstore.GetOptions) (int, error) {
	if r.Offset == s.blobOffset && r.Length == s.blobLength {
		s.replace()
	}
	return s.Store.GetRange(ctx, key, r, dst, opts)
}

func TestDVETagAndBudgetOnMutation(t *testing.T) {
	ctx := context.Background()
	store := objstore.NewMemStore()
	defer store.Close()
	a, b := roaring64.New(), roaring64.New()
	a.Add(1)
	b.Add(2)
	raw, off, err := EncodePuffinDeletionVectors([]PuffinDeletionVectorEntry{{ReferencedDataFile: "s3://lake/a", Bitmap: a}})
	if err != nil {
		t.Fatal(err)
	}
	other, _, err := EncodePuffinDeletionVectors([]PuffinDeletionVectorEntry{{ReferencedDataFile: "s3://lake/a", Bitmap: b}})
	if err != nil {
		t.Fatal(err)
	}
	putMemBytes(t, store, "d.puffin", raw)
	ref := DeletionVectorRef{FilePath: "s3://lake/d.puffin", ReferencedDataFile: "s3://lake/a", ContentOffset: off[0][0], ContentSizeInBytes: off[0][1], Cardinality: 1}
	budget := mem.NewBudget(1<<20, nil)
	mut := mutatingDVStore{Store: store, blobOffset: off[0][0], blobLength: off[0][1], replace: func() { putMemBytes(t, store, "d.puffin", other) }}
	_, err = LoadDeletionVector(ctx, mut, "lake", "", NewMetadataCache(DefaultIcebergMetaCacheBytes, nil, nil), &ref, budget)
	if err == nil || budget.Used() != 0 {
		t.Fatalf("expected ETag precondition failure and no budget leak: %v, %d", err, budget.Used())
	}
}
