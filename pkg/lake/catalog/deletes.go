package catalog

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/lynxbase/parquet-go/encoding/thrift"
	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// EqualityDeleteFilter is a frozen, memory-bounded exec.ValueSet anti-filter
// representing one Apache Iceberg v2 equality delete file scoped to FieldIDs.
type EqualityDeleteFilter struct {
	SequenceNumber int64
	FieldIDs       []int32
	Values         *exec.ValueSet
}

// Release frees the underlying exec.ValueSet arena memory.
func (f *EqualityDeleteFilter) Release() {
	if f != nil && f.Values != nil {
		f.Values.Release()
	}
}

// MatchesRow reports whether the row values in cols (aligned with f.FieldIDs)
// match any equality-delete tuple in f.Values. scratch is reused to keep the
// per-row probe allocation-free.
func (f *EqualityDeleteFilter) MatchesRow(cols []*vec.Column, row int, scratch []byte) (bool, []byte) {
	if f == nil || f.Values == nil || len(cols) != len(f.FieldIDs) {
		return false, scratch
	}
	if len(cols) == 1 {
		col := cols[0]
		if col != nil && col.Kind == vec.KindInt && col.IsValid(row) {
			var k [9]byte
			k[0] = 2
			binary.LittleEndian.PutUint64(k[1:], uint64(col.Int(row)))

			return f.Values.ContainsBytes(k[:]), scratch
		}
	}
	scratch = encodeEqualityRowKey(scratch[:0], cols, row)

	return f.Values.ContainsBytes(scratch), scratch
}

// encodeEqualityRowKey appends a canonical, collision-free binary encoding of
// one equality-delete tuple (IS NOT DISTINCT FROM semantics: NULL matches NULL).
func encodeEqualityRowKey(dst []byte, cols []*vec.Column, row int) []byte {
	for _, col := range cols {
		if col == nil || col.Kind == 0 || col.Kind == vec.KindNull || !col.IsValid(row) {
			dst = append(dst, 0)

			continue
		}
		switch col.Kind {
		case vec.KindBool:
			if col.Bool(row) {
				dst = append(dst, 1, 1)
			} else {
				dst = append(dst, 1, 0)
			}
		case vec.KindInt:
			dst = append(dst, 2)
			dst = binary.LittleEndian.AppendUint64(dst, uint64(col.Int(row)))
		case vec.KindFloat:
			fv := col.Float(row)
			var bits uint64
			switch {
			case math.IsNaN(fv):
				bits = 0x7ff8000000000001
			case fv == 0:
				bits = 0 // normalize -0.0 and +0.0
			default:
				bits = math.Float64bits(fv)
			}
			dst = append(dst, 3)
			dst = binary.LittleEndian.AppendUint64(dst, bits)
		case vec.KindString, vec.KindVariant:
			b := col.Bytes(row)
			dst = append(dst, 4)
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(b)))
			dst = append(dst, b...)
		default:
			dst = append(dst, 0)
		}
	}

	return dst
}

// LoadPositionDeletes loads and merges all Iceberg v2 positional delete Parquet
// files and Iceberg v3 Puffin deletion-vector-v1 blobs referenced by tasks into
// a per-DataFilePath *roaring64.Bitmap. Each unique delete file is read once
// and cached in metaCache / L1 / NVMe.
func LoadPositionDeletes(
	ctx context.Context,
	store objstore.Store,
	bucket string,
	keyPrefix string,
	metaCache *MetadataCache,
	tasks []FileScanTask,
	budget *mem.Budget,
) (map[string]*roaring64.Bitmap, error) {
	if len(tasks) == 0 {
		return nil, nil
	}
	var out map[string]*roaring64.Bitmap
	addBM := func(dataPath string, bm *roaring64.Bitmap) {
		if bm == nil || bm.IsEmpty() {
			return
		}
		if out == nil {
			out = make(map[string]*roaring64.Bitmap)
		}
		if existing := out[dataPath]; existing != nil {
			existing.Or(bm)
		} else {
			out[dataPath] = bm.Clone()
		}
	}

	// 1. Validate Iceberg v3 Puffin footers and load exact DV ranges (cached).
	for i := range tasks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if tasks[i].DeletionVector == nil {
			continue
		}
		if canonicalIcebergURI(tasks[i].DeletionVector.ReferencedDataFile, bucket) != canonicalIcebergURI(tasks[i].DataFilePath, bucket) {
			return nil, fmt.Errorf("%w: task/DV data file mismatch", ErrInvalidDeletionVector)
		}
		bm, err := LoadDeletionVector(ctx, store, bucket, keyPrefix, metaCache, tasks[i].DeletionVector, budget)
		if err != nil {
			return nil, err
		}
		if err := validateDVRowCount(bm, tasks[i].RecordCount); err != nil {
			return nil, err
		}
		addBM(tasks[i].DataFilePath, bm)
	}

	// 2. Deduplicate Iceberg v2 positional delete Parquet files across tasks.
	posCache := make(map[string]map[string]*roaring64.Bitmap)
	for i := range tasks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		t := &tasks[i]
		for _, del := range t.PosDeleteFiles {
			if del.SequenceNumber < t.SequenceNumber {
				continue
			}
			byFile, ok := posCache[del.FilePath]
			if !ok {
				var err error
				byFile, err = loadPosDeleteParquetMap(ctx, store, bucket, keyPrefix, metaCache, del.FilePath, budget)
				if err != nil {
					return nil, err
				}
				posCache[del.FilePath] = byFile
			}
			if bm := byFile[t.DataFilePath]; bm != nil {
				addBM(t.DataFilePath, bm)
			}
		}
	}

	return out, nil
}

func loadPosDeleteParquetMap(
	ctx context.Context,
	store objstore.Store,
	bucket string,
	keyPrefix string,
	metaCache *MetadataCache,
	delPath string,
	budget *mem.Budget,
) (map[string]*roaring64.Bitmap, error) {
	canonURI := canonicalIcebergURI(delPath, bucket)
	if metaCache != nil {
		if cached, ok := metaCache.getPosDeleteMap(canonURI); ok {
			return cached, nil
		}
	}
	_, key, err := storeKeyFromURI(delPath, bucket, keyPrefix)
	if err != nil {
		return nil, err
	}
	raw, _, err := metaCache.getImmutableObject(ctx, store, canonURI, key, budget, 0)
	if err != nil {
		return nil, fmt.Errorf("catalog: read positional delete file %q: %w", delPath, err)
	}
	defer budget.Release(int64(len(raw)))
	fileMeta, schema, err := parseParquetBytes(raw)
	if err != nil {
		return nil, fmt.Errorf("catalog: parse positional delete parquet %q: %w", delPath, err)
	}

	// Iceberg positional delete schema: file_path (2147483546) and pos (2147483545).
	pathLeaf, okPath := schema.LeafByFieldID(2147483546)
	if !okPath {
		if n, ok := schema.ByPath("file_path"); ok && n.Leaf != nil {
			pathLeaf = n.Leaf
			okPath = true
		}
	}
	posLeaf, okPos := schema.LeafByFieldID(2147483545)
	if !okPos {
		if n, ok := schema.ByPath("pos"); ok && n.Leaf != nil {
			posLeaf = n.Leaf
			okPos = true
		}
	}
	if !okPath || !okPos {
		return nil, fmt.Errorf("catalog: positional delete file %q missing file_path/pos columns", delPath)
	}

	src := &memPartSource{data: raw}
	reader := parquetpage.NewReader(src, schema, parquetpage.DecodeOptions{BinaryAsString: true, Budget: budget})
	defer func() { _ = reader.Close() }()
	sc := parquetpage.NewDecodeScratch(budget)
	defer sc.Close()

	out := make(map[string]*roaring64.Bitmap)
	var pathCol, posCol vec.Column
	for rgIdx := range fileMeta.RowGroups {
		rg := &fileMeta.RowGroups[rgIdx]
		if rg.NumRows <= 0 {
			continue
		}
		spans, err := synthesizeDeleteSpans(raw, rg, uint32(rgIdx), []*parquetpage.Leaf{pathLeaf, posLeaf})
		if err != nil {
			return nil, fmt.Errorf("catalog: positional delete %q rg %d: %w", delPath, rgIdx, err)
		}
		rows := make([]uint32, rg.NumRows)
		for i := range rows {
			rows[i] = uint32(i)
		}
		if _, err := reader.DecodeColumnsWithScratch(ctx, sc, spans, rows, []*vec.Column{&pathCol, &posCol}); err != nil {
			return nil, fmt.Errorf("catalog: decode positional delete %q rg %d: %w", delPath, rgIdx, err)
		}
		for i := range int(rg.NumRows) {
			if !pathCol.IsValid(i) || !posCol.IsValid(i) {
				continue
			}
			pos := posCol.Int(i)
			if pos < 0 {
				continue
			}
			targetURI := canonicalIcebergURI(string(pathCol.Bytes(i)), bucket)
			bm := out[targetURI]
			if bm == nil {
				bm = roaring64.New()
				out[targetURI] = bm
			}
			bm.Add(uint64(pos))
		}
	}

	if metaCache != nil {
		metaCache.putPosDeleteMap(canonURI, out, int64(len(raw)))
	}

	return out, nil
}

// LoadEqualityDeletes reads all unique Iceberg v2 equality delete Parquet files
// referenced by tasks into compact exec.ValueSet anti-filters (keyed by Iceberg
// FieldIDs) and maps each surviving DataFilePath to its applicable filters
// (strictly enforcing deleteSeq > dataSeq). Call the returned release function
// when scanning completes.
func LoadEqualityDeletes(
	ctx context.Context,
	store objstore.Store,
	bucket string,
	keyPrefix string,
	metaCache *MetadataCache,
	tasks []FileScanTask,
	budget *mem.Budget,
) (map[string][]*EqualityDeleteFilter, func(), error) {
	if len(tasks) == 0 {
		return nil, func() {}, nil
	}

	unique := make(map[string]*EqualityDeleteFilter)
	var allFilters []*EqualityDeleteFilter
	releaseAll := func() {
		for _, f := range allFilters {
			f.Release()
		}
		allFilters = nil
	}

	var byFile map[string][]*EqualityDeleteFilter
	for i := range tasks {
		if err := ctx.Err(); err != nil {
			releaseAll()

			return nil, func() {}, err
		}
		t := &tasks[i]
		for _, del := range t.EqDeleteFiles {
			if del.SequenceNumber <= t.SequenceNumber {
				continue
			}
			flt, ok := unique[del.FilePath]
			if !ok {
				var err error
				flt, err = loadEqualityDeleteFilter(ctx, store, bucket, keyPrefix, metaCache, del, budget)
				if err != nil {
					releaseAll()

					return nil, func() {}, err
				}
				unique[del.FilePath] = flt
				if flt != nil {
					allFilters = append(allFilters, flt)
				}
			}
			if flt != nil {
				if byFile == nil {
					byFile = make(map[string][]*EqualityDeleteFilter)
				}
				byFile[t.DataFilePath] = append(byFile[t.DataFilePath], flt)
			}
		}
	}

	return byFile, releaseAll, nil
}

func loadEqualityDeleteFilter(
	ctx context.Context,
	store objstore.Store,
	bucket string,
	keyPrefix string,
	metaCache *MetadataCache,
	del DeleteFileRef,
	budget *mem.Budget,
) (*EqualityDeleteFilter, error) {
	canonURI := canonicalIcebergURI(del.FilePath, bucket)
	_, key, err := storeKeyFromURI(del.FilePath, bucket, keyPrefix)
	if err != nil {
		return nil, err
	}
	raw, _, err := metaCache.getImmutableObject(ctx, store, canonURI, key, budget, 0)
	if err != nil {
		return nil, fmt.Errorf("catalog: read equality delete file %q: %w", del.FilePath, err)
	}
	defer budget.Release(int64(len(raw)))
	fileMeta, schema, err := parseParquetBytes(raw)
	if err != nil {
		return nil, fmt.Errorf("catalog: parse equality delete parquet %q: %w", del.FilePath, err)
	}

	leaves, resolvedIDs, err := resolveEqualityLeaves(schema, del.EqualityIDs, del.FilePath)
	if err != nil {
		return nil, err
	}

	src := &memPartSource{data: raw}
	reader := parquetpage.NewReader(src, schema, parquetpage.DecodeOptions{BinaryAsString: true, Budget: budget})
	defer func() { _ = reader.Close() }()
	sc := parquetpage.NewDecodeScratch(budget)
	defer sc.Close()

	outCols := make([]*vec.Column, len(leaves))
	for i := range outCols {
		outCols[i] = &vec.Column{}
	}

	vs := exec.NewValueSet(budget, "iceberg.eq_delete")
	var keyScratch []byte
	totalRows := 0
	for rgIdx := range fileMeta.RowGroups {
		rg := &fileMeta.RowGroups[rgIdx]
		if rg.NumRows <= 0 {
			continue
		}
		spans, err := synthesizeDeleteSpans(raw, rg, uint32(rgIdx), leaves)
		if err != nil {
			vs.Release()

			return nil, fmt.Errorf("catalog: equality delete %q rg %d: %w", del.FilePath, rgIdx, err)
		}
		rows := make([]uint32, rg.NumRows)
		for i := range rows {
			rows[i] = uint32(i)
		}
		if _, err := reader.DecodeColumnsWithScratch(ctx, sc, spans, rows, outCols); err != nil {
			vs.Release()

			return nil, fmt.Errorf("catalog: decode equality delete %q rg %d: %w", del.FilePath, rgIdx, err)
		}
		for r := range int(rg.NumRows) {
			keyScratch = encodeEqualityRowKey(keyScratch[:0], outCols, r)
			if err := vs.AddBytes(keyScratch); err != nil {
				vs.Release()

				return nil, err
			}
			totalRows++
		}
	}
	if totalRows == 0 {
		vs.Release()

		return nil, nil
	}
	if err := vs.Freeze(ctx); err != nil {
		vs.Release()

		return nil, err
	}

	return &EqualityDeleteFilter{
		SequenceNumber: del.SequenceNumber,
		FieldIDs:       resolvedIDs,
		Values:         vs,
	}, nil
}

func resolveEqualityLeaves(schema *parquetpage.Schema, eqIDs []int32, filePath string) ([]*parquetpage.Leaf, []int32, error) {
	leaves := make([]*parquetpage.Leaf, 0, len(eqIDs))
	resolvedIDs := make([]int32, 0, len(eqIDs))
	if len(eqIDs) > 0 {
		for _, fid := range eqIDs {
			if lf, ok := schema.LeafByFieldID(fid); ok {
				leaves = append(leaves, lf)
				resolvedIDs = append(resolvedIDs, fid)
			}
		}
	} else {
		for _, lf := range schema.Leaves() {
			if lf.FieldID > 0 {
				leaves = append(leaves, lf)
				resolvedIDs = append(resolvedIDs, lf.FieldID)
			}
		}
	}
	if len(leaves) == 0 {
		return nil, nil, fmt.Errorf("catalog: equality delete file %q has no resolvable equality columns", filePath)
	}

	return leaves, resolvedIDs, nil
}

// --- Legacy IcebergCatalog.ListFiles delete attachment (used by pkg/lake/exec) ---

func (c *IcebergCatalog) attachDeletes(
	ctx context.Context,
	bucket string,
	files []LakeFile,
	deleteFiles []rawDeleteFile,
	statsFiles []icebergStatsFile,
	snapshotID int64,
) error {
	if len(files) == 0 {
		return nil
	}
	fileIdxByURI := make(map[string]int, len(files))
	for i := range files {
		fileIdxByURI[files[i].URI] = i
	}

	dvSeen := make(map[int]bool)
	dvCache := NewMetadataCache(DefaultIcebergMetaCacheBytes, nil, nil)
	for _, df := range deleteFiles {
		if err := ctx.Err(); err != nil {
			return err
		}
		switch df.content {
		case icebergFileContentPosDeletes:
			if df.fileFormat == "PUFFIN" || df.contentSizeInBytes > 0 || strings.HasSuffix(strings.ToLower(df.filePath), ".puffin") {
				if err := c.applyPuffinDVEntry(ctx, bucket, df, files, fileIdxByURI, dvSeen, dvCache); err != nil {
					return err
				}
			} else {
				if err := c.applyPositionalDeleteParquet(ctx, bucket, df, files, fileIdxByURI); err != nil {
					return err
				}
			}
		case icebergFileContentEqDeletes:
			if err := c.applyEqualityDeleteParquet(ctx, bucket, df, files); err != nil {
				return err
			}
		}
	}

	for _, sf := range statsFiles {
		if sf.SnapshotID != snapshotID || sf.StatisticsPath == "" {
			continue
		}
		for _, bm := range sf.BlobMetadata {
			if bm.Type != PuffinDeletionVectorBlobType {
				continue
			}
			ref := bm.Properties["referenced-data-file"]
			if ref == "" {
				return fmt.Errorf("%w: missing statistics DV reference", ErrInvalidDeletionVector)
			}
			canon := canonicalIcebergURI(ref, bucket)
			idx, ok := fileIdxByURI[canon]
			if !ok {
				continue
			}
			if dvSeen[idx] {
				return fmt.Errorf("%w: multiple applicable DVs for %q", ErrInvalidDeletionVector, canon)
			}
			card, e := strconv.ParseInt(bm.Properties["cardinality"], 10, 64)
			if e != nil || card < 0 {
				return fmt.Errorf("%w: invalid statistics DV cardinality", ErrInvalidDeletionVector)
			}
			bitmap, e := LoadDeletionVector(ctx, c.Store, bucket, c.KeyPrefix, dvCache, &DeletionVectorRef{FilePath: sf.StatisticsPath, ReferencedDataFile: canon, Cardinality: card}, nil)
			if e != nil {
				return e
			}
			if err := validateDVRowCount(bitmap, files[idx].RecordCount); err != nil {
				return err
			}
			dvSeen[idx] = true
			mergeDeleteBitmap(&files[idx].PositionalDeletes, bitmap)
		}
	}

	return nil
}

func (c *IcebergCatalog) applyPuffinDVEntry(
	ctx context.Context,
	bucket string,
	df rawDeleteFile,
	files []LakeFile,
	fileIdxByURI map[string]int,
	dvSeen map[int]bool,
	dvCache *MetadataCache,
) error {
	if df.referencedDataFile == "" || df.contentOffset < 4 || df.contentSizeInBytes <= 0 || df.recordCount < 0 {
		return fmt.Errorf("%w: missing or invalid manifest DV metadata", ErrInvalidDeletionVector)
	}
	idx, ok := fileIdxByURI[df.referencedDataFile]
	if !ok || df.sequenceNumber < files[idx].SequenceNumber {
		return nil
	}
	if dvSeen[idx] {
		return fmt.Errorf("%w: multiple applicable DVs for %q", ErrInvalidDeletionVector, df.referencedDataFile)
	}
	bm, err := LoadDeletionVector(ctx, c.Store, bucket, c.KeyPrefix, dvCache, &DeletionVectorRef{
		FilePath: df.filePath, ContentOffset: df.contentOffset, ContentSizeInBytes: df.contentSizeInBytes, ReferencedDataFile: df.referencedDataFile, Cardinality: df.recordCount,
	}, nil)
	if err != nil {
		return err
	}
	if err := validateDVRowCount(bm, files[idx].RecordCount); err != nil {
		return err
	}
	dvSeen[idx] = true
	mergeDeleteBitmap(&files[idx].PositionalDeletes, bm)
	return nil
}

// A zero count can indicate a legacy manifest without record_count.
func validateDVRowCount(bm *roaring64.Bitmap, count int64) error {
	if count > 0 && !bm.IsEmpty() && bm.Maximum() >= uint64(count) {
		return fmt.Errorf("%w: DV row position %d exceeds data file row count %d", ErrInvalidDeletionVector, bm.Maximum(), count)
	}
	return nil
}

func (c *IcebergCatalog) applyPositionalDeleteParquet(
	ctx context.Context,
	bucket string,
	df rawDeleteFile,
	files []LakeFile,
	fileIdxByURI map[string]int,
) error {
	byFile, err := loadPosDeleteParquetMap(ctx, c.Store, bucket, c.KeyPrefix, nil, df.filePath, nil)
	if err != nil {
		return err
	}
	for targetURI, bm := range byFile {
		idx, ok := fileIdxByURI[targetURI]
		if !ok || df.sequenceNumber < files[idx].SequenceNumber {
			continue
		}
		mergeDeleteBitmap(&files[idx].PositionalDeletes, bm)
	}

	return nil
}

func (c *IcebergCatalog) applyEqualityDeleteParquet(
	ctx context.Context,
	bucket string,
	df rawDeleteFile,
	files []LakeFile,
) error {
	var affected []int
	for i := range files {
		if df.sequenceNumber > files[i].SequenceNumber {
			affected = append(affected, i)
		}
	}
	if len(affected) == 0 {
		return nil
	}

	_, key, err := objectKeyFromURI(df.filePath, bucket, c.KeyPrefix)
	if err != nil {
		return err
	}
	raw, _, err := objstore.GetObject(ctx, c.Store, key, objstore.GetOptions{})
	if err != nil {
		return fmt.Errorf("catalog: read equality delete file %q: %w", df.filePath, err)
	}
	fileMeta, schema, err := parseParquetBytes(raw)
	if err != nil {
		return fmt.Errorf("catalog: parse equality delete parquet %q: %w", df.filePath, err)
	}

	leaves, resolvedIDs, err := resolveEqualityLeaves(schema, df.equalityIDs, df.filePath)
	if err != nil {
		return err
	}

	src := &memPartSource{data: raw}
	reader := parquetpage.NewReader(src, schema, parquetpage.DecodeOptions{BinaryAsString: true})
	defer func() { _ = reader.Close() }()
	sc := parquetpage.NewDecodeScratch(nil)
	defer sc.Close()

	outCols := make([]*vec.Column, len(leaves))
	for i := range outCols {
		outCols[i] = &vec.Column{}
	}

	var eqRows [][]EqualityValue
	for rgIdx := range fileMeta.RowGroups {
		rg := &fileMeta.RowGroups[rgIdx]
		if rg.NumRows <= 0 {
			continue
		}
		spans, err := synthesizeDeleteSpans(raw, rg, uint32(rgIdx), leaves)
		if err != nil {
			return fmt.Errorf("catalog: equality delete %q rg %d: %w", df.filePath, rgIdx, err)
		}
		rows := make([]uint32, rg.NumRows)
		for i := range rows {
			rows[i] = uint32(i)
		}
		if _, err := reader.DecodeColumnsWithScratch(ctx, sc, spans, rows, outCols); err != nil {
			return fmt.Errorf("catalog: decode equality delete %q rg %d: %w", df.filePath, rgIdx, err)
		}
		for r := range int(rg.NumRows) {
			tuple := make([]EqualityValue, len(outCols))
			for ci, col := range outCols {
				tuple[ci] = equalityValueFromCol(col, r)
			}
			eqRows = append(eqRows, tuple)
		}
	}

	eqSet := EqualityDeleteSet{
		SequenceNumber: df.sequenceNumber,
		FieldIDs:       resolvedIDs,
		Rows:           eqRows,
	}

	for _, idx := range affected {
		f := &files[idx]
		f.HasEqualityDeletes = true
		f.EqualityDeleteSets = append(f.EqualityDeleteSets, eqSet)
		for _, fid := range resolvedIDs {
			if !slices.Contains(f.EqualityDeleteCols, fid) {
				f.EqualityDeleteCols = append(f.EqualityDeleteCols, fid)
			}
		}
	}

	return nil
}

func equalityValueFromCol(col *vec.Column, row int) EqualityValue {
	if col == nil || !col.IsValid(row) {
		return EqualityValue{IsNull: true, Kind: EqKindNull}
	}
	switch col.Kind {
	case vec.KindBool:
		return EqualityValue{Kind: EqKindBool, Bool: col.Bool(row)}
	case vec.KindInt:
		return EqualityValue{Kind: EqKindInt, Int: col.Int(row)}
	case vec.KindFloat:
		return EqualityValue{Kind: EqKindFloat, Float: col.Float(row)}
	case vec.KindString, vec.KindVariant:
		return EqualityValue{Kind: EqKindString, String: string(col.Bytes(row))}
	default:
		return EqualityValue{IsNull: true, Kind: EqKindNull}
	}
}

func parseParquetBytes(raw []byte) (*format.FileMetaData, *parquetpage.Schema, error) {
	if len(raw) < 12 || string(raw[len(raw)-4:]) != "PAR1" {
		return nil, nil, errors.New("not a valid parquet file")
	}
	footerLen := int(binary.LittleEndian.Uint32(raw[len(raw)-8 : len(raw)-4]))
	if footerLen <= 0 || footerLen+8 > len(raw) {
		return nil, nil, errors.New("invalid parquet footer length")
	}
	footerBytes := raw[len(raw)-8-footerLen : len(raw)-8]
	var proto thrift.CompactProtocol
	meta := new(format.FileMetaData)
	if err := thrift.NewDecoder(proto.NewReaderFromBytes(footerBytes)).Decode(meta); err != nil {
		return nil, nil, err
	}
	schema, err := parquetpage.SchemaFromFileMetaData(meta, true)
	if err != nil {
		return nil, nil, err
	}

	return meta, schema, nil
}

func synthesizeDeleteSpans(raw []byte, rg *format.RowGroup, rgIdx uint32, leaves []*parquetpage.Leaf) ([]lxidx.PageSpan, error) {
	var scan parquetpage.ScanScratch
	defer scan.Close()

	spans := make([]lxidx.PageSpan, len(leaves))
	for i, lf := range leaves {
		if int(lf.ColIdx) >= len(rg.Columns) {
			return nil, fmt.Errorf("leaf %d out of row group columns (%d)", lf.ColIdx, len(rg.Columns))
		}
		colMeta := &rg.Columns[lf.ColIdx].MetaData
		off, length, err := parquetpage.ChunkByteRange(colMeta)
		if err != nil {
			return nil, err
		}
		if off < 0 || off+length > int64(len(raw)) {
			return nil, errors.New("column chunk out of file bounds")
		}
		cm, err := parquetpage.SynthesizeChunkFromBytes(raw[off:off+length], uint64(off), colMeta, lf.MaxRepLevel, nil, &scan)
		if err != nil {
			return nil, err
		}
		cm.RowGroupIdx = rgIdx
		cm.LeafColIdx = lf.ColIdx
		spans[i] = cm.PageSpan()
	}

	return spans, nil
}

// memPartSource is a zero-copy DirectPartSource over an in-memory byte slice.
type memPartSource struct {
	data []byte
}

var _ part.DirectPartSource = (*memPartSource)(nil)

func (m *memPartSource) ID() part.PartID                                  { return part.PartID{Size: int64(len(m.data))} }
func (m *memPartSource) Size() int64                                      { return int64(len(m.data)) }
func (m *memPartSource) IOPolicy() part.IOPolicy                          { return part.LocalIOPolicy() }
func (m *memPartSource) Close() error                                     { return nil }
func (m *memPartSource) DirectData() []byte                               { return m.data }
func (m *memPartSource) DirectBlocks() []byte                             { return nil }
func (m *memPartSource) Advise(_, _ int)                                  {}
func (m *memPartSource) PrefetchRanges(context.Context, []part.ByteRange) {}
func (m *memPartSource) PinRange(_ context.Context, off, length int64) (part.SectionView, error) {
	if off < 0 || length < 0 || off+length > int64(len(m.data)) {
		return part.SectionView{}, part.ErrCorrupt
	}

	return part.SectionView{Data: m.data[off : off+length]}, nil
}
func (m *memPartSource) PinTail(_ context.Context, hint part.TailHint) (part.SectionView, int64, int64, error) {
	n := int64(len(m.data))
	spec := hint.SpeculativeBytes
	if spec <= 0 || spec > n {
		spec = n
	}

	return part.SectionView{Data: m.data[n-spec:]}, n - spec, n, nil
}
