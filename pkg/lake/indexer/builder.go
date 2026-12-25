package indexer

import (
	"bufio"
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/cespare/xxhash/v2"
	"github.com/lynxbase/parquet-go/encoding/thrift"
	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// DefaultReadAheadBytes is the per-worker sequential read-ahead buffer size (4 MiB).
	DefaultReadAheadBytes = 4 << 20
	// DefaultWorkerBudgetBytes is the hard per-worker memory cap (48 MiB).
	DefaultWorkerBudgetBytes = 48 << 20
	// DefaultFilterGroupMaxBytes bounds active filterGroup RAM before flush/spill (6 MiB).
	DefaultFilterGroupMaxBytes = 6 << 20

	speculativeParquetFooterBytes = 128 << 10
	maxParquetFooterBytes         = 64 << 20
	parquetMagic                  = "PAR1"
)

var (
	tailBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, speculativeParquetFooterBytes)
			return &b
		},
	}
	readAheadBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, DefaultReadAheadBytes)
			return &b
		},
	}
	streamScratchPool = sync.Pool{
		New: func() any {
			return parquetpage.NewStreamScratch(nil)
		},
	}
	bufioWriterPool = sync.Pool{
		New: func() any {
			return bufio.NewWriterSize(io.Discard, 64<<10)
		},
	}
	lxWriterPool = sync.Pool{
		New: func() any {
			return &lxidx.Writer{}
		},
	}
)

var defaultTimeFields = []string{
	"_time",
	"Timestamp",
	"timestamp",
	"time",
	"TimeUnixNano",
	"observed_time_unix_nano",
	"eventTime",
}

// BuildOptions configures single-file BuildSidecar execution.
type BuildOptions struct {
	// SourceKey maps Task.SourceURI to the key passed to SourceStore.
	// When nil, the bucket prefix is stripped from "s3://<bucket>/<key>".
	SourceKey func(sourceURI string) string

	// StripSourcePrefix removes an optional prefix already baked into SourceStore.
	StripSourcePrefix string

	// IndexBucket and IndexPrefix define the shadow-prefix URI when Registry is nil.
	IndexBucket    string
	IndexPrefix    string
	IndexKeyPrefix string

	// Registry is used for deterministic key derivation and conditional PutSidecar.
	// When nil, a temporary ShadowPrefixRegistry over indexStore is constructed.
	Registry *ShadowPrefixRegistry

	// Memory & indexing controls.
	Budget            *mem.Budget // if nil, a fresh budget of WorkerBudgetBytes is created
	WorkerBudgetBytes int64       // default 48 MiB when Budget is nil
	ReadAheadBytes    int         // default 4 MiB
	VBlockRows        uint32      // default 16384
	MaxOverheadRatio  float64     // default 0.055
	FilterGroupBytes  int64       // default 6 MiB
	SpillDir          string      // temporary spill directory (default os.TempDir)
	Puffin            bool        // wrap LXIX v1 stream in Iceberg PFA1 container
	BinaryAsString    bool
	TimeFields        []string

	// Optional retry wrapper injected by IndexLake for 503/TCP reset resilience.
	RetryFn func(ctx context.Context, op func() error) error
}

// BuildResult summarizes one single-pass BuildSidecar run.
type BuildResult struct {
	Ref             SidecarRef
	Stats           lxidx.WriteStats
	Raced412        bool
	PeakBudgetBytes int64
}

// BuildSidecar indexes one immutable Parquet object in sourceStore into a .lxidx
// (or Puffin-wrapped .lxidx) sidecar in a single 4 MiB sequential read-ahead
// pass under mem.Budget, and publishes it to indexStore via conditional PUT
// (If-None-Match: *). sourceStore is accessed strictly read-only.
func BuildSidecar(
	ctx context.Context,
	sourceStore objstore.Store,
	indexStore objstore.Store,
	task Task,
	opts BuildOptions,
) (BuildResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return BuildResult{}, err
	}
	if sourceStore == nil || indexStore == nil {
		return BuildResult{}, fmt.Errorf("indexer: source and index stores must be non-nil")
	}

	reg := opts.Registry
	if reg == nil {
		var err error
		reg, err = NewShadowPrefixRegistry(ShadowRegistryOptions{
			Store:              indexStore,
			IndexBucket:        opts.IndexBucket,
			IndexPrefix:        opts.IndexPrefix,
			KeyPrefix:          opts.IndexKeyPrefix,
			DeferManifestFlush: true,
		})
		if err != nil {
			return BuildResult{}, err
		}
	}

	budget := opts.Budget
	var cancelBudget context.CancelFunc
	if budget == nil {
		limit := opts.WorkerBudgetBytes
		if limit <= 0 {
			limit = DefaultWorkerBudgetBytes
		}
		ctx, cancelBudget = context.WithCancel(ctx)
		defer cancelBudget()
		budget = mem.NewBudget(limit, cancelBudget)
	}
	ctx = mem.WithBudget(ctx, budget)

	readAheadBytes := opts.ReadAheadBytes
	if readAheadBytes <= 0 {
		readAheadBytes = DefaultReadAheadBytes
	}
	vbRows := opts.VBlockRows
	if vbRows == 0 {
		vbRows = lxidx.DefaultVBlockRows
	}
	maxOverhead := opts.MaxOverheadRatio
	if maxOverhead <= 0 {
		maxOverhead = lxidx.DefaultMaxOverheadRatio
	}
	fgBytes := opts.FilterGroupBytes
	if fgBytes <= 0 {
		fgBytes = DefaultFilterGroupMaxBytes
	}

	canonicalURI := CanonicalURI(task.SourceURI)
	sourceKey := resolveSourceKey(canonicalURI, opts.SourceKey, opts.StripSourcePrefix)
	if sourceKey == "" {
		return BuildResult{}, fmt.Errorf("indexer: cannot resolve object key for %q", task.SourceURI)
	}

	retry := opts.RetryFn
	if retry == nil {
		retry = func(_ context.Context, op func() error) error { return op() }
	}

	// Resolve source size/ETag only if absent from Task (0 HEADs in normal flow).
	sourceSize := task.SourceSize
	sourceETag := objstore.NormalizeETag(task.SourceETag)
	if sourceSize <= 0 || sourceETag == "" {
		var meta objstore.ObjectMeta
		if err := retry(ctx, func() error {
			var herr error
			meta, herr = sourceStore.Head(ctx, sourceKey)

			return herr
		}); err != nil {
			return BuildResult{}, fmt.Errorf("head source %s: %w", canonicalURI, err)
		}
		if sourceSize <= 0 {
			sourceSize = meta.Size
		}
		if sourceETag == "" {
			sourceETag = objstore.NormalizeETag(meta.ETag)
		}
		task.SourceSize = sourceSize
		task.SourceETag = sourceETag
	}

	// 1. Read Parquet footer in 1-2 tail GETs under mem.Budget and retain the
	// speculative tail buffer so readAheadReader never re-fetches [tailOff, size).
	fileMeta, footerOff, footerLen, tail, err := readParquetFooterWithTail(ctx, sourceStore, sourceKey, sourceSize, sourceETag, budget, retry)
	if err != nil {
		return BuildResult{}, budget.Check(err)
	}

	schema, err := parquetpage.SchemaFromFileMetaData(fileMeta, opts.BinaryAsString)
	if err != nil {
		tail.Release()

		return BuildResult{}, fmt.Errorf("parse parquet schema %s: %w", canonicalURI, err)
	}
	schemaHash := computeSchemaHash(fileMeta.Schema)

	// 2. Map Parquet schema to lxidx.ColumnDesc and select timestamp leaf.
	timeFields := opts.TimeFields
	if len(timeFields) == 0 {
		timeFields = defaultTimeFields
	}
	colPlan := buildColumnPlan(schema, task.IcebergMeta, timeFields)

	// 3. Open sequential read-ahead stream (reusing tail directly for <= 128 KiB
	// files and capping remote GETs at tail.off for larger files).
	ra, err := newReadAheadReader(ctx, sourceStore, sourceKey, sourceSize, sourceETag, readAheadBytes, budget, retry, tail)
	if err != nil {
		return BuildResult{}, budget.Check(err)
	}
	defer ra.Close()

	// 4. Create temporary output file for streaming .lxidx write + CRC32C.
	lxFile, err := os.CreateTemp(opts.SpillDir, "lxidx-build-*.tmp")
	if err != nil {
		return BuildResult{}, fmt.Errorf("create temp lxidx file: %w", err)
	}
	lxPath := lxFile.Name()
	defer func() {
		_ = lxFile.Close()
		_ = os.Remove(lxPath)
	}()

	lxCRC := crc32.New(castagnoliTable)
	lxBufW := bufioWriterPool.Get().(*bufio.Writer)
	lxBufW.Reset(io.MultiWriter(lxFile, lxCRC))
	defer func() {
		lxBufW.Reset(io.Discard)
		bufioWriterPool.Put(lxBufW)
	}()

	srcBinding := lxidx.SourceBinding{
		URI:        canonicalURI,
		Size:       sourceSize,
		ETag:       sourceETag,
		SchemaHash: schemaHash,
	}
	wOpts := lxidx.WriterOptions{
		Source:              srcBinding,
		VBlockRows:          vbRows,
		MaxOverheadRatio:    maxOverhead,
		FilterGroupMaxBytes: fgBytes,
		SpillThresholdBytes: fgBytes,
		SpillDir:            opts.SpillDir,
		ParquetFooterOff:    footerOff,
		ParquetFooterLen:    footerLen,
		Budget:              budget,
	}
	if task.IcebergMeta != nil {
		wOpts.IcebergSchemaID = task.IcebergMeta.SchemaID
		wOpts.HasIcebergSchemaID = true
	}

	lxWriter := lxWriterPool.Get().(*lxidx.Writer)
	if err := lxWriter.Reset(lxBufW, colPlan.cols, wOpts); err != nil {
		lxWriterPool.Put(lxWriter)

		return BuildResult{}, budget.Check(err)
	}
	writerClosed := false
	defer func() {
		if !writerClosed {
			lxWriter.Abort()
		}
		lxWriterPool.Put(lxWriter)
	}()

	// 5. Stream RowGroups sequentially, reading column chunks in ascending file
	// offset order through the single 4 MiB read-ahead buffer.
	streamScratch := streamScratchPool.Get().(*parquetpage.StreamScratch)
	streamScratch.ResetBudget(budget)
	defer func() {
		streamScratch.ReleaseBudget()
		streamScratchPool.Put(streamScratch)
	}()

	leaves := schema.Leaves()
	type chunkOrderItem struct {
		leafIdx int
		off     int64
		length  int64
	}
	chunkOrder := make([]chunkOrderItem, 0, len(leaves))

	for rgIdx := range fileMeta.RowGroups {
		if err := ctx.Err(); err != nil {
			return BuildResult{}, budget.Check(err)
		}
		rg := &fileMeta.RowGroups[rgIdx]
		if len(rg.Columns) != len(leaves) {
			return BuildResult{}, fmt.Errorf("row group %d has %d columns, schema has %d", rgIdx, len(rg.Columns), len(leaves))
		}

		chunkOrder = chunkOrder[:0]
		for leafIdx := range rg.Columns {
			off, length, cerr := parquetpage.ChunkByteRange(&rg.Columns[leafIdx].MetaData)
			if cerr != nil {
				return BuildResult{}, cerr
			}
			if off < 0 || off+length > sourceSize {
				return BuildResult{}, fmt.Errorf("row group %d leaf %d range [%d,%d) exceeds source size %d",
					rgIdx, leafIdx, off, off+length, sourceSize)
			}
			chunkOrder = append(chunkOrder, chunkOrderItem{leafIdx: leafIdx, off: off, length: length})
		}
		// Sort by ascending file offset so the 4 MiB read-ahead reader streams
		// strictly forward with zero backward seeks.
		slices.SortFunc(chunkOrder, func(a, b chunkOrderItem) int {
			return cmp.Compare(a.off, b.off)
		})

		var rgw *lxidx.RowGroupWriter
		if rg.NumRows > 0 {
			rgw, err = lxWriter.BeginRowGroup(uint32(rgIdx), uint32(rg.NumRows))
			if err != nil {
				return BuildResult{}, budget.Check(err)
			}
		}

		for _, item := range chunkOrder {
			if err := ctx.Err(); err != nil {
				if rgw != nil {
					rgw.Abort()
				}

				return BuildResult{}, budget.Check(err)
			}
			leaf := leaves[item.leafIdx]
			cc := &rg.Columns[item.leafIdx]

			ra.SeekTo(item.off)

			colID, indexed := colPlan.leafToColID[item.leafIdx]
			extractTimes := item.leafIdx == colPlan.timeLeafIdx

			var onVB parquetpage.StreamVBlockFunc
			if rgw != nil && indexed && leaf.MaxRepLevel == 0 {
				onVB = func(vbInRG int, vc lxidx.VBlockColumn, times []int64) error {
					if extractTimes && len(times) > 0 {
						if err := rgw.SetVBlockTimes(vbInRG, times); err != nil {
							return err
						}
					}

					return rgw.AddColumnVBlock(vbInRG, vc)
				}
			}

			cm, serr := parquetpage.StreamColumnChunk(
				ra,
				uint64(item.off),
				&cc.MetaData,
				leaf,
				vbRows,
				colID,
				extractTimes,
				streamScratch,
				onVB,
			)
			if serr != nil {
				if rgw != nil {
					rgw.Abort()
				}

				return BuildResult{}, budget.Check(fmt.Errorf("row group %d leaf %d (%s): %w", rgIdx, item.leafIdx, leaf.Path, serr))
			}
			cm.RowGroupIdx = uint32(rgIdx)
			cm.LeafColIdx = uint32(item.leafIdx)
			if err := lxWriter.AddPageDir(cm.PageDirEntry()); err != nil {
				if rgw != nil {
					rgw.Abort()
				}

				return BuildResult{}, budget.Check(err)
			}
		}

		if rgw != nil {
			if err := rgw.Finish(); err != nil {
				return BuildResult{}, budget.Check(err)
			}
		}
	}

	// Release streaming decode scratch and the 4 MiB read-ahead buffer before
	// finalizing Close() so HOTCACHE encoding has maximum headroom under
	// mem.Budget; keep the footer tail buffer alive until lxWriter.Close()
	// finishes reading zero-copy schema strings decoded from FileMetaData.
	streamScratch.ReleaseBudget()
	ra.ReleaseReadAhead()

	if err := lxWriter.Close(); err != nil {
		return BuildResult{}, budget.Check(err)
	}
	writerClosed = true
	ra.Close()
	if err := lxBufW.Flush(); err != nil {
		return BuildResult{}, err
	}

	stats := lxWriter.Stats()
	uploadFile := lxFile
	uploadSize := stats.TotalBytes
	uploadCRC := lxCRC.Sum32()

	var (
		puffinFile    *os.File
		puffinPath    string
		puffinBlobOff int64
		puffinBlobLen int64
	)
	if opts.Puffin {
		if _, err := lxFile.Seek(0, io.SeekStart); err != nil {
			return BuildResult{}, err
		}
		puffinFile, err = os.CreateTemp(opts.SpillDir, "lxidx-puffin-*.tmp")
		if err != nil {
			return BuildResult{}, fmt.Errorf("create temp puffin file: %w", err)
		}
		puffinPath = puffinFile.Name()
		defer func() {
			_ = puffinFile.Close()
			_ = os.Remove(puffinPath)
		}()

		pCRC := crc32.New(castagnoliTable)
		pBufW := bufio.NewWriterSize(io.MultiWriter(puffinFile, pCRC), 64<<10)
		pOpts := lxidx.PuffinOptions{
			Fields: colPlan.fieldIDs,
		}
		if task.IcebergMeta != nil {
			pOpts.SnapshotID = task.IcebergMeta.SnapshotID
			pOpts.SequenceNumber = task.IcebergMeta.SequenceNumber
		}
		pMeta, perr := lxidx.WritePuffinReader(pBufW, lxFile, stats.TotalBytes, uint64(stats.HotcacheBytes), srcBinding, pOpts)
		if perr != nil {
			return BuildResult{}, fmt.Errorf("wrap puffin container: %w", perr)
		}
		if err := pBufW.Flush(); err != nil {
			return BuildResult{}, err
		}
		fi, err := puffinFile.Stat()
		if err != nil {
			return BuildResult{}, err
		}
		uploadFile = puffinFile
		uploadSize = fi.Size()
		uploadCRC = pCRC.Sum32()
		if len(pMeta.Blobs) > 0 {
			puffinBlobOff = pMeta.Blobs[0].Offset
			puffinBlobLen = pMeta.Blobs[0].Length
		}
	}

	// 6. Lock-free conditional PUT (If-None-Match: *) with 412 idempotency and
	// retry on transient 503/TCP resets (rewinding seekable temp file).
	var (
		sidecarURI string
		raced412   bool
	)
	if err := retry(ctx, func() error {
		if _, serr := uploadFile.Seek(0, io.SeekStart); serr != nil {
			return serr
		}
		_, uri, raced, perr := reg.PutSidecar(ctx, task, opts.Puffin, uploadFile, uploadSize, uploadCRC)
		if perr != nil {
			return perr
		}
		sidecarURI = uri
		raced412 = raced

		return nil
	}); err != nil {
		return BuildResult{}, budget.Check(fmt.Errorf("publish sidecar for %s: %w", canonicalURI, err))
	}

	ref := SidecarRef{
		SidecarURI:   sidecarURI,
		SidecarSize:  uploadSize,
		HotcacheLen:  uint32(stats.HotcacheBytes),
		SourceETag:   sourceETag,
		IsPuffin:     opts.Puffin,
		PuffinOffset: puffinBlobOff,
		PuffinLength: puffinBlobLen,
	}

	return BuildResult{
		Ref:             ref,
		Stats:           stats,
		Raced412:        raced412,
		PeakBudgetBytes: budget.Peak(),
	}, nil
}

func resolveSourceKey(canonicalURI string, custom func(string) string, stripPrefix string) string {
	if custom != nil {
		return custom(canonicalURI)
	}
	key := canonicalURI
	if strings.HasPrefix(key, "s3://") {
		rest := key[len("s3://"):]
		slash := strings.IndexByte(rest, '/')
		if slash < 0 {
			return ""
		}
		key = rest[slash+1:]
	}
	key = strings.TrimPrefix(key, "/")
	if stripPrefix != "" {
		pfx := normalizeKeyPrefix(stripPrefix)
		key = strings.TrimPrefix(key, pfx)
	}

	return key
}

type columnPlan struct {
	cols        []lxidx.ColumnDesc
	leafToColID map[int]uint32
	timeLeafIdx int
	fieldIDs    []int32
}

func buildColumnPlan(schema *parquetpage.Schema, ice *IcebergFileMeta, timeFields []string) columnPlan {
	plan := columnPlan{
		leafToColID: make(map[int]uint32, schema.NumLeaves()),
		timeLeafIdx: -1,
	}

	// Select timestamp leaf matching timeFields (exact, then case-insensitive, then first IsTime).
	sources := schema.Sources()
	flatByPath := make(map[string]*parquetpage.Leaf, len(sources))
	flatByLower := make(map[string]*parquetpage.Leaf, len(sources))
	var firstTimeLeaf *parquetpage.Leaf
	for _, src := range sources {
		if src.Shape == parquetpage.ShapeLeaf && src.Leaf != nil && src.Leaf.MaxRepLevel == 0 {
			flatByPath[src.Path] = src.Leaf
			lower := strings.ToLower(src.Path)
			if _, exists := flatByLower[lower]; !exists {
				flatByLower[lower] = src.Leaf
			}
			if firstTimeLeaf == nil && src.Leaf.Conv.IsTime() {
				firstTimeLeaf = src.Leaf
			}
		}
	}
	for _, tf := range timeFields {
		if lf, ok := flatByPath[tf]; ok {
			plan.timeLeafIdx = int(lf.ColIdx)

			break
		}
	}
	if plan.timeLeafIdx < 0 {
		for _, tf := range timeFields {
			if lf, ok := flatByLower[strings.ToLower(tf)]; ok {
				plan.timeLeafIdx = int(lf.ColIdx)

				break
			}
		}
	}
	if plan.timeLeafIdx < 0 && firstTimeLeaf != nil {
		plan.timeLeafIdx = int(firstTimeLeaf.ColIdx)
	}

	seenFieldID := make(map[int32]struct{})
	for _, src := range sources {
		fid := src.FieldID
		if ice != nil && ice.FieldIDs != nil {
			if mapped, ok := ice.FieldIDs[src.Path]; ok {
				fid = mapped
			}
		}
		if fid > 0 {
			if _, ok := seenFieldID[fid]; !ok {
				seenFieldID[fid] = struct{}{}
				plan.fieldIDs = append(plan.fieldIDs, fid)
			}
		}
		colID := uint32(len(plan.cols))
		if src.Shape == parquetpage.ShapeLeaf && src.Leaf != nil && src.Leaf.MaxRepLevel == 0 {
			lf := src.Leaf
			noWords := false
			if int(lf.ColIdx) == plan.timeLeafIdx && lf.Conv.IsTime() {
				// Monotonic timestamp columns are indexed via MinTime/MaxTime + TimeCounts + MinInt/MaxInt.
				noWords = true
			}
			plan.cols = append(plan.cols, lxidx.ColumnDesc{
				Path:           src.Path,
				Kind:           lf.Kind(),
				LeafColIdx:     lf.ColIdx,
				IcebergFieldID: fid,
				NoWords:        noWords,
			})
			plan.leafToColID[int(lf.ColIdx)] = colID
		} else {
			plan.cols = append(plan.cols, lxidx.ColumnDesc{
				Path:           src.Path,
				Kind:           vec.KindVariant,
				LeafColIdx:     lxidx.NoLeafCol,
				IcebergFieldID: fid,
				NoWords:        true,
			})
		}
	}
	slices.Sort(plan.fieldIDs)

	return plan
}

func computeSchemaHash(elems []format.SchemaElement) uint64 {
	var h xxhash.Digest
	var scratch [16]byte
	writeU32 := func(v uint32) {
		binary.LittleEndian.PutUint32(scratch[:4], v)
		_, _ = h.Write(scratch[:4])
	}
	for i := range elems {
		e := &elems[i]
		_, _ = h.WriteString(e.Name)
		_, _ = h.Write([]byte{0})
		if e.Type.Valid {
			writeU32(uint32(e.Type.V) + 1)
		} else {
			writeU32(0)
		}
		if e.TypeLength.Valid {
			writeU32(uint32(e.TypeLength.V))
		}
		if e.RepetitionType.Valid {
			writeU32(uint32(e.RepetitionType.V) + 1)
		}
		if e.NumChildren.Valid {
			writeU32(uint32(e.NumChildren.V))
		}
		if e.ConvertedType.Valid {
			writeU32(uint32(e.ConvertedType.V) + 1)
		}
		if e.LogicalType.Value != nil {
			_, _ = h.WriteString(e.LogicalType.String())
		}
		writeU32(uint32(e.FieldID))
	}

	return h.Sum64()
}

type parquetTail struct {
	acct   mem.Account
	buf    []byte
	pooled *[]byte
	off    int64
}

func (t *parquetTail) Release() {
	if t == nil {
		return
	}
	if t.pooled != nil {
		tailBufPool.Put(t.pooled)
		t.pooled = nil
	}
	t.buf = nil
	t.acct.ReleaseAll()
}

func readParquetFooter(
	ctx context.Context,
	store objstore.Store,
	key string,
	size int64,
	etag string,
	budget *mem.Budget,
	retry func(context.Context, func() error) error,
) (meta *format.FileMetaData, footerOff uint64, footerLen uint32, err error) {
	meta, footerOff, footerLen, tail, err := readParquetFooterWithTail(ctx, store, key, size, etag, budget, retry)
	if err == nil && meta != nil {
		// Clone zero-copy Thrift schema strings before returning tail.pooled to
		// tailBufPool when callers discard the tail buffer immediately.
		for i := range meta.Schema {
			meta.Schema[i].Name = strings.Clone(meta.Schema[i].Name)
		}
	}
	tail.Release()

	return meta, footerOff, footerLen, err
}

func readParquetFooterWithTail(
	ctx context.Context,
	store objstore.Store,
	key string,
	size int64,
	etag string,
	budget *mem.Budget,
	retry func(context.Context, func() error) error,
) (*format.FileMetaData, uint64, uint32, parquetTail, error) {
	if size < 12 {
		return nil, 0, 0, parquetTail{}, fmt.Errorf("parquet object %s too small (%d bytes)", key, size)
	}

	tailLen := min(size, int64(speculativeParquetFooterBytes))
	tailAcct := mem.NewAccount(budget, "indexer.parquet_tail")
	if err := tailAcct.ReserveNow(tailLen); err != nil {
		tailAcct.ReleaseAll()

		return nil, 0, 0, parquetTail{}, err
	}
	pooled := tailBufPool.Get().(*[]byte)
	tailBuf := (*pooled)[:tailLen]
	tailOff := size - tailLen
	tail := parquetTail{
		acct:   tailAcct,
		buf:    tailBuf,
		pooled: pooled,
		off:    tailOff,
	}
	retainTail := false
	defer func() {
		if !retainTail {
			tail.Release()
		}
	}()

	getOpts := objstore.GetOptions{
		IfMatchETag: etag,
		Class:       objstore.ClassMetadata,
	}
	if err := retry(ctx, func() error {
		n, gerr := store.GetRange(ctx, key, objstore.ByteRange{Offset: tailOff, Length: tailLen}, tailBuf, getOpts)
		if gerr != nil {
			return gerr
		}
		if int64(n) != tailLen {
			return objstore.ErrShortRead
		}

		return nil
	}); err != nil {
		return nil, 0, 0, parquetTail{}, fmt.Errorf("read parquet tail %s: %w", key, err)
	}

	if string(tailBuf[tailLen-4:]) != parquetMagic {
		return nil, 0, 0, parquetTail{}, fmt.Errorf("parquet object %s missing PAR1 trailer magic", key)
	}
	fLen := binary.LittleEndian.Uint32(tailBuf[tailLen-8 : tailLen-4])
	if fLen == 0 || int64(fLen) > maxParquetFooterBytes || int64(fLen)+12 > size {
		return nil, 0, 0, parquetTail{}, fmt.Errorf("parquet object %s invalid footer length %d for size %d", key, fLen, size)
	}
	fOff := size - 8 - int64(fLen)

	footerAcct := mem.NewAccount(budget, "indexer.parquet_footer")
	defer footerAcct.ReleaseAll()

	var footerBytes []byte
	if fOff >= tailOff {
		rel := fOff - tailOff
		footerBytes = tailBuf[rel : rel+int64(fLen)]
	} else {
		missing := tailOff - fOff
		if err := footerAcct.ReserveNow(int64(fLen)); err != nil {
			return nil, 0, 0, parquetTail{}, err
		}
		combined := make([]byte, fLen)
		if err := retry(ctx, func() error {
			n, gerr := store.GetRange(ctx, key, objstore.ByteRange{Offset: fOff, Length: missing}, combined[:missing], getOpts)
			if gerr != nil {
				return gerr
			}
			if int64(n) != missing {
				return objstore.ErrShortRead
			}

			return nil
		}); err != nil {
			return nil, 0, 0, parquetTail{}, fmt.Errorf("read parquet footer prefix %s: %w", key, err)
		}
		copy(combined[missing:], tailBuf[:tailLen-8])
		footerBytes = combined
	}

	meta, err := decodeParquetFileMetaData(footerBytes)
	if err != nil {
		return nil, 0, 0, parquetTail{}, fmt.Errorf("decode parquet footer %s: %w", key, err)
	}

	retainTail = true

	return meta, uint64(fOff), fLen, tail, nil
}

func decodeParquetFileMetaData(raw []byte) (meta *format.FileMetaData, err error) {
	defer func() {
		if p := recover(); p != nil {
			meta = nil
			err = fmt.Errorf("parquet footer decode panic: %w", panicerr.New(p))
		}
	}()
	var proto thrift.CompactProtocol
	pr := proto.NewReaderFromBytes(raw)
	out := new(format.FileMetaData)
	if err := thrift.NewDecoder(pr).Decode(out); err != nil {
		return nil, err
	}

	return out, nil
}

// readAheadReader streams an object sequentially through a fixed-size read-ahead
// buffer (default 4 MiB) charged against mem.Budget while serving any retained
// speculative footer tail bytes [tail.off, fileSize) directly without S3 re-fetch.
type readAheadReader struct {
	ctx         context.Context
	store       objstore.Store
	key         string
	fileSize    int64
	remoteLimit int64
	etag        string
	retry       func(context.Context, func() error) error

	tail     parquetTail
	acct     mem.Account
	readBuf  []byte
	pooled   *[]byte
	window   []byte // currently active slice (either a prefix of readBuf or tail.buf)
	winStart int64  // file offset of window[0]
	pos      int    // current read cursor within window
	nextOff  int64  // file offset for next refill
}

func newReadAheadReader(
	ctx context.Context,
	store objstore.Store,
	key string,
	fileSize int64,
	etag string,
	bufSize int,
	budget *mem.Budget,
	retry func(context.Context, func() error) error,
	tail parquetTail,
) (*readAheadReader, error) {
	remoteLimit := fileSize
	if len(tail.buf) > 0 && tail.off >= 0 && tail.off < fileSize {
		remoteLimit = tail.off
	}
	// Entire file is already resident in tail.buf (e.g. Parquet object <= 128 KiB):
	// reuse tail.buf directly with zero extra memory reservation and zero S3 GETs.
	if remoteLimit <= 0 && len(tail.buf) > 0 {
		return &readAheadReader{
			ctx:         ctx,
			store:       store,
			key:         key,
			fileSize:    fileSize,
			remoteLimit: 0,
			etag:        etag,
			retry:       retry,
			tail:        tail,
			window:      tail.buf,
			winStart:    0,
			pos:         0,
			nextOff:     fileSize,
		}, nil
	}

	if bufSize <= 0 {
		bufSize = DefaultReadAheadBytes
	}
	effSize := bufSize
	if remoteLimit > 0 && remoteLimit < int64(effSize) {
		effSize = int(remoteLimit)
	}
	acct := mem.NewAccount(budget, "indexer.readahead")
	if err := acct.ReserveNow(int64(effSize)); err != nil {
		acct.ReleaseAll()
		tail.Release()

		return nil, err
	}

	var readBuf []byte
	var pooled *[]byte
	if effSize <= DefaultReadAheadBytes {
		pooled = readAheadBufPool.Get().(*[]byte)
		readBuf = (*pooled)[:effSize]
	} else {
		readBuf = make([]byte, effSize)
	}

	return &readAheadReader{
		ctx:         ctx,
		store:       store,
		key:         key,
		fileSize:    fileSize,
		remoteLimit: remoteLimit,
		etag:        etag,
		retry:       retry,
		tail:        tail,
		acct:        acct,
		readBuf:     readBuf,
		pooled:      pooled,
	}, nil
}

func (r *readAheadReader) ReleaseReadAhead() {
	if r.pooled != nil {
		readAheadBufPool.Put(r.pooled)
		r.pooled = nil
	}
	r.readBuf = nil
	r.window = nil
	r.pos = 0
	r.acct.ReleaseAll()
}

func (r *readAheadReader) Close() {
	r.ReleaseReadAhead()
	r.tail.Release()
}

// SeekTo repositions the stream cursor to absolute file offset off, reusing
// already-buffered read-ahead or footer-tail bytes whenever off falls within them.
func (r *readAheadReader) SeekTo(off int64) {
	if rel := off - r.winStart; rel >= 0 && rel < int64(len(r.window)) {
		r.pos = int(rel)

		return
	}
	if len(r.tail.buf) > 0 && off >= r.tail.off && off <= r.fileSize {
		r.winStart = r.tail.off
		r.window = r.tail.buf
		r.pos = int(off - r.tail.off)
		r.nextOff = r.fileSize

		return
	}
	r.winStart = off
	r.window = nil
	r.pos = 0
	r.nextOff = off
}

func (r *readAheadReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.pos >= len(r.window) {
		if err := r.refill(); err != nil {
			return 0, err
		}
	}
	n := copy(p, r.window[r.pos:])
	r.pos += n

	return n, nil
}

func (r *readAheadReader) refill() error {
	if err := r.ctx.Err(); err != nil {
		return err
	}
	if r.nextOff >= r.fileSize {
		return io.EOF
	}
	if len(r.tail.buf) > 0 && r.nextOff >= r.tail.off {
		rel := int(r.nextOff - r.tail.off)
		r.winStart = r.nextOff
		r.window = r.tail.buf[rel:]
		r.pos = 0
		r.nextOff = r.fileSize

		return nil
	}

	want := min(int64(len(r.readBuf)), r.remoteLimit-r.nextOff)
	opts := objstore.GetOptions{
		IfMatchETag: r.etag,
		Class:       objstore.ClassColumnar,
	}
	var got int
	if err := r.retry(r.ctx, func() error {
		n, err := r.store.GetRange(r.ctx, r.key, objstore.ByteRange{
			Offset: r.nextOff,
			Length: want,
		}, r.readBuf[:want], opts)
		if err != nil {
			return err
		}
		if int64(n) != want {
			return objstore.ErrShortRead
		}
		got = n

		return nil
	}); err != nil {
		return err
	}

	r.winStart = r.nextOff
	r.window = r.readBuf[:got]
	r.pos = 0
	r.nextOff += int64(got)

	return nil
}
