package parquet

import (
	"container/list"
	"context"
	"fmt"
	"sync"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/export"
	"github.com/lynxbase/lynxdb/pkg/ir"
)

// PartitionPool routes columnar batches into Hive-style key=value/ prefixes
// while capping simultaneously open shard writers via LRU eviction.
type PartitionPool struct {
	sink          export.Sink
	schema        *LockedSchema
	cfg           ShardConfig
	partitionCols []string
	maxOpen       int

	mu        sync.Mutex
	cond      *sync.Cond
	entries   map[string]*partEntry
	lru       *list.List // front = MRU, back = LRU
	nextSeq   map[string]int
	openSlots int // open entries + entries currently being evicted/committed
	maxSeen   int // high-water mark of openSlots for diagnostics/tests
	committed []export.CommittedPart
	closed    bool

	routerPool sync.Pool
}

type partEntry struct {
	key    string
	elem   *list.Element
	inUse  int
	mu     sync.Mutex
	writer *ShardWriter
}

type routerScratch struct {
	colIdx      []int
	isTS        []bool
	keyBuf      []byte
	bucketKeys  []string
	buckets     [][]uint32
	keyToBucket map[string]int
}

// NewPartitionPool creates a bounded LRU Hive partition writer pool.
func NewPartitionPool(
	sink export.Sink,
	schema *LockedSchema,
	cfg ShardConfig,
	partitionCols []string,
	maxOpen int,
) *PartitionPool {
	if maxOpen <= 0 {
		maxOpen = export.DefaultMaxOpenWriters
	}
	p := &PartitionPool{
		sink:          sink,
		schema:        schema,
		cfg:           cfg,
		partitionCols: partitionCols,
		maxOpen:       maxOpen,
		entries:       make(map[string]*partEntry, maxOpen),
		lru:           list.New(),
		nextSeq:       make(map[string]int),
	}
	p.cond = sync.NewCond(&p.mu)
	p.routerPool.New = func() any {
		return &routerScratch{
			colIdx:      make([]int, len(partitionCols)),
			isTS:        make([]bool, len(partitionCols)),
			keyBuf:      make([]byte, 0, 256),
			keyToBucket: make(map[string]int, 64),
		}
	}
	return p
}

// MaxConcurrentOpen returns the peak number of simultaneously open writers.
func (p *PartitionPool) MaxConcurrentOpen() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.maxSeen
}

// WriteBatch hash-routes every row in batch by PartitionBy columns and writes
// each partition's row indices into its ShardWriter without copying batches.
func (p *PartitionPool) WriteBatch(ctx context.Context, batch *exec.Result) error {
	if batch == nil || batch.Rows == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	sc := p.routerPool.Get().(*routerScratch)
	defer func() {
		clear(sc.keyToBucket)
		for i := range sc.buckets {
			sc.buckets[i] = sc.buckets[i][:0]
		}
		sc.bucketKeys = sc.bucketKeys[:0]
		p.routerPool.Put(sc)
	}()

	// Resolve partition column indices in batch once per batch.
	for i, name := range p.partitionCols {
		sc.colIdx[i] = -1
		sc.isTS[i] = name == ir.TimeColumn
		if idx, ok := p.schema.IndexByName[name]; ok && p.schema.Columns[idx].Type == ColTimestamp {
			sc.isTS[i] = true
		}
		for c := range batch.Columns {
			if batch.Columns[c].Name == name {
				sc.colIdx[i] = c
				break
			}
		}
	}

	// Route rows into per-partition index buckets.
	for row := range batch.Rows {
		sc.keyBuf = sc.keyBuf[:0]
		for i, name := range p.partitionCols {
			if i > 0 {
				sc.keyBuf = append(sc.keyBuf, '/')
			}
			sc.keyBuf = append(sc.keyBuf, name...)
			sc.keyBuf = append(sc.keyBuf, '=')
			var col *exec.Column
			if idx := sc.colIdx[i]; idx >= 0 {
				col = &batch.Columns[idx]
			}
			sc.keyBuf = appendPartitionValue(sc.keyBuf, col, row, sc.isTS[i])
		}

		// Go optimizes map[string]int lookup with string([]byte) to zero allocs.
		bIdx, ok := sc.keyToBucket[string(sc.keyBuf)]
		if !ok {
			keyStr := string(sc.keyBuf)
			bIdx = len(sc.bucketKeys)
			sc.keyToBucket[keyStr] = bIdx
			sc.bucketKeys = append(sc.bucketKeys, keyStr)
			if bIdx < len(sc.buckets) {
				sc.buckets[bIdx] = sc.buckets[bIdx][:0]
			} else {
				sc.buckets = append(sc.buckets, make([]uint32, 0, 64))
			}
		}
		sc.buckets[bIdx] = append(sc.buckets[bIdx], uint32(row))
	}

	// Write each partition bucket into its LRU-managed ShardWriter.
	for i, partKey := range sc.bucketKeys {
		indices := sc.buckets[i]
		if len(indices) == 0 {
			continue
		}
		if err := p.writePartition(ctx, partKey, batch, indices); err != nil {
			return err
		}
	}
	return nil
}

func (p *PartitionPool) writePartition(ctx context.Context, partKey string, batch *exec.Result, indices []uint32) error {
	entry, err := p.acquireEntry(ctx, partKey)
	if err != nil {
		return err
	}
	entry.mu.Lock()
	writeErr := entry.writer.WriteBatchIndices(ctx, batch, indices)
	entry.mu.Unlock()
	p.releaseEntry(entry)
	return writeErr
}

func (p *PartitionPool) acquireEntry(ctx context.Context, partKey string) (*partEntry, error) {
	p.mu.Lock()
	for {
		if p.closed {
			p.mu.Unlock()
			return nil, context.Canceled
		}
		if err := ctx.Err(); err != nil {
			p.mu.Unlock()
			return nil, err
		}
		if entry, ok := p.entries[partKey]; ok {
			entry.inUse++
			p.lru.MoveToFront(entry.elem)
			p.mu.Unlock()
			return entry, nil
		}

		// Fast path: room available below maxOpen.
		if p.openSlots < p.maxOpen {
			p.openSlots++
			if p.openSlots > p.maxSeen {
				p.maxSeen = p.openSlots
			}
			baseSeq := p.nextSeq[partKey]
			p.nextSeq[partKey] = baseSeq + 1
			sw, err := p.newPartitionWriter(partKey, baseSeq)
			if err != nil {
				p.openSlots--
				p.cond.Broadcast()
				p.mu.Unlock()
				return nil, err
			}
			entry := &partEntry{
				key:    partKey,
				inUse:  1,
				writer: sw,
			}
			entry.elem = p.lru.PushFront(entry)
			p.entries[partKey] = entry
			p.mu.Unlock()
			return entry, nil
		}

		// Pool full: pick least-recently-used unpinned entry to evict.
		victim := p.findEvictableLocked()
		if victim == nil {
			// All maxOpen writers are simultaneously pinned by other workers;
			// wait until one finishes its chunk.
			p.cond.Wait()
			continue
		}
		// Remove victim from map/LRU while keeping its openSlot reserved until
		// Commit finishes so active open uploads strictly never exceed maxOpen.
		delete(p.entries, victim.key)
		p.lru.Remove(victim.elem)
		victim.elem = nil
		p.mu.Unlock()

		victim.mu.Lock()
		parts, closeErr := victim.writer.Close(ctx)
		victim.mu.Unlock()

		p.mu.Lock()
		p.committed = append(p.committed, parts...)
		p.openSlots--
		p.cond.Broadcast()
		if closeErr != nil {
			p.mu.Unlock()
			return nil, closeErr
		}
		// Loop to re-check whether another worker opened partKey while we evicted.
	}
}

func (p *PartitionPool) findEvictableLocked() *partEntry {
	for e := p.lru.Back(); e != nil; e = e.Prev() {
		cand := e.Value.(*partEntry)
		if cand.inUse == 0 {
			return cand
		}
	}
	return nil
}

func (p *PartitionPool) releaseEntry(entry *partEntry) {
	p.mu.Lock()
	entry.inUse--
	p.cond.Broadcast()
	p.mu.Unlock()
}

func (p *PartitionPool) newPartitionWriter(partKey string, gen int) (*ShardWriter, error) {
	return NewShardWriter(p.sink, p.schema, p.cfg, func(seq int) string {
		return fmt.Sprintf("%s/part-%05d-%04d.parquet", partKey, gen, seq)
	})
}

// Close commits all remaining open partition writers and returns all committed parts.
func (p *PartitionPool) Close(ctx context.Context) ([]export.CommittedPart, error) {
	p.mu.Lock()
	p.closed = true
	remaining := make([]*partEntry, 0, len(p.entries))
	for _, entry := range p.entries {
		remaining = append(remaining, entry)
	}
	clear(p.entries)
	p.lru.Init()
	p.cond.Broadcast()
	p.mu.Unlock()

	var firstErr error
	for _, entry := range remaining {
		entry.mu.Lock()
		parts, err := entry.writer.Close(ctx)
		entry.mu.Unlock()
		p.mu.Lock()
		p.committed = append(p.committed, parts...)
		p.openSlots--
		p.mu.Unlock()
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	p.mu.Lock()
	out := p.committed
	p.mu.Unlock()
	return out, firstErr
}

// Abort immediately aborts every still-open partition writer.
func (p *PartitionPool) Abort(ctx context.Context) error {
	p.mu.Lock()
	p.closed = true
	remaining := make([]*partEntry, 0, len(p.entries))
	for _, entry := range p.entries {
		remaining = append(remaining, entry)
	}
	clear(p.entries)
	p.lru.Init()
	p.cond.Broadcast()
	p.mu.Unlock()

	var firstErr error
	for _, entry := range remaining {
		entry.mu.Lock()
		err := entry.writer.Abort(ctx)
		entry.mu.Unlock()
		p.mu.Lock()
		p.openSlots--
		p.mu.Unlock()
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
