package manifest

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	// DefaultCatalogPrefix is the S3 key prefix for cluster-wide catalog CAS commits.
	DefaultCatalogPrefix = "_catalog/"
	catalogCurrentName   = "CURRENT"
	catalogDeltaSuffix   = ".cman"
	catalogCkptSuffix    = ".cckpt"

	magicLXCT   uint32 = 0x5443584C // "LXCT" LE
	catalogVer1 uint16 = 1

	catalogFlagCheckpoint uint16 = 1 << 0
	catalogFlagZstd       uint16 = 1 << 1
	catalogFlagFenceOnly  uint16 = 1 << 2
	catalogHeaderSize            = 72
	catalogTrailerSize           = 4
)

// IndexState marks whether a catalog entry is active or tombstoned for deferred GC.
type IndexState string

const (
	IndexStateActive  IndexState = "active"
	IndexStateDeleted IndexState = "deleted"
)

// CatalogEntry maps a logical index name to its immutable 26-char ULID index_id
// and creation/updated settings JSON. Recreating a deleted index assigns a new
// ULID, isolating live readers and pending GC tombstones.
type CatalogEntry struct {
	Name        string          `json:"name"`
	IndexID     string          `json:"index_id"`
	Settings    json.RawMessage `json:"settings,omitempty"`
	State       IndexState      `json:"state"`
	CreatedAtMs int64           `json:"created_at_ms"`
	DeletedAtMs int64           `json:"deleted_at_ms,omitempty"`
}

type catalogCurrentHint struct {
	Seq     uint64 `json:"seq"`
	CkptSeq uint64 `json:"ckpt_seq"`
}

type catalogPayload struct {
	Entries []CatalogEntry `json:"entries,omitempty"`
	Deleted []CatalogEntry `json:"deleted,omitempty"`
}

type catalogRecord struct {
	Seq           uint64
	ParentSeq     uint64
	WriterEpoch   uint64
	WriterID      [16]byte
	CommitNonce   [16]byte
	CommittedAtMs int64
	IsCheckpoint  bool
	IsFenceOnly   bool
	Payload       catalogPayload
}

// S3CatalogOptions configures an S3Catalog over pkg/objstore.
type S3CatalogOptions struct {
	Store              objstore.Store
	Prefix             string // optional bucket prefix; catalog lives at <Prefix>/_catalog/
	ReadOnly           bool
	ForceTakeover      bool
	LeaseTTL           time.Duration
	LeaseRefresh       time.Duration
	CheckpointInterval uint64 // default 256
	WriterID           [16]byte
	Clock              func() time.Time
	OnFenced           func(error)
}

// S3Catalog manages the cluster-wide index catalog under _catalog/ with
// immutable ULID index_id assignment, conditional-write CAS, epoch fencing,
// advisory lease.json, and periodic Zstd checkpoints.
type S3Catalog struct {
	store              objstore.Store
	rootPrefix         string // "" or "<prefix>/"
	catalogPrefix      string // "_catalog/" or "<prefix>/_catalog/"
	readOnly           bool
	forceTakeover      bool
	checkpointInterval uint64
	writerID           [16]byte
	clock              func() time.Time
	onFenced           func(error)
	lease              *LeaseManager

	fenced    atomic.Bool
	closed    atomic.Bool
	epochAtom atomic.Uint64

	mu          sync.Mutex
	opened      bool
	localSeq    uint64
	lastCkptSeq uint64
	epoch       uint64
	active      map[string]CatalogEntry
	deleted     map[string]CatalogEntry // keyed by index_id
}

// NewS3Catalog constructs an S3Catalog. Call Open before mutating entries.
func NewS3Catalog(opts S3CatalogOptions) *S3Catalog {
	root := strings.Trim(opts.Prefix, "/")
	rootPrefix := ""
	if root != "" {
		rootPrefix = root + "/"
	}
	catalogPrefix := rootPrefix + DefaultCatalogPrefix
	wid := opts.WriterID
	if wid == ([16]byte{}) {
		wid = NewUUIDv7()
	}
	ckptInt := opts.CheckpointInterval
	if ckptInt == 0 {
		ckptInt = DefaultCheckpointInterval
	}
	clockFn := opts.Clock
	if clockFn == nil {
		clockFn = time.Now
	}

	var lease *LeaseManager
	if !opts.ReadOnly {
		lease = NewLeaseManager(LeaseOptions{
			Store:           opts.Store,
			Key:             catalogPrefix + "lease.json",
			WriterID:        wid,
			TTL:             opts.LeaseTTL,
			RefreshInterval: opts.LeaseRefresh,
			Clock:           clockFn,
		})
		lease.catalogOwned = true
	}

	return &S3Catalog{
		store:              opts.Store,
		rootPrefix:         rootPrefix,
		catalogPrefix:      catalogPrefix,
		readOnly:           opts.ReadOnly,
		forceTakeover:      opts.ForceTakeover,
		checkpointInterval: ckptInt,
		writerID:           wid,
		clock:              clockFn,
		onFenced:           opts.OnFenced,
		lease:              lease,
		active:             make(map[string]CatalogEntry),
		deleted:            make(map[string]CatalogEntry),
	}
}

// IndexPrefix returns the S3 key prefix "indexes/<index_id>" (under the
// catalog's root prefix) for indexID.
func (c *S3Catalog) IndexPrefix(indexID string) string {
	return c.rootPrefix + "indexes/" + indexID
}

// IndexSettingsKey returns "indexes/<index_id>/settings.json" under rootPrefix.
func (c *S3Catalog) IndexSettingsKey(indexID string) string {
	return c.IndexPrefix(indexID) + "/settings.json"
}

// Lease returns the catalog's advisory LeaseManager (nil when ReadOnly).
func (c *S3Catalog) Lease() *LeaseManager { return c.lease }

func (c *S3Catalog) currentKey() string { return c.catalogPrefix + catalogCurrentName }
func (c *S3Catalog) cmanKey(s uint64) string {
	return fmt.Sprintf("%s%020d%s", c.catalogPrefix, s, catalogDeltaSuffix)
}
func (c *S3Catalog) cckptKey(s uint64) string {
	return fmt.Sprintf("%s%020d%s", c.catalogPrefix, s, catalogCkptSuffix)
}

func parseCatalogKey(prefix, key string) (seq uint64, isCkpt, ok bool) {
	rel, trimmed := strings.CutPrefix(key, prefix)
	if !trimmed || strings.ContainsRune(rel, '/') {
		return 0, false, false
	}
	if num, has := strings.CutSuffix(rel, catalogDeltaSuffix); has && len(num) == 20 {
		v, err := strconv.ParseUint(num, 10, 64)
		if err != nil || v == 0 {
			return 0, false, false
		}

		return v, false, true
	}
	if num, has := strings.CutSuffix(rel, catalogCkptSuffix); has && len(num) == 20 {
		v, err := strconv.ParseUint(num, 10, 64)
		if err != nil || v == 0 {
			return 0, false, false
		}

		return v, true, true
	}

	return 0, false, false
}

// Open discovers the authoritative catalog head and, for writable catalogs,
// acquires _catalog/lease.json and fences WriterEpoch via PutIfNoneMatch.
func (c *S3Catalog) Open(ctx context.Context) ([]CatalogEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.closed.Load() {
		return nil, ErrClosed
	}

	var hint catalogCurrentHint
	if raw, _, err := objstore.GetObject(ctx, c.store, c.currentKey(), objstore.GetOptions{
		Class: objstore.ClassMetadata,
	}); err == nil {
		_ = json.Unmarshal(raw, &hint)
	} else if !errors.Is(err, objstore.ErrNotFound) {
		return nil, err
	}

	startAfter := ""
	if hint.CkptSeq > 0 {
		startAfter = c.cckptKey(hint.CkptSeq)
	}
	maxCkpt, maxDelta, err := c.listBounds(ctx, startAfter, hint.CkptSeq)
	if err != nil {
		return nil, err
	}

	active := make(map[string]CatalogEntry)
	deleted := make(map[string]CatalogEntry)
	var curSeq, curEpoch, ckptSeq uint64

	if maxCkpt > 0 {
		raw, _, getErr := objstore.GetObject(ctx, c.store, c.cckptKey(maxCkpt), objstore.GetOptions{
			Class: objstore.ClassMetadata,
		})
		if errors.Is(getErr, objstore.ErrNotFound) && startAfter != "" && maxCkpt == hint.CkptSeq {
			maxCkpt, maxDelta, err = c.listBounds(ctx, "", 0)
			if err != nil {
				return nil, err
			}
			if maxCkpt > 0 {
				raw, _, getErr = objstore.GetObject(ctx, c.store, c.cckptKey(maxCkpt), objstore.GetOptions{
					Class: objstore.ClassMetadata,
				})
			}
		}
		if maxCkpt > 0 {
			if getErr != nil {
				return nil, getErr
			}
			rec, decErr := decodeCatalogRecord(raw)
			if decErr != nil {
				return nil, decErr
			}
			if !rec.IsCheckpoint || rec.Seq != maxCkpt {
				return nil, fmt.Errorf("%w: catalog checkpoint %d mismatch", ErrCorrupt, maxCkpt)
			}
			for _, e := range rec.Payload.Entries {
				active[e.Name] = e
			}
			for _, e := range rec.Payload.Deleted {
				deleted[e.IndexID] = e
			}
			curSeq = rec.Seq
			curEpoch = rec.WriterEpoch
			ckptSeq = maxCkpt
		}
	}

	head := max(maxDelta, ckptSeq)
	for s := ckptSeq + 1; s <= head; s++ {
		raw, _, getErr := objstore.GetObject(ctx, c.store, c.cmanKey(s), objstore.GetOptions{
			Class: objstore.ClassMetadata,
		})
		if getErr != nil {
			return nil, getErr
		}
		rec, decErr := decodeCatalogRecord(raw)
		if decErr != nil {
			return nil, decErr
		}
		if err := applyCatalogDelta(&rec, &curSeq, &curEpoch, active, deleted); err != nil {
			return nil, err
		}
	}

	// Sequential forward probe past ListObjectsV2 watermark.
	for probe := head + 1; ; probe++ {
		raw, _, getErr := objstore.GetObject(ctx, c.store, c.cmanKey(probe), objstore.GetOptions{
			Class: objstore.ClassMetadata,
		})
		if errors.Is(getErr, objstore.ErrNotFound) {
			break
		}
		if getErr != nil {
			return nil, getErr
		}
		rec, decErr := decodeCatalogRecord(raw)
		if decErr != nil {
			return nil, decErr
		}
		if err := applyCatalogDelta(&rec, &curSeq, &curEpoch, active, deleted); err != nil {
			return nil, err
		}
	}

	c.mu.Lock()
	c.active = active
	c.deleted = deleted
	c.localSeq = curSeq
	c.lastCkptSeq = ckptSeq
	if c.readOnly {
		c.epoch = curEpoch
		c.epochAtom.Store(curEpoch)
		c.opened = true
		entries := c.listLocked()
		c.mu.Unlock()

		return entries, nil
	}
	myEpoch := curEpoch + 1
	c.epoch = myEpoch
	c.epochAtom.Store(myEpoch)
	c.mu.Unlock()

	if c.lease != nil {
		if err := c.lease.Acquire(ctx, myEpoch, c.forceTakeover); err != nil {
			return nil, err
		}
	}

	c.mu.Lock()
	c.opened = true
	c.mu.Unlock()

	if _, err := c.commitPayload(ctx, catalogPayload{}, true); err != nil {
		if c.lease != nil {
			c.lease.Stop()
		}

		return nil, err
	}
	if c.lease != nil {
		c.lease.StartRefresh()
	}

	c.mu.Lock()
	entries := c.listLocked()
	c.mu.Unlock()

	return entries, nil
}

func (c *S3Catalog) listBounds(ctx context.Context, startAfter string, initCkpt uint64) (maxCkpt, maxDelta uint64, err error) {
	maxCkpt = initCkpt
	err = objstore.ListAfter(ctx, c.store, c.catalogPrefix, startAfter, func(om objstore.ObjectMeta) error {
		seq, isCkpt, ok := parseCatalogKey(c.catalogPrefix, om.Key)
		if !ok {
			return nil
		}
		if isCkpt {
			if seq > maxCkpt {
				maxCkpt = seq
			}
		} else if seq > maxDelta {
			maxDelta = seq
		}

		return nil
	})

	return maxCkpt, maxDelta, err
}

// CreateIndex assigns a fresh immutable ULID index_id for name, writes
// indexes/<index_id>/settings.json, and commits the catalog CAS entry.
// If name is already active, returns the existing entry with created=false.
func (c *S3Catalog) CreateIndex(ctx context.Context, name string, settings json.RawMessage) (CatalogEntry, bool, error) {
	return c.CreateIndexWithID(ctx, name, NewULID(), settings)
}

// CreateIndexWithID creates active index name using the caller-provided
// immutable ULID indexID. Used by atomic online restore so parts and manifests
// can be materialized under indexID before publishing into the catalog.
func (c *S3Catalog) CreateIndexWithID(ctx context.Context, name, indexID string, settings json.RawMessage) (CatalogEntry, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if c.readOnly {
		return CatalogEntry{}, false, ErrReadOnly
	}
	if c.fenced.Load() {
		return CatalogEntry{}, false, ErrFenced
	}
	if !IsValidULID(indexID) {
		indexID = NewULID()
	}

	c.mu.Lock()
	if cur, exists := c.active[name]; exists {
		c.mu.Unlock()

		return cur, false, nil
	}
	c.mu.Unlock()

	entry := CatalogEntry{
		Name:        name,
		IndexID:     indexID,
		Settings:    bytes.Clone(settings),
		State:       IndexStateActive,
		CreatedAtMs: c.clock().UTC().UnixMilli(),
	}

	if len(entry.Settings) > 0 {
		_, err := c.store.PutIfNoneMatch(ctx, c.IndexSettingsKey(entry.IndexID), bytes.NewReader(entry.Settings), objstore.PutOptions{
			ContentType:   "application/json",
			ContentLength: int64(len(entry.Settings)),
			CRC32C:        crc32.Checksum(entry.Settings, castagnoli),
			HasCRC32C:     true,
		})
		if err != nil {
			return CatalogEntry{}, false, err
		}
	}

	if _, err := c.commitPayload(ctx, catalogPayload{Entries: []CatalogEntry{entry}}, false); err != nil {
		return CatalogEntry{}, false, err
	}

	return entry, true, nil
}

// UpdateIndexSettings updates settings for active index name via catalog CAS
// and refreshes indexes/<index_id>/settings.json.
func (c *S3Catalog) UpdateIndexSettings(ctx context.Context, name string, settings json.RawMessage) (CatalogEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if c.readOnly {
		return CatalogEntry{}, ErrReadOnly
	}
	if c.fenced.Load() {
		return CatalogEntry{}, ErrFenced
	}

	c.mu.Lock()
	cur, ok := c.active[name]
	c.mu.Unlock()
	if !ok {
		return CatalogEntry{}, fmt.Errorf("manifest: catalog index %q not found", name)
	}

	updated := cur
	updated.Settings = bytes.Clone(settings)
	if len(updated.Settings) > 0 {
		if _, err := c.store.Put(ctx, c.IndexSettingsKey(updated.IndexID), bytes.NewReader(updated.Settings), objstore.PutOptions{
			ContentType:   "application/json",
			ContentLength: int64(len(updated.Settings)),
			CRC32C:        crc32.Checksum(updated.Settings, castagnoli),
			HasCRC32C:     true,
		}); err != nil {
			return CatalogEntry{}, err
		}
	}

	if _, err := c.commitPayload(ctx, catalogPayload{Entries: []CatalogEntry{updated}}, false); err != nil {
		return CatalogEntry{}, err
	}

	return updated, nil
}

// DeleteIndex commits a deleted tombstone for name via catalog CAS. Subsequent
// CreateIndex(name, ...) calls allocate a brand-new ULID index_id.
func (c *S3Catalog) DeleteIndex(ctx context.Context, name string) (CatalogEntry, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if c.readOnly {
		return CatalogEntry{}, false, ErrReadOnly
	}
	if c.fenced.Load() {
		return CatalogEntry{}, false, ErrFenced
	}

	c.mu.Lock()
	cur, ok := c.active[name]
	c.mu.Unlock()
	if !ok {
		return CatalogEntry{}, false, nil
	}

	tomb := cur
	tomb.State = IndexStateDeleted
	tomb.DeletedAtMs = c.clock().UTC().UnixMilli()
	if _, err := c.commitPayload(ctx, catalogPayload{Deleted: []CatalogEntry{tomb}}, false); err != nil {
		return CatalogEntry{}, true, err
	}

	return tomb, true, nil
}

// Get returns the active CatalogEntry for name, if present.
func (c *S3Catalog) Get(name string) (CatalogEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.active[name]

	return e, ok
}

// List returns all active catalog entries sorted by Name.
func (c *S3Catalog) List() []CatalogEntry {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.listLocked()
}

// Deleted returns all tombstoned catalog entries sorted by IndexID.
func (c *S3Catalog) Deleted() []CatalogEntry {
	c.mu.Lock()
	defer c.mu.Unlock()
	ids := slices.Sorted(maps.Keys(c.deleted))
	out := make([]CatalogEntry, len(ids))
	for i, id := range ids {
		out[i] = c.deleted[id]
	}

	return out
}

func (c *S3Catalog) listLocked() []CatalogEntry {
	names := slices.Sorted(maps.Keys(c.active))
	out := make([]CatalogEntry, len(names))
	for i, name := range names {
		out[i] = c.active[name]
	}

	return out
}

// Fenced reports whether the catalog writer has been fenced by a higher epoch.
func (c *S3Catalog) Fenced() bool { return c.fenced.Load() }

// Epoch returns the active catalog writer epoch without blocking on in-flight CAS writes.
func (c *S3Catalog) Epoch() uint64 {
	return c.epochAtom.Load()
}

// Close stops the advisory lease refresh goroutine and marks the catalog closed.
func (c *S3Catalog) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	if c.lease != nil {
		c.lease.Stop()
	}

	return nil
}

func (c *S3Catalog) markFenced() {
	if !c.fenced.Swap(true) {
		if c.lease != nil {
			c.lease.stopWithoutRelease()
		}
		if c.onFenced != nil {
			c.onFenced(ErrFenced)
		}
	}
}

func (c *S3Catalog) commitPayload(ctx context.Context, payload catalogPayload, fenceOnly bool) (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed.Load() {
		return 0, ErrClosed
	}
	if c.fenced.Load() {
		return 0, ErrFenced
	}
	if !c.opened {
		return 0, fmt.Errorf("%w: catalog not opened", ErrCorrupt)
	}

	targetSeq := c.localSeq + 1
	nonce := NewUUIDv7()
	rec := catalogRecord{
		Seq:           targetSeq,
		ParentSeq:     c.localSeq,
		WriterEpoch:   c.epoch,
		WriterID:      c.writerID,
		CommitNonce:   nonce,
		CommittedAtMs: c.clock().UTC().UnixMilli(),
		IsFenceOnly:   fenceOnly,
		Payload:       payload,
	}
	encoded, err := encodeCatalogRecord(&rec, false)
	if err != nil {
		return 0, err
	}
	key := c.cmanKey(targetSeq)
	putOpts := objstore.PutOptions{
		ContentType:   "application/octet-stream",
		ContentLength: int64(len(encoded)),
		CRC32C:        crc32.Checksum(encoded, castagnoli),
		HasCRC32C:     true,
	}

	for attempt := range maxCommitRetries {
		_, putErr := c.store.PutIfNoneMatch(ctx, key, bytes.NewReader(encoded), putOpts)
		if putErr == nil {
			c.applyCommittedLocked(&rec)
			c.maybeCheckpointLocked(ctx)

			return targetSeq, nil
		}
		if errors.Is(putErr, objstore.ErrClosed) || errors.Is(putErr, objstore.ErrAccessDenied) {
			return 0, putErr
		}
		gotBytes, _, getErr := objstore.GetObject(ctx, c.store, key, objstore.GetOptions{
			Class: objstore.ClassMetadata,
		})
		if getErr == nil {
			got, decErr := decodeCatalogRecord(gotBytes)
			if decErr != nil {
				return 0, decErr
			}
			if got.WriterID == c.writerID && got.CommitNonce == nonce {
				c.applyCommittedLocked(&rec)
				c.maybeCheckpointLocked(ctx)

				return targetSeq, nil
			}
			if got.WriterEpoch > c.epoch || got.WriterID != c.writerID {
				c.markFenced()

				return 0, fmt.Errorf("%w: catalog seq %d owned by epoch %d", ErrFenced, targetSeq, got.WriterEpoch)
			}
		}
		if attempt == maxCommitRetries-1 || ctx.Err() != nil {
			return 0, putErr
		}
		if err := sleepCommitBackoff(ctx, attempt); err != nil {
			return 0, err
		}
	}

	return 0, fmt.Errorf("manifest: catalog commit seq %d exhausted retries", targetSeq)
}

func (c *S3Catalog) applyCommittedLocked(rec *catalogRecord) {
	c.localSeq = rec.Seq
	for _, e := range rec.Payload.Entries {
		c.active[e.Name] = e
	}
	for _, d := range rec.Payload.Deleted {
		if cur, ok := c.active[d.Name]; ok && cur.IndexID == d.IndexID {
			delete(c.active, d.Name)
		}
		c.deleted[d.IndexID] = d
	}
}

func (c *S3Catalog) maybeCheckpointLocked(ctx context.Context) {
	if c.checkpointInterval == 0 || c.localSeq-c.lastCkptSeq < c.checkpointInterval {
		c.writeCurrentHint(ctx)

		return
	}
	rec := catalogRecord{
		Seq:           c.localSeq,
		ParentSeq:     c.localSeq - 1,
		WriterEpoch:   c.epoch,
		WriterID:      c.writerID,
		CommitNonce:   NewUUIDv7(),
		CommittedAtMs: c.clock().UTC().UnixMilli(),
		IsCheckpoint:  true,
		Payload: catalogPayload{
			Entries: c.listLocked(),
			Deleted: func() []CatalogEntry {
				ids := slices.Sorted(maps.Keys(c.deleted))
				out := make([]CatalogEntry, len(ids))
				for i, id := range ids {
					out[i] = c.deleted[id]
				}

				return out
			}(),
		},
	}
	encoded, err := encodeCatalogRecord(&rec, true)
	if err != nil {
		return
	}
	_, err = c.store.PutIfNoneMatch(ctx, c.cckptKey(c.localSeq), bytes.NewReader(encoded), objstore.PutOptions{
		ContentType:   "application/octet-stream",
		ContentLength: int64(len(encoded)),
		CRC32C:        crc32.Checksum(encoded, castagnoli),
		HasCRC32C:     true,
	})
	if err == nil || errors.Is(err, objstore.ErrPreconditionFailed) {
		c.lastCkptSeq = c.localSeq
	}
	c.writeCurrentHint(ctx)
}

func (c *S3Catalog) writeCurrentHint(ctx context.Context) {
	payload, err := json.Marshal(catalogCurrentHint{
		Seq:     c.localSeq,
		CkptSeq: c.lastCkptSeq,
	})
	if err != nil {
		return
	}
	_, _ = c.store.Put(ctx, c.currentKey(), bytes.NewReader(payload), objstore.PutOptions{
		ContentType:   "application/json",
		ContentLength: int64(len(payload)),
		CRC32C:        crc32.Checksum(payload, castagnoli),
		HasCRC32C:     true,
	})
}

func applyCatalogDelta(rec *catalogRecord, curSeq, curEpoch *uint64, active, deleted map[string]CatalogEntry) error {
	if rec.Seq != *curSeq+1 || rec.ParentSeq != *curSeq {
		return fmt.Errorf("%w: catalog seq %d parent %d, want %d/%d",
			ErrCorrupt, rec.Seq, rec.ParentSeq, *curSeq+1, *curSeq)
	}
	if rec.WriterEpoch < *curEpoch {
		return fmt.Errorf("%w: catalog epoch regressed %d < %d", ErrCorrupt, rec.WriterEpoch, *curEpoch)
	}
	*curSeq = rec.Seq
	*curEpoch = rec.WriterEpoch
	for _, e := range rec.Payload.Entries {
		active[e.Name] = e
	}
	for _, d := range rec.Payload.Deleted {
		if cur, ok := active[d.Name]; ok && cur.IndexID == d.IndexID {
			delete(active, d.Name)
		}
		deleted[d.IndexID] = d
	}

	return nil
}

func encodeCatalogRecord(rec *catalogRecord, compress bool) ([]byte, error) {
	raw, err := json.Marshal(rec.Payload)
	if err != nil {
		return nil, err
	}
	var flags uint16
	if rec.IsCheckpoint {
		flags |= catalogFlagCheckpoint
	}
	if rec.IsFenceOnly {
		flags |= catalogFlagFenceOnly
	}
	payload := raw
	if compress {
		flags |= catalogFlagZstd
		enc := zstdEncPool.Get().(*zstd.Encoder)
		payload = enc.EncodeAll(raw, nil)
		zstdEncPool.Put(enc)
	}
	out := make([]byte, catalogHeaderSize+len(payload)+catalogTrailerSize)
	binary.LittleEndian.PutUint32(out[0:], magicLXCT)
	binary.LittleEndian.PutUint16(out[4:], catalogVer1)
	binary.LittleEndian.PutUint16(out[6:], flags)
	binary.LittleEndian.PutUint64(out[8:], rec.Seq)
	binary.LittleEndian.PutUint64(out[16:], rec.ParentSeq)
	binary.LittleEndian.PutUint64(out[24:], rec.WriterEpoch)
	copy(out[32:48], rec.WriterID[:])
	copy(out[48:64], rec.CommitNonce[:])
	binary.LittleEndian.PutUint32(out[64:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(out[68:], crc32.Checksum(out[:68], castagnoli))
	copy(out[catalogHeaderSize:], payload)
	binary.LittleEndian.PutUint32(out[catalogHeaderSize+len(payload):], crc32.Checksum(payload, castagnoli))

	return out, nil
}

func decodeCatalogRecord(data []byte) (catalogRecord, error) {
	if len(data) < catalogHeaderSize+catalogTrailerSize {
		return catalogRecord{}, fmt.Errorf("%w: truncated catalog record", ErrCorrupt)
	}
	if binary.LittleEndian.Uint32(data[0:]) != magicLXCT {
		return catalogRecord{}, fmt.Errorf("%w: bad catalog magic", ErrCorrupt)
	}
	if crc32.Checksum(data[:68], castagnoli) != binary.LittleEndian.Uint32(data[68:]) {
		return catalogRecord{}, fmt.Errorf("%w: catalog header crc mismatch", ErrCorrupt)
	}
	if binary.LittleEndian.Uint16(data[4:]) != catalogVer1 {
		return catalogRecord{}, fmt.Errorf("%w: unsupported catalog version", ErrCorrupt)
	}
	flags := binary.LittleEndian.Uint16(data[6:])
	payloadLen := int(binary.LittleEndian.Uint32(data[64:]))
	if catalogHeaderSize+payloadLen+catalogTrailerSize != len(data) {
		return catalogRecord{}, fmt.Errorf("%w: catalog payload length mismatch", ErrCorrupt)
	}
	wirePayload := data[catalogHeaderSize : catalogHeaderSize+payloadLen]
	if crc32.Checksum(wirePayload, castagnoli) != binary.LittleEndian.Uint32(data[catalogHeaderSize+payloadLen:]) {
		return catalogRecord{}, fmt.Errorf("%w: catalog payload crc mismatch", ErrCorrupt)
	}
	raw := wirePayload
	if flags&catalogFlagZstd != 0 {
		dec := zstdDecPool.Get().(*zstd.Decoder)
		var derr error
		raw, derr = dec.DecodeAll(wirePayload, nil)
		zstdDecPool.Put(dec)
		if derr != nil {
			return catalogRecord{}, fmt.Errorf("%w: catalog zstd decode: %w", ErrCorrupt, derr)
		}
	}
	var payload catalogPayload
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &payload); err != nil {
			return catalogRecord{}, fmt.Errorf("%w: catalog json: %w", ErrCorrupt, err)
		}
	}
	var rec catalogRecord
	rec.Seq = binary.LittleEndian.Uint64(data[8:])
	rec.ParentSeq = binary.LittleEndian.Uint64(data[16:])
	rec.WriterEpoch = binary.LittleEndian.Uint64(data[24:])
	copy(rec.WriterID[:], data[32:48])
	copy(rec.CommitNonce[:], data[48:64])
	rec.IsCheckpoint = flags&catalogFlagCheckpoint != 0
	rec.IsFenceOnly = flags&catalogFlagFenceOnly != 0
	rec.Payload = payload

	return rec, nil
}
