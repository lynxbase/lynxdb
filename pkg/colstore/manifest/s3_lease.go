package manifest

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	// DefaultLeaseKey is the advisory writer lease object key under the catalog prefix.
	DefaultLeaseKey = "_catalog/lease.json"
	// DefaultLeaseTTL is the advisory writer lease expiration window.
	DefaultLeaseTTL = 30 * time.Second
	// DefaultLeaseRefreshInterval is how often the active writer renews lease.json.
	DefaultLeaseRefreshInterval = 10 * time.Second
	defaultLeaseReleaseTimeout  = 2 * time.Second
)

// LeaseDocument is the JSON payload stored in _catalog/lease.json.
// Correctness never depends on lease.json or wall-clock sync; hard writer
// exclusion is enforced monotonically by If-None-Match: "*" + WriterEpoch.
type LeaseDocument struct {
	WriterID    string `json:"writer_id"`
	Epoch       uint64 `json:"epoch"`
	ExpiresAtMs int64  `json:"expires_at_ms"`
}

// LeaseOptions configures an advisory LeaseManager over pkg/objstore.
type LeaseOptions struct {
	Store           objstore.Store
	Key             string
	WriterID        [16]byte
	TTL             time.Duration
	RefreshInterval time.Duration
	Clock           func() time.Time
}

// LeaseManager acquires and refreshes the advisory _catalog/lease.json object
// via conditional PutIfNoneMatch / PutIfMatch to fail fast on accidental
// dual-writer startup unless ForceTakeover is set.
type LeaseManager struct {
	store           objstore.Store
	key             string
	writerIDHex     string
	ttl             time.Duration
	refreshInterval time.Duration
	clock           func() time.Time
	catalogOwned    bool

	mu     sync.Mutex
	etag   string
	epoch  uint64
	stopCh chan struct{}
	wg     sync.WaitGroup
	closed bool
}

// NewLeaseManager creates a LeaseManager for opts.
func NewLeaseManager(opts LeaseOptions) *LeaseManager {
	key := opts.Key
	if key == "" {
		key = DefaultLeaseKey
	}
	ttl := opts.TTL
	if ttl <= 0 {
		ttl = DefaultLeaseTTL
	}
	refresh := opts.RefreshInterval
	if refresh <= 0 {
		refresh = DefaultLeaseRefreshInterval
	}
	clockFn := opts.Clock
	if clockFn == nil {
		clockFn = time.Now
	}
	wid := opts.WriterID
	if wid == ([16]byte{}) {
		wid = NewUUIDv7()
	}

	return &LeaseManager{
		store:           opts.Store,
		key:             key,
		writerIDHex:     hex.EncodeToString(wid[:]),
		ttl:             ttl,
		refreshInterval: refresh,
		clock:           clockFn,
	}
}

// Acquire claims the advisory writer lease for epoch. If another live writer
// holds an unexpired lease and forceTakeover is false, Acquire returns
// ErrWriterConflict without overwriting the lease.
func (m *LeaseManager) Acquire(ctx context.Context, epoch uint64, forceTakeover bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	const maxAttempts = 4
	for range maxAttempts {
		if err := ctx.Err(); err != nil {
			return err
		}
		nowMs := m.clock().UTC().UnixMilli()
		doc := LeaseDocument{
			WriterID:    m.writerIDHex,
			Epoch:       epoch,
			ExpiresAtMs: nowMs + m.ttl.Milliseconds(),
		}
		payload, err := json.Marshal(doc)
		if err != nil {
			return err
		}
		putOpts := objstore.PutOptions{
			ContentType:   "application/json",
			ContentLength: int64(len(payload)),
			CRC32C:        crc32.Checksum(payload, castagnoli),
			HasCRC32C:     true,
		}

		existingData, existingMeta, getErr := objstore.GetObject(ctx, m.store, m.key, objstore.GetOptions{
			Class: objstore.ClassMetadata,
		})
		if errors.Is(getErr, objstore.ErrNotFound) {
			meta, putErr := m.store.PutIfNoneMatch(ctx, m.key, bytes.NewReader(payload), putOpts)
			if putErr == nil {
				m.mu.Lock()
				m.etag = meta.ETag
				m.epoch = epoch
				m.mu.Unlock()

				return nil
			}
			if errors.Is(putErr, objstore.ErrPreconditionFailed) {
				continue
			}

			return putErr
		}
		if getErr != nil {
			return getErr
		}

		var cur LeaseDocument
		if json.Unmarshal(existingData, &cur) == nil {
			if cur.WriterID != "" && cur.WriterID != m.writerIDHex && cur.ExpiresAtMs > nowMs && !forceTakeover {
				return fmt.Errorf("%w: held by %s (epoch %d) until %d",
					ErrWriterConflict, cur.WriterID, cur.Epoch, cur.ExpiresAtMs)
			}
		}

		meta, putErr := m.store.PutIfMatch(ctx, m.key, existingMeta.ETag, bytes.NewReader(payload), putOpts)
		if putErr == nil {
			m.mu.Lock()
			m.etag = meta.ETag
			m.epoch = epoch
			m.mu.Unlock()

			return nil
		}
		if errors.Is(putErr, objstore.ErrPreconditionFailed) {
			continue
		}

		return putErr
	}

	return fmt.Errorf("%w: lease contention on %s", ErrWriterConflict, m.key)
}

// StartRefresh starts a background goroutine refreshing lease.json via
// PutIfMatch every RefreshInterval until Stop is called or another writer
// supersedes the lease.
func (m *LeaseManager) StartRefresh() {
	m.mu.Lock()
	if m.closed || m.stopCh != nil {
		m.mu.Unlock()

		return
	}
	stopCh := make(chan struct{})
	m.stopCh = stopCh
	m.wg.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.wg.Done()
		ticker := time.NewTicker(m.refreshInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				if !m.refreshOnce() {
					return
				}
			}
		}
	}()
}

func (m *LeaseManager) refreshOnce() bool {
	m.mu.Lock()
	if m.closed || m.etag == "" {
		m.mu.Unlock()

		return false
	}
	etag := m.etag
	epoch := m.epoch
	m.mu.Unlock()

	nowMs := m.clock().UTC().UnixMilli()
	doc := LeaseDocument{
		WriterID:    m.writerIDHex,
		Epoch:       epoch,
		ExpiresAtMs: nowMs + m.ttl.Milliseconds(),
	}
	payload, err := json.Marshal(doc)
	if err != nil {
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), min(m.refreshInterval, 5*time.Second))
	defer cancel()

	meta, err := m.store.PutIfMatch(ctx, m.key, etag, bytes.NewReader(payload), objstore.PutOptions{
		ContentType:   "application/json",
		ContentLength: int64(len(payload)),
		CRC32C:        crc32.Checksum(payload, castagnoli),
		HasCRC32C:     true,
	})
	if err != nil {
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			m.mu.Lock()
			if m.etag == etag {
				m.etag = ""
			}
			m.mu.Unlock()
		}
		// Another writer took over the lease; stop refreshing and let manifest
		// CAS enforce hard epoch fencing.
		return !errors.Is(err, objstore.ErrPreconditionFailed) && !errors.Is(err, objstore.ErrClosed)
	}
	m.mu.Lock()
	m.etag = meta.ETag
	m.mu.Unlock()

	return true
}

// Stop halts background lease refreshes, waits for the goroutine to exit, and
// best-effort expires the held lease via conditional PutIfMatch so a clean
// restart can immediately acquire leadership without ForceTakeover.
func (m *LeaseManager) Stop() {
	m.stop(true)
}

func (m *LeaseManager) stopWithoutRelease() {
	m.stop(false)
}

func (m *LeaseManager) stop(release bool) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()

		return
	}
	m.closed = true
	if m.stopCh != nil {
		close(m.stopCh)
	}
	m.mu.Unlock()
	m.wg.Wait()

	if !release || m.store == nil {
		return
	}
	m.mu.Lock()
	etag := m.etag
	epoch := m.epoch
	m.etag = ""
	m.mu.Unlock()
	if etag == "" {
		return
	}

	nowMs := m.clock().UTC().UnixMilli()
	doc := LeaseDocument{
		WriterID:    m.writerIDHex,
		Epoch:       epoch,
		ExpiresAtMs: nowMs,
	}
	payload, err := json.Marshal(doc)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), defaultLeaseReleaseTimeout)
	defer cancel()
	_, _ = m.store.PutIfMatch(ctx, m.key, etag, bytes.NewReader(payload), objstore.PutOptions{
		ContentType:   "application/json",
		ContentLength: int64(len(payload)),
		CRC32C:        crc32.Checksum(payload, castagnoli),
		HasCRC32C:     true,
	})
}
