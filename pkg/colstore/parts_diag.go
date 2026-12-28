package colstore

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
)

// PartDiag describes a physical LXPT part across local, cold-local, or S3
// tiers for diagnostic introspection (system.parts).
type PartDiag struct {
	Partition         string
	PartID            string
	Tier              string // "local", "cold_local", "s3"
	Active            bool
	Rows              int64
	BytesOnDisk       int64
	UncompressedBytes int64
	FilterBytes       int64
	NgramBytes        int64
	MinTime           int64 // Unix nanoseconds
	MaxTime           int64 // Unix nanoseconds
	Level             int64
	CreatedAt         int64 // Unix nanoseconds
}

// TierName maps a manifest.Location to its canonical diagnostic tier string.
func TierName(loc manifest.Location) string {
	switch loc {
	case manifest.LocationLocalCold:
		return "cold_local"
	case manifest.LocationS3:
		return "s3"
	default:
		return "local"
	}
}

// FormatPartitionName returns the partition label for a part's partition ID.
func (s *Store) FormatPartitionName(partitionID int64) string {
	if s == nil || s.opts.Partition <= 0 {
		return "default"
	}

	return s.span(partitionID).Start.UTC().Format(time.RFC3339)
}

// PartsDiag snapshots active and retired/pending-GC parts of s without blocking
// concurrent writers or issuing remote S3 GETs. When wantCreatedAt is false,
// local file os.Stat syscalls are skipped.
func (s *Store) PartsDiag(wantActive, wantInactive, wantFilters, wantCreatedAt bool) []PartDiag {
	if s == nil {
		return nil
	}
	var out []PartDiag

	if wantActive {
		snap := s.Table().metaSnapshot()
		parts := snap.Parts()
		out = make([]PartDiag, 0, len(parts))
		for _, h := range parts {
			base := h.PartFileName()
			partID := strings.TrimSuffix(base, ".part")
			loc := h.Entry.Location
			minT, maxT := h.MetaTimeBounds()
			var rawBytes int64
			var filterB, ngramB int64
			if h.Entry.RawBytes > 0 {
				rawBytes = int64(h.Entry.RawBytes)
			}
			if wantFilters {
				if loc != manifest.LocationS3 {
					if p, lease, err := h.Pin(context.Background()); err == nil && p != nil {
						if rawBytes == 0 {
							rawBytes = int64(p.RawBytes)
						}
						filterB = p.FilterBytes()
						ngramB = p.NgramBytes()
						lease.Release()
					}
				} else if p, lease, ok := h.TryPin(); ok {
					if rawBytes == 0 {
						rawBytes = int64(p.RawBytes)
					}
					filterB = p.FilterBytes()
					ngramB = p.NgramBytes()
					lease.Release()
				}
			} else if rawBytes == 0 {
				if p, lease, ok := h.TryPin(); ok {
					rawBytes = int64(p.RawBytes)
					lease.Release()
				}
			}
			var createdNs int64
			if wantCreatedAt {
				createdNs = s.partCreatedAtNs(h.Entry.Key, base, loc, minT)
			}
			out = append(out, PartDiag{
				Partition:         s.FormatPartitionName(h.Partition),
				PartID:            partID,
				Tier:              TierName(loc),
				Active:            true,
				Rows:              int64(h.MetaRows()),
				BytesOnDisk:       int64(h.MetaSize()),
				UncompressedBytes: rawBytes,
				FilterBytes:       filterB,
				NgramBytes:        ngramB,
				MinTime:           minT,
				MaxTime:           maxT,
				Level:             int64(h.Tier),
				CreatedAt:         createdNs,
			})
		}
		snap.Release()
	}

	if wantInactive && s.dir != nil {
		seenInactive := make(map[string]struct{})
		type retiredLocal struct {
			name string
			loc  manifest.Location
			meta PartMeta
			size int64
		}
		var locals []retiredLocal
		s.dir.retiredMu.Lock()
		for _, ref := range s.dir.retired {
			if ref == nil {
				continue
			}
			locals = append(locals, retiredLocal{
				name: ref.name,
				loc:  ref.loc,
				meta: ref.meta,
				size: ref.size,
			})
		}
		s.dir.retiredMu.Unlock()

		for _, r := range locals {
			base := filepath.Base(r.name)
			partID := strings.TrimSuffix(base, ".part")
			seenInactive[partID] = struct{}{}
			var createdNs int64
			if wantCreatedAt {
				createdNs = s.partCreatedAtNs(r.name, base, r.loc, 0)
			}
			out = append(out, PartDiag{
				Partition:   s.FormatPartitionName(r.meta.Partition),
				PartID:      partID,
				Tier:        TierName(r.loc),
				Active:      false,
				BytesOnDisk: r.size,
				Level:       int64(r.meta.Tier),
				CreatedAt:   createdNs,
			})
		}

		type pendingGCProvider interface {
			PendingGC() []manifest.RetiredEntry
		}
		s.dir.mu.Lock()
		mstore := s.dir.mstore
		s.dir.mu.Unlock()
		var pending []manifest.RetiredEntry
		if p, ok := mstore.(pendingGCProvider); ok {
			pending = p.PendingGC()
		}

		for _, p := range pending {
			base := filepath.Base(p.Key)
			partID := strings.TrimSuffix(base, ".part")
			if _, dup := seenInactive[partID]; dup {
				continue
			}
			seenInactive[partID] = struct{}{}
			var createdNs int64
			if wantCreatedAt {
				createdNs = s.partCreatedAtNs(p.Key, base, p.Location, p.RetiredAtMs*int64(time.Millisecond))
			}
			out = append(out, PartDiag{
				Partition:   "default",
				PartID:      partID,
				Tier:        TierName(p.Location),
				Active:      false,
				BytesOnDisk: int64(p.Size),
				CreatedAt:   createdNs,
			})
		}
	}

	slices.SortFunc(out, func(a, b PartDiag) int {
		if a.Partition != b.Partition {
			return strings.Compare(a.Partition, b.Partition)
		}
		if a.PartID != b.PartID {
			return strings.Compare(a.PartID, b.PartID)
		}
		if a.Active != b.Active {
			if a.Active {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Tier, b.Tier)
	})

	return out
}

func (s *Store) partCreatedAtNs(key, base string, loc manifest.Location, fallbackNs int64) int64 {
	stem := strings.TrimSuffix(base, ".part")
	if ms, ok := manifest.ULIDTimestampMs(stem); ok && ms > 0 {
		return ms * int64(time.Millisecond)
	}
	if loc != manifest.LocationS3 && s.dir != nil && base != "" {
		if info, err := os.Stat(s.dir.partPath(base, loc)); err == nil {
			return info.ModTime().UTC().UnixNano()
		}
	}
	if key != "" {
		if ms, ok := manifest.ULIDTimestampMs(strings.TrimSuffix(filepath.Base(key), ".part")); ok && ms > 0 {
			return ms * int64(time.Millisecond)
		}
	}

	return fallbackNs
}
