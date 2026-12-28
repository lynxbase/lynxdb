package colstore

import (
	"context"
	"encoding/binary"
	"slices"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// IndexSnapshot includes the time columns for exactly the rows counted by
// StatsSnapshot. A committed table version is immutable. Cache its answer
// until the next publication, but give each caller its own slice.
func (s *Store) IndexSnapshot() (*Snapshot, EventRange, []string) {
	var buffered timeFolds
	disk, events := s.statsSnapshot(&buffered)
	if events.Rows != 0 {
		return disk, events, disk.v.foldedNames(buffered)
	}
	v := disk.v
	v.foldOnce.Do(func() { v.folded = v.foldedNames(nil) })
	return disk, events, slices.Clone(v.folded)
}

type timeFolds map[string]timestamp.Fold

func (m *timeFolds) add(name string, f timestamp.Fold) {
	if *m == nil {
		*m = make(timeFolds)
	}
	(*m)[name] = (*m)[name].Intersect(f)
}

// Only immutable column metadata is read here. An in-flight flush can be
// sorting the value and row buffers while its columns are still visible.
func (m *timeFolds) addBatch(b *shred.Batch) {
	for _, c := range b.Columns() {
		if c.Count == 0 || c.Kind == vec.KindNull || c.Path == part.TimePath {
			continue
		}
		f := timestamp.NotFolded
		if c.Kind == vec.KindString {
			f = c.BufferedTimeFold()
		}
		m.add(c.Path, f)
	}
}

func (v *version) foldedNames(candidates timeFolds) []string {
	// A column can first appear in any part. Collect proofs first, then
	// check only their paths against the in-memory path tables.
	for _, h := range v.parts {
		if h.lazyOpen != nil {
			if !candidates.addRemote(h.Entry.TimeFolds) {
				return nil
			}
			continue
		}
		p, lease, err := h.Pin(context.Background())
		if err != nil || p == nil {
			lease.Release()
			if !candidates.addRemote(h.Entry.TimeFolds) {
				return nil
			}
			continue
		}
		p.RangeTimeFolds(candidates.add)
		lease.Release()
	}
	var names []string
	for path, f := range candidates {
		if !f.Valid() {
			continue
		}
		for _, h := range v.parts {
			if h.lazyOpen != nil {
				continue
			}
			p, lease, err := h.Pin(context.Background())
			if err != nil || p == nil {
				lease.Release()
				continue
			}
			if id, ok := p.PathID(path); ok {
				f = f.Intersect(p.TimeFold(id))
			}
			lease.Release()
			if !f.Valid() {
				break
			}
		}
		if f.Valid() {
			names = append(names, path)
		}
	}
	slices.Sort(names)
	return names
}

// Lazy S3 handles have no path table. Mirror non-null path names and
// their intervals in the manifest, including negative evidence so a
// missing column and a conflicting one remain distinguishable without GETs.
func remoteTimeFolds(p *part.Part) string {
	var buf strings.Builder
	var size [binary.MaxVarintLen64]byte
	buf.WriteByte(1) // format version, even when there are no user columns
	for id, path := range p.Paths() {
		if id == 0 {
			continue
		}
		f := p.TimeFold(uint32(id))
		if f == 0 {
			continue
		}
		n := binary.PutUvarint(size[:], uint64(len(path)))
		buf.Write(size[:n])
		buf.WriteString(path)
		buf.WriteByte(byte(f))
	}
	return buf.String()
}

func (m *timeFolds) addRemote(raw string) bool {
	if len(raw) == 0 || raw[0] != 1 {
		return false
	}
	for raw = raw[1:]; len(raw) > 0; {
		n, k := binary.Uvarint([]byte(raw))
		if k <= 0 || n >= uint64(len(raw)-k) {
			return false
		}
		raw = raw[k:]
		f := timestamp.Fold(raw[n])
		if f != timestamp.NotFolded && !f.Valid() {
			return false
		}
		m.add(raw[:n], f)
		raw = raw[n+1:]
	}
	return true
}
