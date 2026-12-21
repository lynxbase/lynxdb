package part

import (
	"encoding/binary"
	"math"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Usage tells where the bytes of parts go; its columns, with their
// dictionaries, and Regions add up to Bytes.
type Usage struct {
	Parts, Blocks    int
	Rows, InputBytes uint64
	Bytes            int64
	// Regions holds by name the bytes that belong to no column: headers,
	// footers, the heads of directories, the presence sections and the
	// filters that columns share, the checksums of filter pages and the
	// padding in front of groups.
	Regions map[string]int64
	Columns map[ColumnKey]*ColumnUsage
}

// ColumnKey names the column of a path that holds values of one kind.
type ColumnKey struct {
	Path string
	Kind vec.Kind
}

// ColumnUsage holds the bytes of one column over the blocks of parts.
type ColumnUsage struct {
	Blocks int
	Values uint64
	// ChunkBytes is what the chunks of the column take in its blocks,
	// DirectoryBytes its directory entries with their statistics and
	// constant values, FilterBytes the token filters of its own (including
	// NgramBytes, the portion spent on its n-gram filters).
	ChunkBytes, DirectoryBytes, FilterBytes, NgramBytes int64
	// Encodings holds by encoding the blocks, values and chunk bytes.
	Encodings map[string]*Amount
	// Sections holds the sections of the chunks by what they hold and how
	// they hold it; their bytes add up to ChunkBytes.
	Sections map[string]*Amount
	// Dictionary sums the part dictionaries of the column, whose bytes it
	// takes beside its chunks; nil when no part has one for it.
	Dictionary *DictionaryUsage
}

// DictionaryUsage sums the part dictionaries of one column.
type DictionaryUsage struct {
	Parts int
	// Codes counts the codes, Entries those that have a string, Exceptions
	// the strings kept as they are, and Values the values that blocks store
	// as codes.
	Codes, Entries, Exceptions, Values uint64
	// Bytes is what the dictionaries take: the slots of the packed strings,
	// the strings kept as they are, the bits that tell which codes have a
	// string, and the checksums of their pages.
	Bytes, SlotBytes, ExceptionBytes, LiveBytes, ChecksumBytes int64
	// FlatBytes is what the writers took the values stored as codes to take
	// in the forms of single blocks, an estimate.
	FlatBytes uint64
}

// add adds the dictionary d to u.
func (u *DictionaryUsage) add(d *Dictionary) {
	u.Parts++
	u.Codes += uint64(d.codes)
	u.Entries += uint64(d.stored)
	u.Exceptions += uint64(d.exceptions)
	u.Values += d.values
	u.Bytes += int64(d.size)
	u.SlotBytes += int64(d.slotsLen)
	u.ExceptionBytes += int64(d.exceptLen)
	u.LiveBytes += int64(d.liveLen)
	u.ChecksumBytes += int64(d.size - d.dataLen)
	u.FlatBytes += d.flat
}

// Amount is a share of a column, whose Values are a dictionary's entries for
// the sections of entries and whose RawBytes are what a byte section decodes
// to, eight for every integer, or zero where the format does not tell.
type Amount struct {
	Blocks   int
	Values   uint64
	Bytes    int64
	RawBytes int64
}

var (
	encodingNames = [...]string{
		encNone: "presence", encConst: "const", encFlat: "flat", encDict: "dict", encTime: "time", encTimed: "timed", encShared: "shared",
	}
	sharedNames   = [...]string{sharedPacked: "shared.codes.packed", sharedRuns: "shared.codes.runs"}
	blobNames     = [...]string{blobStored: "stored", blobZstd: "zstd", blobLZ4: "lz4", blobPacked: "packed"}
	presenceNames = [...]string{presenceBitmap: "bitmap", presenceList: "list", presenceHoles: "holes", presenceShared: "reference"}
	codesNames    = [...]string{codesPacked: "dict.codes.packed", codesRuns: "dict.codes.runs"}
	intNames      = [...]string{
		intFrames: "frames", intDeltaFrames: "delta_frames", intBytes8: "bytes8",
		intBytes16: "bytes16", intConst: "const", intScaled: "scaled", intPlanes: "planes",
	}
)

// AddUsage adds the bytes of the part to u, from its footer and directories
// and from the heads of the sections of the chunks of the paths that
// sections picks, none when it is nil; it decodes no chunk, but reading the
// heads touches the pages of every chunk picked.
func (p *Part) AddUsage(u *Usage, sections func(path string) bool) error {
	if u.Regions == nil {
		u.Regions = map[string]int64{}
	}
	if u.Columns == nil {
		u.Columns = map[ColumnKey]*ColumnUsage{}
	}
	u.Parts++
	u.Blocks += p.NumBlocks()
	u.Rows += p.Rows
	u.InputBytes += p.RawBytes
	u.Bytes += int64(len(p.data))
	u.Regions["header"] += headerSize
	u.Regions["trailer"] += trailerSize
	footer := p.addFooter(u)
	placed := int64(headerSize+trailerSize+footer) + int64(len(p.dirs))

	cols := make([]*ColumnUsage, len(p.paths)*kindSlots)
	walk := make([]bool, len(p.paths))
	for id, path := range p.paths {
		walk[id] = sections != nil && sections(path)
	}
	column := func(pathID uint32, kind vec.Kind) *ColumnUsage {
		slot := int(pathID)*kindSlots + int(kind)%kindSlots
		if cols[slot] == nil {
			key := ColumnKey{Path: p.paths[pathID], Kind: kind}
			if cols[slot] = u.Columns[key]; cols[slot] == nil {
				cols[slot] = &ColumnUsage{Encodings: map[string]*Amount{}, Sections: map[string]*Amount{}}
				u.Columns[key] = cols[slot]
			}
		}

		return cols[slot]
	}
	for i := 0; i < p.NumBlocks(); i++ {
		e := p.index[i*indexEntrySize:]
		start, size := binary.LittleEndian.Uint64(e[20:]), binary.LittleEndian.Uint32(e[28:])
		data := p.blocks[start : start+uint64(size)]
		placed += int64(size)
		dir, err := p.directory(i, e)
		if err != nil {
			return err
		}
		n, head := binary.Uvarint(dir)
		if head <= 0 || n > uint64(len(dir)-head)/dirEntrySize {
			return ErrCorrupt
		}
		u.Regions["directories.heads"] += int64(head)
		ents, stats := dir[head:head+int(n)*dirEntrySize], dir[head+int(n)*dirEntrySize:]
		chunks, statBytes, lead := int64(0), 0, size
		for j := 0; j < int(n); j++ {
			ent := ents[j*dirEntrySize:]
			pathID, kind, enc, flags := binary.LittleEndian.Uint32(ent), vec.Kind(ent[4]), ent[5], ent[6]
			count := int(binary.LittleEndian.Uint32(ent[8:]))
			off, length := binary.LittleEndian.Uint32(ent[12:]), binary.LittleEndian.Uint32(ent[16:])
			if int(pathID) >= len(p.paths) || uint64(off)+uint64(length) > uint64(len(data)) {
				return ErrCorrupt
			}
			lead = min(lead, off)
			ref := ColumnRef{Kind: kind, enc: enc, flags: flags, off: off, length: length, crc: binary.LittleEndian.Uint32(ent[20:])}
			stat := readStats(stats, binary.LittleEndian.Uint32(ent[24:]), &ref, p.presenceStats)
			if ref.bad || (ref.flags&flagSharedPresence != 0 && uint64(ref.presenceOff)+uint64(ref.presence) > uint64(len(data))) {
				return ErrCorrupt
			}
			statBytes += stat
			c := column(pathID, kind)
			c.Blocks++
			c.Values += uint64(count)
			c.ChunkBytes += int64(length)
			c.DirectoryBytes += int64(dirEntrySize + stat)
			name := "invalid"
			if int(enc) < len(encodingNames) {
				name = encodingNames[enc]
			}
			c.Encodings[name] = c.Encodings[name].add(1, count, int64(length), 0)
			chunks += int64(length)
			if walk[pathID] {
				walkChunk(c, &ref, count, data[off:off+length])
			}
		}
		if rest := len(stats) - statBytes; rest != 0 {
			u.Regions["directories.unaccounted"] += int64(rest)
		}
		// The presence sections that columns share lie ahead of the chunks.
		if lead > 0 {
			u.Regions["presence.shared"] += int64(lead)
		}
		if rest := int64(size) - int64(lead) - chunks; rest != 0 {
			u.Regions["blocks.unaccounted"] += rest
		}
	}
	for id, d := range p.dicts {
		if d == nil {
			continue
		}
		c := column(uint32(id), vec.KindString)
		if c.Dictionary == nil {
			c.Dictionary = &DictionaryUsage{}
		}
		c.Dictionary.add(d)
		placed += int64(d.size)
	}
	for g := range p.groups {
		grp := &p.groups[g]
		placed += int64(grp.size)
		u.Regions["filters.page_checksums"] += int64(grp.pages()) * tokenfilter.BlockBytes
	}
	for b := 0; b < p.NumBlocks() && len(p.groups) > 0; b++ {
		g, first, end := p.blockFilters(b)
		for f := first; f < end; f++ {
			bytes := int64(p.filterBlocks(g, f)) * tokenfilter.BlockBytes
			fe := p.filters[f*filterEntrySize:]
			if path := binary.LittleEndian.Uint32(fe); path != noPath {
				col := column(path, vec.Kind(fe[4]))
				col.FilterBytes += bytes
				if fe[6]&filterNgram != 0 {
					col.NgramBytes += bytes
				}
			} else if vec.Kind(fe[4]) == vec.KindInt {
				u.Regions["filters.numbers"] += bytes
			} else if fe[6]&filterNgram != 0 {
				u.Regions["filters.ngrams"] += bytes
			} else {
				u.Regions["filters.shared"] += bytes
			}
		}
	}
	// Only the alignment of large filter groups leaves gaps between regions.
	u.Regions["filters.padding"] += int64(len(p.data)) - placed

	return nil
}

func (a *Amount) add(blocks, values int, bytes, raw int64) *Amount {
	if a == nil {
		a = &Amount{}
	}
	a.Blocks += blocks
	a.Values += uint64(values)
	a.Bytes += bytes
	a.RawBytes += raw

	return a
}

// statSize returns the bytes of the statistics and constant value of a
// directory entry at offset at of stats.
func statSize(stats []byte, at uint32, kind vec.Kind, enc, flags uint8, presenceStats bool) int {
	return readStats(stats, at, &ColumnRef{Kind: kind, enc: enc, flags: flags, length: math.MaxUint32}, presenceStats)
}

// addFooter adds the sections of the footer to the regions of u and returns
// the footer's size.
func (p *Part) addFooter(u *Usage) int {
	trailer := p.data[len(p.data)-trailerSize:]
	off := binary.LittleEndian.Uint64(trailer)
	r := reader{buf: p.data[off : len(p.data)-trailerSize]}
	size, mark := len(r.buf), len(r.buf)
	take := func(name string) {
		u.Regions[name] += int64(mark - len(r.buf))
		mark = len(r.buf)
	}
	for n := r.uvarint(); n > 0 && !r.bad; n-- {
		r.bytes(r.uvarint())
	}
	for n := r.uvarint(); n > 0 && !r.bad; n-- {
		r.uvarint()
	}
	take("footer.paths")
	for n := r.uvarint(); n > 1 && !r.bad; n-- {
		r.uvarint()
	}
	take("footer.sort_key")
	r.bytes(r.uvarint() * indexEntrySize)
	take("footer.block_index")
	filters, groups := r.uvarint(), r.uvarint()
	r.bytes(filters * filterEntrySize)
	take("footer.filter_entries")
	r.bytes(groups * groupEntrySize)
	take("footer.filter_groups")
	r.uvarint()
	r.uvarint()
	take("footer.totals")
	if p.ordered {
		for i := 0; i <= p.NumBlocks() && !r.bad; i++ {
			r.bytes(r.uvarint())
		}
		take("footer.block_keys")
	}
	if p.ordered && len(p.sortKey) > 0 {
		for i := 0; i < p.NumBlocks()*(len(p.sortKey)+1) && !r.bad; i++ {
			r.uvarint()
		}
		take("footer.key_stats")
	}
	for i := 0; i < 4; i++ {
		r.uvarint()
	}
	take("footer.totals")
	if r.bad {
		u.Regions["footer.unparsed"] += int64(mark)
	} else {
		// The rows of the blocks by time, the dictionaries, and per-block
		// numeric fallback ranges close the footer.
		times := len(p.timeCounts) + len(binary.AppendUvarint(nil, uint64(len(p.timeCounts))))
		u.Regions["footer.counted_values"] += int64(mark - times - p.dictFooter - p.numRangesFooter)
		u.Regions["footer.time_counts"] += int64(times)
		u.Regions["footer.dictionaries"] += int64(p.dictFooter)
		if p.numRangesFooter > 0 {
			u.Regions["footer.number_ranges"] += int64(p.numRangesFooter)
		}
	}

	return size
}

// walkChunk adds the sections of a chunk to c from their heads alone.
func walkChunk(c *ColumnUsage, ref *ColumnRef, count int, chunk []byte) {
	kind, enc, flags := ref.Kind, ref.enc, ref.flags
	if flags&flagIndexed != 0 {
		words, lists, _, ok := ref.indexShape(chunk)
		if !ok || ref.bad {
			c.Sections["unparsed"] = c.Sections["unparsed"].add(1, count, int64(len(chunk)), 0)

			return
		}
		_, _, raw, _ := blobSpan(chunk[len(chunk)-int(ref.index):])
		c.Sections["index.lists"] = c.Sections["index.lists"].add(1, words, int64(lists), int64(raw))
		c.Sections["index.directory"] = c.Sections["index.directory"].add(1, words, int64(int(ref.index)-lists), 0)
		chunk = chunk[:len(chunk)-int(ref.index)]
	}
	s := sectionWalk{c: c, src: chunk, ok: true}
	if flags&flagSparse != 0 && flags&flagSharedPresence == 0 {
		mode := uint8(len(presenceNames))
		if len(chunk) > 0 {
			mode = chunk[0]
		}
		if mode >= uint8(len(presenceNames)) {
			s.ok = false
		} else {
			s.src = s.src[1:]
			s.blob("presence."+presenceNames[mode], count, 1)
		}
	}
	switch {
	case !s.ok, enc == encNone, enc == encConst:
	case enc == encTime:
		s.take("time", min(1, len(s.src)), count, 0)
	case kind == vec.KindBool && enc == encFlat:
		s.blob("bools", count, 0)
	case kind == vec.KindFloat && enc == encFlat:
		s.blob("floats", count, 0)
	case kind == vec.KindInt && enc == encFlat:
		s.ints("ints", count, 0)
	case enc == encFlat:
		s.ints("lengths", count, 0)
		s.text("values", count, flags&flagPaged != 0)
	case enc == encTimed:
		s.timed(count)
	case enc == encShared:
		if len(s.src) > 0 && s.src[0] <= sharedRuns {
			s.take(sharedNames[s.src[0]], len(s.src), count, 0)
		}
	case enc == encDict:
		entries, n := binary.Uvarint(s.src)
		if n <= 0 || entries > maxDictSize {
			s.ok = false

			break
		}
		s.src = s.src[n:]
		s.ints("dict.lengths", int(entries), n)
		s.text("dict.entries", int(entries), flags&flagPaged != 0)
		if s.ok && flags&flagCounts != 0 {
			rest, ok := skipCounts(s.src, int(entries))
			s.ok = ok
			if ok {
				s.take("dict.counts", len(s.src)-len(rest), int(entries), 0)
			}
		}
		if s.ok && len(s.src) > 0 && s.src[0] <= codesRuns {
			s.take(codesNames[s.src[0]], len(s.src), count, 0)
		}
	default:
		s.ok = false
	}
	if len(s.src) > 0 {
		s.add("unparsed", len(s.src), count, 0)
	}
}

// sectionWalk steps over the sections of a chunk.
type sectionWalk struct {
	c   *ColumnUsage
	src []byte
	ok  bool
}

func (s *sectionWalk) add(name string, n, values int, raw int64) {
	s.c.Sections[name] = s.c.Sections[name].add(1, values, int64(n), raw)
}

// take adds the next n bytes as a section and steps over them.
func (s *sectionWalk) take(name string, n, values int, raw int64) {
	s.add(name, n, values, raw)
	s.src = s.src[n:]
}

// blob steps over a byte section, adding to it the extra bytes before it
// that belong to it.
func (s *sectionWalk) blob(role string, values, extra int) {
	if !s.ok {
		return
	}
	form, n, raw, ok := blobSpan(s.src)
	if s.ok = ok; ok {
		s.add(role+"."+form, extra+n, values, int64(raw))
		s.src = s.src[n:]
	}
}

// text steps over the section of the values or the entries of a string
// column, a paged one when paged is set.
func (s *sectionWalk) text(role string, values int, paged bool) {
	if !paged {
		s.blob(role, values, 0)

		return
	}
	if !s.ok {
		return
	}
	_, n, _, ok := blobSpan(s.src)
	if s.ok = ok; ok {
		s.add(role+".paged", n, values, int64(pagedSize(s.src)))
		s.src = s.src[n:]
	}
}

// ints steps over an integer section of count values.
func (s *sectionWalk) ints(role string, count, extra int) {
	if !s.ok {
		return
	}
	form, n, ok := intsSpan(s.src, count)
	if s.ok = ok; ok {
		s.add(role+"."+form, extra+n, count, 8*int64(count))
		s.src = s.src[n:]
	}
}

// timed steps over the sections of a timed chunk of count values.
func (s *sectionWalk) timed(count int) {
	var v timedValues
	rest, ok := readTimedHead(s.src, count, &v, false)
	if !ok {
		s.ok = false

		return
	}
	head := len(s.src) - len(rest)
	s.take("timed.head", head, count, int64(v.size))
	count = v.kept
	s.ints("timed.differences", count, 0)
	if v.shift > 0 && len(s.src) > 0 {
		form := s.src[0]
		s.take("timed.low", 1, count, 0)
		if form == lowDict {
			entries, n := binary.Uvarint(s.src)
			if n <= 0 || entries > maxLowDict {
				s.ok = false

				return
			}
			s.src = s.src[n:]
			s.ints("timed.low.dict", int(entries), n)
		}
		s.ints("timed.low", count, 0)
	}
	for at := v.from + v.headDigits; v.form == formDigits && at < v.to && s.ok; at += v.tailDigits() {
		s.ints("timed.tail", count, 0)
	}
}

// blobSpan returns how the byte section at the start of src is stored, its
// size and the size of its payload once decoded.
func blobSpan(src []byte) (form string, n int, raw uint64, ok bool) {
	head, used := binary.Uvarint(src)
	if used <= 0 {
		return "", 0, 0, false
	}
	size, kind := head>>2, head&3
	raw = size
	if kind != blobStored {
		r, m := binary.Uvarint(src[used:])
		if m <= 0 {
			return "", 0, 0, false
		}
		raw, used = r, used+m
	}
	if size > uint64(len(src)-used) {
		return "", 0, 0, false
	}

	return blobNames[kind], used + int(size), raw, true
}

// intsSpan returns the framing of the integer section of count values at
// the start of src and its size.
func intsSpan(src []byte, count int) (form string, n int, ok bool) {
	if len(src) == 0 || int(src[0]) >= len(intNames) {
		return "", 0, false
	}
	switch mode := src[0]; mode {
	case intScaled:
		_, a := binary.Uvarint(src[1:])
		if a <= 0 {
			return "", 0, false
		}
		_, b := binary.Uvarint(src[1+a:])
		if b <= 0 {
			return "", 0, false
		}
		inner, m, ok := intsSpan(src[1+a+b:], count)

		return "scaled." + inner, 1 + a + b + m, ok
	case intBytes8, intBytes16:
		_, a := binary.Uvarint(src[1:])
		if a <= 0 {
			return "", 0, false
		}
		codec, m, _, ok := blobSpan(src[1+a:])

		return intNames[mode] + "." + codec, 1 + a + m, ok
	default:
		rest, ok := skipInts(src, count)

		return intNames[mode], len(src) - len(rest), ok
	}
}
