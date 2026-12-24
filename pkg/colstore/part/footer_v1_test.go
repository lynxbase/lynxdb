package part

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
	"unicode"

	"github.com/lynxbase/lynxdb/internal/benchdata"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func rewriteV1Trailer(buf []byte, mutate func(tr *trailerV1)) {
	trBytes := buf[len(buf)-trailerSize:]
	tr, err := decodeTrailerV1(trBytes, uint64(len(buf)))
	if err != nil {
		// Allow tests to re-sign trailers after modifying footer bytes.
		tr = trailerV1{
			footerOff:       binary.LittleEndian.Uint64(trBytes[trailerFooterOffOffset:]),
			footerLen:       binary.LittleEndian.Uint64(trBytes[trailerFooterLenOffset:]),
			hotTailOff:      binary.LittleEndian.Uint64(trBytes[trailerHotTailOffOffset:]),
			compatFlags:     binary.LittleEndian.Uint64(trBytes[trailerCompatOffset:]),
			incompatFlags:   binary.LittleEndian.Uint64(trBytes[trailerIncompatOffset:]),
			footerCRC:       binary.LittleEndian.Uint32(trBytes[trailerFooterCRCOffset:]),
			trailerLen:      binary.LittleEndian.Uint16(trBytes[trailerLenOffset:]),
			tokenUnicodeVer: binary.LittleEndian.Uint16(trBytes[trailerUnicodeOffset:]),
			dirsCRC:         binary.LittleEndian.Uint32(trBytes[trailerDirsCRCOffset:]),
			version:         binary.LittleEndian.Uint32(trBytes[trailerVersionOffset:]),
			magic:           binary.LittleEndian.Uint32(trBytes[trailerMagicOffset:]),
		}
	}
	if tr.footerOff+tr.footerLen <= uint64(len(buf)-trailerSize) {
		tr.footerCRC = crc32.Checksum(buf[tr.footerOff:tr.footerOff+tr.footerLen], castagnoli)
	}
	if mutate != nil {
		mutate(&tr)
	}
	binary.LittleEndian.PutUint64(trBytes[trailerFooterOffOffset:], tr.footerOff)
	binary.LittleEndian.PutUint64(trBytes[trailerFooterLenOffset:], tr.footerLen)
	binary.LittleEndian.PutUint64(trBytes[trailerHotTailOffOffset:], tr.hotTailOff)
	binary.LittleEndian.PutUint64(trBytes[trailerCompatOffset:], tr.compatFlags)
	binary.LittleEndian.PutUint64(trBytes[trailerIncompatOffset:], tr.incompatFlags)
	binary.LittleEndian.PutUint32(trBytes[trailerFooterCRCOffset:], tr.footerCRC)
	binary.LittleEndian.PutUint16(trBytes[trailerLenOffset:], tr.trailerLen)
	binary.LittleEndian.PutUint16(trBytes[trailerUnicodeOffset:], tr.tokenUnicodeVer)
	binary.LittleEndian.PutUint32(trBytes[trailerDirsCRCOffset:], tr.dirsCRC)
	binary.LittleEndian.PutUint32(trBytes[trailerVersionOffset:], tr.version)
	binary.LittleEndian.PutUint32(trBytes[trailerMagicOffset:], tr.magic)
	binary.LittleEndian.PutUint32(trBytes[trailerCRCOffset:], trailerChecksum(trBytes))
}

func injectTLVSection(t *testing.T, raw []byte, id, flags uint16, payload []byte) []byte {
	t.Helper()
	tr, err := decodeTrailerV1(raw[len(raw)-trailerSize:], uint64(len(raw)))
	if err != nil {
		t.Fatal(err)
	}
	oldFooter := raw[tr.footerOff : tr.footerOff+tr.footerLen]
	descs, err := parseSectionTable(oldFooter, nil)
	if err != nil {
		t.Fatal(err)
	}
	oldCount := len(descs)
	newCount := oldCount + 1
	oldTableSize := footerTableHeaderSize + oldCount*sectionDescSize
	newTableSize := footerTableHeaderSize + newCount*sectionDescSize
	oldPayloads := oldFooter[oldTableSize:]
	newFooter := make([]byte, newTableSize+len(oldPayloads)+len(payload))
	binary.LittleEndian.PutUint16(newFooter[0:], uint16(newCount))
	binary.LittleEndian.PutUint16(newFooter[2:], 0)
	for i, d := range descs {
		e := newFooter[footerTableHeaderSize+i*sectionDescSize:]
		binary.LittleEndian.PutUint16(e[0:], d.id)
		binary.LittleEndian.PutUint16(e[2:], d.flags)
		binary.LittleEndian.PutUint32(e[4:], d.off+sectionDescSize)
		binary.LittleEndian.PutUint32(e[8:], d.storedLen)
		binary.LittleEndian.PutUint32(e[12:], d.rawLen)
	}
	secOff := uint32(newTableSize + len(oldPayloads))
	e := newFooter[footerTableHeaderSize+oldCount*sectionDescSize:]
	binary.LittleEndian.PutUint16(e[0:], id)
	binary.LittleEndian.PutUint16(e[2:], flags)
	binary.LittleEndian.PutUint32(e[4:], secOff)
	binary.LittleEndian.PutUint32(e[8:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(e[12:], uint32(len(payload)))
	copy(newFooter[newTableSize:], oldPayloads)
	copy(newFooter[secOff:], payload)

	out := make([]byte, 0, int(tr.footerOff)+len(newFooter)+trailerSize)
	out = append(out, raw[:tr.footerOff]...)
	out = append(out, newFooter...)
	var newTr [trailerSize]byte
	tr.footerLen = uint64(len(newFooter))
	tr.footerCRC = crc32.Checksum(newFooter, castagnoli)
	encodeTrailerV1(newTr[:], tr)
	out = append(out, newTr[:]...)

	return out
}

func TestTrailerV1RoundTripAndUnicodeVersion(t *testing.T) {
	t.Parallel()
	if got := packUnicodeVersion("17.0.0"); got != 0x1100 {
		t.Fatalf("packUnicodeVersion(17.0.0) = %#04x, want 0x1100", got)
	}
	if maj, min, pat := unpackUnicodeVersion(0x1100); maj != 17 || min != 0 || pat != 0 {
		t.Fatalf("unpackUnicodeVersion(0x1100) = (%d,%d,%d), want (17,0,0)", maj, min, pat)
	}
	if got := packUnicodeVersion("15.1.2"); got != 0x0f12 {
		t.Fatalf("packUnicodeVersion(15.1.2) = %#04x, want 0x0f12", got)
	}

	p := openFixture(t, "format1_plain.part")
	maj, min, pat := p.TokenUnicodeVersion()
	wantMaj, wantMin, wantPat := unpackUnicodeVersion(packUnicodeVersion(unicode.Version))
	if maj != wantMaj || min != wantMin || pat != wantPat {
		t.Fatalf("TokenUnicodeVersion() = (%d,%d,%d), want (%d,%d,%d)", maj, min, pat, wantMaj, wantMin, wantPat)
	}
	if p.UnicodeMismatch() {
		t.Fatal("fresh fixture reported UnicodeMismatch() == true")
	}

	// Simulate a part built by an older Go toolchain using Unicode 15.0.0.
	older := bytes.Clone(p.data)
	rewriteV1Trailer(older, func(tr *trailerV1) {
		tr.tokenUnicodeVer = packUnicodeVersion("15.0.0")
	})
	op, err := Open(older)
	if err != nil {
		t.Fatalf("Open(Unicode 15.0.0): %v", err)
	}
	if maj, min, pat := op.TokenUnicodeVersion(); maj != 15 || min != 0 || pat != 0 {
		t.Fatalf("older TokenUnicodeVersion() = (%d,%d,%d), want (15,0,0)", maj, min, pat)
	}
	if !op.UnicodeMismatch() {
		t.Fatal("expected UnicodeMismatch() == true for Unicode 15.0.0 part")
	}

	// Verify 64-byte trailer field positions and dirsCRC.
	raw := p.data
	tr := raw[len(raw)-trailerSize:]
	if len(tr) != 64 {
		t.Fatalf("trailer len = %d, want 64", len(tr))
	}
	if got := binary.LittleEndian.Uint16(tr[trailerLenOffset:]); got != 64 {
		t.Fatalf("trailerLen = %d, want 64", got)
	}
	if got := binary.LittleEndian.Uint32(tr[trailerVersionOffset:]); got != 1 {
		t.Fatalf("trailer version = %d, want 1", got)
	}
	if got := binary.LittleEndian.Uint32(tr[trailerMagicOffset:]); got != fileMagic {
		t.Fatalf("trailer magic = %#x, want %#x", got, fileMagic)
	}
	wantDirsCRC := crc32.Checksum(p.dirs, castagnoli)
	if got := binary.LittleEndian.Uint32(tr[trailerDirsCRCOffset:]); got != wantDirsCRC {
		t.Fatalf("dirsCRC = %#x, want %#x", got, wantDirsCRC)
	}
}

func TestTLVForwardCompatAndTypedErrors(t *testing.T) {
	t.Parallel()
	base := openFixture(t, "format1_plain.part").data

	// 1. Unknown optional TLV section (secRequired == 0) opens cleanly and is
	// fully accounted for in AddUsage.
	extraPayload := []byte("future-optional-metadata-payload")
	withOpt := injectTLVSection(t, base, 0x7FFF, 0, extraPayload)
	p, err := Open(withOpt)
	if err != nil {
		t.Fatalf("Open with unknown optional TLV section: %v", err)
	}
	checkDocs(t, p, presenceFormatDocs())
	var u Usage
	if err := p.AddUsage(&u, anyPath); err != nil {
		t.Fatal(err)
	}
	if u.Regions["footer.other"] != int64(len(extraPayload)) {
		t.Fatalf("footer.other = %d, want %d", u.Regions["footer.other"], len(extraPayload))
	}
	if u.Regions["footer.unparsed"] != 0 {
		t.Fatalf("footer.unparsed = %d, want 0", u.Regions["footer.unparsed"])
	}

	// 2. Unknown required TLV section (secRequired == 1) returns ErrUnsupportedFeature.
	withReq := injectTLVSection(t, base, 0x7FFF, secRequired, extraPayload)
	if _, err := Open(withReq); !errors.Is(err, ErrUnsupportedFeature) {
		t.Fatalf("unknown required TLV section: got %v, want ErrUnsupportedFeature", err)
	}

	// 3. Unknown incompatFlags bits (including reserved IncompatFoldRuleV2) return ErrUnsupportedFeature.
	for _, bit := range []uint64{IncompatFoldRuleV2, 1 << 10, 1 << 63} {
		mut := bytes.Clone(base)
		rewriteV1Trailer(mut, func(tr *trailerV1) {
			tr.incompatFlags |= bit
		})
		if _, err := Open(mut); !errors.Is(err, ErrUnsupportedFeature) {
			t.Fatalf("incompatFlags bit %#x: got %v, want ErrUnsupportedFeature", bit, err)
		}
	}

	// 4. Unknown compatFlags bits are ignored safely.
	withCompat := bytes.Clone(base)
	rewriteV1Trailer(withCompat, func(tr *trailerV1) {
		tr.compatFlags |= 1 << 30
	})
	if _, err := Open(withCompat); err != nil {
		t.Fatalf("unknown compatFlags bit failed Open: %v", err)
	}

	// 5. Valid magic + valid trailerCRC with version != 1 returns ErrUnsupportedVersion.
	for _, ver := range []uint32{0, 2, 37, 99} {
		mut := bytes.Clone(base)
		rewriteV1Trailer(mut, func(tr *trailerV1) {
			tr.version = ver
		})
		if _, err := Open(mut); !errors.Is(err, ErrUnsupportedVersion) {
			t.Fatalf("version %d: got %v, want ErrUnsupportedVersion", ver, err)
		}
	}

	// 6. Invalid magic, bad trailerCRC, bad footerCRC, bad trailerLen return ErrCorrupt.
	badMagic := bytes.Clone(base)
	badMagic[len(badMagic)-1] ^= 1
	if _, err := Open(badMagic); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("bad magic: got %v, want ErrCorrupt", err)
	}
	badFooterCRC := bytes.Clone(base)
	rewriteV1Trailer(badFooterCRC, func(tr *trailerV1) {
		tr.footerCRC ^= 1
	})
	if _, err := Open(badFooterCRC); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("bad footerCRC: got %v, want ErrCorrupt", err)
	}
	badTrailerLen := bytes.Clone(base)
	rewriteV1Trailer(badTrailerLen, func(tr *trailerV1) {
		tr.trailerLen = 32
	})
	if _, err := Open(badTrailerLen); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("bad trailerLen: got %v, want ErrCorrupt", err)
	}
}

func TestLazyZstdTimeCountsConcurrencyAndBudget(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(42))
	const day = int64(86400e9)
	baseT := int64(1_700_000_000e9)
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{Ordered: true})
	batch := shred.NewBatch(shred.Options{})
	for blk := range 8 {
		batch.Reset()
		for i := range 512 {
			ts := baseT + int64(blk)*day + rng.Int63n(day)
			if err := batch.AddJSON([]byte(fmt.Sprintf(`{"k":"v%d","n":%d}`, i%10, i)), ts); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()

	p, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	if !p.timeCountsZstd || p.IncompatFlags()&IncompatZstdFooter == 0 {
		t.Fatalf("expected Zstd SEC_TIME_COUNTS: zstd=%v incompat=%#x", p.timeCountsZstd, p.IncompatFlags())
	}
	// Verify SEC_TIME_COUNTS stays compressed until first call.
	if p.timeCounts != nil || p.timeCountAt != nil {
		t.Fatal("SEC_TIME_COUNTS was eagerly decompressed during Open")
	}

	// Concurrent readers decode SEC_TIME_COUNTS at most once and agree.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var dst []TimeCount
			for blk := range p.NumBlocks() {
				counts, width := p.TimeCounts(blk, 3600e9, dst[:0])
				if width != 3600e9 {
					t.Errorf("block %d width = %d, want 3600e9", blk, width)
				}
				var sum uint32
				for _, c := range counts {
					sum += c.Rows
				}
				if sum != 512 {
					t.Errorf("block %d sum = %d, want 512", blk, sum)
				}
				if p.NoneWithin(blk, baseT+int64(blk)*day, baseT+int64(blk+1)*day) {
					t.Errorf("block %d NoneWithin(in-range) = true", blk)
				}
				if !p.NoneWithin(blk, baseT-10*day, baseT-9*day) {
					t.Errorf("block %d NoneWithin(out-of-range) = false", blk)
				}
			}
		}()
	}
	wg.Wait()

	// Detach keeps SEC_TIME_COUNTS compressed and detached from data.
	detachedRaw := bytes.Clone(raw)
	dp, err := Open(detachedRaw)
	if err != nil {
		t.Fatal(err)
	}
	dp.Detach()
	if dp.timeCounts != nil {
		t.Fatal("Detach eagerly decompressed SEC_TIME_COUNTS")
	}
	clear(detachedRaw[dp.footerOff:])
	counts, width := dp.TimeCounts(0, 3600e9, nil)
	if width != 3600e9 || len(counts) == 0 {
		t.Fatalf("detached lazy TimeCounts failed: width=%d len=%d", width, len(counts))
	}

	// Budget enforcement rejects lazy decompression when rawLen exceeds budget.
	tinyBudget := mem.NewBudget(16, nil)
	bp, err := OpenWithBudget(raw, tinyBudget)
	if err != nil {
		t.Fatalf("OpenWithBudget failed before lazy TimeCounts: %v", err)
	}
	if err := bp.ensureTimeCounts(); err == nil {
		t.Fatal("expected budget LimitError on lazy SEC_TIME_COUNTS decode")
	} else {
		var le *mem.LimitError
		if !errors.As(err, &le) {
			t.Fatalf("err = %v, want *mem.LimitError", err)
		}
	}
}

func TestTailHintOpenTailAndRecentSuffixAccounting(t *testing.T) {
	t.Parallel()
	// Build a keyed multi-block part eligible for RecentSuffix.
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{Ordered: true, SortKey: []string{"key"}, NoTokenFilter: true})
	rng := rand.New(rand.NewSource(29))
	batch := shred.NewBatch(shred.Options{})
	noise := make([]byte, 1024)
	const rows = 4096
	for blk := range 2 {
		batch.Reset()
		for r := range rows {
			tm := int64(1000)
			if r%32 == 0 {
				tm = 2000 + int64(blk*rows+r)
				batch.Col("tag", vec.KindString).AppendBytes(r, []byte("hot"))
			} else {
				_, _ = rng.Read(noise)
				batch.Col("blob", vec.KindString).AppendBytes(r, noise)
			}
			batch.Col("key", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("k%d", blk)))
			batch.Times = append(batch.Times, tm)
		}
		batch.Rows = rows
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	origRaw := buf.Bytes()
	orig, err := Open(origRaw)
	if err != nil {
		t.Fatal(err)
	}
	hint := orig.TailHint()
	if hint.TotalSize != int64(len(origRaw)) || hint.SpeculativeBytes != defaultSpeculativeTailBytes {
		t.Fatalf("unexpected TailHint: %+v", hint)
	}
	// Small dirs (< 1 MiB) so HotTailOff == dirsOff.
	if hint.HotTailOff != int64(orig.dirsOff) {
		t.Fatalf("HotTailOff = %d, want dirsOff %d", hint.HotTailOff, orig.dirsOff)
	}

	// OpenTail using HotTailOff brings dirs along in 1 GET with 0 reads of [0, 8).
	hotTail := origRaw[hint.HotTailOff:]
	tp, err := OpenTail(hotTail, hint.TotalSize)
	if err != nil {
		t.Fatalf("OpenTail(hotTail): %v", err)
	}
	if tp.dirs == nil {
		t.Fatal("OpenTail(hotTail) did not attach dirs")
	}
	if tp.Size() != int(hint.TotalSize) || tp.NumBlocks() != orig.NumBlocks() || tp.Rows != orig.Rows {
		t.Fatalf("OpenTail metadata mismatch: size=%d blocks=%d rows=%d", tp.Size(), tp.NumBlocks(), tp.Rows)
	}
	// Cold CachedKinds works from footer alone.
	keyID, _ := tp.PathID("key")
	if kinds, ok := tp.CachedKinds(keyID); !ok || kinds != 1<<vec.KindString {
		t.Fatalf("OpenTail CachedKinds(key) = (%#x, %v), want (%#x, true)", kinds, ok, 1<<vec.KindString)
	}

	// OpenTail with a slice shorter than footerLen + 64 returns ErrTailTooShort,
	// while ParseTailHint still decodes the exact coordinates from the last 64 bytes.
	shortTail := origRaw[len(origRaw)-trailerSize:]
	if _, err := OpenTail(shortTail, hint.TotalSize); !errors.Is(err, ErrTailTooShort) {
		t.Fatalf("OpenTail(64B): got %v, want ErrTailTooShort", err)
	}
	parsedHint, err := ParseTailHint(shortTail, hint.TotalSize)
	if err != nil || parsedHint != hint {
		t.Fatalf("ParseTailHint = (%+v, %v), want (%+v, nil)", parsedHint, err, hint)
	}

	// Apply RecentSuffix and verify TLV rewrite, CompatRecentBlock, and 100% AddUsage accounting.
	at, suffix, err := orig.RecentSuffix()
	if err != nil || len(suffix) == 0 {
		t.Fatalf("RecentSuffix: len=%d err=%v", len(suffix), err)
	}
	withRecent := append(bytes.Clone(origRaw[:at]), suffix...)
	rp, err := Open(withRecent)
	if err != nil {
		t.Fatalf("Open(withRecent): %v", err)
	}
	if rp.CompatFlags()&CompatRecentBlock == 0 {
		t.Fatalf("CompatRecentBlock unset: %#x", rp.CompatFlags())
	}
	if rp.RecentCount() != recentRows {
		t.Fatalf("RecentCount = %d, want %d", rp.RecentCount(), recentRows)
	}
	if bytes.Contains(withRecent[rp.footerOff:rp.footerOff+rp.footerLen], []byte("LXRF")) {
		t.Fatal("legacy LXRF magic found in LXPT v1 footer")
	}
	var u Usage
	if err := rp.AddUsage(&u, anyPath); err != nil {
		t.Fatal(err)
	}
	if u.Regions["recent"] <= 0 || u.Regions["footer.recent"] <= 0 {
		t.Fatalf("missing recent regions in Usage: recent=%d footer.recent=%d", u.Regions["recent"], u.Regions["footer.recent"])
	}
	if u.Regions["footer.unparsed"] != 0 || u.Regions["blocks.unaccounted"] != 0 || u.Regions["directories.unaccounted"] != 0 {
		t.Fatalf("unaccounted bytes after RecentSuffix: %v", u.Regions)
	}
	total := int64(0)
	for _, n := range u.Regions {
		total += n
	}
	for _, c := range u.Columns {
		total += c.ChunkBytes + c.DirectoryBytes + c.FilterBytes
	}
	if total != int64(len(withRecent)) {
		t.Fatalf("Usage total = %d, want %d", total, len(withRecent))
	}
}

// TestSuffixTailSimulation256KiB verifies that 256-block OTel-shaped and
// 512-block Bluesky-shaped LXPT v1 parts keep footerLen + 64 <= 256 KiB and
// open cold from the trailing 256 KiB slice alone with 0 reads of [0, 8).
func TestSuffixTailSimulation256KiB(t *testing.T) {
	t.Parallel()
	const suffixLimit = 256 << 10

	t.Run("otel_256_blocks", func(t *testing.T) {
		rng := rand.New(rand.NewSource(204))
		base := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
		templates := []string{
			"handling incoming HTTP/2 request on envoy ingress listener cluster=frontend-prod route=checkout_v2 upstream_host=10.42.19.88:8443",
			"executing prepared PostgreSQL statement SELECT order_id, status, total_cents FROM orders WHERE account_id = $1 AND created_at >= $2",
			"publishing domain event OrderAuthorized to kafka topic payments.events.v3 partition=7 compression=zstd acks=all",
			"redis cluster pipeline completed commands=12 hits=11 misses=1 pool_active=18 pool_idle=6 endpoint=cache-shard-03.internal:6379",
		}
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true, SortKey: []string{"ServiceName"}, Level: LevelFast})
		batch := shred.NewBatch(shred.Options{TimeFields: []string{"Timestamp"}})
		var line []byte
		const numBlocks, rowsPerBlock = 256, 64
		for blk := range numBlocks {
			batch.Reset()
			for r := range rowsPerBlock {
				idx := blk*rowsPerBlock + r
				ts := base.Add(time.Duration(idx) * 2 * time.Second)
				line = line[:0]
				line = fmt.Appendf(line,
					`{"Timestamp":%d,"TraceId":"%016x%016x","SpanId":"%016x","SeverityText":"INFO","SeverityNumber":9,"ServiceName":"svc-%02d","Body":"%s trace_seq=%d",`+
						`"ResourceAttributes":{"host.name":"ip-10-42-%d-%d","k8s.namespace":"prod","k8s.pod":"pod-%02d","cloud.region":"eu-north-1","env":"prod"},`+
						`"LogAttributes":{"http.method":"POST","http.route":"/api/v2/checkout","http.status_code":%d,"net.peer.port":%d,"retry.count":%d`,
					ts.UnixNano(), rng.Uint64(), rng.Uint64(), rng.Uint64(), blk%16, templates[idx%len(templates)], idx,
					idx%16, idx%250, idx%24, 200+(idx%4)*100, 10000+idx%50000, idx%3,
				)
				for s := range 20 {
					if (idx+s)%4 == 0 {
						line = fmt.Appendf(line, `,"attr.extra_%02d":"val-%04x-%d"`, s, (idx*17+s)&0xffff, s)
					}
				}
				line = append(line, '}', '}', '\n')
				if errs, _ := batch.AddNDJSON(line, 0, shred.Intake{}, nil); len(errs) != 0 {
					t.Fatal(errs[0].Err)
				}
			}
			batch.SortBy([]string{"ServiceName"})
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		verifyColdSuffixOpen(t, buf.Bytes(), numBlocks, suffixLimit)
	})

	t.Run("bluesky_512_blocks", func(t *testing.T) {
		key := []string{"kind", "commit.operation", "commit.collection", "did"}
		gen := benchdata.New(7, 1<<18)
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true, SortKey: key, Level: LevelFast})
		batch := shred.NewBatch(shred.Options{TimeField: "time_us"})
		const numBlocks, rowsPerBlock = 512, 32
		var ndjson []byte
		for range numBlocks {
			ndjson = gen.Append(ndjson[:0], rowsPerBlock)
			batch.Reset()
			if errs, _ := batch.AddNDJSON(ndjson, 0, shred.Intake{}, nil); len(errs) != 0 {
				t.Fatal(errs[0].Err)
			}
			batch.SortBy(key)
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		verifyColdSuffixOpen(t, buf.Bytes(), numBlocks, suffixLimit)
	})

	t.Run("bluesky_512_blocks_full_day_timecounts", func(t *testing.T) {
		rng := rand.New(rand.NewSource(99))
		const day = int64(86400e9)
		baseT := int64(1_700_000_000e9)
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true, SortKey: []string{"did"}, Level: LevelFast})
		batch := shred.NewBatch(shred.Options{})
		const numBlocks, rowsPerBlock = 512, 320
		for blk := range numBlocks {
			batch.Reset()
			did := fmt.Sprintf("did:plc:acct%04d", blk)
			for r := range rowsPerBlock {
				// Spread timestamps across all 1,440 minutes of a UTC day.
				ts := baseT + rng.Int63n(day)
				batch.Times = append(batch.Times, ts)
				batch.Col("did", vec.KindString).AppendBytes(r, []byte(did))
				batch.Col("kind", vec.KindString).AppendBytes(r, []byte("commit"))
				batch.Col("seq", vec.KindInt).AppendInt(r, int64(blk*rowsPerBlock+r))
			}
			batch.Rows = rowsPerBlock
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		raw := buf.Bytes()
		full, err := Open(raw)
		if err != nil {
			t.Fatal(err)
		}
		if !full.timeCountsZstd {
			t.Fatal("expected Zstd-compressed SEC_TIME_COUNTS")
		}
		if int(full.timeCountsRawLen) <= suffixLimit {
			t.Fatalf("expected uncompressed SEC_TIME_COUNTS (%d B) to exceed 256 KiB", full.timeCountsRawLen)
		}
		t.Logf("SEC_TIME_COUNTS raw=%d B -> zstd=%d B (%.1fx)",
			full.timeCountsRawLen, len(full.timeCountsRaw), float64(full.timeCountsRawLen)/float64(len(full.timeCountsRaw)))
		verifyColdSuffixOpen(t, raw, numBlocks, suffixLimit)
	})
}

func verifyColdSuffixOpen(t *testing.T, raw []byte, wantBlocks int, suffixLimit int) {
	t.Helper()
	totalSize := int64(len(raw))
	tailLen := min(len(raw), suffixLimit)
	// Slice strictly to the trailing <= 256 KiB; bytes [0, 8) are absent when len(raw) > suffixLimit.
	tail := bytes.Clone(raw[len(raw)-tailLen:])
	if len(raw) > suffixLimit && len(tail) != suffixLimit {
		t.Fatalf("unexpected tail len %d", len(tail))
	}
	tp, err := OpenTail(tail, totalSize)
	if err != nil {
		t.Fatalf("OpenTail(256 KiB): %v", err)
	}
	hint := tp.TailHint()
	t.Logf("total=%d B, blocks=%d, paths=%d, footer=%d B (+64 B trailer = %d B <= %d B)",
		totalSize, tp.NumBlocks(), len(tp.Paths()), hint.FooterLen, hint.FooterLen+trailerSize, suffixLimit)
	if hint.FooterLen+trailerSize > int64(suffixLimit) {
		t.Fatalf("footer + trailer = %d B exceeds %d B speculative suffix GET", hint.FooterLen+trailerSize, suffixLimit)
	}
	if tp.NumBlocks() != wantBlocks {
		t.Fatalf("NumBlocks = %d, want %d", tp.NumBlocks(), wantBlocks)
	}
	// Verify cold CachedKinds against full part directories.
	full, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	assertColdKindsMatchDirectories(t, full)
	for id, path := range full.Paths() {
		tk, tok := tp.CachedKinds(uint32(id))
		fk, fok := full.CachedKinds(uint32(id))
		if !tok || !fok || tk != fk {
			t.Fatalf("path %q: tail CachedKinds=(%#x,%v) vs full=(%#x,%v)", path, tk, tok, fk, fok)
		}
	}
}

func FuzzOpenV1(f *testing.F) {
	for _, name := range []string{"format1_plain.part", "format1_dict.part"} {
		if data, err := os.ReadFile(filepath.Join("testdata", name)); err == nil {
			f.Add(data)
			// Seed a version-2 trailer with valid trailerCRC.
			v2 := bytes.Clone(data)
			rewriteV1Trailer(v2, func(tr *trailerV1) { tr.version = 2 })
			f.Add(v2)
			// Seed an unknown incompatFlags bit.
			inc := bytes.Clone(data)
			rewriteV1Trailer(inc, func(tr *trailerV1) { tr.incompatFlags |= IncompatFoldRuleV2 })
			f.Add(inc)
		}
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		exercise := func(buf []byte) {
			p, err := Open(buf)
			if err != nil {
				if !errors.Is(err, ErrCorrupt) && !errors.Is(err, ErrUnsupportedVersion) && !errors.Is(err, ErrUnsupportedFeature) {
					t.Fatalf("unexpected Open error: %v", err)
				}

				return
			}
			_ = p.TailHint()
			_, _, _ = p.TokenUnicodeVersion()
			_ = p.UnicodeMismatch()
			for id := range p.Paths() {
				_, _ = p.CachedKinds(uint32(id))
			}
			if p.NumBlocks() > 0 {
				_, _, _ = p.BlockStats(0)
				_, _ = p.TimeCounts(0, 60e9, nil)
				_, _ = p.NarrowTimeCounts(0, nil)
				_ = p.NoneWithin(0, 0, 100)
				_, _ = p.MayContainNumber(0, 42)
				var b Block
				_ = p.OpenBlock(0, &b)
			}
			_, _ = p.RecentBlock()

			tailLen := min(len(buf), defaultSpeculativeTailBytes)
			_, _ = OpenTail(buf[len(buf)-tailLen:], int64(len(buf)))
		}

		exercise(data)

		// Also re-sign footerCRC and trailerCRC when bounds are valid so fuzzing
		// reaches deep TLV table and section payload parsing past CRC checks.
		if len(data) >= headerSize+trailerSize {
			signed := bytes.Clone(data)
			tr := signed[len(signed)-trailerSize:]
			if binary.LittleEndian.Uint32(tr[trailerMagicOffset:]) == fileMagic {
				footOff := binary.LittleEndian.Uint64(tr[trailerFooterOffOffset:])
				footLen := binary.LittleEndian.Uint64(tr[trailerFooterLenOffset:])
				limit := uint64(len(signed) - trailerSize)
				if footOff >= headerSize && footOff <= limit && footLen == limit-footOff {
					binary.LittleEndian.PutUint32(tr[trailerFooterCRCOffset:], crc32.Checksum(signed[footOff:limit], castagnoli))
				}
				binary.LittleEndian.PutUint32(tr[trailerCRCOffset:], trailerChecksum(tr))
				exercise(signed)
			}
		}
	})
}

func BenchmarkOpen(b *testing.B) {
	plain, err := os.ReadFile(filepath.Join("testdata", "format1_plain.part"))
	if err != nil {
		b.Fatal(err)
	}
	dict, err := os.ReadFile(filepath.Join("testdata", "format1_dict.part"))
	if err != nil {
		b.Fatal(err)
	}
	b.Run("plain", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			p, err := Open(plain)
			if err != nil || p.NumBlocks() == 0 {
				b.Fatal(err)
			}
		}
	})
	b.Run("dict", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			p, err := Open(dict)
			if err != nil || !p.Shares() {
				b.Fatal(err)
			}
		}
	})
	b.Run("tail_256k", func(b *testing.B) {
		tailLen := min(len(dict), defaultSpeculativeTailBytes)
		tail := dict[len(dict)-tailLen:]
		total := int64(len(dict))
		b.ReportAllocs()
		for b.Loop() {
			p, err := OpenTail(tail, total)
			if err != nil || p.NumBlocks() == 0 {
				b.Fatal(err)
			}
		}
	})
}
