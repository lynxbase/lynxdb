package wordexp

import (
	"crypto/rand"
	"math/big"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"
)

// fNoCache is F_NOCACHE of darwin: reads and writes through the descriptor
// skip the unified buffer cache.
const fNoCache = 48

func noCache(t testing.TB, f *os.File) {
	if _, _, errno := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), fNoCache, 1); errno != 0 {
		t.Fatal(errno)
	}
}

// TestDiskReads measures reads that miss the page cache: a file written
// and read through F_NOCACHE descriptors, read at random offsets by 12
// goroutines, against the same reads once the file is cached.
func TestDiskReads(t *testing.T) {
	dir := os.Getenv("WORDEXP_SCRATCH")
	if dir == "" {
		t.Skip("WORDEXP_SCRATCH names no directory")
	}
	const size = 2 << 30
	name := filepath.Join(dir, "disk-probe.bin")
	f, err := os.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(name)
	noCache(t, f)
	buf := make([]byte, 8<<20)
	for off := 0; off < size; off += len(buf) {
		rand.Read(buf)
		if _, err := f.Write(buf); err != nil {
			t.Fatal(err)
		}
	}
	f.Close()
	read := func(cached bool, chunk int) (gbps float64, lat time.Duration) {
		g, err := os.Open(name)
		if err != nil {
			t.Fatal(err)
		}
		defer g.Close()
		if !cached {
			noCache(t, g)
		}
		const goroutines, per = 12, 64
		var wg sync.WaitGroup
		start := time.Now()
		for k := 0; k < goroutines; k++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				b := make([]byte, chunk)
				for i := 0; i < per; i++ {
					n, _ := rand.Int(rand.Reader, big.NewInt(int64(size/chunk)))
					if _, err := g.ReadAt(b, n.Int64()*int64(chunk)); err != nil {
						t.Error(err)
					}
				}
			}()
		}
		wg.Wait()
		d := time.Since(start)

		return float64(goroutines*per*chunk) / d.Seconds() / 1e9, d / per
	}
	for _, chunk := range []int{4 << 10, 16 << 10, 64 << 10, 256 << 10, 1 << 20} {
		cold, coldLat := read(false, chunk)
		t.Logf("random reads of %7d B by 12 goroutines: uncached %.2f GB/s (%v per read)", chunk, cold, coldLat)
	}
	// Cache the file, then read it again.
	g, _ := os.Open(name)
	for off := int64(0); off < size; off += int64(len(buf)) {
		g.ReadAt(buf, off)
	}
	g.Close()
	for _, chunk := range []int{4 << 10, 64 << 10, 1 << 20} {
		hot, hotLat := read(true, chunk)
		t.Logf("random reads of %7d B by 12 goroutines: cached %.2f GB/s (%v per read)", chunk, hot, hotLat)
	}
}

// TestColdBytes prints the stored bytes each variant reads for each query:
// Body chunks for the scans of today, directories, lists, pages, codes and
// page filters for the pipes, histograms, codes and Body chunks for the
// templates. Token filters of the block are left out of all.
func TestColdBytes(t *testing.T) {
	s := testStore(t)
	chunk := func(blocks []int) int {
		n := 0
		for _, i := range blocks {
			n += s.Blocks[i].Layout.Size
		}

		return n
	}
	var tm *Templates
	for _, c := range pipeConfigs {
		if c.scan != ScanHash {
			continue
		}
		p := benchPipe(s, c)
		for _, q := range Workload {
			if !only(q.ID) {
				continue
			}
			pp, ok := p.Compile(nativeOf(q), c.scan)
			if !ok {
				continue
			}
			p.Stats = PipeStats{}
			Run(s, AllBlocks(s), 1, p.Counter(pp, true))
			t.Logf("bytes %s %s %d", c.name, q.ID, p.Stats.Bytes.Load())
		}
	}
	for _, q := range Workload {
		if !only(q.ID) {
			continue
		}
		if q.Today != nil {
			p := CompileToday(q.Today)
			t.Logf("bytes v0-first %s %d", q.ID, chunk(FilteredBlocks(s, p)))
			t.Logf("bytes v0-steady %s %d", q.ID, chunk(MatchingBlocks(s, p)))
		}
		if tm == nil {
			tm = BuildTemplates(s, RuleToken)
		}
		p3 := CompileTemplates(nativeOf(q), tm)
		n := 0
		for i := range tm.DictFrames {
			n += len(tm.DictFrames[i]) + len(tm.RunFrames[i])
		}
		plan0 := &Plan0{sets: p3.sets}
		maybe := map[int]bool{}
		for i, blk := range s.Blocks {
			if !plan0.mayHold(blk) {
				continue
			}
			n += len(tm.Hist[i])
			dec := p3.decisions(partIndexOf(tm, blk))
			for _, c := range tm.Codes[i] {
				if dec[c] == triM {
					maybe[i] = true
				}
			}
			if maybe[i] {
				n += len(tm.Frames[i]) + blk.Layout.Size
			}
		}
		t.Logf("bytes v3 %s %d", q.ID, n)
	}
}

func partIndexOf(tm *Templates, b *Block) int {
	for i, p := range tm.Parts {
		if p == b.Part {
			return i
		}
	}

	return -1
}
