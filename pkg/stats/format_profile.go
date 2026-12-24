package stats

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// FormatProfile writes an execution profile to w for terminal display.
// Shown when --analyze is used.
func FormatProfile(w io.Writer, s *QueryStats) {
	fmt.Fprintln(w)
	fmt.Fprintln(w, "  ══════ Query Profile ══════")
	fmt.Fprintln(w)

	writePhaseBreakdown(w, s)

	if s.ScannedRows > 0 {
		fmt.Fprintln(w)
		fmt.Fprintf(w, "  Rows:  %s scanned", formatCommaInt64(s.ScannedRows))
		if s.ResultRows > 0 {
			fmt.Fprintf(w, " %s %s results", arrow, formatCommaInt64(s.ResultRows))
		}
		fmt.Fprintln(w)
	}

	if s.IO != nil && !s.IO.Empty() {
		fmt.Fprintln(w)
		writeIOBreakdown(w, s.IO)
	}

	fmt.Fprintln(w)
}

// FormatProfileJSON writes a machine-readable JSON profile to w.
func FormatProfileJSON(w io.Writer, s *QueryStats) error {
	var ioSnap *objstore.IOStatsSnapshot
	if s.IO != nil && !s.IO.Empty() {
		cp := *s.IO
		ioSnap = &cp
	}

	profile := profileJSON{
		TotalMS:  s.TotalDuration.Milliseconds(),
		ParseMS:  durMS(s.ParseDuration),
		ExecMS:   durMS(s.ExecDuration),
		SerialMS: durMS(s.SerializeDuration),
		Scanned:  s.ScannedRows,
		Results:  s.ResultRows,
		IO:       ioSnap,
	}

	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")

	return enc.Encode(map[string]profileJSON{"profile": profile})
}

func writeIOBreakdown(w io.Writer, ioSt *objstore.IOStatsSnapshot) {
	fmt.Fprintln(w, "  Object Storage & Cache I/O:")

	l1Total := ioSt.L1HitBlocks + ioSt.L1MissBlocks
	l1Pct := 0.0
	if l1Total > 0 {
		l1Pct = float64(ioSt.L1HitBlocks) * 100 / float64(l1Total)
	}
	fmt.Fprintf(w, "    %-12s %5.1f%% hit  (%s/%s blocks, %s)\n",
		"L1 RAM",
		l1Pct,
		formatCommaInt64(ioSt.L1HitBlocks),
		formatCommaInt64(l1Total),
		formatIOBytes(ioSt.L1HitBytes),
	)

	nvmeTotal := ioSt.NVMeCacheHitBlocks + ioSt.NVMeCacheMissBlocks
	nvmePct := 0.0
	if nvmeTotal > 0 {
		nvmePct = float64(ioSt.NVMeCacheHitBlocks) * 100 / float64(nvmeTotal)
	}
	fmt.Fprintf(w, "    %-12s %5.1f%% hit  (%s/%s blocks, %s, wait %.2fms)\n",
		"L2 NVMe",
		nvmePct,
		formatCommaInt64(ioSt.NVMeCacheHitBlocks),
		formatCommaInt64(nvmeTotal),
		formatIOBytes(ioSt.NVMeCacheHitBytes),
		ioSt.NVMeWaitMS,
	)

	holePct := 0.0
	if ioSt.S3BytesFetched > 0 {
		holePct = float64(ioSt.CoalescedHoleBytes) * 100 / float64(ioSt.S3BytesFetched)
	}
	fmt.Fprintf(w, "    %-12s %s GETs, %s fetched (%.1f%% coalesced holes, wait %.2fms)\n",
		"S3 Fetch",
		formatCommaInt64(ioSt.S3GetsTotal),
		formatIOBytes(ioSt.S3BytesFetched),
		holePct,
		ioSt.S3WaitMS,
	)

	fmt.Fprintf(w, "    %-12s %s retries, %s hedges won, %s singleflight deduped blocks\n",
		"Coordination",
		formatCommaInt64(ioSt.S3RetriesTotal),
		formatCommaInt64(ioSt.S3HedgesWon),
		formatCommaInt64(ioSt.SingleflightDedupedBlocks),
	)
}

func formatIOBytes(b int64) string {
	switch {
	case b >= 1<<30:
		return fmt.Sprintf("%.1f GiB", float64(b)/float64(1<<30))
	case b >= 1<<20:
		return fmt.Sprintf("%.1f MiB", float64(b)/float64(1<<20))
	case b >= 1<<10:
		return fmt.Sprintf("%.1f KiB", float64(b)/float64(1<<10))
	default:
		return fmt.Sprintf("%d B", b)
	}
}

func writePhaseBreakdown(w io.Writer, s *QueryStats) {
	total := s.TotalDuration
	if total <= 0 {
		return
	}

	fmt.Fprintln(w, "  Phase Breakdown:")

	phases := []struct {
		name string
		dur  time.Duration
	}{
		{"parse", s.ParseDuration},
		{"exec", s.ExecDuration},
		{"serialize", s.SerializeDuration},
	}

	// Find max duration for bar scaling.
	var maxDur time.Duration
	for _, p := range phases {
		if p.dur > maxDur {
			maxDur = p.dur
		}
	}

	const barMaxWidth = 20
	for _, p := range phases {
		if p.dur <= 0 {
			continue
		}
		pct := float64(p.dur) / float64(total) * 100

		barLen := 0
		if maxDur > 0 {
			barLen = int(float64(p.dur) / float64(maxDur) * barMaxWidth)
		}
		if barLen < 1 && p.dur > 0 {
			barLen = 1
		}
		bar := strings.Repeat("█", barLen)

		fmt.Fprintf(w, "    %-12s %8s  %4.0f%%   %s\n",
			p.name, formatDur(p.dur), pct, bar)
	}

	fmt.Fprintf(w, "    %12s ──────────\n", "")
	fmt.Fprintf(w, "    %-12s %8s\n", "total", formatDur(total))
}

// durMS converts a time.Duration to float64 milliseconds.
func durMS(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
}

type profileJSON struct {
	TotalMS  int64                     `json:"total_ms"`
	ParseMS  float64                   `json:"parse_ms,omitempty"`
	ExecMS   float64                   `json:"exec_ms,omitempty"`
	SerialMS float64                   `json:"serialize_ms,omitempty"`
	Scanned  int64                     `json:"scanned_rows"`
	Results  int64                     `json:"result_rows"`
	IO       *objstore.IOStatsSnapshot `json:"io,omitempty"`
}
