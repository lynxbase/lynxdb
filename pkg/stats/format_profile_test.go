package stats

import (
	"bytes"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestFormatProfile_PhaseBreakdown(t *testing.T) {
	s := &QueryStats{
		TotalDuration:     40 * time.Millisecond,
		ParseDuration:     200 * time.Microsecond,
		ExecDuration:      39 * time.Millisecond,
		SerializeDuration: 700 * time.Microsecond,
		ScannedRows:       1000,
		ResultRows:        10,
	}

	var buf bytes.Buffer
	FormatProfile(&buf, s)
	out := buf.String()

	for _, exp := range []string{"Query Profile", "Phase Breakdown", "parse", "exec", "serialize", "total"} {
		if !strings.Contains(out, exp) {
			t.Errorf("profile missing %q:\n%s", exp, out)
		}
	}
}

func TestFormatProfile_RowFunnel(t *testing.T) {
	s := &QueryStats{
		TotalDuration: 10 * time.Millisecond,
		ExecDuration:  8 * time.Millisecond,
		ScannedRows:   100_000,
		ResultRows:    10,
	}

	var buf bytes.Buffer
	FormatProfile(&buf, s)
	out := buf.String()

	if !strings.Contains(out, "Rows:  100,000 scanned  →  10 results") {
		t.Errorf("missing row funnel:\n%s", out)
	}
}

func TestFormatProfile_NoRowsWithoutScan(t *testing.T) {
	s := &QueryStats{
		TotalDuration: 10 * time.Millisecond,
		ExecDuration:  8 * time.Millisecond,
		ResultRows:    10,
	}

	var buf bytes.Buffer
	FormatProfile(&buf, s)
	out := buf.String()

	if strings.Contains(out, "Rows:") {
		t.Errorf("should not show rows when none were scanned:\n%s", out)
	}
}

func TestFormatProfileJSON_Structure(t *testing.T) {
	s := &QueryStats{
		TotalDuration:     40 * time.Millisecond,
		ParseDuration:     200 * time.Microsecond,
		ExecDuration:      39 * time.Millisecond,
		SerializeDuration: 700 * time.Microsecond,
		ScannedRows:       120_000,
		ResultRows:        10,
	}

	var buf bytes.Buffer
	if err := FormatProfileJSON(&buf, s); err != nil {
		t.Fatalf("FormatProfileJSON error: %v", err)
	}

	var result map[string]interface{}
	if err := json.Unmarshal(buf.Bytes(), &result); err != nil {
		t.Fatalf("invalid JSON: %v\n%s", err, buf.String())
	}

	profile, ok := result["profile"].(map[string]interface{})
	if !ok {
		t.Fatal("missing profile key in JSON output")
	}

	want := "exec_ms,parse_ms,result_rows,scanned_rows,serialize_ms,total_ms"
	if got := strings.Join(slices.Sorted(maps.Keys(profile)), ","); got != want {
		t.Errorf("keys = %s, want %s", got, want)
	}
}

func TestFormatProfileJSON_EmptyStats(t *testing.T) {
	s := &QueryStats{
		TotalDuration: 5 * time.Millisecond,
	}

	var buf bytes.Buffer
	if err := FormatProfileJSON(&buf, s); err != nil {
		t.Fatalf("FormatProfileJSON error: %v", err)
	}

	var result map[string]interface{}
	if err := json.Unmarshal(buf.Bytes(), &result); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}

	profile := result["profile"].(map[string]interface{})

	want := "result_rows,scanned_rows,total_ms"
	if got := strings.Join(slices.Sorted(maps.Keys(profile)), ","); got != want {
		t.Errorf("keys = %s, want %s", got, want)
	}
}

func TestFormatProfile_WithIOStats(t *testing.T) {
	t.Parallel()

	ioSnap := &objstore.IOStatsSnapshot{
		S3GetsTotal:               4,
		S3BytesFetched:            1048576,
		CoalescedHoleBytes:        131072,
		S3WaitMS:                  18.5,
		S3RetriesTotal:            1,
		S3HedgesWon:               1,
		L1HitBytes:                524288,
		L1HitBlocks:               8,
		L1MissBlocks:              2,
		NVMeCacheHitBytes:         262144,
		NVMeCacheHitBlocks:        1,
		NVMeCacheMissBlocks:       1,
		NVMeWaitMS:                1.25,
		SingleflightDedupedBlocks: 3,
	}
	s := &QueryStats{
		TotalDuration: 25 * time.Millisecond,
		ExecDuration:  23 * time.Millisecond,
		ScannedRows:   4096,
		ResultRows:    12,
		IO:            ioSnap,
	}

	var buf bytes.Buffer
	FormatProfile(&buf, s)
	out := buf.String()

	for _, want := range []string{
		"Object Storage & Cache I/O:",
		"L1 RAM",
		"80.0% hit",
		"8/10 blocks",
		"512.0 KiB",
		"L2 NVMe",
		"50.0% hit",
		"1/2 blocks",
		"256.0 KiB",
		"wait 1.25ms",
		"S3 Fetch",
		"4 GETs",
		"1.0 MiB fetched",
		"12.5% coalesced holes",
		"wait 18.50ms",
		"1 retries, 1 hedges won, 3 singleflight deduped blocks",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("FormatProfile missing %q:\n%s", want, out)
		}
	}

	var jbuf bytes.Buffer
	if err := FormatProfileJSON(&jbuf, s); err != nil {
		t.Fatalf("FormatProfileJSON: %v", err)
	}
	var parsed struct {
		Profile struct {
			TotalMS int64                    `json:"total_ms"`
			IO      objstore.IOStatsSnapshot `json:"io"`
		} `json:"profile"`
	}
	if err := json.Unmarshal(jbuf.Bytes(), &parsed); err != nil {
		t.Fatalf("json.Unmarshal: %v\n%s", err, jbuf.String())
	}
	if parsed.Profile.IO != *ioSnap {
		t.Fatalf("FormatProfileJSON io = %+v, want %+v", parsed.Profile.IO, *ioSnap)
	}
}
