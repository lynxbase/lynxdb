package columnar

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func BenchmarkTrajectory_Reconstruct500Spans(b *testing.B) {
	const (
		numTraces     = 100
		spansPerTrace = 500
	)
	dir := b.TempDir()
	db, err := Open(testConfig(dir))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	presetTraces, err := ApplyPreset(PresetTraces, Settings{})
	if err != nil {
		b.Fatal(err)
	}
	if _, _, err := db.Create("traces_preset", presetTraces); err != nil {
		b.Fatal(err)
	}
	if _, _, err := db.Create("traces_unsorted", Settings{SortKey: []string{}}); err != nil {
		b.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	promptBlob := strings.Repeat("System instructions and conversation history context. ", 200) // ~11 KiB
	batch := shred.NewBatch(shred.Options{})
	var times []int64
	row := 0
	var tidBuf [16]byte
	var sidBuf [8]byte

	// Interleave spans across 100 concurrent agent trajectories (realistic arrival order).
	for s := range spansPerTrace {
		for t := range numTraces {
			batch.NextRow()
			binary.BigEndian.PutUint64(tidBuf[:8], 0x5b8efff798038103)
			binary.BigEndian.PutUint64(tidBuf[8:], uint64(t))
			binary.BigEndian.PutUint64(sidBuf[:], uint64(t*10000+s+1))
			batch.PutStr(batch.FieldOfString("trace_id"), row, hex.EncodeToString(tidBuf[:]))
			batch.PutStr(batch.FieldOfString("span_id"), row, hex.EncodeToString(sidBuf[:]))
			batch.PutStr(batch.FieldOfString("record_type"), row, "span")
			batch.PutStr(batch.FieldOfString("name"), row, "llm.step")
			batch.PutInt(batch.FieldOfString("duration_ns"), row, 25_000_000)
			batch.PutStr(batch.FieldOfString("status.code"), row, "STATUS_CODE_OK")
			batch.PutInt(batch.FieldOfString("gen_ai.usage.input_tokens"), row, 1200)
			batch.PutStr(batch.FieldOfString("gen_ai.input.messages"), row, promptBlob)
			times = append(times, now.Add(time.Duration(s*numTraces+t)*time.Millisecond).UnixNano())
			row++
			if row == 5000 {
				batch.AppendRows(times, row*(len(promptBlob)+128))
				for _, idx := range []string{"traces_preset", "traces_unsorted"} {
					if _, err := db.AppendBatchContext(context.Background(), idx, batch); err != nil {
						b.Fatal(err)
					}
				}
				batch.Reset()
				times = times[:0]
				row = 0
			}
		}
	}
	if row > 0 {
		batch.AppendRows(times, row*(len(promptBlob)+128))
		for _, idx := range []string{"traces_preset", "traces_unsorted"} {
			if _, err := db.AppendBatchContext(context.Background(), idx, batch); err != nil {
				b.Fatal(err)
			}
		}
	}
	if err := db.Sync(); err != nil {
		b.Fatal(err)
	}
	for _, idx := range []string{"traces_preset", "traces_unsorted"} {
		if _, _, err := db.Compact(idx); err != nil {
			b.Fatal(err)
		}
	}

	binary.BigEndian.PutUint64(tidBuf[:8], 0x5b8efff798038103)
	binary.BigEndian.PutUint64(tidBuf[8:], 42)
	targetTrace := hex.EncodeToString(tidBuf[:])

	for _, idx := range []string{"traces_preset", "traces_unsorted"} {
		qText := fmt.Sprintf("source=%s | where trace_id = '%s' | fields span_id, name, _time, duration_ns, status.code, gen_ai.usage.input_tokens, record_type", idx, targetTrace)
		c, err := query.Compile(qText)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(idx, func(b *testing.B) {
			b.ReportAllocs()
			var blocks int64
			for b.Loop() {
				res, err := Run(context.Background(), c.Plan, db, Options{})
				if err != nil {
					b.Fatal(err)
				}
				if st, ok := res.Stats(); ok {
					blocks = st.Blocks
				}
				if total, _ := res.Total(); total != spansPerTrace {
					b.Fatalf("got %d rows, want %d", total, spansPerTrace)
				}
			}
			b.ReportMetric(float64(blocks), "blks/op")
		})
	}
}
