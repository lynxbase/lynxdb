package exec

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func makeHex32Strings(rng *rand.Rand, n int) ([]string, [][2]uint64) {
	const digits = "0123456789abcdef"
	strs := make([]string, n)
	hex := make([][2]uint64, n)
	var buf [32]byte
	for i := 0; i < n; i++ {
		for j := 0; j < 32; j++ {
			buf[j] = digits[rng.IntN(16)]
		}
		strs[i] = string(buf[:])
		lo, hi, ok := part.ParseHex32(buf[:])
		if !ok {
			panic("ParseHex32 failed on generated hex")
		}
		hex[i] = [2]uint64{lo, hi}
	}

	return strs, hex
}

func TestValueSetHexAndGeneral(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(7, 11))
	hexStrs, hexVals := makeHex32Strings(rng, 2500)

	t.Run("hex_only_concurrent_writer", func(t *testing.T) {
		vs := NewValueSet(nil, "test")
		defer vs.Release()

		const workers = 4
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for g := 0; g < workers; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				w := vs.NewWriter(context.Background(), 0)
				// Insert both unique slices and duplicates across workers.
				for i := g; i < len(hexVals); i += workers {
					if err := w.AddHex16(hexVals[i][0], hexVals[i][1]); err != nil {
						errCh <- err
						return
					}
				}
				if err := w.AddHex16Batch(hexVals[:100]); err != nil {
					errCh <- err
					return
				}
				if err := w.Flush(); err != nil {
					errCh <- err
				}
			}(g)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("writer error: %v", err)
		}
		if err := vs.Freeze(context.Background()); err != nil {
			t.Fatalf("Freeze: %v", err)
		}

		if vs.StringLen() != len(hexStrs) || vs.HexLen() != len(hexStrs) || !vs.HexOnly() {
			t.Fatalf("counts = (str=%d hex=%d hexOnly=%v), want %d", vs.StringLen(), vs.HexLen(), vs.HexOnly(), len(hexStrs))
		}
		seenIDs := make([]bool, vs.StringLen())
		var wantMin, wantMax string
		for i, s := range hexStrs {
			if i == 0 || s < wantMin {
				wantMin = s
			}
			if i == 0 || s > wantMax {
				wantMax = s
			}
			id1, ok1 := vs.LookupHex16(hexVals[i][0], hexVals[i][1])
			id2, ok2 := vs.LookupBytes([]byte(s))
			if !ok1 || !ok2 || id1 != id2 {
				t.Fatalf("key %d (%s): hex=(%d,%v) bytes=(%d,%v)", i, s, id1, ok1, id2, ok2)
			}
			if int(id1) >= len(seenIDs) || seenIDs[id1] {
				t.Fatalf("bad or duplicate dense id %d", id1)
			}
			seenIDs[id1] = true
		}
		for id, seen := range seenIDs {
			if !seen {
				t.Fatalf("dense id %d not assigned", id)
			}
		}
		if string(vs.MinKey()) != wantMin || string(vs.MaxKey()) != wantMax {
			t.Fatalf("min/max = (%q, %q), want (%q, %q)", vs.MinKey(), vs.MaxKey(), wantMin, wantMax)
		}
		if len(vs.TokenHashes()) == 0 {
			t.Fatal("expected token hashes for <=65536 keys")
		}

		// Uppercase hex must NOT match lowercase hex.
		upper := bytes.ToUpper([]byte(hexStrs[0]))
		if !bytes.Equal(upper, []byte(hexStrs[0])) && vs.ContainsBytes(upper) {
			t.Fatalf("uppercase hex %q matched lowercase set", upper)
		}
		// Absent keys must miss.
		absent, absentHex := makeHex32Strings(rand.New(rand.NewPCG(99, 101)), 200)
		for i := range absent {
			if vs.ContainsHex16(absentHex[i][0], absentHex[i][1]) || vs.ContainsBytes([]byte(absent[i])) {
				t.Fatalf("absent key %q matched", absent[i])
			}
		}
	})

	t.Run("mixed_hex_general_numeric_and_empty", func(t *testing.T) {
		vs := NewValueSet(nil, "test")
		defer vs.Release()

		w := vs.NewWriter(context.Background(), 0)
		keys := []string{
			"",
			"00000000000000000000000000000042", // numeric-looking 32-char hex!
			"00000000000000000000000000001e02", // scientific-notation 32-char hex (= 100.0)!
			"00000000000000000000000000e000e0", // two 'e's, NOT numeric!
			"0123456789ABCDEF0123456789ABCDEF", // uppercase hex -> general shard
			"123",
			"4.5",
			"hello world",
			string(bytes.Repeat([]byte("x"), 300<<10)), // > genPageMax (256 KiB)
		}
		keys = append(keys, hexStrs[:100]...)
		for _, k := range keys {
			if err := w.AddBytes([]byte(k)); err != nil {
				t.Fatalf("AddBytes(%q): %v", k[:min(len(k), 32)], err)
			}
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if err := vs.Freeze(context.Background()); err != nil {
			t.Fatalf("Freeze: %v", err)
		}

		if vs.HexOnly() {
			t.Fatal("expected HexOnly == false")
		}
		if !vs.ContainsEmpty() {
			t.Fatal("expected ContainsEmpty == true")
		}
		if vs.TokenHashes() != nil {
			t.Fatal("expected nil TokenHashes when empty string is present")
		}
		for _, k := range keys {
			if !vs.ContainsBytes([]byte(k)) {
				t.Fatalf("missing key %q", k[:min(len(k), 32)])
			}
		}
		nums := vs.NumericTexts()
		for _, wantInt := range []int64{42, 100, 123} {
			if !nums.HasInt(wantInt) {
				t.Fatalf("NumericTexts missing int %d", wantInt)
			}
		}
		if !nums.HasFloat(4.5) {
			t.Fatal("NumericTexts missing float 4.5")
		}
		if !vs.HasNonNumericText() {
			t.Fatal("expected HasNonNumericText == true")
		}
	})

	t.Run("token_hash_cutoff_above_65536", func(t *testing.T) {
		vs := NewValueSet(nil, "test")
		defer vs.Release()
		w := vs.NewWriter(context.Background(), 0)
		for i := uint64(0); i < maxTokenFilterKeys+5; i++ {
			if err := w.AddHex16(i, i^0xdeadbeefcafebabe); err != nil {
				t.Fatalf("AddHex16: %v", err)
			}
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := vs.Freeze(context.Background()); err != nil {
			t.Fatal(err)
		}
		if vs.StringLen() != maxTokenFilterKeys+5 {
			t.Fatalf("len = %d, want %d", vs.StringLen(), maxTokenFilterKeys+5)
		}
		if vs.TokenHashes() != nil {
			t.Fatal("expected nil TokenHashes above 65536 keys")
		}
	})
}

func TestValueSetBudgetAndCancel(t *testing.T) {
	t.Parallel()
	t.Run("budget_limit_and_release", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		b := mem.NewBudget(256<<10, cancel)
		vs := NewValueSet(b, "subquery")
		w := vs.NewWriter(ctx, 0)
		var hit error
		for i := uint64(0); i < 50000; i++ {
			if err := w.AddHex16(i, i*0x9e3779b97f4a7c15); err != nil {
				hit = err
				break
			}
		}
		if hit == nil {
			hit = w.Flush()
		}
		var le *mem.LimitError
		if !errors.As(hit, &le) {
			t.Fatalf("err = %v, want *mem.LimitError", hit)
		}
		if b.Used() == 0 {
			t.Fatal("expected non-zero budget usage before Release")
		}
		vs.Release()
		if used := b.Used(); used != 0 {
			t.Fatalf("budget used after Release = %d, want 0", used)
		}
		// Second Release is a no-op.
		vs.Release()
		if used := b.Used(); used != 0 {
			t.Fatalf("budget used after double Release = %d, want 0", used)
		}
	})

	t.Run("cardinality_cap", func(t *testing.T) {
		vs := NewValueSet(nil, "subquery")
		defer vs.Release()
		w := vs.NewWriter(context.Background(), 500)
		var hit error
		for i := uint64(0); i < 5000; i++ {
			if err := w.AddHex16(i, i*31); err != nil {
				hit = err
				break
			}
		}
		if hit == nil {
			hit = w.Flush()
		}
		if !errors.Is(hit, ErrValueSetTooLarge) {
			t.Fatalf("err = %v, want ErrValueSetTooLarge", hit)
		}
	})

	t.Run("context_cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		vs := NewValueSet(nil, "subquery")
		defer vs.Release()
		w := vs.NewWriter(ctx, 0)
		for i := uint64(0); i < 64*writerBatchCap; i++ {
			if err := w.AddHex16(i, i); err != nil {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("err = %v, want context.Canceled", err)
				}
				return
			}
		}
		if err := w.Flush(); !errors.Is(err, context.Canceled) {
			t.Fatalf("Flush err = %v, want context.Canceled", err)
		}
	})
}

func TestValueSetRetainedBytesPerKey(t *testing.T) {
	t.Parallel()
	const n = 200_000
	rng := rand.New(rand.NewPCG(1, 2))
	_, hexVals := makeHex32Strings(rng, n)

	vs := NewValueSet(nil, "subquery")
	defer vs.Release()
	w := vs.NewWriter(context.Background(), 0)
	if err := w.AddHex16Batch(hexVals); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := vs.Freeze(context.Background()); err != nil {
		t.Fatal(err)
	}
	perVal := float64(vs.RetainedBytes()) / float64(vs.StringLen())
	t.Logf("hex32 retained: %.1f B/val (%d bytes / %d keys)", perVal, vs.RetainedBytes(), vs.StringLen())
	if perVal > 32.0 {
		t.Fatalf("retained %.1f B/val exceeds 32 B/val budget", perVal)
	}

	// Verify general mode retained bytes per 32-byte key stay well under Go map.
	gen := NewValueSet(nil, "subquery")
	defer gen.Release()
	gw := gen.NewWriter(context.Background(), 0)
	var buf [32]byte
	for i := 0; i < n; i++ {
		copy(buf[:], fmt.Sprintf("key-%028d", i))
		if err := gw.AddBytes(buf[:]); err != nil {
			t.Fatal(err)
		}
	}
	if err := gw.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := gen.Freeze(context.Background()); err != nil {
		t.Fatal(err)
	}
	genPerVal := float64(gen.RetainedBytes()) / float64(gen.StringLen())
	t.Logf("general 32B retained: %.1f B/val (%d bytes / %d keys)", genPerVal, gen.RetainedBytes(), gen.StringLen())
	if genPerVal > 64.0 {
		t.Fatalf("general retained %.1f B/val exceeds 64 B/val", genPerVal)
	}
	runtime.KeepAlive(vs)
	runtime.KeepAlive(gen)
}

func TestOpInSetBlockExecution(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(42, 99))
	hexStrs, hexVals := makeHex32Strings(rng, 200)

	// Build a table with:
	// - hex32 column (with some empty strings and nulls)
	// - numeric-looking hex32 string & matching int/float column (mixed kinds)
	// - general string column (including uppercase hex)
	// - sort_key on service
	const rows = 1000
	var docs []string
	numHex := "00000000000000000000000000000042"
	for i := 0; i < rows; i++ {
		svc := "svc-a"
		if i%3 == 0 {
			svc = "svc-b"
		}
		var traceField string
		switch {
		case i%17 == 0:
			traceField = `"trace":null`
		case i%13 == 0:
			traceField = `"trace":""`
		case i%19 == 0:
			traceField = fmt.Sprintf(`"trace":%q`, numHex)
		case i%23 == 0:
			traceField = `"trace":42`
		case i%29 == 0:
			traceField = `"trace":42.0`
		case i%31 == 0:
			traceField = `"trace":99`
		default:
			traceField = fmt.Sprintf(`"trace":%q`, hexStrs[i%len(hexStrs)])
		}
		docs = append(docs, fmt.Sprintf(`{"ts":%d,"svc":%q,%s,"g":%q}`, 1000+i, svc, traceField, fmt.Sprintf("val-%03d", i%50)))
	}
	var raw []byte
	for _, doc := range docs {
		raw = append(raw, doc...)
		raw = append(raw, '\n')
	}

	// Build ValueSet containing hexStrs[0:40] + numHex.
	vs := NewValueSet(nil, "test")
	defer vs.Release()
	w := vs.NewWriter(context.Background(), 0)
	if err := w.AddHex16Batch(hexVals[:40]); err != nil {
		t.Fatal(err)
	}
	if err := w.AddBytes([]byte(numHex)); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := vs.Freeze(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Build equivalent map[string]struct{} for OpIn + NumberSet comparison.
	refMap := map[string]struct{}{numHex: {}}
	for _, s := range hexStrs[:40] {
		refMap[s] = struct{}{}
	}
	refNums := NewNumberSet()
	refNums.AddString(numHex)

	col := Col("trace", KindAny)
	inSetFilter := StringInFilter(col, InSet(col, vs), vs.NumericTexts())
	refFilter := StringInFilter(col, In(col, refMap), refNums)
	notInFilter := StringNotInFilter(col, NotInSet(col, vs), vs.NumericTexts(), vs.HasNonNumericText())
	notInRef := Call(func() Func {
		return func(args []Value, buf []byte) (Value, []byte) {
			is, known := vs.Holds(args[0])
			if !known {
				return Value{Kind: vec.KindNull}, buf
			}
			return boolValue(!is), buf
		}
	}, col)

	for _, partDict := range []bool{false, true} {
		t.Run(fmt.Sprintf("dict_%v", partDict), func(t *testing.T) {
			store, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
				SortKey:       []string{"svc"},
				TimeFields:    []string{"ts"},
				MergeFanIn:    -1,
				FlushInterval: -1,
				Part:          part.Options{Dictionary: partDict},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			if _, err := store.Append(raw); err != nil {
				t.Fatal(err)
			}
			if err := store.Sync(); err != nil {
				t.Fatal(err)
			}
			snap, err := store.ReadSnapshot(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer snap.Release()

			runCount := func(f *Expr) int64 {
				plan := &Aggregate{
					Input: &Scan{Filter: f},
					Aggs:  []Agg{{Name: "n", Func: Count}},
				}
				res, err := Run(context.Background(), snap, plan, Options{})
				if err != nil {
					t.Fatalf("Run failed: %v", err)
				}
				return res.Value(0, 0).Int
			}
			gotIn, wantIn := runCount(inSetFilter), runCount(refFilter)
			if gotIn != wantIn || gotIn == 0 {
				t.Fatalf("IN count = %d, want %d", gotIn, wantIn)
			}
			gotNotIn, wantNotIn := runCount(notInFilter), runCount(notInRef)
			if gotNotIn != wantNotIn || gotNotIn == 0 {
				t.Fatalf("NOT IN count = %d, want %d", gotNotIn, wantNotIn)
			}
		})
	}
}

func BenchmarkValueSetBuildHex(b *testing.B) {
	const n = 200_000
	rng := rand.New(rand.NewPCG(1, 2))
	_, hexVals := makeHex32Strings(rng, n)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		vs := NewValueSet(nil, "subquery")
		w := vs.NewWriter(context.Background(), 0)
		_ = w.AddHex16Batch(hexVals)
		_ = w.Flush()
		_ = vs.Freeze(context.Background())
		vs.Release()
	}
	b.ReportMetric(float64(n)/b.Elapsed().Seconds()*float64(b.N), "keys/s")
}

func BenchmarkValueSetBuildGeneral(b *testing.B) {
	const n = 200_000
	keys := make([][]byte, n)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("service-key-%020d", i))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		vs := NewValueSet(nil, "subquery")
		w := vs.NewWriter(context.Background(), 0)
		for _, k := range keys {
			_ = w.AddBytes(k)
		}
		_ = w.Flush()
		_ = vs.Freeze(context.Background())
		vs.Release()
	}
}

func BenchmarkValueSetProbeHex(b *testing.B) {
	const n = 200_000
	rng := rand.New(rand.NewPCG(1, 2))
	_, hexVals := makeHex32Strings(rng, n)
	_, misses := makeHex32Strings(rand.New(rand.NewPCG(3, 4)), n)
	vs := NewValueSet(nil, "subquery")
	defer vs.Release()
	w := vs.NewWriter(context.Background(), 0)
	_ = w.AddHex16Batch(hexVals)
	_ = w.Flush()
	_ = vs.Freeze(context.Background())

	b.Run("hit", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		hits := 0
		for b.Loop() {
			k := hexVals[i%n]
			if vs.ContainsHex16(k[0], k[1]) {
				hits++
			}
			i++
		}
		if hits == 0 {
			b.Fatal("no hits")
		}
	})
	b.Run("miss", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		hits := 0
		for b.Loop() {
			k := misses[i%n]
			if vs.ContainsHex16(k[0], k[1]) {
				hits++
			}
			i++
		}
		if hits > 0 {
			b.Fatal("unexpected hit")
		}
	})
}

func BenchmarkValueSetProbeGeneral(b *testing.B) {
	const n = 200_000
	keys := make([][]byte, n)
	misses := make([][]byte, n)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("service-key-%020d", i))
		misses[i] = []byte(fmt.Sprintf("missing-key-%020d", i))
	}
	vs := NewValueSet(nil, "subquery")
	defer vs.Release()
	w := vs.NewWriter(context.Background(), 0)
	for _, k := range keys {
		_ = w.AddBytes(k)
	}
	_ = w.Flush()
	_ = vs.Freeze(context.Background())

	b.Run("hit", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		hits := 0
		for b.Loop() {
			if vs.ContainsBytes(keys[i%n]) {
				hits++
			}
			i++
		}
		if hits == 0 {
			b.Fatal("no hits")
		}
	})
	b.Run("miss", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		hits := 0
		for b.Loop() {
			if vs.ContainsBytes(misses[i%n]) {
				hits++
			}
			i++
		}
		if hits > 0 {
			b.Fatal("unexpected hit")
		}
	})
}
