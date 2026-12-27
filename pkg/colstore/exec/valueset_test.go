package exec

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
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

func TestOpInSetCostAndSelectedProbing(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(101, 202))
	hexStrs, hexVals := makeHex32Strings(rng, 400)

	small := NewValueSet(nil, "test")
	defer small.Release()
	sw := small.NewWriter(context.Background(), 0)
	if err := sw.AddHex16Batch(hexVals[:32]); err != nil {
		t.Fatal(err)
	}
	if err := sw.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := small.Freeze(context.Background()); err != nil {
		t.Fatal(err)
	}

	large := NewValueSet(nil, "test")
	defer large.Release()
	lw := large.NewWriter(context.Background(), 0)
	if err := lw.AddHex16Batch(hexVals[:300]); err != nil {
		t.Fatal(err)
	}
	if err := lw.AddBytes([]byte("00000000000000000000000000000007")); err != nil {
		t.Fatal(err)
	}
	if err := lw.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := large.Freeze(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Verify predicate cost ordering: small OpInSet (2) < listed OpMatch (16)
	// < large OpInSet (24) < multi-word match_phrase (28) < large NOT OpInSet (32).
	t.Run("pred_costs", func(t *testing.T) {
		col := Col("trace", KindAny)
		body := Col("body", KindAny)
		wordPat := tokenfilter.Word("failed").IgnoreCase()
		phrasePat := tokenfilter.Phrase("payment failed", 0).IgnoreCase()
		q := &query{pathIdx: map[string]int{}}

		pSmall, err := q.pred(InSet(col, small), 0)
		if err != nil {
			t.Fatal(err)
		}
		pLarge, err := q.pred(InSet(col, large), 0)
		if err != nil {
			t.Fatal(err)
		}
		pLargeNot, err := q.pred(NotInSet(col, large), 0)
		if err != nil {
			t.Fatal(err)
		}
		pLargeOr, err := q.pred(StringInFilter(col, InSet(col, large), large.NumericTexts()), 0)
		if err != nil {
			t.Fatal(err)
		}
		pWord, err := q.pred(Match(body, wordPat), 0)
		if err != nil {
			t.Fatal(err)
		}
		pPhrase, err := q.pred(Match(body, phrasePat), 0)
		if err != nil {
			t.Fatal(err)
		}
		if !(pSmall.cost < pWord.cost && pWord.cost < pLarge.cost && pLarge.cost < pPhrase.cost && pPhrase.cost < pLargeNot.cost) {
			t.Fatalf("unexpected costs: small=%d word=%d large=%d phrase=%d largeNot=%d",
				pSmall.cost, pWord.cost, pLarge.cost, pPhrase.cost, pLargeNot.cost)
		}
		if pLargeOr.cost != pLarge.cost {
			t.Fatalf("stringInOr cost = %d, want %d", pLargeOr.cost, pLarge.cost)
		}
	})

	// Build a multi-layout store exercising inSetSelected on:
	// - flat packed hex16 (dense + sparse + mixed empty)
	// - dict packed hex16 (Codes8 and Codes16)
	// - dict general strings and flat general strings
	// combined with both listed single-word match and multi-word phrase match.
	const rows = 4096
	var raw []byte
	for i := 0; i < rows; i++ {
		var body string
		switch {
		case i%19 == 0:
			body = "checkout payment failed due to upstream timeout"
		case i%5 == 0:
			body = "checkout payment succeeded with ok status"
		default:
			body = "routine healthcheck ping completed normally"
		}
		var flatTrace string
		switch {
		case i%47 == 0:
			flatTrace = `"t_flat":null`
		case i%43 == 0:
			flatTrace = `"t_flat":""`
		default:
			flatTrace = fmt.Sprintf(`"t_flat":%q`, hexStrs[i%len(hexStrs)])
		}
		var dict8Trace string
		if i%53 == 0 {
			dict8Trace = `"t_d8":null`
		} else {
			dict8Trace = fmt.Sprintf(`"t_d8":%q`, hexStrs[i%40])
		}
		dict16Trace := fmt.Sprintf(`"t_d16":%q`, hexStrs[i%320])
		genFlat := fmt.Sprintf(`"g_flat":"gen-key-%06d"`, i%500)
		genDict := fmt.Sprintf(`"g_dict":"grp-%03d"`, i%60)
		doc := fmt.Sprintf(`{"ts":%d,"body":%q,%s,%s,%s,%s,%s}`,
			1_700_000_000+i, body, flatTrace, dict8Trace, dict16Trace, genFlat, genDict)
		raw = append(raw, doc...)
		raw = append(raw, '\n')
	}

	genSet := NewValueSet(nil, "test")
	defer genSet.Release()
	gw := genSet.NewWriter(context.Background(), 0)
	for i := 0; i < 300; i++ {
		if err := gw.AddBytes([]byte(fmt.Sprintf("gen-key-%06d", i))); err != nil {
			t.Fatal(err)
		}
		if i < 20 {
			if err := gw.AddBytes([]byte(fmt.Sprintf("grp-%03d", i))); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := gw.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := genSet.Freeze(context.Background()); err != nil {
		t.Fatal(err)
	}

	for _, partDict := range []bool{false, true} {
		t.Run(fmt.Sprintf("partDict_%v", partDict), func(t *testing.T) {
			store, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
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

			bodyCol := Col("body", KindAny)
			wordCond := Match(bodyCol, tokenfilter.Word("failed").IgnoreCase())
			phraseCond := Match(bodyCol, tokenfilter.Phrase("payment failed", 0).IgnoreCase())

			checks := []struct {
				name string
				col  string
				vs   *ValueSet
				cond *Expr
			}{
				{"flat_hex_word", "t_flat", large, wordCond},
				{"flat_hex_phrase", "t_flat", large, phraseCond},
				{"dict8_hex_word", "t_d8", large, wordCond},
				{"dict16_hex_word", "t_d16", large, wordCond},
				{"gen_flat_word", "g_flat", genSet, wordCond},
				{"gen_dict_word", "g_dict", genSet, wordCond},
			}
			for _, tc := range checks {
				for _, neg := range []bool{false, true} {
					c := Col(tc.col, KindAny)
					inExpr := InSet(c, tc.vs)
					if neg {
						inExpr = NotInSet(c, tc.vs)
					}
					plan := &Aggregate{
						Input: &Scan{Filter: And(tc.cond, inExpr)},
						Aggs:  []Agg{{Name: "n", Func: Count}},
					}
					got, err := Run(context.Background(), snap, plan, Options{})
					if err != nil {
						t.Fatalf("%s neg=%v Run: %v", tc.name, neg, err)
					}
					want, err := Run(context.Background(), snap, plan, Options{ScanText: true})
					if err != nil {
						t.Fatalf("%s neg=%v ScanText: %v", tc.name, neg, err)
					}
					// Also compare against scalar Holds reference.
					refCall := Call(func() Func {
						return func(args []Value, buf []byte) (Value, []byte) {
							is, known := tc.vs.Holds(args[0])
							if !known {
								return Value{Kind: vec.KindNull}, buf
							}

							return boolValue(is != neg), buf
						}
					}, c)
					refPlan := &Aggregate{
						Input: &Scan{Filter: And(tc.cond, refCall)},
						Aggs:  []Agg{{Name: "n", Func: Count}},
					}
					refRes, err := Run(context.Background(), snap, refPlan, Options{ScanText: true})
					if err != nil {
						t.Fatalf("%s neg=%v ref: %v", tc.name, neg, err)
					}
					a, b, r := got.Value(0, 0).Int, want.Value(0, 0).Int, refRes.Value(0, 0).Int
					if a != b || a != r {
						t.Fatalf("%s neg=%v: got=%d scanText=%d ref=%d", tc.name, neg, a, b, r)
					}
				}
			}
		})
	}
}

func TestFusedDCValueSet(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(303, 404))
	hexStrs, hexVals := makeHex32Strings(rng, 400)
	numHex := "00000000000000000000000000000042"

	vs := NewValueSet(nil, "test")
	defer vs.Release()
	w := vs.NewWriter(context.Background(), 0)
	if err := w.AddHex16Batch(hexVals[:300]); err != nil {
		t.Fatal(err)
	}
	if err := w.AddBytes([]byte(numHex)); err != nil {
		t.Fatal(err)
	}
	if err := w.AddBytes(nil); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := vs.Freeze(context.Background()); err != nil {
		t.Fatal(err)
	}

	const rows = 4096
	var raw []byte
	for i := 0; i < rows; i++ {
		var body string
		switch {
		case i%17 == 0:
			body = "checkout payment failed while authorizing card"
		case i%7 == 0:
			body = "checkout payment completed normally"
		default:
			body = "background metrics heartbeat ok"
		}
		var mixed string
		switch {
		case i%59 == 0:
			mixed = `"t_mix":null`
		case i%53 == 0:
			mixed = `"t_mix":""`
		case i%47 == 0:
			mixed = fmt.Sprintf(`"t_mix":%q`, numHex)
		case i%43 == 0:
			mixed = `"t_mix":42`
		case i%41 == 0:
			mixed = `"t_mix":42.0`
		case i%37 == 0:
			mixed = `"t_mix":99`
		default:
			mixed = fmt.Sprintf(`"t_mix":%q`, hexStrs[i%len(hexStrs)])
		}
		doc := fmt.Sprintf(`{"ts":%d,"svc":%q,"body":%q,"t_flat":%q,"t_dict":%q,%s}`,
			1_700_000_000+i, fmt.Sprintf("svc-%d", i%3), body, hexStrs[i%len(hexStrs)], hexStrs[i%60], mixed)
		raw = append(raw, doc...)
		raw = append(raw, '\n')
	}

	for _, partDict := range []bool{false, true} {
		t.Run(fmt.Sprintf("partDict_%v", partDict), func(t *testing.T) {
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

			body := Col("body", KindAny)
			wordCond := Match(body, tokenfilter.Word("failed").IgnoreCase())
			phraseCond := Match(body, tokenfilter.Phrase("payment failed", 0).IgnoreCase())
			svcCond := Eq(Col("svc", KindAny), Str("svc-1"))

			cases := []struct {
				name   string
				col    string
				filter *Expr
				refF   *Expr
			}{
				{
					name:   "bare_flat",
					col:    "t_flat",
					filter: InSet(Col("t_flat", KindAny), vs),
					refF:   Call(holdsFunc(vs), Col("t_flat", KindAny)),
				},
				{
					name:   "pre_word_flat",
					col:    "t_flat",
					filter: And(wordCond, InSet(Col("t_flat", KindAny), vs)),
					refF:   And(wordCond, Call(holdsFunc(vs), Col("t_flat", KindAny))),
				},
				{
					name:   "post_phrase_flat",
					col:    "t_flat",
					filter: And(svcCond, phraseCond, InSet(Col("t_flat", KindAny), vs)),
					refF:   And(svcCond, phraseCond, Call(holdsFunc(vs), Col("t_flat", KindAny))),
				},
				{
					name:   "pre_word_dict",
					col:    "t_dict",
					filter: And(wordCond, InSet(Col("t_dict", KindAny), vs)),
					refF:   And(wordCond, Call(holdsFunc(vs), Col("t_dict", KindAny))),
				},
				{
					name:   "mixed_kind_string_in_filter",
					col:    "t_mix",
					filter: And(wordCond, StringInFilter(Col("t_mix", KindAny), InSet(Col("t_mix", KindAny), vs), vs.NumericTexts())),
					refF:   And(wordCond, Call(holdsFunc(vs), Col("t_mix", KindAny))),
				},
				{
					name:   "mixed_kind_with_post_phrase",
					col:    "t_mix",
					filter: And(phraseCond, StringInFilter(Col("t_mix", KindAny), InSet(Col("t_mix", KindAny), vs), vs.NumericTexts())),
					refF:   And(phraseCond, Call(holdsFunc(vs), Col("t_mix", KindAny))),
				},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					plan := &Aggregate{
						Input: &Scan{Filter: tc.filter},
						Aggs:  []Agg{{Name: "d", Func: CountDistinct, Arg: Col(tc.col, KindAny)}},
					}
					q, err := compile(snap, plan)
					if err != nil {
						t.Fatalf("compile: %v", err)
					}
					if q.fusedDC == nil {
						t.Fatalf("expected fusedDC to activate for %s", tc.name)
					}
					got, err := Run(context.Background(), snap, plan, Options{})
					if err != nil {
						t.Fatalf("Run: %v", err)
					}
					gotScanText, err := Run(context.Background(), snap, plan, Options{ScanText: true})
					if err != nil {
						t.Fatalf("Run ScanText: %v", err)
					}
					refPlan := &Aggregate{
						Input: &Scan{Filter: tc.refF},
						Aggs:  []Agg{{Name: "d", Func: CountDistinct, Arg: Col(tc.col, KindAny)}},
					}
					want, err := Run(context.Background(), snap, refPlan, Options{ScanText: true})
					if err != nil {
						t.Fatalf("ref Run: %v", err)
					}
					a, b, c := got.Value(0, 0).Int, gotScanText.Value(0, 0).Int, want.Value(0, 0).Int
					if a != b || a != c {
						t.Fatalf("dc mismatch: got=%d scanText=%d want=%d", a, b, c)
					}
				})
			}
		})
	}
}

func holdsFunc(vs *ValueSet) func() Func {
	return func() Func {
		return func(args []Value, buf []byte) (Value, []byte) {
			is, known := vs.Holds(args[0])
			if !known {
				return Value{Kind: vec.KindNull}, buf
			}

			return boolValue(is), buf
		}
	}
}

func TestEstimateRowsAndIntersectDistinct(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(707, 808))
	hexStrs, _ := makeHex32Strings(rng, 2500)

	const total = 10000
	var raw []byte
	for i := 0; i < total; i++ {
		var svc string
		switch r := i % 100; {
		case r < 10:
			svc = "payment"
		case r < 35:
			svc = "frontend"
		default:
			svc = "cart"
		}
		var body string
		switch {
		case i%11 == 0:
			body = "checkout order failed during payment authorization"
		case i%4 == 0:
			body = "cart order created and queued"
		case i%5 == 0:
			body = "request failed with retry"
		default:
			body = "health check ok"
		}
		var trace string
		switch {
		case i%101 == 0:
			trace = `"trace":null`
		case i%97 == 0:
			trace = `"trace":""`
		case i%29 == 0:
			trace = fmt.Sprintf(`"trace":"non-hex-trace-%04d"`, i%300)
		default:
			trace = fmt.Sprintf(`"trace":%q`, hexStrs[i%len(hexStrs)])
		}
		doc := fmt.Sprintf(`{"ts":%d,"svc":%q,"body":%q,%s}`, 1_700_000_000+i, svc, body, trace)
		raw = append(raw, doc...)
		raw = append(raw, '\n')
	}

	store, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
		SortKey:       []string{"svc"},
		TimeFields:    []string{"ts"},
		MergeFanIn:    -1,
		FlushInterval: -1,
		Part:          part.Options{},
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

	svcCol := Col("svc", KindAny)
	bodyCol := Col("body", KindAny)
	traceCol := Col("trace", KindAny)
	makePlan := func(f *Expr) Node {
		return &Project{
			Input: &Scan{Filter: f},
			Exprs: []Named{{Name: "trace", Expr: traceCol}},
		}
	}

	payPlan := makePlan(Eq(svcCol, Str("payment")))
	fePlan := makePlan(Eq(svcCol, Str("frontend")))
	cartPlan := makePlan(Eq(svcCol, Str("cart")))
	payBodyPlan := makePlan(Match(bodyCol, tokenfilter.Word("payment").IgnoreCase()))
	failOrderPlan := makePlan(And(
		Match(bodyCol, tokenfilter.Word("failed").IgnoreCase()),
		Match(bodyCol, tokenfilter.Word("order").IgnoreCase()),
	))

	estPay, err := EstimateRows(context.Background(), snap, payPlan, Options{})
	if err != nil {
		t.Fatalf("EstimateRows(payment): %v", err)
	}
	estFE, err := EstimateRows(context.Background(), snap, fePlan, Options{})
	if err != nil {
		t.Fatalf("EstimateRows(frontend): %v", err)
	}
	estCart, err := EstimateRows(context.Background(), snap, cartPlan, Options{})
	if err != nil {
		t.Fatalf("EstimateRows(cart): %v", err)
	}
	estPayBody, err := EstimateRows(context.Background(), snap, payBodyPlan, Options{})
	if err != nil {
		t.Fatalf("EstimateRows(payBody): %v", err)
	}
	estFailOrder, err := EstimateRows(context.Background(), snap, failOrderPlan, Options{})
	if err != nil {
		t.Fatalf("EstimateRows(failOrder): %v", err)
	}
	if !(estPay < estFE && estFE < estCart) {
		t.Fatalf("expected payment < frontend < cart, got %d, %d, %d", estPay, estFE, estCart)
	}
	if !(estPayBody < estFE) {
		t.Fatalf("expected match(body,'payment') < frontend, got %d vs %d", estPayBody, estFE)
	}
	if estFailOrder == 0 || estFailOrder >= estCart {
		t.Fatalf("unexpected failed AND order estimate: %d (cart=%d)", estFailOrder, estCart)
	}

	// Verify IntersectDistinct exactness against CollectValueSet + fused dc.
	exactDC := func(a, b Node) int64 {
		vs, err := CollectValueSet(context.Background(), snap, b, ValueSetOptions{DropNulls: true})
		if err != nil {
			t.Fatalf("CollectValueSet: %v", err)
		}
		defer vs.Release()
		scanA := a.(*Project).Input.(*Scan)
		plan := &Aggregate{
			Input: &Scan{Filter: And(scanA.Filter, InSet(traceCol, vs))},
			Aggs:  []Agg{{Name: "d", Func: CountDistinct, Arg: traceCol}},
		}
		res, err := Run(context.Background(), snap, plan, Options{})
		if err != nil {
			t.Fatalf("Run exactDC: %v", err)
		}

		return res.Value(0, 0).Int
	}

	pairs := []struct {
		name string
		a, b Node
	}{
		{"pay_vs_cart", payPlan, cartPlan},
		{"failOrder_vs_cart", failOrderPlan, cartPlan},
		{"payBody_vs_fe", payBodyPlan, fePlan},
	}
	for _, tc := range pairs {
		want := exactDC(tc.a, tc.b)
		got, err := IntersectDistinct(context.Background(), snap, tc.a, snap, tc.b, 5000, 5000, ValueSetOptions{})
		if err != nil {
			t.Fatalf("%s IntersectDistinct: %v", tc.name, err)
		}
		if got != want {
			t.Fatalf("%s IntersectDistinct = %d, want %d", tc.name, got, want)
		}

		// Force multi-round execution via a tight budget that still fits 1/8th.
		ctx, cancel := context.WithCancel(context.Background())
		budget := mem.NewBudget(16<<20, cancel)
		gotBudget, err := IntersectDistinct(ctx, snap, tc.a, snap, tc.b, 2_000_000, 2_000_000, ValueSetOptions{Budget: budget})
		cancel()
		if err != nil {
			t.Fatalf("%s IntersectDistinct multi-round: %v", tc.name, err)
		}
		if gotBudget != want {
			t.Fatalf("%s IntersectDistinct multi-round = %d, want %d", tc.name, gotBudget, want)
		}
		if used := budget.Used(); used != 0 {
			t.Fatalf("%s budget leak = %d bytes", tc.name, used)
		}
	}

	// Verify tiny budget trips *mem.LimitError and releases all memory.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tiny := mem.NewBudget(32<<10, cancel)
	_, err = IntersectDistinct(ctx, snap, failOrderPlan, snap, cartPlan, 5000, 5000, ValueSetOptions{Budget: tiny})
	var le *mem.LimitError
	if !errors.As(err, &le) {
		t.Fatalf("tiny budget err = %v, want *mem.LimitError", err)
	}
	if used := tiny.Used(); used != 0 {
		t.Fatalf("tiny budget leaked %d bytes", used)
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

func TestValueSetHexBloomExactAndBudget(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(91, 92))
	_, present := makeHex32Strings(rng, 2000)
	_, absent := makeHex32Strings(rand.New(rand.NewPCG(93, 94)), 2000)

	budget := mem.NewBudget(64<<20, nil)
	vs := NewValueSet(budget, "subquery")
	w := vs.NewWriter(context.Background(), 0)
	if err := w.AddHex16Batch(present); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	w.Release()
	if err := vs.Freeze(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(vs.hexBloom) == 0 {
		t.Fatal("expected hexBloom to be built for 2000 keys")
	}
	for _, k := range present {
		if _, ok := vs.LookupHex16(k[0], k[1]); !ok {
			t.Fatalf("LookupHex16 missed present key %x", k)
		}
		if !vs.ContainsHex16(k[0], k[1]) {
			t.Fatalf("ContainsHex16 missed present key %x", k)
		}
	}
	for _, k := range absent {
		if _, ok := vs.LookupHex16(k[0], k[1]); ok {
			t.Fatalf("LookupHex16 falsely matched absent key %x", k)
		}
		if vs.ContainsHex16(k[0], k[1]) {
			t.Fatalf("ContainsHex16 falsely matched absent key %x", k)
		}
	}
	// Verify LookupHex16Batch matches scalar LookupHex16 on mixed hits/misses.
	mixed := make([][2]uint64, 0, len(present)+len(absent))
	var wantIDs []uint32
	for i := range present {
		mixed = append(mixed, present[i], absent[i])
		gid, ok := vs.LookupHex16(present[i][0], present[i][1])
		if !ok {
			t.Fatalf("missing present[%d]", i)
		}
		wantIDs = append(wantIDs, gid)
	}
	gotIDs := vs.LookupHex16Batch(mixed, nil)
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("LookupHex16Batch: got %d ids, want %d", len(gotIDs), len(wantIDs))
	}
	vs.Release()
	if used := budget.Used(); used != 0 {
		t.Fatalf("budget leak after ValueSet.Release: used=%d", used)
	}
}

func BenchmarkValueSetLookupHex16Bloom(b *testing.B) {
	const n = 500_000
	rng := rand.New(rand.NewPCG(11, 22))
	_, hexVals := makeHex32Strings(rng, n)
	_, misses := makeHex32Strings(rand.New(rand.NewPCG(33, 44)), n)
	vs := NewValueSet(nil, "subquery")
	defer vs.Release()
	w := vs.NewWriter(context.Background(), 0)
	_ = w.AddHex16Batch(hexVals)
	_ = w.Flush()
	w.Release()
	_ = vs.Freeze(context.Background())
	savedBloom := vs.hexBloom
	savedMask := vs.hexBloomMask

	for _, bloomOn := range []bool{false, true} {
		name := "BloomOff"
		if bloomOn {
			name = "BloomOn"
			vs.hexBloom, vs.hexBloomMask = savedBloom, savedMask
		} else {
			vs.hexBloom, vs.hexBloomMask = nil, 0
		}
		b.Run(name+"/miss", func(b *testing.B) {
			b.ReportAllocs()
			i := 0
			hits := 0
			for b.Loop() {
				k := misses[i%n]
				if _, ok := vs.LookupHex16(k[0], k[1]); ok {
					hits++
				}
				i++
			}
			if hits > 0 {
				b.Fatal("unexpected hit")
			}
		})
		b.Run(name+"/hit", func(b *testing.B) {
			b.ReportAllocs()
			i := 0
			hits := 0
			for b.Loop() {
				k := hexVals[i%n]
				if _, ok := vs.LookupHex16(k[0], k[1]); ok {
					hits++
				}
				i++
			}
			if hits == 0 {
				b.Fatal("no hits")
			}
		})
	}
	vs.hexBloom, vs.hexBloomMask = savedBloom, savedMask
}

func BenchmarkValueSetLookupHex16Batch(b *testing.B) {
	const n = 500_000
	rng := rand.New(rand.NewPCG(51, 52))
	_, present := makeHex32Strings(rng, n)
	_, absent := makeHex32Strings(rand.New(rand.NewPCG(53, 54)), n)
	vs := NewValueSet(nil, "subquery")
	defer vs.Release()
	w := vs.NewWriter(context.Background(), 0)
	_ = w.AddHex16Batch(present)
	_ = w.Flush()
	w.Release()
	_ = vs.Freeze(context.Background())

	// 10% hit / 90% miss realistic semi-join probe stream of 4,096 keys.
	const probeN = 4096
	probes := make([][2]uint64, probeN)
	for i := range probes {
		if i%10 == 0 {
			probes[i] = present[i*97%n]
		} else {
			probes[i] = absent[i*97%n]
		}
	}

	b.Run("Scalar", func(b *testing.B) {
		b.ReportAllocs()
		var out []uint32
		for b.Loop() {
			out = out[:0]
			for _, v := range probes {
				if gid, ok := vs.LookupHex16(v[0], v[1]); ok {
					out = append(out, gid)
				}
			}
		}
		if len(out) == 0 {
			b.Fatal("no hits")
		}
	})
	b.Run("Batch16", func(b *testing.B) {
		b.ReportAllocs()
		var out []uint32
		for b.Loop() {
			out = vs.LookupHex16Batch(probes, out[:0])
		}
		if len(out) == 0 {
			b.Fatal("no hits")
		}
	})
}
