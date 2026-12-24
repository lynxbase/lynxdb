package part

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestUnlistedSummaryPatternZeroFalseNegatives(t *testing.T) {
	t.Parallel()

	// 1. Exhaustive transposition & edit test for Fuzzy: verify the pigeonhole
	// 3-gram threshold (L >= 4*(k+1)-1 for swaps, L >= 3*(k+1)-1 without swaps)
	// never falsely rejects any word within edit distance 1 or 2.
	queries := []string{
		"abc", "abcd", "cache", "failed", "connect", "timeout", "password",
		"connection", "connections", "authenticate", "authorization",
	}
	mutate1 := func(s string) []string {
		out := []string{s}
		// Substitutions (including non-ASCII rune)
		for i := range len(s) {
			out = append(out, s[:i]+"z"+s[i+1:], s[:i]+"ä"+s[i+1:])
		}
		// Deletions
		if len(s) > 1 {
			for i := range len(s) {
				out = append(out, s[:i]+s[i+1:])
			}
		}
		// Insertions (ASCII and non-ASCII)
		for i := 0; i <= len(s); i++ {
			out = append(out, s[:i]+"z"+s[i:], s[:i]+"ä"+s[i:])
		}
		// Adjacent transpositions
		for i := 0; i+1 < len(s); i++ {
			b := []byte(s)
			b[i], b[i+1] = b[i+1], b[i]
			out = append(out, string(b))
		}

		return out
	}

	for _, q := range queries {
		// k = 1 (all 1-edit variants, with and without swaps)
		for _, w := range mutate1(q) {
			var s UnlistedSummary
			s.Add([]byte(w))
			for _, swaps := range []bool{true, false} {
				pat := tokenfilter.Fuzzy(q, 1, 0, swaps)
				if pat.MatchWord([]byte(w)) && !s.MayMatch(&pat) {
					t.Fatalf("k=1 swaps=%v false negative: query=%q unlisted=%q", swaps, q, w)
				}
			}
		}
		// k = 2 (double transpositions at every pair of positions + mixed edits)
		b := []byte(q)
		for i := 0; i+1 < len(b); i++ {
			for j := i + 2; j+1 < len(b); j++ {
				m := slices.Clone(b)
				m[i], m[i+1] = m[i+1], m[i]
				m[j], m[j+1] = m[j+1], m[j]
				var s UnlistedSummary
				s.Add(m)
				pat := tokenfilter.Fuzzy(q, 2, 0, true)
				if pat.MatchWord(m) && !s.MayMatch(&pat) {
					t.Fatalf("k=2 double-swap false negative: query=%q unlisted=%q", q, m)
				}
			}
		}
		// k = 2 mixed edits (delete + transpose, insert non-ASCII + substitute)
		if len(q) >= 4 {
			w1 := q[1:]
			b1 := []byte(w1)
			b1[len(b1)-2], b1[len(b1)-1] = b1[len(b1)-1], b1[len(b1)-2]
			w2 := q[:2] + "ä" + q[2:len(q)-1] + "z"
			for _, w := range [][]byte{b1, []byte(w2)} {
				var s UnlistedSummary
				s.Add(w)
				pat := tokenfilter.Fuzzy(q, 2, 0, true)
				if pat.MatchWord(w) && !s.MayMatch(&pat) {
					t.Fatalf("k=2 mixed false negative: query=%q unlisted=%q", q, w)
				}
			}
		}
	}

	// 2. Glob with '?' matching multi-byte UTF-8 unlisted tokens (e.g. "cäche").
	var utf8Sum UnlistedSummary
	utf8Sum.Add([]byte("cäche"))
	gCache, _ := tokenfilter.Glob("c?che")
	if !utf8Sum.MayMatch(&gCache) {
		t.Fatal("MayMatchGlob(c?che) falsely ruled out multi-byte UTF-8 unlisted word cäche")
	}
	if utf8Sum.AllASCII() {
		t.Fatal("AllASCII() = true for summary containing cäche")
	}

	// 3. Pruning effectiveness on hex-only unlisted summary (OTel log pattern).
	r := rand.New(rand.NewSource(99))
	var hexSum UnlistedSummary
	for range 5000 {
		buf := make([]byte, 8)
		r.Read(buf)
		hexSum.Add([]byte(hex.EncodeToString(buf)))
	}
	if !hexSum.AllASCII() {
		t.Fatal("hex-only summary must report AllASCII() == true")
	}
	gTion, _ := tokenfilter.Glob("*tion")
	gFailed, _ := tokenfilter.Glob("*failed")
	gNnec, _ := tokenfilter.Glob("*nnec*")
	trCache, _ := tokenfilter.TokenRegexp("c.che")
	for _, tc := range []struct {
		name string
		pat  tokenfilter.Pattern
	}{
		{"c?che", gCache},
		{"*tion", gTion},
		{"*failed", gFailed},
		{"*nnec*", gNnec},
		{"sub_nnec", tokenfilter.Substring("nnec").IgnoreCase()},
		{"fuzzy_1", tokenfilter.Fuzzy("connection", 1, 0, true)},
		{"fuzzy_2", tokenfilter.Fuzzy("connection", 2, 0, true)},
		{"token_re", trCache},
	} {
		if hexSum.MayMatch(&tc.pat) {
			t.Errorf("hex-only summary failed to prune %s", tc.name)
		}
	}

	// 4. Pruning effectiveness on alphabetic unlisted summary via lastChar + trigram3.
	var alphaSum UnlistedSummary
	for _, w := range []string{"alpha", "beta", "gamma", "delta", "omega", "sigma", "theta", "zeta", "iota", "kappa"} {
		alphaSum.Add([]byte(w))
	}
	if alphaSum.MayMatch(&gTion) {
		t.Error("alpha summary failed to prune *tion")
	}
	if alphaSum.MayMatch(&gNnec) {
		t.Error("alpha summary failed to prune *nnec*")
	}
	if alphaSum.MayMatch(&gCache) {
		t.Error("alpha summary failed to prune c?che")
	}
	if alphaSum.MayMatch(&gFailed) {
		t.Error("alpha summary failed to prune *failed")
	}
	fConn1 := tokenfilter.Fuzzy("connection", 1, 0, true)
	if alphaSum.MayMatch(&fConn1) {
		t.Error("alpha summary failed to prune fuzzy(connection, 1)")
	}
}

func TestWordIndexAppendMatchingWordsAgreement(t *testing.T) {
	t.Parallel()

	// Build a rich vocabulary spanning multiple 16-word buckets, including
	// near-matches, transpositions, suffixes, substrings, and non-ASCII words.
	vocab := []string{
		"a", "ab", "abc", "action", "actions", "active", "alpha", "apply",
		"auth", "authenticate", "authenticated", "authentication", "authorization", "authorized",
		"beta", "byte", "bytes",
		"cab", "cable", "cache", "cached", "caches", "cacheable", "coche", "cuche", "cäche",
		"call", "called", "caller", "calling", "caution",
		"con", "conc", "conenction", "conneciton", "connect", "connected", "connecting",
		"connection", "connections", "connectoin", "connectivity", "connector", "connectors",
		"const", "construct", "construction", "contact", "contain", "content", "context",
		"delta", "disconnect", "disconnected", "duration",
		"error", "errors", "exception", "exceptions", "execution",
		"fail", "failed", "failing", "fails", "failure", "failures", "prefailed", "unfailed",
		"gamma", "handler", "http", "index", "info", "input",
		"istanbul", "istanbulü", "kelvin", "kelvinü",
		"konnection", "latency", "limit", "local", "log", "login",
		"metric", "metrics", "network", "node", "normal",
		"ocnnection", "omega", "operation", "operations", "option", "order",
		"packet", "parse", "partition", "pass", "password", "path", "payment",
		"prefix", "process", "production", "proxy", "query",
		"read", "reconnect", "reconnected", "reconnection", "request", "response", "retry", "route",
		"scan", "section", "server", "service", "session", "socket", "span", "status", "store", "stream",
		"table", "target", "task", "timeout", "tion", "token", "trace", "transaction",
		"user", "value", "version", "warn", "worker", "write", "xfailed", "zone",
		"café", "ошибка", "ſome", "aſk",
	}
	r := rand.New(rand.NewSource(73))
	docs := make([]string, 4096)
	for i := range docs {
		w0 := vocab[i%len(vocab)]
		w1 := vocab[r.Intn(len(vocab))]
		w2 := vocab[r.Intn(len(vocab))]
		docs[i] = fmt.Sprintf(`{"text":"%s %s %s %s"}`, w0, w1, w2, strings.Repeat("filler ", 10))
	}
	p := buildTuned(t, docs, 4096, Options{Codec: CodecNone}, func(w *Writer) { w.pagedFrom, w.columnBytes = 4096, 1024 })
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	id, _ := p.PathID("text")
	ref, _ := b.Column(id, vec.KindString)
	var x WordIndex
	if ok, err := b.WordIndex(ref, &x); err != nil || !ok {
		t.Fatalf("WordIndex: ok=%v err=%v", ok, err)
	}
	if x.Words() < len(vocab) {
		t.Fatalf("expected all %d words listed, got %d", len(vocab), x.Words())
	}

	allWords := make([][]byte, x.Words())
	for i := range allWords {
		allWords[i] = x.AppendWord(i, nil)
	}

	mustGlob := func(s string) tokenfilter.Pattern {
		pat, err := tokenfilter.Glob(s)
		if err != nil {
			t.Fatalf("Glob(%q): %v", s, err)
		}

		return pat
	}
	mustTokenRe := func(s string) tokenfilter.Pattern {
		pat, err := tokenfilter.TokenRegexp(s)
		if err != nil {
			t.Fatalf("TokenRegexp(%q): %v", s, err)
		}

		return pat
	}

	patterns := []struct {
		name string
		pat  tokenfilter.Pattern
	}{
		{"c?che", mustGlob("c?che")},
		{"c?c?e", mustGlob("c?c?e")},
		{"*tion", mustGlob("*tion")},
		{"*failed", mustGlob("*failed")},
		{"*nnec*", mustGlob("*nnec*")},
		{"*a*", mustGlob("*a*")},
		{"*ab*", mustGlob("*ab*")},
		{"*abc*", mustGlob("*abc*")},
		{"con*tion", mustGlob("con*tion")},
		{"???e", mustGlob("???e")},
		{"sub_nnec", tokenfilter.Substring("nnec").IgnoreCase()},
		{"sub_tion", tokenfilter.Substring("tion").IgnoreCase()},
		{"sub_café", tokenfilter.Substring("café").IgnoreCase()},
		{"fuzzy_conn_1_swap", tokenfilter.Fuzzy("connection", 1, 0, true)},
		{"fuzzy_conn_1_noswap", tokenfilter.Fuzzy("connection", 1, 0, false)},
		{"fuzzy_conn_2_swap", tokenfilter.Fuzzy("connection", 2, 0, true)},
		{"fuzzy_conn_2_noswap", tokenfilter.Fuzzy("connection", 2, 0, false)},
		{"fuzzy_conn_2_pfx4", tokenfilter.Fuzzy("connection", 2, 4, true)},
		{"fuzzy_conn_1_pfx2", tokenfilter.Fuzzy("connection", 1, 2, true)},
		{"fuzzy_cache_1", tokenfilter.Fuzzy("cache", 1, 0, true)},
		{"fuzzy_ab_1", tokenfilter.Fuzzy("ab", 1, 0, true)},
		{"fuzzy_cafe_1", tokenfilter.Fuzzy("café", 1, 0, true)},
		{"tre_cche", mustTokenRe("c.che")},
		{"tre_conn", mustTokenRe("conn[a-z]+")},
		{"tre_tion", mustTokenRe("[a-z]+tion")},
		{"tre_alt", mustTokenRe("cache|failed|timeout")},
		{"tre_some", mustTokenRe("some")},
		{"tre_ask", mustTokenRe("as.*")},
		{"absent_glob", mustGlob("z?zzz")},
		{"absent_fuzzy", tokenfilter.Fuzzy("qwertyuiop", 1, 0, true)},
	}

	for _, tc := range patterns {
		t.Run(tc.name, func(t *testing.T) {
			var want []int
			m := tc.pat.WordMatcher()
			for i, w := range allWords {
				if m.MatchWord(w) {
					want = append(want, i)
				}
			}
			m.Close()

			got, sawNonASCII := x.AppendMatchingWordsChecked(nil, &tc.pat)
			info, isWP := tc.pat.WordPattern()
			// For TokenRegexp on blocks containing non-ASCII words, sawNonASCII
			// signals fallback; verify matched ASCII words or sawNonASCII.
			if isWP && info.Kind == tokenfilter.WordPatRegexp && sawNonASCII {
				// All ASCII matches must still be included; non-ASCII words are
				// intentionally skipped because caller falls back to raw text.
				for _, id := range want {
					if !hasNonASCII(allWords[id]) && !slices.Contains(got, id) {
						t.Fatalf("TokenRegexp missed ASCII word %q (id=%d): got=%v want=%v", allWords[id], id, got, want)
					}
				}

				return
			}
			if !slices.Equal(got, want) {
				gotWords := make([]string, len(got))
				for i, id := range got {
					gotWords[i] = string(allWords[id])
				}
				wantWords := make([]string, len(want))
				for i, id := range want {
					wantWords[i] = string(allWords[id])
				}
				t.Fatalf("AppendMatchingWords mismatch:\n got (%d): %v\nwant (%d): %v", len(got), gotWords, len(want), wantWords)
			}
			// Also verify AppendWords matches manual union of AppendList.
			if len(got) > 0 {
				gotRows, err := x.AppendWords(got, nil)
				if err != nil {
					t.Fatalf("AppendWords: %v", err)
				}
				wantBM := make(vec.Bitmap, vec.BitmapWords(x.Universe()))
				for _, id := range got {
					list, err := x.AppendList(id, nil)
					if err != nil {
						t.Fatalf("AppendList(%d): %v", id, err)
					}
					for _, r := range list {
						wantBM.Set(int(r))
					}
				}
				wantRows := wantBM.AppendSet(nil)
				if !slices.Equal(gotRows, wantRows) {
					t.Fatalf("AppendWords mismatch: got %d rows, want %d", len(gotRows), len(wantRows))
				}
			}
		})
	}
}

func TestLegacy80ByteUnlistedSummaryForwardCompat(t *testing.T) {
	t.Parallel()
	// Build a part with an incomplete WordIndex (120-byte extended summary),
	// then rewrite its WordIndex directory into a legacy 80-byte summary
	// (clearing flagIndexSummaryExt) and verify DecodeWordDir reads it cleanly
	// and never falsely prunes patterns.
	var summary UnlistedSummary
	summary.Add([]byte("omittedtion"))
	summary.Add([]byte("omittednnecword"))
	postings := []WordPosting{
		{Word: []byte("alpha"), IDs: []uint32{0, 1}, Rows: 2},
		{Word: []byte("cache"), IDs: []uint32{2}, Rows: 1},
	}
	_, extDir, err := EncodeWordIndexSplit(nil, nil, WordIndexSplitInput{
		Universe: 16, Postings: postings, Complete: false, Summary: summary,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Strip the 40-byte extension between base summary (80B) and trailer (28B).
	trStart := len(extDir) - indexTrailer
	legacyDir := make([]byte, 0, len(extDir)-unlistedSummaryExtSize)
	legacyDir = append(legacyDir, extDir[:trStart-unlistedSummaryExtSize]...)
	legacyDir = append(legacyDir, extDir[trStart:]...)
	ltr := legacyDir[len(legacyDir)-indexTrailer:]
	rawGroups := binary.LittleEndian.Uint32(ltr[16:])
	if rawGroups&flagIndexSummaryExt == 0 {
		t.Fatal("expected flagIndexSummaryExt to be set on new WordIndex")
	}
	binary.LittleEndian.PutUint32(ltr[16:], rawGroups&^flagIndexSummaryExt)
	binary.LittleEndian.PutUint32(ltr[24:], crc32.Checksum(legacyDir[:len(legacyDir)-4], castagnoli))

	var x WordIndex
	if err := DecodeWordDir(legacyDir, 16, false, &x); err != nil {
		t.Fatalf("DecodeWordDir legacy 80B summary: %v", err)
	}
	gTion, _ := tokenfilter.Glob("*tion")
	gZzz, _ := tokenfilter.Glob("*zzz")
	if x.CanSettlePattern(&gTion) {
		t.Fatal("legacy summary falsely ruled out *tion present in omittedtion")
	}
	if !x.CanSettlePattern(&gZzz) {
		t.Fatal("legacy summary failed to prune *zzz via anyChar")
	}

	// Conflicting flagIndexSummaryExt without flagIndexSummary must fail validation.
	badDir := slices.Clone(extDir)
	btr := badDir[len(badDir)-indexTrailer:]
	binary.LittleEndian.PutUint32(btr[16:], (rawGroups&^flagIndexSummary)|flagIndexSummaryExt)
	binary.LittleEndian.PutUint32(btr[24:], crc32.Checksum(badDir[:len(badDir)-4], castagnoli))
	if err := DecodeWordDir(badDir, 16, false, &x); err != ErrCorrupt {
		t.Fatalf("flagIndexSummaryExt without flagIndexSummary: got %v, want ErrCorrupt", err)
	}
}

func BenchmarkWordIndexAppendMatchingWords(b *testing.B) {
	p := buildPart(b, templatedDocs(16384), 16384, Options{})
	var blk Block
	if err := p.OpenBlock(0, &blk); err != nil {
		b.Fatal(err)
	}
	id, _ := p.PathID("line")
	ref, _ := blk.Column(id, vec.KindString)
	var x WordIndex
	if ok, err := blk.WordIndex(ref, &x); err != nil || !ok {
		b.Fatalf("WordIndex: ok=%v err=%v", ok, err)
	}
	gCache, _ := tokenfilter.Glob("c?che")
	gTion, _ := tokenfilter.Glob("*tion")
	gFailed, _ := tokenfilter.Glob("*failed")
	gNnec, _ := tokenfilter.Glob("*nnec*")
	trCache, _ := tokenfilter.TokenRegexp("c.che")
	cases := []struct {
		name string
		pat  tokenfilter.Pattern
	}{
		{"glob_qmark", gCache},
		{"glob_suffix_tion", gTion},
		{"glob_suffix_failed", gFailed},
		{"glob_inside_nnec", gNnec},
		{"sub_nnec", tokenfilter.Substring("nnec").IgnoreCase()},
		{"fuzzy_1", tokenfilter.Fuzzy("connection", 1, 0, true)},
		{"fuzzy_2", tokenfilter.Fuzzy("connection", 2, 0, true)},
		{"fuzzy_2_pfx4", tokenfilter.Fuzzy("connection", 2, 4, true)},
		{"token_re", trCache},
	}
	var dst []int
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				dst = x.AppendMatchingWords(dst[:0], &tc.pat)
			}
		})
	}
}

func BenchmarkUnlistedSummaryAddAndMayMatch(b *testing.B) {
	r := rand.New(rand.NewSource(7))
	words := make([][]byte, 1024)
	for i := range words {
		buf := make([]byte, 8)
		r.Read(buf)
		words[i] = []byte(hex.EncodeToString(buf))
	}
	var hexSum UnlistedSummary
	for _, w := range words {
		hexSum.Add(w)
	}
	b.Run("Add_16B", func(b *testing.B) {
		var s UnlistedSummary
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			s.Add(words[i&1023])
			i++
		}
	})
	gCache, _ := tokenfilter.Glob("c?che")
	gTion, _ := tokenfilter.Glob("*tion")
	gNnec, _ := tokenfilter.Glob("*nnec*")
	fConn1 := tokenfilter.Fuzzy("connection", 1, 0, true)
	fConn2 := tokenfilter.Fuzzy("connection", 2, 0, true)
	for _, tc := range []struct {
		name string
		pat  tokenfilter.Pattern
	}{
		{"MayMatch_c?che", gCache},
		{"MayMatch_*tion", gTion},
		{"MayMatch_*nnec*", gNnec},
		{"MayMatch_fuzzy1", fConn1},
		{"MayMatch_fuzzy2", fConn2},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				hexSum.MayMatch(&tc.pat)
			}
		})
	}
}
