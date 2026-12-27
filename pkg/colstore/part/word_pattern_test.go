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
	// Build an incomplete WordIndex (1200-byte v2 summary), then rewrite its
	// directory into both a legacy 120-byte (v1) summary and a legacy 80-byte
	// summary and verify DecodeWordDir reads both cleanly without false negatives.
	var summary UnlistedSummary
	summary.Add([]byte("omittedtion"))
	summary.Add([]byte("omittednnecword"))
	postings := []WordPosting{
		{Word: []byte("alpha"), IDs: []uint32{0, 1}, Rows: 2},
		{Word: []byte("cache"), IDs: []uint32{2}, Rows: 1},
	}
	_, v2Dir, err := EncodeWordIndexSplit(nil, nil, WordIndexSplitInput{
		Universe: 16, Postings: postings, Complete: false, Summary: summary,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	trStart := len(v2Dir) - indexTrailer
	rawGroups := binary.LittleEndian.Uint32(v2Dir[trStart+16:])
	if rawGroups&(flagIndexSummary|flagIndexSummaryExt|flagIndexSummaryV2) != (flagIndexSummary | flagIndexSummaryExt | flagIndexSummaryV2) {
		t.Fatalf("expected flagIndexSummary|Ext|V2 set, got %#x", rawGroups)
	}

	gTion, _ := tokenfilter.Glob("*tion")
	gZzz, _ := tokenfilter.Glob("*zzz")

	// 1. Strip 1080-byte v2 extension -> legacy 120-byte (v1) summary.
	v1Dir := make([]byte, 0, len(v2Dir)-unlistedSummaryV2Size)
	v1Dir = append(v1Dir, v2Dir[:trStart-unlistedSummaryV2Size]...)
	v1Dir = append(v1Dir, v2Dir[trStart:]...)
	v1tr := v1Dir[len(v1Dir)-indexTrailer:]
	binary.LittleEndian.PutUint32(v1tr[16:], rawGroups&^flagIndexSummaryV2)
	binary.LittleEndian.PutUint32(v1tr[24:], crc32.Checksum(v1Dir[:len(v1Dir)-4], castagnoli))

	var x WordIndex
	if err := DecodeWordDir(v1Dir, 16, false, &x); err != nil {
		t.Fatalf("DecodeWordDir legacy 120B summary: %v", err)
	}
	if x.summary.hasV2 {
		t.Fatal("legacy 120B summary must not set hasV2")
	}
	if x.CanSettlePattern(&gTion) {
		t.Fatal("legacy 120B summary falsely ruled out *tion present in omittedtion")
	}
	if !x.CanSettlePattern(&gZzz) {
		t.Fatal("legacy 120B summary failed to prune *zzz via anyChar")
	}

	// 2. Strip both ext and v2 extensions -> legacy 80-byte summary.
	stripBoth := unlistedSummaryExtSize + unlistedSummaryV2Size
	legacyDir := make([]byte, 0, len(v2Dir)-stripBoth)
	legacyDir = append(legacyDir, v2Dir[:trStart-stripBoth]...)
	legacyDir = append(legacyDir, v2Dir[trStart:]...)
	ltr := legacyDir[len(legacyDir)-indexTrailer:]
	binary.LittleEndian.PutUint32(ltr[16:], rawGroups&^(flagIndexSummaryExt|flagIndexSummaryV2))
	binary.LittleEndian.PutUint32(ltr[24:], crc32.Checksum(legacyDir[:len(legacyDir)-4], castagnoli))

	if err := DecodeWordDir(legacyDir, 16, false, &x); err != nil {
		t.Fatalf("DecodeWordDir legacy 80B summary: %v", err)
	}
	if x.summary.hasV2 {
		t.Fatal("legacy 80B summary must not set hasV2")
	}
	if x.CanSettlePattern(&gTion) {
		t.Fatal("legacy 80B summary falsely ruled out *tion present in omittedtion")
	}
	if !x.CanSettlePattern(&gZzz) {
		t.Fatal("legacy 80B summary failed to prune *zzz via anyChar")
	}

	// 3. Conflicting flag combinations must fail validation.
	for _, tc := range []struct {
		name  string
		flags uint32
	}{
		{"ext_without_summary", (rawGroups &^ (flagIndexSummary | flagIndexSummaryV2)) | flagIndexSummaryExt},
		{"v2_without_ext", (rawGroups &^ flagIndexSummaryExt) | flagIndexSummaryV2},
		{"v2_without_summary", (rawGroups &^ flagIndexSummary) | flagIndexSummaryV2},
	} {
		badDir := slices.Clone(v2Dir)
		btr := badDir[len(badDir)-indexTrailer:]
		binary.LittleEndian.PutUint32(btr[16:], tc.flags)
		binary.LittleEndian.PutUint32(btr[24:], crc32.Checksum(badDir[:len(badDir)-4], castagnoli))
		if err := DecodeWordDir(badDir, 16, false, &x); err != ErrCorrupt {
			t.Fatalf("%s: got %v, want ErrCorrupt", tc.name, err)
		}
	}
}

func TestUnlistedSummaryV2AdversarialHexAndUnicode(t *testing.T) {
	t.Parallel()

	// Adversarial high-cardinality block: 10,000 unique hex IDs that
	// saturate the legacy 256-bit trigram3 / 128-bit prefix3/4 blooms,
	// mixed with 120 non-hex alphabetic tokens that do not match the test patterns.
	r := rand.New(rand.NewSource(2026))
	var s UnlistedSummary
	for range 10000 {
		buf := make([]byte, 8)
		r.Read(buf)
		s.Add([]byte(hex.EncodeToString(buf)))
	}
	nonHexNoise := []string{
		"alpha", "beta", "gamma", "delta", "omega", "sigma", "theta", "zeta",
		"alice", "bob", "david", "emily", "frank", "grace", "henry", "julia",
		"kevin", "laura", "maria", "nancy", "oscar", "paula", "quinn", "roger",
		"sarah", "tyler", "wendy", "yusuf", "zara", "shipping", "inventory",
		"catalog", "gateway", "router", "worker", "metric", "health", "status",
		"latency", "timeout", "payload", "headers", "cluster", "replica", "primary",
		"browser", "desktop", "mobile", "tablet", "profile", "account", "billing",
		"invoice", "receipt", "summary", "package", "address", "country", "zipcode",
		"uswest", "useast", "eucentral", "apsouth", "prod01", "prod02", "stage01",
		"retry01", "retry02", "shard01", "shard02", "node01", "node02", "pod01",
		"pod02", "svc01", "svc02", "req01", "req02", "msg01", "msg02", "evt01",
		"evt02", "job01", "job02", "task01", "task02", "span01", "span02", "log01",
		"log02", "host01", "host02", "zone01", "zone02", "disk01", "disk02", "net01",
		"net02", "cpu01", "cpu02", "mem01", "mem02", "app01", "app02", "web01",
		"web02", "api01", "api02", "db01", "db02", "kv01", "kv02", "mq01",
	}
	for _, w := range nonHexNoise {
		s.Add([]byte(w))
	}

	mustRe := func(expr string) tokenfilter.Pattern {
		p, err := tokenfilter.TokenRegexp(expr)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	mustGlob := func(expr string) tokenfilter.Pattern {
		p, err := tokenfilter.Glob(expr)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}

	// Verify v1 (legacy 120B) is saturated and misses patterns, while v2 settles
	// every non-matching alphabetic pattern.
	var v1Raw [unlistedSummaryFullSize]byte
	s.put(v1Raw[:])
	var v1 UnlistedSummary
	v1.readFrom(v1Raw[:])

	patterns := []struct {
		name string
		pat  tokenfilter.Pattern
	}{
		{"re_charg", mustRe("charg.*")},
		{"re_ord", mustRe("ord.*")},
		{"re_conn", mustRe("conn.*")},
		{"re_c_dot_che", mustRe("c.che")},
		{"pfx_conn", tokenfilter.Prefix("conn").IgnoreCase()},
		{"pfx_charg", tokenfilter.Prefix("charg").IgnoreCase()},
		{"fuzzy_conn_1", tokenfilter.Fuzzy("connection", 1, 0, false)},
		{"fuzzy_conn_2", tokenfilter.Fuzzy("connection", 2, 0, false)},
		{"glob_suffix_tion", mustGlob("*tion")},
		{"glob_inside_nnec", mustGlob("*nnec*")},
	}
	v1FalsePositives := 0
	for _, tc := range patterns {
		if v1.MayMatch(&tc.pat) {
			v1FalsePositives++
		}
		if s.MayMatch(&tc.pat) {
			t.Errorf("v2 summary failed to prune %s on adversarial hex+noise block", tc.name)
		}
	}
	if v1FalsePositives < 8 {
		t.Fatalf("expected legacy v1 to saturate on adversarial block, got only %d/%d false positives", v1FalsePositives, len(patterns))
	}

	// Pure-hex pattern must NOT be falsely pruned by non-hex summary.
	var hexMatch UnlistedSummary
	hexMatch.Add([]byte("deadbeef1234"))
	hexMatch.Add([]byte("shipping"))
	gBeef := mustGlob("*beef*")
	if !hexMatch.MayMatch(&gBeef) {
		t.Fatal("v2 summary falsely pruned pure-hex pattern *beef* present in deadbeef1234")
	}
	if !hexMatch.MayMatchPrefix([]byte("dead")) {
		t.Fatal("v2 summary falsely pruned pure-hex prefix dead present in deadbeef1234")
	}

	// Unicode safety: non-ASCII unlisted tokens (İ, K, ſ, cäche) must never be
	// falsely pruned by TokenRegexp or Glob/Fuzzy.
	for _, tc := range []struct {
		word string
		pat  tokenfilter.Pattern
	}{
		{"cäche", mustGlob("c?che")},
		{"cäche", mustRe("c.che")},
		{"ſession", mustRe("s.*")},
		{"Kelvin", mustRe("k.*")},
		{"istanbulü", mustGlob("*stan*")},
		{"café", tokenfilter.Fuzzy("cafe", 1, 0, false)},
	} {
		var u UnlistedSummary
		u.Add([]byte(tc.word))
		if u.AllASCII() {
			t.Fatalf("AllASCII() = true for non-ASCII word %q", tc.word)
		}
		if !u.MayMatch(&tc.pat) {
			t.Fatalf("v2 summary falsely pruned non-ASCII word %q for pattern", tc.word)
		}
	}

	// End-to-end 16,384-row part: verify Writer emits IncompatWordSummaryV2
	// and WordIndex.CanSettlePattern settles every test pattern from directory alone.
	docs := make([]string, 16384)
	templates := []string{
		"failed to place order charge card cache",
		"connection refused during conversion request",
		"payment charge card cache failed order",
		"error processing payment charge",
		"post to email service expected 200 got 500",
	}
	for i := range docs {
		buf := make([]byte, 8)
		r.Read(buf)
		// Include unique hex IDs on every row plus ~150 rare non-hex tokens
		// so most omitted tokens are hex IDs alongside a small non-hex tail.
		extra := ""
		if i < 150 {
			extra = fmt.Sprintf(" %s%d", nonHexNoise[i%len(nonHexNoise)], i)
		}
		docs[i] = fmt.Sprintf(`{"Body":"%s %s%s"}`, templates[i%len(templates)], hex.EncodeToString(buf), extra)
	}
	p := buildPart(t, docs, 16384, Options{})
	if p.IncompatFlags()&IncompatWordSummaryV2 == 0 {
		t.Fatal("expected IncompatWordSummaryV2 to be set on part with crowded unlisted words")
	}
	var blk Block
	if err := p.OpenBlock(0, &blk); err != nil {
		t.Fatal(err)
	}
	bodyID, _ := p.PathID("Body")
	ref, _ := blk.Column(bodyID, vec.KindString)
	x, err := blk.Words(ref)
	if err != nil || x == nil {
		t.Fatalf("Words: x=%v err=%v", x, err)
	}
	if x.Complete() {
		t.Fatal("expected incomplete WordIndex on high-cardinality block")
	}
	for _, tc := range patterns {
		if pfx, isPfx := tc.pat.AppendPrefix(nil); isPfx {
			if !x.CanSettlePrefix(pfx) {
				t.Errorf("CanSettlePrefix(%s) = false on high-cardinality block", tc.name)
			}
		} else if !x.CanSettlePattern(&tc.pat) {
			t.Errorf("CanSettlePattern(%s) = false on high-cardinality block", tc.name)
		}
	}
}

func TestWordIndexFuzzyNonTokenAndNonASCIIPrefixExactness(t *testing.T) {
	t.Parallel()
	postings := []WordPosting{
		{Word: []byte("azbc"), IDs: []uint32{0}, Rows: 1},
		{Word: []byte("connection"), IDs: []uint32{1}, Rows: 1},
	}
	_, dir, err := EncodeWordIndexSplit(nil, nil, WordIndexSplitInput{
		Universe: 16, Postings: postings, Complete: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var x WordIndex
	if err := DecodeWordDir(dir, 16, false, &x); err != nil {
		t.Fatal(err)
	}

	for _, pat := range []tokenfilter.Pattern{
		tokenfilter.Fuzzy("a_bc", 1, 2, true),
		tokenfilter.Fuzzy("co_nection", 1, 3, true),
		tokenfilter.Fuzzy("co-nection", 2, 3, false),
		tokenfilter.Fuzzy("é_bc", 2, 2, true),
		tokenfilter.Fuzzy("ébc", 1, 1, true),
	} {
		got := x.AppendMatchingWords(nil, &pat)
		var want []int
		for i, p := range postings {
			if pat.MatchWord(p.Word) {
				want = append(want, i)
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("pat=%v: WordIndex matched %v, want %v", pat, got, want)
		}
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
