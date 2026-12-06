package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
)

func BenchmarkStringInColumnPath(b *testing.B) {
	const (
		rows      = 65_536
		blockRows = 4096
		baseTS    = int64(1_700_000_000_000_000)
	)
	r := rand.New(rand.NewSource(251))
	const hexChars = "0123456789abcdef"
	const alphaHex = "abcdef"
	hex32 := func() string {
		var buf [32]byte
		buf[0] = alphaHex[r.Intn(len(alphaHex))]
		for i := 1; i < len(buf); i++ {
			buf[i] = hexChars[r.Intn(16)]
		}

		return string(buf[:])
	}

	services := []string{"frontend", "checkout", "cart", "payment", "shipping", "catalog", "auth", "search", "email", "ad"}
	docs := make([][]byte, rows)
	pagedDocs := make([][]byte, rows)
	dictDocs := make([][]byte, rows)
	dictPool := make([]string, 512)
	for i := range dictPool {
		dictPool[i] = hex32()
	}
	var targets []string
	var pagedTargets []string
	for i := range rows {
		svc := services[i%len(services)]
		tid := hex32()
		if i%40 == 0 {
			tid = ""
		}
		noise := hex32() + " " + hex32()
		body := fmt.Sprintf("handled request %d %s", i, noise)
		hit := i%25 == 0
		if hit {
			body = fmt.Sprintf("request failed upstream %d %s", i, noise)
			if svc == "frontend" && tid != "" && len(targets) < 100 {
				targets = append(targets, tid)
			}
		}
		docs[i] = fmt.Appendf(nil, `{"ts":%d,"ServiceName":%q,"TraceId":%q,"Body":%q}`, baseTS+int64(i)*1000, svc, tid, body)
		// Variable-length long TraceId forces encFlat + flagPaged.
		pagedTid := fmt.Sprintf("trace-%06d-%s-%s", i, tid, strings.Repeat("x", 180+i%7))
		if hit && svc == "frontend" && len(pagedTargets) < 100 {
			pagedTargets = append(pagedTargets, pagedTid)
		}
		pagedDocs[i] = fmt.Appendf(nil, `{"ts":%d,"ServiceName":%q,"TraceId":%q,"Body":%q}`, baseTS+int64(i)*1000, svc, pagedTid, body)
		dictDocs[i] = fmt.Appendf(nil, `{"ts":%d,"ServiceName":%q,"TraceId":%q,"Body":%q}`, baseTS+int64(i)*1000, svc, dictPool[r.Intn(len(dictPool))], body)
	}
	for len(targets) < 1000 {
		targets = append(targets, hex32())
	}
	for len(pagedTargets) < 1000 {
		pagedTargets = append(pagedTargets, fmt.Sprintf("absent-%06d-%s", len(pagedTargets), hex32()))
	}

	makeList := func(src []string, n int, poisoned bool) string {
		vals := make([]string, n)
		for i := range n {
			if i < len(src) {
				vals[i] = "'" + src[i] + "'"
			} else {
				vals[i] = fmt.Sprintf("'absent-%06d'", i)
			}
		}
		if poisoned {
			vals[len(vals)-1] = "'12345678901234567890123456789012'"
		}

		return "(" + strings.Join(vals, ",") + ")"
	}

	packedTbl := buildTable(b, docs, "ts", layout{name: "packed", blockRows: blockRows, parts: 1})
	packedSnap := packedTbl.Snapshot()
	defer packedSnap.Release()

	sharedTbl := buildTable(b, docs, "ts", layout{name: "shared", blockRows: blockRows, parts: 1, shared: true})
	sharedSnap := sharedTbl.Snapshot()
	defer sharedSnap.Release()

	pagedTbl := buildTable(b, pagedDocs, "ts", layout{name: "paged", blockRows: blockRows, parts: 1})
	pagedSnap := pagedTbl.Snapshot()
	defer pagedSnap.Release()

	dictTbl := buildTable(b, dictDocs, "ts", layout{name: "dict", blockRows: blockRows, parts: 1})
	dictSnap := dictTbl.Snapshot()
	defer dictSnap.Release()

	// Standalone IN without an earlier selective conjunct.
	for _, tc := range []struct {
		name      string
		n         int
		poisoned  bool
		forgetful bool
	}{
		{"in_20_hot_poisoned", 20, true, false},
		{"in_20_hot_unpoisoned", 20, false, false},
		{"in_1000_poisoned", 1000, true, true},
		{"in_1000_unpoisoned", 1000, false, true},
	} {
		// Use mostly absent targets for the 20-item hot case so empty blocks cache.
		src := targets
		if tc.n == 20 {
			src = targets[len(targets)-20:]
		}
		qText := "source=x | where TraceId IN " + makeList(src, tc.n, tc.poisoned) + " | stats count() as c"
		plan, err := pplPlan(qText, time.Time{})
		if err != nil {
			b.Fatalf("%s: %v", tc.name, err)
		}
		// Warm the empty-block cache once when !forgetful.
		if !tc.forgetful {
			if _, err := exec.Run(context.Background(), packedSnap, plan, exec.Options{}); err != nil {
				b.Fatal(err)
			}
		}
		opts := exec.Options{Forgetful: tc.forgetful}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				res, err := exec.Run(context.Background(), packedSnap, plan, opts)
				if err != nil {
					b.Fatal(err)
				}
				if res.Rows != 1 {
					b.Fatalf("got %d rows", res.Rows)
				}
			}
		})
	}

	// Narrowed probes behind selective match(Body, 'failed') across encodings.
	for _, tc := range []struct {
		name     string
		snap     *colstore.Snapshot
		src      []string
		poisoned bool
	}{
		{"narrowed_packed_poisoned", packedSnap, targets, true},
		{"narrowed_packed_unpoisoned", packedSnap, targets, false},
		{"narrowed_shared_poisoned", sharedSnap, targets, true},
		{"narrowed_paged_poisoned", pagedSnap, pagedTargets, true},
		{"narrowed_dict_poisoned", dictSnap, dictPool[:20], true},
	} {
		qText := "source=x | where TraceId != '' AND ServiceName = 'frontend' AND match(Body, 'failed') AND TraceId IN " + makeList(tc.src, 1000, tc.poisoned) + " | stats dc(TraceId) as c"
		plan, err := pplPlan(qText, time.Time{})
		if err != nil {
			b.Fatalf("%s: %v", tc.name, err)
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				res, err := exec.Run(context.Background(), tc.snap, plan, exec.Options{Forgetful: true})
				if err != nil {
					b.Fatal(err)
				}
				if res.Rows != 1 {
					b.Fatalf("got %d rows", res.Rows)
				}
			}
		})
	}

	// Ordered sort-key IN pushdown at 256, 500, and 2000 literals.
	s, err := colstore.OpenStore(b.TempDir(), colstore.StoreOptions{
		SortKey:       []string{"ServiceName"},
		BlockRows:     128,
		MergeFanIn:    -1,
		FlushInterval: -1,
		FlushLevel:    part.LevelFastest,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	var buf bytes.Buffer
	row := 0
	for svc := range 600 {
		for rep := range 64 {
			fmt.Fprintf(&buf, `{"ts":%d,"ServiceName":"svc-%04d","v":%d}`+"\n", baseTS+int64(row)*1000, svc, rep)
			row++
		}
	}
	if _, err := s.Append(buf.Bytes()); err != nil {
		b.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		b.Fatal(err)
	}
	orderedSnap := s.Table().Snapshot()
	defer orderedSnap.Release()

	for _, n := range []int{256, 500, 2000} {
		keyParts := make([]string, 0, n)
		for i := range 5 {
			keyParts = append(keyParts, fmt.Sprintf("'svc-%04d'", i*100))
		}
		for len(keyParts) < n {
			keyParts = append(keyParts, fmt.Sprintf("'absent-%05d'", len(keyParts)))
		}
		keyPlan, err := pplPlan("source=x | where ServiceName IN ("+strings.Join(keyParts, ",")+") | stats count() as n", time.Time{})
		if err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("sort_key_in_%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				res, err := exec.Run(context.Background(), orderedSnap, keyPlan, exec.Options{Forgetful: true})
				if err != nil {
					b.Fatal(err)
				}
				if res.Rows != 1 {
					b.Fatalf("got %d rows", res.Rows)
				}
			}
		})
	}
}
