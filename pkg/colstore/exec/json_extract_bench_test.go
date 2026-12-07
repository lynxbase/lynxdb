package exec_test

import (
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
)

func benchJSONTable(b *testing.B, rows int) *colstore.Table {
	b.Helper()
	services := []string{"api-gw", "auth", "billing", "orders", "search", "worker"}
	ops := []string{"create", "update", "delete", "sync"}
	collections := []string{"app.post", "app.like", "app.repost", "app.follow"}
	regions := []string{"us-east", "us-west", "eu-west", "ap-south"}
	metas := make([]string, 24)
	for i := range metas {
		metas[i] = fmt.Sprintf(
			`{"env":"prod","region":%q,"svc":%q,"tier":%d,"canary":%t,"owner":{"team":"core-%d","oncall":"eng-%d"},"extra":{"k1":"v1","k2":"v2","k3":[1,2,3,4,5]}}`,
			regions[i%len(regions)], services[i%len(services)], i%3, i%4 == 0, i%5, i%7,
		)
	}
	docs := make([][]byte, rows)
	for i := 0; i < rows; i++ {
		svc := services[i%len(services)]
		op := ops[i%len(ops)]
		coll := collections[i%len(collections)]
		reg := regions[i%len(regions)]
		// Realistic ~450B JSON payload with 12+ keys so skipping unselected subtrees matters.
		payload := fmt.Sprintf(
			`{"req_id":"req-%06d","svc":%q,"status":%d,"latency_ms":%.2f,"ok":%t,"user":{"id":"u-%d","plan":%q,"region":%q},"headers":{"ua":"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36","accept":"application/json","x_forwarded_for":"10.0.%d.%d","trace":"00-%08x%08x-01"},"tags":["t%d","t%d","t%d"],"debug":{"build":"2026.12.%d","host":"node-%03d","pod":"pod-%04d","pad":"abcdefghijklmnopqrstuvwxyz0123456789"}}`,
			i, svc, 200+(i%5)*100, float64(i%40)+0.25, i%5 != 4, i%500, ops[i%len(ops)], reg,
			i%256, (i*7)%256, i, i*31, i%10, (i+1)%10, (i+2)%10, i%30, i%100, i%1000,
		)
		docs[i] = fmt.Appendf(nil,
			`{"ts":%d,"payload":%q,"meta":%q,"items":["a%d","b%d","c%d"],"commit":{"operation":%q,"collection":%q,"rev":"rev-%06d","cid":"bafyrei%08x","seq":%d,"rkey":"rk-%06d","record":{"text":"hello world event number %d with extra unused text payload","lang":"en","createdAt":"2026-02-15T00:00:00Z","facets":[1,2,3,4]}}}`,
			1_700_000_000_000_000+int64(i)*1000, payload, metas[i%len(metas)],
			i%8, i%5, i%3, op, coll, i, i*17, i%100, i, i,
		)
	}

	return buildTable(b, docs, "ts", layout{name: "bench-json", blockRows: 4096, parts: 2})
}

func BenchmarkJSONExtract(b *testing.B) {
	const rows = 65536
	tbl := benchJSONTable(b, rows)

	cases := []struct {
		name string
		ppl  string
	}{
		{
			name: "Flat/JsonExtract4PathsStats",
			ppl:  `source=logs | eval svc = json_extract(payload, '$.svc'), st = json_extract(payload, '$.status'), reg = json_extract(payload, '$.user.region'), ok = json_extract(payload, '$.ok') | stats count() as n by svc, st, reg, ok`,
		},
		{
			name: "Flat/JsonExtractWhereAndStats",
			ppl:  `source=logs | eval svc = json_extract(payload, '$.svc'), st = json_extract(payload, '$.status'), reg = json_extract(payload, '$.user.region') | where st >= 400 | stats count() as n by svc, reg`,
		},
		{
			name: "Flat/SpathAutoExtract3MembersStats",
			ppl:  `source=logs | spath input=payload output=p | where p.ok = true | stats count() as n by p.svc, p.user.region, p.status`,
		},
		{
			name: "Flat/SpathExplicit3PathsStats",
			ppl:  `source=logs | spath input=payload path=svc output=s | spath input=payload path=user.region output=r | spath input=payload path=tags{0} output=t0 | stats count() as n by s, r, t0`,
		},
		{
			name: "Dict/JsonExtract3PathsStats",
			ppl:  `source=logs | eval svc = json_extract(meta, '$.svc'), reg = json_extract(meta, '$.region'), tier = json_extract(meta, '$.tier') | stats count() as n by svc, reg, tier`,
		},
		{
			name: "Dict/JsonExtractWhereAndStats",
			ppl:  `source=logs | eval svc = json_extract(meta, '$.svc'), reg = json_extract(meta, '$.region'), canary = json_extract(meta, '$.canary') | where canary = true | stats count() as n by svc, reg`,
		},
		{
			name: "Shredded/JsonExtract2PathsStats",
			ppl:  `source=logs | eval op = json_extract(commit, '$.operation'), coll = json_extract(commit, '$.collection') | stats count() as n by op, coll`,
		},
		{
			name: "Shredded/JsonExtractWhereAndStats",
			ppl:  `source=logs | eval op = json_extract(commit, '$.operation'), coll = json_extract(commit, '$.collection') | where op = 'create' | stats count() as n by coll`,
		},
		{
			name: "Variant/JsonExtractArrayStats",
			ppl:  `source=logs | eval first = json_extract(items, '$[0]'), last = json_extract(items, '$[-1]') | stats count() as n by first, last`,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			runPPLBenchWithHeld(b, tbl, tc.ppl)
		})
	}
}
