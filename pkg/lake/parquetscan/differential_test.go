package parquetscan_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/lake"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetscan"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/query"
)

// --- 1. ClickBench 43-query differential suite ---

type cbRow struct {
	WatchID          int64   `parquet:"WatchID"`
	JavaEnable       int32   `parquet:"JavaEnable"`
	Title            string  `parquet:"Title,dict"`
	GoodEvent        int32   `parquet:"GoodEvent"`
	EventTime        int64   `parquet:"EventTime,timestamp(nanosecond)"`
	EventDate        int32   `parquet:"EventDate,date"`
	CounterID        int64   `parquet:"CounterID"`
	ClientIP         int64   `parquet:"ClientIP"`
	RegionID         int64   `parquet:"RegionID"`
	UserID           int64   `parquet:"UserID"`
	CounterClass     int32   `parquet:"CounterClass"`
	OS               int32   `parquet:"OS"`
	AdvEngineID      int32   `parquet:"AdvEngineID"`
	IsRefresh        int32   `parquet:"IsRefresh"`
	DontCountHits    int32   `parquet:"DontCountHits"`
	URL              string  `parquet:"URL,dict"`
	Referer          string  `parquet:"Referer,dict"`
	SearchPhrase     string  `parquet:"SearchPhrase,dict"`
	ResolutionWidth  int32   `parquet:"ResolutionWidth"`
	MobilePhone      int32   `parquet:"MobilePhone"`
	MobilePhoneModel string  `parquet:"MobilePhoneModel,dict"`
	SearchEngineID   int32   `parquet:"SearchEngineID"`
	TraficSourceID   int32   `parquet:"TraficSourceID"`
	HitColor         string  `parquet:"HitColor,dict"`
	Score            float64 `parquet:"Score"`
	NullableNote     *string `parquet:"NullableNote,dict,optional"`
}

func generateClickBenchParquet(t *testing.T) []byte {
	t.Helper()
	// Unsorted dictionary orderings (insertion order varies across row groups).
	titles := []string{"Google Search", "News Portal", "Shopping Cart", "Video Stream", "Docs Guide", "Forum Post", "Weather Map"}
	urls := []string{
		"https://example.com/search?q=lynx",
		"http://news.site/article/1",
		"https://google.com/maps",
		"https://shop.example.org/item/42",
		"https://docs.lynxbase.dev/ppl",
		"http://blog.example.com/2026/perf",
	}
	referers := []string{"", "https://google.com/", "https://yandex.ru/", "https://github.com/lynxbase", "https://news.ycombinator.com/"}
	phrases := []string{"", "lynxdb", "parquet scanner", "go simd", "clickbench", "", "columnar olap", ""}
	models := []string{"", "iPhone", "Pixel", "Galaxy", ""}
	colors := []string{"G", "R", "B", "W"}
	notes := []string{"vip", "bot", "organic"}

	baseTS := time.Date(2013, 7, 1, 0, 0, 0, 0, time.UTC)
	baseDay := int32(baseTS.Unix() / 86400)

	var buf bytes.Buffer
	w := parquet.NewGenericWriter[cbRow](&buf,
		parquet.PageBufferSize(8<<10),
		parquet.BloomFilters(parquet.SplitBlockFilter(10, "UserID")),
	)
	const numRGs = 4
	const rgRows = 250
	for g := range numRGs {
		rows := make([]cbRow, rgRows)
		for i := range rgRows {
			idx := g*rgRows + i
			dayOff := int32(idx % 31)
			ts := baseTS.Add(time.Duration(dayOff)*24*time.Hour + time.Duration(idx%86400)*time.Second)
			var note *string
			if idx%3 != 0 {
				s := notes[(idx+g)%len(notes)]
				note = &s
			}
			rows[i] = cbRow{
				WatchID:          int64(100000 + idx),
				JavaEnable:       int32(idx % 2),
				Title:            titles[(idx*3+g)%len(titles)],
				GoodEvent:        int32(1 - idx%10/9),
				EventTime:        ts.UnixNano(),
				EventDate:        baseDay + dayOff,
				CounterID:        int64([]int{62, 101, 202, 303, 62}[idx%5]),
				ClientIP:         int64(1000 + idx%40),
				RegionID:         int64(1 + idx%25),
				UserID:           int64(5000 + (idx*7)%120),
				CounterClass:     int32(idx % 4),
				OS:               int32(idx % 6),
				AdvEngineID:      int32(idx % 5),
				IsRefresh:        int32(idx % 2),
				DontCountHits:    int32(idx % 3 / 2),
				URL:              urls[(idx*5+g)%len(urls)],
				Referer:          referers[(idx+g)%len(referers)],
				SearchPhrase:     phrases[(idx+g)%len(phrases)],
				ResolutionWidth:  int32(800 + (idx%5)*200),
				MobilePhone:      int32(idx % 4),
				MobilePhoneModel: models[(idx+g)%len(models)],
				SearchEngineID:   int32(idx % 4),
				TraficSourceID:   int32(idx % 5),
				HitColor:         colors[(idx+g)%len(colors)],
				Score:            float64(idx%100) * 0.25,
				NullableNote:     note,
			}
		}
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	return buf.Bytes()
}

var clickBenchDiffQueries = []string{
	/* Q00 */ `stats count() as c`,
	/* Q01 */ `where AdvEngineID != 0 | stats count() as c`,
	/* Q02 */ `stats sum(AdvEngineID) as s, count() as c, avg(ResolutionWidth) as a`,
	/* Q03 */ `stats avg(UserID) as a`,
	/* Q04 */ `stats dc(UserID) as d`,
	/* Q05 */ `stats dc(SearchPhrase) as d`,
	/* Q06 */ `stats min(EventDate) as mn, max(EventDate) as mx`,
	/* Q07 */ `where AdvEngineID != 0 | stats count() as c by AdvEngineID | sort - c, AdvEngineID`,
	/* Q08 */ `stats dc(UserID) as u by RegionID | sort - u, RegionID | head 10`,
	/* Q09 */ `stats sum(AdvEngineID) as s, count() as c, avg(ResolutionWidth) as a, dc(UserID) as u by RegionID | sort - c, RegionID | head 10`,
	/* Q10 */ `where MobilePhoneModel != '' | stats dc(UserID) as u by MobilePhoneModel | sort - u, MobilePhoneModel | head 10`,
	/* Q11 */ `where MobilePhoneModel != '' | stats dc(UserID) as u by MobilePhone, MobilePhoneModel | sort - u, MobilePhone, MobilePhoneModel | head 10`,
	/* Q12 */ `where SearchPhrase != '' | stats count() as c by SearchPhrase | sort - c, SearchPhrase | head 10`,
	/* Q13 */ `where SearchPhrase != '' | stats dc(UserID) as u by SearchPhrase | sort - u, SearchPhrase | head 10`,
	/* Q14 */ `where SearchPhrase != '' | stats count() as c by SearchEngineID, SearchPhrase | sort - c, SearchEngineID, SearchPhrase | head 10`,
	/* Q15 */ `stats count() as c by UserID | sort - c, UserID | head 10`,
	/* Q16 */ `stats count() as c by UserID, SearchPhrase | sort - c, UserID, SearchPhrase | head 10`,
	/* Q17 */ `where SearchPhrase != '' | stats count() as c by UserID, SearchPhrase | sort - c, UserID, SearchPhrase | head 10`,
	/* Q18 */ `stats count() as c by UserID, Title | sort - c, UserID, Title | head 10`,
	/* Q19 */ `where UserID = 5007 | fields WatchID, UserID, Title | sort WatchID`,
	/* Q20 */ `where URL like '%google%' | stats count() as c`,
	/* Q21 */ `where URL like '%google%' | stats count() as c, avg(ResolutionWidth) as a by SearchPhrase | sort - c, SearchPhrase | head 10`,
	/* Q22 */ `where Title like '%Google%' AND NOT (URL like '%maps%') | stats count() as c by SearchPhrase | sort - c, SearchPhrase | head 10`,
	/* Q23 */ `where URL like '%google%' | fields WatchID, URL, EventTime | sort EventTime, WatchID | head 10`,
	/* Q24 */ `where SearchPhrase != '' | fields WatchID, SearchPhrase, EventTime | sort EventTime, WatchID | head 10`,
	/* Q25 */ `where SearchPhrase != '' | fields WatchID, SearchPhrase | sort SearchPhrase, WatchID | head 10`,
	/* Q26 */ `where SearchPhrase != '' | fields WatchID, EventTime, SearchPhrase | sort EventTime, SearchPhrase, WatchID | head 10`,
	/* Q27 */ `where CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-15' AND IsRefresh = 0 | stats count() as c by URL | sort - c, URL | head 10`,
	/* Q28 */ `where URL != '' | eval len_url = length(URL) | stats avg(len_url) as a, count() as c by CounterID | sort - c, CounterID`,
	/* Q29 */ `where match(Referer, 'https://(google|github)') | stats count() as c by Referer | sort - c, Referer | head 10`,
	/* Q30 */ `where CounterID = 62 | stats sum(ResolutionWidth) as s, min(ResolutionWidth) as mn, max(ResolutionWidth) as mx by RegionID | sort - s, RegionID | head 10`,
	/* Q31 */ `where SearchPhrase != '' | stats count() as c, sum(ResolutionWidth) as s by SearchEngineID, ClientIP | sort - c, SearchEngineID, ClientIP | head 10`,
	/* Q32 */ `where CounterID = 62 AND DontCountHits = 0 AND IsRefresh = 0 AND URL != '' | stats count() as c by URL | sort - c, URL | head 10`,
	/* Q33 */ `where CounterID = 62 AND EventDate >= '2013-07-10' AND EventDate <= '2013-07-20' AND IsRefresh = 0 AND TraficSourceID IN (1, 2, 3) | stats count() as c by Referer | sort - c, Referer | head 10`,
	/* Q34 */ `where CounterID = 62 AND EventDate >= '2013-07-05' AND IsRefresh = 0 | stats count() as c by URL | sort - c, URL | head 10`,
	/* Q35 */ `where CounterID = 62 AND EventDate < '2013-07-15' | stats count() as c by ClientIP | sort - c, ClientIP | head 10`,
	/* Q36 */ `where ClientIP IN (1000, 1005, 1010, 1015) | stats count() as c, sum(Score) as s by ClientIP | sort ClientIP`,
	/* Q37 */ `where HitColor > 'B' AND HitColor <= 'R' | stats count() as c by HitColor | sort HitColor`,
	/* Q38 */ `where isnull(NullableNote) | stats count() as c`,
	/* Q39 */ `where isnotnull(NullableNote) | stats count() as c by NullableNote | sort NullableNote`,
	/* Q40 */ `where NullableNote IN ('vip', 'organic') | stats count() as c, avg(Score) as a by NullableNote | sort NullableNote`,
	/* Q41 */ `where EventTime >= '2013-07-05T00:00:00Z' AND EventTime < '2013-07-12T00:00:00Z' | stats count() as c by CounterID | sort CounterID`,
	/* Q42 */ `where Score >= 10.0 AND Score < 20.0 | stats count() as c, min(Score) as mn, max(Score) as mx by OS | sort OS`,
}

// --- 2. JSONBench 20-query differential suite (nested structs, lists, nulls) ---

type jbRecord struct {
	Text  string   `parquet:"text"`
	Langs []string `parquet:"langs,list"`
}
type jbCommit struct {
	Collection string   `parquet:"collection,dict"`
	Operation  string   `parquet:"operation,dict"`
	RKey       string   `parquet:"rkey"`
	Record     jbRecord `parquet:"record"`
}
type jbRow struct {
	DID    string   `parquet:"did,dict"`
	Kind   string   `parquet:"kind,dict"`
	TimeUS int64    `parquet:"time_us"`
	TS     int64    `parquet:"ts,timestamp(nanosecond)"`
	Commit jbCommit `parquet:"commit"`
	Score  *float64 `parquet:"score,optional"`
}

func generateJSONBenchParquet(t *testing.T) []byte {
	t.Helper()
	collections := []string{"app.bsky.feed.post", "app.bsky.feed.like", "app.bsky.graph.follow", "app.bsky.feed.repost"}
	ops := []string{"create", "delete", "update"}
	kinds := []string{"commit", "identity", "account"}
	texts := []string{"hello world from bluesky", "lynxdb parquet zero copy", "golang simd rocks", "columnar search engine", "testing nested structs"}
	langSets := [][]string{{"en"}, {"en", "fr"}, {"de"}, {}, {"ja", "en"}}

	baseTS := time.Date(2025, 1, 15, 0, 0, 0, 0, time.UTC)
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[jbRow](&buf, parquet.PageBufferSize(8<<10))
	for g := range 3 {
		rows := make([]jbRow, 200)
		for i := range 200 {
			idx := g*200 + i
			var sc *float64
			if idx%4 != 0 {
				v := float64(idx%50) * 1.5
				sc = &v
			}
			rows[i] = jbRow{
				DID:    fmt.Sprintf("did:plc:user%03d", (idx*13)%80),
				Kind:   kinds[(idx+g)%len(kinds)],
				TimeUS: baseTS.Add(time.Duration(idx) * time.Second).UnixMicro(),
				TS:     baseTS.Add(time.Duration(idx) * time.Second).UnixNano(),
				Commit: jbCommit{
					Collection: collections[(idx*3+g)%len(collections)],
					Operation:  ops[(idx+g)%len(ops)],
					RKey:       fmt.Sprintf("rk-%05d", idx),
					Record: jbRecord{
						Text:  texts[(idx+g)%len(texts)],
						Langs: langSets[idx%len(langSets)],
					},
				},
				Score: sc,
			}
		}
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	return buf.Bytes()
}

var jsonBenchDiffQueries = []string{
	/* J01 */ `stats count() as c`,
	/* J02 */ `stats count() as c by kind | sort - c, kind`,
	/* J03 */ `stats count() as c by commit.collection | sort - c, commit.collection`,
	/* J04 */ `stats count() as c by commit.collection, commit.operation | sort - c, commit.collection, commit.operation`,
	/* J05 */ `where kind = 'commit' | stats count() as c by commit.collection | sort - c, commit.collection`,
	/* J06 */ `where commit.collection = 'app.bsky.feed.post' | stats count() as c, dc(did) as users`,
	/* J07 */ `where commit.operation = 'create' AND commit.collection = 'app.bsky.feed.post' | stats count() as c by did | sort - c, did | head 10`,
	/* J08 */ `where commit.record.text like '%parquet%' | stats count() as c`,
	/* J09 */ `where match(commit.record.text, '(simd|columnar)') | stats count() as c by commit.operation | sort commit.operation`,
	/* J10 */ `where commit.operation != 'delete' | stats count() as c by kind | sort kind`,
	/* J11 */ `where commit.collection IN ('app.bsky.feed.post', 'app.bsky.feed.like') | stats count() as c by commit.collection | sort commit.collection`,
	/* J12 */ `where isnull(score) | stats count() as c`,
	/* J13 */ `where isnotnull(score) | stats avg(score) as a, min(score) as mn, max(score) as mx by kind | sort kind`,
	/* J14 */ `where score > 30.0 | stats count() as c, sum(score) as s by commit.operation | sort commit.operation`,
	/* J15 */ `where did >= 'did:plc:user020' AND did < 'did:plc:user050' | stats count() as c`,
	/* J16 */ `where kind = 'commit' | fields did, commit.rkey, commit.collection | sort commit.rkey | head 15`,
	/* J17 */ `eval tlen = length(commit.record.text) | stats avg(tlen) as a, max(tlen) as mx by commit.collection | sort commit.collection`,
	/* J18 */ `where commit.operation = 'create' | stats dc(did) as u by commit.collection | sort commit.collection`,
	/* J19 */ `where time_us > 0 | stats min(time_us) as mn, max(time_us) as mx`,
	/* J20 */ `where kind = 'commit' AND commit.collection = 'app.bsky.feed.post' | fields commit.rkey, commit.record.langs | sort commit.rkey | head 10`,
}

// --- 3. OTel 25-query differential suite (Bloom trace_id, maps, structs, nulls) ---

type otelResource struct {
	ServiceName string `parquet:"service_name,dict"`
	Env         string `parquet:"env,dict"`
}
type otelRow struct {
	TraceID      string            `parquet:"trace_id"`
	SpanID       string            `parquet:"span_id"`
	ParentSpanID *string           `parquet:"parent_span_id,optional"`
	Timestamp    int64             `parquet:"timestamp,timestamp(nanosecond)"`
	DurationNS   int64             `parquet:"duration_ns"`
	StatusCode   string            `parquet:"status_code,dict"`
	HTTPMethod   string            `parquet:"http_method,dict"`
	HTTPStatus   int32             `parquet:"http_status"`
	Body         string            `parquet:"body"`
	Resource     otelResource      `parquet:"resource"`
	Attributes   map[string]string `parquet:"attributes"`
	Tags         []string          `parquet:"tags,list"`
}

func generateOTelParquet(t *testing.T) ([]byte, string) {
	t.Helper()
	services := []string{"gateway", "auth", "checkout", "payments", "inventory", "search"}
	envs := []string{"prod", "staging", "dev"}
	statuses := []string{"OK", "ERROR", "UNSET"}
	methods := []string{"GET", "POST", "PUT", "DELETE"}
	httpCodes := []int32{200, 201, 400, 404, 500, 503}
	regions := []string{"eu-north-1", "us-east-1", "ap-south-1"}

	baseTS := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[otelRow](&buf,
		parquet.PageBufferSize(8<<10),
		parquet.BloomFilters(parquet.SplitBlockFilter(12, "trace_id")),
	)
	targetTrace := "4bf92f3577b34da6a3ce929d0e0e4736"
	for g := range 4 {
		rows := make([]otelRow, 150)
		for i := range 150 {
			idx := g*150 + i
			tid := fmt.Sprintf("%032x", 0x100000+idx/3)
			if g == 2 && (i == 10 || i == 11 || i == 12) {
				tid = targetTrace
			}
			var parent *string
			if i%3 != 0 {
				p := fmt.Sprintf("%016x", 0x200000+idx-1)
				parent = &p
			}
			rows[i] = otelRow{
				TraceID:      tid,
				SpanID:       fmt.Sprintf("%016x", 0x200000+idx),
				ParentSpanID: parent,
				Timestamp:    baseTS.Add(time.Duration(idx) * time.Millisecond).UnixNano(),
				DurationNS:   int64(500_000 + (idx*97)%50_000_000),
				StatusCode:   statuses[(idx+g)%len(statuses)],
				HTTPMethod:   methods[(idx*3+g)%len(methods)],
				HTTPStatus:   httpCodes[(idx+g)%len(httpCodes)],
				Body:         fmt.Sprintf("span %d handled %s on %s", idx, methods[idx%len(methods)], services[idx%len(services)]),
				Resource: otelResource{
					ServiceName: services[(idx+g)%len(services)],
					Env:         envs[(idx+g)%len(envs)],
				},
				Attributes: map[string]string{
					"region": regions[(idx+g)%len(regions)],
					"tier":   fmt.Sprintf("t%d", idx%3),
				},
				Tags: []string{services[idx%len(services)], envs[idx%len(envs)]},
			}
		}
		if _, err := w.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	return buf.Bytes(), targetTrace
}

func otelDiffQueries(targetTrace string) []string {
	return []string{
		/* O01 */ `stats count() as c`,
		/* O02 */ fmt.Sprintf(`where trace_id = '%s' | fields span_id, resource.service_name, duration_ns | sort span_id`, targetTrace),
		/* O03 */ fmt.Sprintf(`where trace_id = '%s' | stats count() as spans, sum(duration_ns) as total_ns`, targetTrace),
		/* O04 */ `where trace_id = 'ffffffffffffffffffffffffffffffff' | stats count() as c`,
		/* O05 */ `stats count() as c by resource.service_name | sort - c, resource.service_name`,
		/* O06 */ `where status_code = 'ERROR' | stats count() as c by resource.service_name | sort - c, resource.service_name`,
		/* O07 */ `where resource.env = 'prod' | stats count() as c, avg(duration_ns) as avg_ns, max(duration_ns) as max_ns by resource.service_name | sort resource.service_name`,
		/* O08 */ `where http_status >= 500 | stats count() as errors by resource.service_name, http_method | sort - errors, resource.service_name, http_method`,
		/* O09 */ `where http_method IN ('POST', 'PUT') | stats count() as c, min(duration_ns) as mn by http_method | sort http_method`,
		/* O10 */ `where isnull(parent_span_id) | stats count() as root_spans by resource.service_name | sort resource.service_name`,
		/* O11 */ `where isnotnull(parent_span_id) | stats count() as child_spans`,
		/* O12 */ `where duration_ns > 25000000 | stats count() as slow by resource.service_name | sort - slow, resource.service_name`,
		/* O13 */ `where body like '%checkout%' | stats count() as c`,
		/* O14 */ `where match(body, 'handled (POST|DELETE)') | stats count() as c by http_method | sort http_method`,
		/* O15 */ `where status_code != 'OK' | stats count() as c by status_code | sort status_code`,
		/* O16 */ `where resource.service_name >= 'c' AND resource.service_name < 'p' | stats count() as c by resource.service_name | sort resource.service_name`,
		/* O17 */ `where attributes.region = 'eu-north-1' | stats count() as c by resource.service_name | sort resource.service_name`,
		/* O18 */ `where attributes.tier = 't1' AND status_code = 'ERROR' | stats count() as c`,
		/* O19 */ `stats count() as c by attributes.region | sort attributes.region`,
		/* O20 */ `stats dc(trace_id) as traces by resource.env | sort resource.env`,
		/* O21 */ `where http_status = 200 | fields span_id, http_method, duration_ns | sort - duration_ns, span_id | head 10`,
		/* O22 */ `eval dur_ms = duration_ns / 1000000 | stats avg(dur_ms) as avg_ms by resource.service_name | sort resource.service_name`,
		/* O23 */ `where resource.env = 'prod' AND http_status >= 400 | stats count() as c, sum(duration_ns) as s by attributes.region | sort attributes.region`,
		/* O24 */ `where timestamp >= '2026-12-01T10:00:00.100Z' AND timestamp < '2026-12-01T10:00:00.400Z' | stats count() as c`,
		/* O25 */ `where status_code = 'ERROR' | fields span_id, tags | sort span_id | head 10`,
	}
}

// runDifferentialSuite ingests rawParquet into an ingested .part database.DB AND
// executes every query against both ingested .part and external Parquet (local mmap
// + remote MemStore), asserting bit-for-bit equality within float tolerance.
func runDifferentialSuite(t *testing.T, name string, rawParquet []byte, queries []string) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	pqPath := filepath.Join(dir, name+".parquet")
	if err := os.WriteFile(pqPath, rawParquet, 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Ingest into real .part database.DB.
	db, err := database.Open(database.Config{Dir: filepath.Join(dir, "db")})
	if err != nil {
		t.Fatalf("database.Open: %v", err)
	}
	defer db.Close()
	f, err := os.Open(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.LoadParquet(ctx, database.DefaultSource, f, int64(len(rawParquet)), database.ParquetOptions{}); err != nil {
		_ = f.Close()
		t.Fatalf("LoadParquet: %v", err)
	}
	_ = f.Close()
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	// 2. Put into remote MemStore for S3-path verification as well.
	ms := objstore.NewMemStore()
	meta, err := ms.Put(ctx, name+".parquet", bytes.NewReader(rawParquet), objstore.PutOptions{ContentLength: int64(len(rawParquet))})
	if err != nil {
		t.Fatal(err)
	}
	mcLocal := parquetscan.NewMetadataCache(16 << 20)
	mcRemote := parquetscan.NewMetadataCache(16 << 20)

	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)

	for qi, ppl := range queries {
		t.Run(fmt.Sprintf("%s_Q%02d", name, qi+1), func(t *testing.T) {
			c, err := query.CompileWith(ppl, query.Options{DefaultSource: database.DefaultSource})
			if err != nil {
				t.Fatalf("compile %q: %v", ppl, err)
			}

			// Baseline: ingested .part DB.
			wantRes, err := db.Query(ctx, c, database.QueryOptions{Now: now})
			if err != nil {
				t.Fatalf("ingested .part query %q failed: %v", ppl, err)
			}
			wantMaps, err := wantRes.MapsContext(ctx)
			if err != nil {
				t.Fatal(err)
			}

			// Candidate A: External Local mmap Parquet.
			localTables := singleExtTables{
				open: func(ctx context.Context, scan *ir.Scan, n time.Time) (exec.ExternalSource, error) {
					return parquetscan.OpenLocal(ctx, []string{pqPath}, parquetscan.SourceOptions{
						MetaCache: mcLocal,
						Filter:    scanToRowFilter(ctx, scan, n),
					})
				},
			}
			gotLocal, err := columnar.Run(ctx, c.Plan, localTables, columnar.Options{DefaultSource: database.DefaultSource, Now: now, Workers: 2})
			if err != nil {
				t.Fatalf("external local query %q failed: %v", ppl, err)
			}
			localMaps, err := gotLocal.MapsContext(ctx)
			if err != nil {
				t.Fatal(err)
			}
			assertMapsEqual(t, ppl+" [local]", wantMaps, localMaps)

			// Candidate B: External Remote MemStore Parquet.
			remoteTables := singleExtTables{
				open: func(ctx context.Context, scan *ir.Scan, n time.Time) (exec.ExternalSource, error) {
					return parquetscan.OpenStore(ctx, ms, "diff", []objstore.ObjectMeta{meta}, parquetscan.SourceOptions{
						MetaCache: mcRemote,
						Filter:    scanToRowFilter(ctx, scan, n),
					})
				},
			}
			gotRemote, err := columnar.Run(ctx, c.Plan, remoteTables, columnar.Options{DefaultSource: database.DefaultSource, Now: now, Workers: 2})
			if err != nil {
				t.Fatalf("external remote query %q failed: %v", ppl, err)
			}
			remoteMaps, err := gotRemote.MapsContext(ctx)
			if err != nil {
				t.Fatal(err)
			}
			assertMapsEqual(t, ppl+" [remote]", wantMaps, remoteMaps)
		})
	}
}

func scanToRowFilter(ctx context.Context, scan *ir.Scan, now time.Time) lake.RowFilter {
	var f lake.RowFilter
	f.Prune = scan.Prune
	f.Columns = scan.Columns
	f.Limit = scan.Limit
	f.Now = now
	f.Budget = mem.BudgetFrom(ctx)
	if scan.Time != nil && !scan.Time.IsZero() {
		e, l := scan.Time.Resolve(now)
		if !e.IsZero() {
			f.MinTime = e.UnixNano()
			f.HasMinTime = true
		}
		if !l.IsZero() {
			f.MaxTime = l.UnixNano() - 1
			f.HasMaxTime = true
		}
	}

	return f
}

func assertMapsEqual(t *testing.T, label string, want, got []map[string]event.Value) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("%s: row count mismatch: got %d want %d", label, len(got), len(want))
	}
	for i := range want {
		wm, gm := want[i], got[i]
		if len(wm) != len(gm) {
			t.Fatalf("%s row %d: col count mismatch: got %v want %v", label, i, sortedKeys(gm), sortedKeys(wm))
		}
		for k, wv := range wm {
			gv, ok := gm[k]
			if !ok {
				t.Fatalf("%s row %d: missing col %q", label, i, k)
			}
			if !eventValuesEqual(wv, gv) {
				t.Fatalf("%s row %d col %q: got %#v want %#v", label, i, k, gv.Interface(), wv.Interface())
			}
		}
	}
}

func sortedKeys(m map[string]event.Value) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)

	return ks
}

func eventValuesEqual(a, b event.Value) bool {
	ai, bi := a.Interface(), b.Interface()
	if ai == nil && bi == nil {
		return true
	}
	if ai == nil || bi == nil {
		return false
	}
	switch av := ai.(type) {
	case float64:
		bv, ok := bi.(float64)
		if !ok {
			if bi64, ok2 := bi.(int64); ok2 {
				bv = float64(bi64)
			} else {
				return false
			}
		}
		if math.IsNaN(av) && math.IsNaN(bv) {
			return true
		}
		diff := math.Abs(av - bv)

		return diff <= 1e-9 || diff <= 1e-9*max(math.Abs(av), math.Abs(bv))
	case int64:
		if bv, ok := bi.(int64); ok {
			return av == bv
		}
		if bf, ok := bi.(float64); ok {
			return math.Abs(float64(av)-bf) <= 1e-9
		}

		return false
	default:
		return fmt.Sprintf("%v", ai) == fmt.Sprintf("%v", bi)
	}
}

func TestDifferentialClickBench43(t *testing.T) {
	if len(clickBenchDiffQueries) != 43 {
		t.Fatalf("expected 43 ClickBench queries, got %d", len(clickBenchDiffQueries))
	}
	raw := generateClickBenchParquet(t)
	runDifferentialSuite(t, "clickbench", raw, clickBenchDiffQueries)
}

func TestDifferentialJSONBench20(t *testing.T) {
	if len(jsonBenchDiffQueries) != 20 {
		t.Fatalf("expected 20 JSONBench queries, got %d", len(jsonBenchDiffQueries))
	}
	raw := generateJSONBenchParquet(t)
	runDifferentialSuite(t, "jsonbench", raw, jsonBenchDiffQueries)
}

func TestDifferentialOTel25(t *testing.T) {
	raw, targetTrace := generateOTelParquet(t)
	queries := otelDiffQueries(targetTrace)
	if len(queries) != 25 {
		t.Fatalf("expected 25 OTel queries, got %d", len(queries))
	}
	runDifferentialSuite(t, "otel", raw, queries)
}
