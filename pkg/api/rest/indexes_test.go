package rest

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/internal/benchdata"
	"github.com/lynxbase/lynxdb/pkg/config"
)

// call sends a request with a JSON body, when there is one, and returns the
// status and the decoded reply.
func call(t *testing.T, method, url, body string) (int, map[string]interface{}) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var reply map[string]interface{}
	if err := json.Unmarshal(raw, &reply); err != nil {
		t.Fatalf("%s %s: %v: %s", method, url, err, raw)
	}

	return resp.StatusCode, reply
}

// settingsOf returns the settings in an index entry.
func settingsOf(entry interface{}) map[string]interface{} {
	e, _ := entry.(map[string]interface{})

	return map[string]interface{}{
		"sort_key": e["sort_key"], "time_fields": e["time_fields"], "partition": e["partition"], "part_dictionary": e["part_dictionary"],
	}
}

// settings returns the settings of an index without part dictionaries as
// an index entry shows them.
func settings(sortKey, timeFields []interface{}, partition string) map[string]interface{} {
	return map[string]interface{}{"sort_key": sortKey, "time_fields": timeFields, "partition": partition, "part_dictionary": false}
}

func storageConfig(sortKey []string, partition time.Duration) Config {
	var cfg Config
	cfg.Storage.SortKey, cfg.Storage.TimeFields, cfg.Storage.Partition = sortKey, []string{"ts"}, config.Duration(partition)

	return cfg
}

func TestIndexSettingsAreCreatedRepeatedRefusedAndKept(t *testing.T) {
	t.Parallel()
	cfg := storageConfig([]string{"host"}, time.Hour)
	cfg.DataDir = t.TempDir()
	srv, stop := startTestServerWithConfig(t, cfg)
	base := "http://" + srv.Addr() + "/api/v1/indexes/"
	bench := settings([]interface{}{"kind", "did"}, []interface{}{"ts"}, "1d")

	code, reply := call(t, http.MethodPut, base+"bench", `{"sort_key":["kind","did"],"partition":"24h"}`)
	if code != http.StatusCreated || !reflect.DeepEqual(settingsOf(reply["data"]), bench) {
		t.Fatalf("create: %d %v", code, reply)
	}
	for _, again := range []string{`{"sort_key":["kind","did"],"partition":"1d"}`, `{}`, ``, `{"time_fields":["ts"]}`, `{"part_dictionary":false}`} {
		if code, reply := call(t, http.MethodPut, base+"bench", again); code != http.StatusOK || !reflect.DeepEqual(settingsOf(reply["data"]), bench) {
			t.Fatalf("create %s again: %d %v", again, code, reply)
		}
	}
	for _, other := range []string{`{"sort_key":["host"]}`, `{"sort_key":[]}`, `{"partition":"2h"}`, `{"time_fields":["time"]}`, `{"part_dictionary":true}`} {
		code, reply := call(t, http.MethodPut, base+"bench", other)
		if e, _ := reply["error"].(map[string]interface{}); code != http.StatusConflict || e["code"] != "CONFLICT" {
			t.Fatalf("create %s over other settings: %d %v", other, code, reply)
		}
	}
	for name, bad := range map[string]string{
		"bench2": `{"sort_key":["a..b"]}`,
		"bench3": `{"partition":"10s"}`,
		"bench4": `{"partition":"soon"}`,
		"bench5": `{"time_fields":["t","t"]}`,
		"bench7": `{"part_dictionary":"yes"}`,
		".dot":   `{}`,
	} {
		if code, reply := call(t, http.MethodPut, base+name, bad); code != http.StatusBadRequest {
			t.Fatalf("create %s with %s: %d %v", name, bad, code, reply)
		}
	}
	if code, reply := call(t, http.MethodPut, base+"bench6", `{"sortkey":["a"]}`); code != http.StatusBadRequest {
		t.Fatalf("a field that is not a setting: %d %v", code, reply)
	}
	if code, reply := call(t, http.MethodGet, base+"bench2", ""); code != http.StatusNotFound {
		t.Fatalf("an index a refused create named: %d %v", code, reply)
	}

	ingestNDJSON(t, srv.Addr(), "web", `{"ts":1700000000,"host":"a"}`)
	web := settings([]interface{}{"host"}, []interface{}{"ts"}, "1h0m0s")
	if code, reply := call(t, http.MethodGet, base+"web", ""); code != http.StatusOK || !reflect.DeepEqual(settingsOf(reply["data"]), web) {
		t.Fatalf("an index made by ingest: %d %v", code, reply)
	}
	_, list := call(t, http.MethodGet, "http://"+srv.Addr()+"/api/v1/indexes", "")
	_, stats := call(t, http.MethodGet, "http://"+srv.Addr()+"/api/v1/stats", "")
	for what, reply := range map[string]map[string]interface{}{"indexes": list, "stats": stats} {
		indexes := reply["data"].(map[string]interface{})["indexes"].([]interface{})
		if len(indexes) != 2 || !reflect.DeepEqual(settingsOf(indexes[0]), bench) || !reflect.DeepEqual(settingsOf(indexes[1]), web) {
			t.Fatalf("the indexes of %s: %v", what, indexes)
		}
	}
	stop()

	// A server with other storage settings reads the indexes as they were
	// made and gives its own only to new ones.
	cfg2 := storageConfig(nil, 2*time.Hour)
	cfg2.DataDir = cfg.DataDir
	srv, stop = startTestServerWithConfig(t, cfg2)
	defer stop()
	base = "http://" + srv.Addr() + "/api/v1/indexes/"
	for name, want := range map[string]map[string]interface{}{"bench": bench, "web": web} {
		if code, reply := call(t, http.MethodGet, base+name, ""); code != http.StatusOK || !reflect.DeepEqual(settingsOf(reply["data"]), want) {
			t.Fatalf("%s after a restart: %d %v", name, code, reply)
		}
	}
	if code, reply := call(t, http.MethodGet, base+"web", ""); reply["data"].(map[string]interface{})["events"] != float64(1) {
		t.Fatalf("web after a restart: %d %v", code, reply)
	}
	if code, reply := call(t, http.MethodPut, base+"fresh", `{}`); code != http.StatusCreated ||
		!reflect.DeepEqual(settingsOf(reply["data"]), settings([]interface{}{}, []interface{}{"ts"}, "2h0m0s")) {
		t.Fatalf("an index created under the new settings: %d %v", code, reply)
	}
}

func TestPartDictionaryIsSetWithAnIndexShownAndKept(t *testing.T) {
	t.Parallel()
	cfg := storageConfig(nil, time.Hour)
	cfg.DataDir = t.TempDir()
	srv, stop := startTestServerWithConfig(t, cfg)
	base := "http://" + srv.Addr() + "/api/v1/indexes/"
	shown := func(reply map[string]interface{}) interface{} {
		entry, _ := reply["data"].(map[string]interface{})

		return entry["part_dictionary"]
	}

	if code, reply := call(t, http.MethodPut, base+"coded", `{"part_dictionary":true}`); code != http.StatusCreated || shown(reply) != true {
		t.Fatalf("create with part dictionaries: %d %v", code, reply)
	}
	if code, reply := call(t, http.MethodPut, base+"plain", `{}`); code != http.StatusCreated || shown(reply) != false {
		t.Fatalf("create without the setting: %d %v", code, reply)
	}
	for name, has := range map[string]bool{"coded": true, "plain": false} {
		again, other := `{"part_dictionary":true}`, `{"part_dictionary":false}`
		if !has {
			again, other = other, again
		}
		if code, reply := call(t, http.MethodPut, base+name, again); code != http.StatusOK || shown(reply) != has {
			t.Fatalf("create %s again with %s: %d %v", name, again, code, reply)
		}
		code, reply := call(t, http.MethodPut, base+name, other)
		if e, _ := reply["error"].(map[string]interface{}); code != http.StatusConflict || e["code"] != "CONFLICT" ||
			!strings.Contains(e["message"].(string), "part_dictionary") {
			t.Fatalf("create %s over its setting with %s: %d %v", name, other, code, reply)
		}
		if code, reply := call(t, http.MethodGet, base+name, ""); code != http.StatusOK || shown(reply) != has {
			t.Fatalf("%s: %d %v", name, code, reply)
		}
	}
	ingestNDJSON(t, srv.Addr(), "web", `{"ts":1700000000,"host":"a"}`)
	if code, reply := call(t, http.MethodGet, base+"web", ""); code != http.StatusOK || shown(reply) != false {
		t.Fatalf("an index made by ingest: %d %v", code, reply)
	}
	stop()

	// A server whose storage settings give new indexes part dictionaries
	// leaves those that exist as they were made.
	cfg.Storage.PartDictionary = true
	srv, stop = startTestServerWithConfig(t, cfg)
	defer stop()
	base = "http://" + srv.Addr() + "/api/v1/indexes/"
	ingestNDJSON(t, srv.Addr(), "late", `{"ts":1700000000,"host":"a"}`)
	if code, reply := call(t, http.MethodPut, base+"fresh", `{}`); code != http.StatusCreated || shown(reply) != true {
		t.Fatalf("an index created under the new settings: %d %v", code, reply)
	}
	if code, reply := call(t, http.MethodPut, base+"spared", `{"part_dictionary":false}`); code != http.StatusCreated || shown(reply) != false {
		t.Fatalf("an index created without part dictionaries under the new settings: %d %v", code, reply)
	}
	_, list := call(t, http.MethodGet, "http://"+srv.Addr()+"/api/v1/indexes", "")
	got := map[string]interface{}{}
	for _, entry := range list["data"].(map[string]interface{})["indexes"].([]interface{}) {
		e := entry.(map[string]interface{})
		got[e["name"].(string)] = e["part_dictionary"]
	}
	want := map[string]interface{}{"coded": true, "plain": false, "web": false, "late": true, "fresh": true, "spared": false}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the part dictionaries of the indexes: %v, want %v", got, want)
	}
}

func TestWordIndexIsSetWithAnIndexShownAndKept(t *testing.T) {
	t.Parallel()
	cfg := storageConfig(nil, time.Hour)
	cfg.DataDir = t.TempDir()
	srv, stop := startTestServerWithConfig(t, cfg)
	base := "http://" + srv.Addr() + "/api/v1/indexes/"
	shown := func(reply map[string]interface{}) interface{} {
		entry, _ := reply["data"].(map[string]interface{})

		return entry["word_index"]
	}

	if code, reply := call(t, http.MethodPut, base+"plain", `{"word_index":false}`); code != http.StatusCreated || shown(reply) != false {
		t.Fatalf("create without lists of words: %d %v", code, reply)
	}
	if code, reply := call(t, http.MethodPut, base+"listed", `{}`); code != http.StatusCreated || shown(reply) != true {
		t.Fatalf("create without the setting: %d %v", code, reply)
	}
	for name, has := range map[string]bool{"listed": true, "plain": false} {
		again, other := `{"word_index":true}`, `{"word_index":false}`
		if !has {
			again, other = other, again
		}
		if code, reply := call(t, http.MethodPut, base+name, again); code != http.StatusOK || shown(reply) != has {
			t.Fatalf("create %s again with %s: %d %v", name, again, code, reply)
		}
		code, reply := call(t, http.MethodPut, base+name, other)
		if e, _ := reply["error"].(map[string]interface{}); code != http.StatusConflict || e["code"] != "CONFLICT" ||
			!strings.Contains(e["message"].(string), "word_index") {
			t.Fatalf("create %s over its setting with %s: %d %v", name, other, code, reply)
		}
		if code, reply := call(t, http.MethodGet, base+name, ""); code != http.StatusOK || shown(reply) != has {
			t.Fatalf("%s: %d %v", name, code, reply)
		}
	}
	if code, reply := call(t, http.MethodPut, base+"bad", `{"word_index":"no"}`); code != http.StatusBadRequest {
		t.Fatalf("a word_index that is not a boolean: %d %v", code, reply)
	}
	ingestNDJSON(t, srv.Addr(), "web", `{"ts":1700000000,"host":"a"}`)
	if code, reply := call(t, http.MethodGet, base+"web", ""); code != http.StatusOK || shown(reply) != true {
		t.Fatalf("an index made by ingest: %d %v", code, reply)
	}
	stop()

	// A server whose storage settings give new indexes no lists of words
	// leaves those that exist as they were made.
	off := false
	cfg.Storage.WordIndex = &off
	srv, stop = startTestServerWithConfig(t, cfg)
	defer stop()
	base = "http://" + srv.Addr() + "/api/v1/indexes/"
	ingestNDJSON(t, srv.Addr(), "late", `{"ts":1700000000,"host":"a"}`)
	if code, reply := call(t, http.MethodPut, base+"fresh", `{}`); code != http.StatusCreated || shown(reply) != false {
		t.Fatalf("an index created under the new settings: %d %v", code, reply)
	}
	if code, reply := call(t, http.MethodPut, base+"kept", `{"word_index":true}`); code != http.StatusCreated || shown(reply) != true {
		t.Fatalf("an index created with lists under the new settings: %d %v", code, reply)
	}
	_, list := call(t, http.MethodGet, "http://"+srv.Addr()+"/api/v1/indexes", "")
	got := map[string]interface{}{}
	for _, entry := range list["data"].(map[string]interface{})["indexes"].([]interface{}) {
		e := entry.(map[string]interface{})
		got[e["name"].(string)] = e["word_index"]
	}
	want := map[string]interface{}{"listed": true, "plain": false, "web": true, "late": false, "fresh": false, "kept": true}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the word index settings of the indexes: %v, want %v", got, want)
	}
}

func TestNgramFilterSettingAndNgramBytesAreReported(t *testing.T) {
	t.Parallel()
	cfg := storageConfig(nil, time.Hour)
	cfg.DataDir = t.TempDir()
	srv, stop := startTestServerWithConfig(t, cfg)
	base := "http://" + srv.Addr() + "/api/v1/indexes/"
	shown := func(reply map[string]interface{}) interface{} {
		entry, _ := reply["data"].(map[string]interface{})

		return entry["ngram_filter"]
	}

	if code, reply := call(t, http.MethodPut, base+"plain", `{"ngram_filter":false}`); code != http.StatusCreated || shown(reply) != false {
		t.Fatalf("create without n-gram filters: %d %v", code, reply)
	}
	if code, reply := call(t, http.MethodPut, base+"withng", `{}`); code != http.StatusCreated || shown(reply) != true {
		t.Fatalf("create with default n-gram filters: %d %v", code, reply)
	}
	if code, reply := call(t, http.MethodPut, base+"plain", `{"ngram_filter":true}`); code != http.StatusConflict {
		t.Fatalf("conflict on ngram_filter: %d %v", code, reply)
	}
	if code, reply := call(t, http.MethodPut, base+"bad", `{"ngram_filter":"no"}`); code != http.StatusBadRequest {
		t.Fatalf("non-boolean ngram_filter: %d %v", code, reply)
	}

	ingestNDJSON(t, srv.Addr(), "plain", `{"ts":1700000000,"msg":"database deadlock detected"}`)
	ingestNDJSON(t, srv.Addr(), "withng", `{"ts":1700000000,"msg":"database deadlock detected"}`)
	if err := srv.DB().Sync(); err != nil {
		t.Fatal(err)
	}

	_, plainGet := call(t, http.MethodGet, base+"plain", "")
	plainData := plainGet["data"].(map[string]interface{})
	if plainData["ngram_bytes"] != float64(0) {
		t.Fatalf("plain ngram_bytes = %v, want 0", plainData["ngram_bytes"])
	}

	_, withGet := call(t, http.MethodGet, base+"withng", "")
	withData := withGet["data"].(map[string]interface{})
	ngBytes, _ := withData["ngram_bytes"].(float64)
	fBytes, _ := withData["filter_bytes"].(float64)
	if ngBytes <= 0 || ngBytes >= fBytes {
		t.Fatalf("withng ngram_bytes = %v, filter_bytes = %v; want 0 < ngram_bytes < filter_bytes", ngBytes, fBytes)
	}
	stop()

	// Changing server default to false preserves existing index settings and
	// creates new indexes with ngram_filter: false.
	off := false
	cfg.Storage.NgramFilter = &off
	srv, stop = startTestServerWithConfig(t, cfg)
	defer stop()
	base = "http://" + srv.Addr() + "/api/v1/indexes/"
	ingestNDJSON(t, srv.Addr(), "late", `{"ts":1700000000,"msg":"late event"}`)
	if code, reply := call(t, http.MethodPut, base+"kept", `{"ngram_filter":true}`); code != http.StatusCreated || shown(reply) != true {
		t.Fatalf("create with ngram_filter under false default: %d %v", code, reply)
	}
	_, list := call(t, http.MethodGet, "http://"+srv.Addr()+"/api/v1/indexes", "")
	got := map[string]interface{}{}
	for _, entry := range list["data"].(map[string]interface{})["indexes"].([]interface{}) {
		e := entry.(map[string]interface{})
		got[e["name"].(string)] = e["ngram_filter"]
	}
	wantNg := map[string]interface{}{"plain": false, "withng": true, "late": false, "kept": true}
	if !reflect.DeepEqual(got, wantNg) {
		t.Fatalf("ngram_filter across indexes: %v, want %v", got, wantNg)
	}
}

// untimed leaves the flushes of a test server to its syncs: the flush timer
// would cut the events of a slow ingest into runs that depend on timing.
var untimed = Config{Storage: config.StorageConfig{FlushInterval: config.Duration(time.Hour)}}

// writtenAt returns the parts and rows that the index wrote at tier since
// it opened.
func writtenAt(t *testing.T, root, index string, tier int) (parts, rows float64) {
	t.Helper()
	_, reply := call(t, http.MethodGet, root+"indexes", "")
	data, _ := reply["data"].(map[string]interface{})
	indexes, _ := data["indexes"].([]interface{})
	for _, ix := range indexes {
		ix, _ := ix.(map[string]interface{})
		if ix["name"] != index {
			continue
		}
		writes, _ := ix["writes_by_tier"].([]interface{})
		for _, w := range writes {
			w, _ := w.(map[string]interface{})
			if w["tier"] == float64(tier) {
				p, _ := w["parts"].(float64)
				r, _ := w["rows"].(float64)
				parts, rows = parts+p, rows+r
			}
		}
	}

	return parts, rows
}

func TestAnIndexWithPartDictionariesStoresAndAnswersByCodes(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServerWithConfig(t, untimed)
	defer stop()
	root := "http://" + srv.Addr() + "/api/v1/"
	// The accounts of the events repeat across the blocks of a part, with enough
	// distinct accounts (4 * card > blockRows) that full blocks group by code.
	events := string(benchdata.New(1, 5000).Append(nil, 50000))
	for index, body := range map[string]string{
		"coded": `{"time_fields":["time_us"],"part_dictionary":true}`,
		"plain": `{"time_fields":["time_us"]}`,
	} {
		if code, reply := call(t, http.MethodPut, root+"indexes/"+index, body); code != http.StatusCreated {
			t.Fatalf("create %s: %d %v", index, code, reply)
		}
		ingestNDJSON(t, srv.Addr(), index, events)
		if code, reply := call(t, http.MethodPost, root+"indexes/"+index+"/compact", ""); code != http.StatusOK {
			t.Fatalf("compact %s: %d %v", index, code, reply)
		}
		if parts, rows := writtenAt(t, root, index, 0); parts != 1 || rows != 50000 {
			t.Fatalf("%s flushed %v parts of %v rows, want the events in one", index, parts, rows)
		}
	}
	dictionaries := func(index string) (bytes int64) {
		for _, c := range getColumns(t, root+"indexes/"+index+"/columns").Columns {
			bytes += c.DictionaryBytes
		}

		return bytes
	}
	if coded, plain := dictionaries("coded"), dictionaries("plain"); coded == 0 || plain != 0 {
		t.Fatalf("the part dictionaries of coded take %d bytes and those of plain %d", coded, plain)
	}
	// state tells, when a query reads no codes, what the indexes held.
	state := func() string {
		var b strings.Builder
		for _, index := range []string{"coded", "plain"} {
			for _, c := range getColumns(t, root+"indexes/"+index+"/columns").Columns {
				if c.Path == "did" {
					fmt.Fprintf(&b, "%s did %s: dictionary %d bytes, %d blocks; ", index, c.Kind, c.DictionaryBytes, c.Blocks)
				}
			}
		}
		_, reply := call(t, http.MethodGet, root+"indexes", "")
		if data, ok := reply["data"].(map[string]interface{}); ok {
			for _, ix := range data["indexes"].([]interface{}) {
				ix := ix.(map[string]interface{})
				fmt.Fprintf(&b, "%v: parts %v, merges %v, runs to merge %v, writes %v; ", ix["name"], ix["parts"],
					ix["merges_running"], ix["runs_to_merge"], ix["writes_by_tier"])
			}
		}

		return b.String()
	}
	for _, q := range []string{
		`stats count() as n by did | sort - n, did | head 5`,
		`stats distinct_count(did) as accounts`,
		`where like(did, 'did:plc:a%') | stats count() as n`,
	} {
		var rows [2]interface{}
		var byCode [2]float64
		var stated [2]bool
		for i, index := range []string{"coded", "plain"} {
			raw, _ := json.Marshal(map[string]string{"q": "source=" + index + " | " + q})
			code, reply := call(t, http.MethodPost, root+"query", string(raw))
			if code != http.StatusOK {
				t.Fatalf("%s over %s: %d %v", q, index, code, reply)
			}
			rows[i] = reply["data"].(map[string]interface{})["rows"]
			stats, ok := reply["meta"].(map[string]interface{})["stats"].(map[string]interface{})
			stated[i] = ok
			aggregated, _ := stats["aggregated_by_code"].(float64)
			filtered, _ := stats["columns_filtered_by_code"].(float64)
			byCode[i] = aggregated + filtered
		}
		if rows[0] == nil || !reflect.DeepEqual(rows[0], rows[1]) {
			t.Errorf("%s\n coded %v\n plain %v", q, rows[0], rows[1])
		}
		if byCode[0] == 0 || byCode[1] != 0 {
			t.Errorf("%s: %v blocks and columns read by code in coded, %v in plain; stats in the replies %v; %s",
				q, byCode[0], byCode[1], stated, state())
		}
	}
}

// A first flush too small for a part dictionary leaves none to the flushes
// after it that are large enough, and the merge of them all has one.
func TestAPartDictionaryAfterASmallFirstFlush(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServerWithConfig(t, untimed)
	defer stop()
	root := "http://" + srv.Addr() + "/api/v1/"
	if code, reply := call(t, http.MethodPut, root+"indexes/coded", `{"time_fields":["time_us"],"part_dictionary":true}`); code != http.StatusCreated {
		t.Fatalf("create: %d %v", code, reply)
	}
	events := strings.SplitAfter(string(benchdata.New(1, 2000).Append(nil, 50000)), "\n")
	for _, cut := range [][2]int{{0, 8000}, {8000, 50000}} {
		ingestNDJSON(t, srv.Addr(), "coded", strings.Join(events[cut[0]:cut[1]], ""))
		if err := srv.db.SyncIndex("coded"); err != nil {
			t.Fatal(err)
		}
	}
	if parts, rows := writtenAt(t, root, "coded", 0); parts != 2 || rows != 50000 {
		t.Fatalf("flushed %v parts of %v rows, want two of 8,000 and 42,000", parts, rows)
	}
	if code, reply := call(t, http.MethodPost, root+"indexes/coded/compact", ""); code != http.StatusOK {
		t.Fatalf("compact: %d %v", code, reply)
	}
	var did int64
	for _, c := range getColumns(t, root+"indexes/coded/columns").Columns {
		if c.Path == "did" {
			did += c.DictionaryBytes
		}
	}
	if did == 0 {
		t.Fatal("the accounts have no part dictionary")
	}
	raw, _ := json.Marshal(map[string]string{"q": "source=coded | stats distinct_count(did) as accounts"})
	code, reply := call(t, http.MethodPost, root+"query", string(raw))
	if code != http.StatusOK {
		t.Fatalf("query: %d %v", code, reply)
	}
	stats, _ := reply["meta"].(map[string]interface{})["stats"].(map[string]interface{})
	if byCode, _ := stats["aggregated_by_code"].(float64); byCode == 0 {
		t.Fatalf("no block was counted by code: %v", stats)
	}
}

// Flushes of one block each never cross the flush writer's part-dictionary
// threshold and store 2,000 32-byte account identifiers under 4 bytes per
// value in block dictionaries; compacting them creates a part dictionary and
// serves distinct_count by code.
func TestAPartDictionaryFromOneBlockFlushes(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServerWithConfig(t, untimed)
	defer stop()
	root := "http://" + srv.Addr() + "/api/v1/"
	if code, reply := call(t, http.MethodPut, root+"indexes/coded", `{"time_fields":["time_us"],"part_dictionary":true}`); code != http.StatusCreated {
		t.Fatalf("create: %d %v", code, reply)
	}
	events := strings.SplitAfter(string(benchdata.New(1, 2000).Append(nil, 50000)), "\n")
	for _, cut := range [][2]int{{0, 12500}, {12500, 25000}, {25000, 37500}, {37500, 50000}} {
		ingestNDJSON(t, srv.Addr(), "coded", strings.Join(events[cut[0]:cut[1]], ""))
		if err := srv.db.SyncIndex("coded"); err != nil {
			t.Fatal(err)
		}
	}
	if parts, rows := writtenAt(t, root, "coded", 0); parts != 4 || rows != 50000 {
		t.Fatalf("flushed %v parts of %v rows, want four totaling 50,000", parts, rows)
	}
	for _, c := range getColumns(t, root+"indexes/coded/columns").Columns {
		if c.Path == "did" && c.DictionaryBytes != 0 {
			t.Fatalf("one-block flushes already have a did part dictionary (%d bytes)", c.DictionaryBytes)
		}
	}
	if code, reply := call(t, http.MethodPost, root+"indexes/coded/compact", ""); code != http.StatusOK {
		t.Fatalf("compact: %d %v", code, reply)
	}
	var did int64
	for _, c := range getColumns(t, root+"indexes/coded/columns").Columns {
		if c.Path == "did" {
			did += c.DictionaryBytes
		}
	}
	if did == 0 {
		t.Fatal("compacted one-block flushes have no part dictionary for did")
	}
	raw, _ := json.Marshal(map[string]string{"q": "source=coded | stats distinct_count(did) as accounts"})
	code, reply := call(t, http.MethodPost, root+"query", string(raw))
	if code != http.StatusOK {
		t.Fatalf("query: %d %v", code, reply)
	}
	stats, _ := reply["meta"].(map[string]interface{})["stats"].(map[string]interface{})
	if byCode, _ := stats["aggregated_by_code"].(float64); byCode == 0 {
		t.Fatalf("no block was counted by code: %v", stats)
	}
}

func TestIndexRetentionSize(t *testing.T) {
	t.Parallel()
	cfg := Config{DataDir: t.TempDir()}
	srv, stop := startTestServerWithConfig(t, cfg)
	base := "http://" + srv.Addr() + "/api/v1/indexes/"
	for _, body := range []string{`{"retention_size":-1}`, `{"retention_size":"bad"}`, `{"retention_size":"-1gb"}`} {
		if code, reply := call(t, http.MethodPut, base+"web", body); code != 400 {
			t.Fatalf("%s: %d %v", body, code, reply)
		}
	}
	if code, reply := call(t, http.MethodPut, base+"web", `{"retention_size":"1gb"}`); code != 201 {
		t.Fatalf("create: %d %v", code, reply)
	}
	stop()
	srv, stop = startTestServerWithConfig(t, cfg)
	defer stop()
	base = "http://" + srv.Addr() + "/api/v1/indexes/"
	for _, body := range []string{`{}`, `{"retention_size":1073741824}`} {
		if code, reply := call(t, http.MethodPut, base+"web", body); code != 200 || reply["data"].(map[string]any)["retention_size"] != "1gb" {
			t.Fatalf("reopened index: %d %v", code, reply)
		}
	}
	if code, reply := call(t, http.MethodPut, base+"web", `{"retention_size":0}`); code != 409 {
		t.Fatalf("conflict: %d %v", code, reply)
	}
}

func TestPatchIndexWordIndex(t *testing.T) {
	t.Parallel()
	cfg := untimed
	cfg.DataDir = t.TempDir()
	srv, stop := startTestServerWithConfig(t, cfg)
	root := "http://" + srv.Addr() + "/api/v1/"
	base := root + "indexes/"

	if code, reply := call(t, http.MethodPut, base+"logs", `{"word_index":false}`); code != http.StatusCreated {
		t.Fatalf("create: %d %v", code, reply)
	}
	for _, bad := range []string{`{}`, `{"word_index":null}`, `{"word_index":"yes"}`, `{"word_index":1}`} {
		if code, reply := call(t, http.MethodPatch, base+"logs", bad); code != http.StatusBadRequest {
			t.Fatalf("patch %s: got %d %v, want 400", bad, code, reply)
		}
	}
	if code, reply := call(t, http.MethodPatch, base+"missing", `{"word_index":true}`); code != http.StatusNotFound {
		t.Fatalf("patch missing: got %d %v, want 404", code, reply)
	}

	// Ingest a batch while word_index=false, then compact into a tier-1 part without word lists.
	makeBatch := func(start int) string {
		var sb strings.Builder
		terms := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"}
		for i := range 2500 {
			n := start + i
			fmt.Fprintf(&sb, `{"ts":%d,"msg":"request %s %s trace-%06x-%06x user-%d payload %08x"}`+"\n",
				1700000000+n, terms[n%len(terms)], terms[(n/7)%len(terms)], n*2654435761, n*40503, n%997, n*1597334677)
		}
		return sb.String()
	}
	ingestNDJSON(t, srv.Addr(), "logs", makeBatch(0))
	if err := srv.db.SyncIndex("logs"); err != nil {
		t.Fatal(err)
	}
	if code, reply := call(t, http.MethodPost, base+"logs/compact", ""); code != http.StatusOK {
		t.Fatalf("compact off: %d %v", code, reply)
	}

	// Enable word_index via PATCH, ingest another batch (mixed parts), and verify queries match.
	code, reply := call(t, http.MethodPatch, base+"logs", `{"word_index":true}`)
	if code != http.StatusOK || reply["data"].(map[string]any)["word_index"] != true {
		t.Fatalf("patch enable: %d %v", code, reply)
	}
	if code, reply := call(t, http.MethodPut, base+"logs", `{"word_index":true}`); code != http.StatusOK {
		t.Fatalf("put matching updated word_index: %d %v", code, reply)
	}
	if code, reply := call(t, http.MethodPut, base+"logs", `{"word_index":false}`); code != http.StatusConflict {
		t.Fatalf("put conflicting old word_index: %d %v", code, reply)
	}

	ingestNDJSON(t, srv.Addr(), "logs", makeBatch(10000))
	if err := srv.db.SyncIndex("logs"); err != nil {
		t.Fatal(err)
	}

	queryCount := func() float64 {
		t.Helper()
		raw, _ := json.Marshal(map[string]string{"q": `source=logs "alpha" | stats count() as n`})
		code, reply := call(t, http.MethodPost, root+"query", string(raw))
		if code != http.StatusOK {
			t.Fatalf("query: %d %v", code, reply)
		}
		rows := reply["data"].(map[string]any)["rows"].([]any)
		return rows[0].([]any)[0].(float64)
	}
	mixedCount := queryCount()
	if mixedCount == 0 {
		t.Fatal("expected non-zero matches across mixed parts")
	}

	// Explicit compact rebuilds parts with word lists, preserving exact results.
	if code, reply := call(t, http.MethodPost, base+"logs/compact", ""); code != http.StatusOK {
		t.Fatalf("compact on: %d %v", code, reply)
	}
	if got := queryCount(); got != mixedCount {
		t.Fatalf("count after compact: got %v, want %v", got, mixedCount)
	}

	// Restart persists word_index=true, and combined PATCH updates retention + word_index.
	stop()
	srv, stop = startTestServerWithConfig(t, cfg)
	defer stop()
	root = "http://" + srv.Addr() + "/api/v1/"
	base = root + "indexes/"
	if code, reply := call(t, http.MethodGet, base+"logs", ""); code != http.StatusOK || reply["data"].(map[string]any)["word_index"] != true {
		t.Fatalf("reopened word_index: %d %v", code, reply)
	}
	code, reply = call(t, http.MethodPatch, base+"logs", `{"retention":"24h","word_index":false}`)
	if code != http.StatusOK || reply["data"].(map[string]any)["word_index"] != false || reply["data"].(map[string]any)["retention"] != "1d" {
		t.Fatalf("combined patch: %d %v", code, reply)
	}
	if got := queryCount(); got != mixedCount {
		t.Fatalf("count after disable: got %v, want %v", got, mixedCount)
	}
}
