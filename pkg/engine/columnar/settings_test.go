package columnar

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/ppl"
)

// sortKeysOf returns the sort keys that the parts of an index were written
// with, once each.
func sortKeysOf(t *testing.T, db *DB, index string) [][]string {
	t.Helper()
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	snap, ok := db.Snapshot(index)
	if !ok {
		t.Fatalf("no index %s", index)
	}
	defer snap.Release()
	var keys [][]string
	for _, h := range snap.Parts() {
		if len(keys) == 0 || !reflect.DeepEqual(keys[len(keys)-1], h.SortKey()) {
			keys = append(keys, h.SortKey())
		}
	}

	return keys
}

func TestCreateGivesAnIndexSettingsOfItsOwnThatOutliveTheConfig(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db, err := Open(testConfig(dir))
	if err != nil {
		t.Fatal(err)
	}
	off, on := false, true
	want := Settings{SortKey: []string{"n"}, TimeFields: []string{"ts"}, Partition: 24 * time.Hour, PartDictionary: &off, WordIndex: &on, NgramFilter: &on}
	got, created, err := db.Create("bench", Settings{SortKey: []string{"n"}, Partition: 24 * time.Hour})
	if err != nil || !created || !reflect.DeepEqual(got, want) {
		t.Fatalf("create: %+v, created %v, %v", got, created, err)
	}
	for _, again := range []Settings{{SortKey: []string{"n"}, Partition: 24 * time.Hour}, {}, {TimeFields: []string{"ts"}}, {PartDictionary: &off}, {WordIndex: &on}, {NgramFilter: &on}} {
		if got, created, err := db.Create("bench", again); err != nil || created || !reflect.DeepEqual(got, want) {
			t.Fatalf("create %+v again: %+v, created %v, %v", again, got, created, err)
		}
	}
	for _, other := range []Settings{{SortKey: []string{"host"}}, {SortKey: []string{}}, {TimeFields: []string{"time"}}, {Partition: time.Hour}, {PartDictionary: &on}, {WordIndex: &off}, {NgramFilter: &off}} {
		if got, _, err := db.Create("bench", other); !errors.Is(err, ErrSettingsConflict) || !reflect.DeepEqual(got, want) {
			t.Fatalf("create %+v over other settings: %+v, %v", other, got, err)
		}
	}
	if _, err := appendTo(db, "bench", lines("bench", 0, 50)); err != nil {
		t.Fatal(err)
	}
	if _, err := appendTo(db, "web", lines("web", 0, 50)); err != nil {
		t.Fatal(err)
	}
	if keys := sortKeysOf(t, db, "bench"); !reflect.DeepEqual(keys, [][]string{{"n"}}) {
		t.Fatalf("bench is written with the sort keys %v", keys)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Another configuration leaves the indexes that exist as they are.
	cfg := testConfig(dir)
	cfg.Store.SortKey, cfg.Store.TimeField, cfg.Store.TimeFields, cfg.Store.Partition = []string{"level"}, "", []string{"time"}, 2*time.Hour
	cfg.Store.Part.Dictionary, cfg.Store.Part.NoWordIndex, cfg.Store.Part.NoNgramFilter = true, true, true
	if db, err = Open(cfg); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for index, want := range map[string]Settings{
		"bench": want,
		"web":   {SortKey: []string{"host"}, TimeFields: []string{"ts"}, Partition: time.Hour, PartDictionary: &off, WordIndex: &on, NgramFilter: &on},
	} {
		if st, ok := db.Index(index); !ok || !reflect.DeepEqual(st.Settings, want) {
			t.Fatalf("%s after reopening: %+v, %v", index, st.Settings, ok)
		}
	}
	if _, err := appendTo(db, "bench", lines("bench", 50, 50)); err != nil {
		t.Fatal(err)
	}
	if keys := sortKeysOf(t, db, "bench"); !reflect.DeepEqual(keys, [][]string{{"n"}}) {
		t.Fatalf("bench is written with the sort keys %v after reopening", keys)
	}
	if _, err := appendTo(db, "new", lines("new", 0, 10)); err != nil {
		t.Fatal(err)
	}
	if st, _ := db.Index("new"); !reflect.DeepEqual(st.Settings, Settings{SortKey: []string{"level"}, TimeFields: []string{"time"}, Partition: 2 * time.Hour, PartDictionary: &on,
		WordIndex: &off, NgramFilter: &off}) {
		t.Fatalf("an index made by ingest: %+v", st.Settings)
	}
}

func TestADirectoryWithoutSettingsIsNotAnIndex(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, err := colstore.OpenStore(filepath.Join(dir, "bare"), testConfig(dir).Store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(lines("bare", 0, 20)); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err := Open(testConfig(dir)); err == nil || !strings.Contains(err.Error(), settingsName) {
		if err == nil {
			db.Close()
		}
		t.Fatalf("a directory without settings opens as an index: %v", err)
	}
}

func TestAnIndexWhoseCreationDidNotFinishIsGone(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, ".web"+newSuffix), 0o755); err != nil {
		t.Fatal(err)
	}
	db, err := Open(testConfig(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := os.Stat(filepath.Join(dir, ".web"+newSuffix)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the directory of an unfinished creation is left: %v", err)
	}
	if _, created, err := db.Create("web", Settings{}); err != nil || !created {
		t.Fatalf("create after an unfinished creation: %v, created %v", err, created)
	}
}

func TestCreateRefusesSettingsAnIndexCannotTake(t *testing.T) {
	t.Parallel()
	db, err := Open(testConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, bad := range []Settings{
		{SortKey: []string{""}},
		{SortKey: []string{"a..b"}},
		{SortKey: []string{".a"}},
		{TimeFields: []string{"t", "t"}},
		{TimeFields: []string{"a\tb"}},
		{Partition: time.Second},
		{Partition: 400 * 24 * time.Hour},
		{Partition: -time.Hour},
	} {
		if _, _, err := db.Create("x", bad); !errors.Is(err, ErrSettings) {
			t.Fatalf("create with %+v: %v", bad, err)
		}
	}
	if _, _, err := db.Create("../x", Settings{}); !errors.Is(err, ErrIndexName) {
		t.Fatalf("create with a path for a name: %v", err)
	}
	if names := db.Names(); len(names) != 0 {
		t.Fatalf("refused creates left indexes %v", names)
	}
}

// accountLines returns n events from number from on, a millisecond apart,
// each of one of 1500 accounts whose identifiers repeat across the blocks of
// a part.
func accountLines(from, n int) []byte {
	const base32 = "abcdefghijklmnopqrstuvwxyz234567"
	var b strings.Builder
	for i := from; i < from+n; i++ {
		r := rand.New(rand.NewSource(int64(i * 7919 % 1500)))
		id := make([]byte, 24)
		for j := range id {
			id[j] = base32[r.Intn(32)]
		}
		at := testNow.Add(time.Duration(i) * time.Millisecond).UnixMicro()
		fmt.Fprintf(&b, `{"ts":%d,"host":"h%d","n":%d,"acct":"did:plc:%s"}`+"\n", at, i%3, i, id)
	}

	return []byte(b.String())
}

// partsOf returns the parts of an index and how many of them hold a
// dictionary.
func partsOf(t *testing.T, db *DB, index string) (parts, withDictionary int) {
	t.Helper()
	snap, ok := db.Snapshot(index)
	if !ok {
		t.Fatalf("no index %s", index)
	}
	defer snap.Release()
	for _, h := range snap.Parts() {
		parts++
		if h.Shares() {
			withDictionary++
		}
	}

	return parts, withDictionary
}

// blocksConfig is testConfig with parts of blocks small enough for the
// accounts of accountLines to repeat across the blocks of a part, which is
// where a part dictionary pays.
func blocksConfig(dir string) Config {
	cfg := testConfig(dir)
	cfg.Store.BlockRows = 1024

	return cfg
}

func TestPartDictionaryIsASettingOfAnIndex(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db, err := Open(blocksConfig(dir))
	if err != nil {
		t.Fatal(err)
	}
	off, on := false, true
	if got, created, err := db.Create("coded", Settings{PartDictionary: &on}); err != nil || !created || !got.partDictionary() {
		t.Fatalf("create with part dictionaries: %+v, created %v, %v", got, created, err)
	}
	if got, created, err := db.Create("plain", Settings{}); err != nil || !created || got.PartDictionary == nil || *got.PartDictionary {
		t.Fatalf("create without the setting: %+v, created %v, %v", got, created, err)
	}
	for index, same := range map[string]*bool{"coded": &on, "plain": &off} {
		if _, created, err := db.Create(index, Settings{PartDictionary: same}); err != nil || created {
			t.Fatalf("create %s again with its setting: created %v, %v", index, created, err)
		}
	}
	for index, other := range map[string]*bool{"coded": &off, "plain": &on} {
		if _, _, err := db.Create(index, Settings{PartDictionary: other}); !errors.Is(err, ErrSettingsConflict) {
			t.Fatalf("create %s with the other setting: %v", index, err)
		}
	}

	// The same events in both, in runs that a compaction merges.
	load := func(db *DB, from int) {
		t.Helper()
		for run := range 3 {
			for _, index := range []string{"coded", "plain"} {
				if _, err := appendTo(db, index, accountLines(from+run*8000, 8000)); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Sync(); err != nil {
				t.Fatal(err)
			}
		}
	}
	// check requires parts with dictionaries in coded alone, a part of few
	// rows has none, and the same answers of both, which coded gives from
	// the codes of its parts.
	check := func(db *DB, step string, events int) {
		t.Helper()
		if parts, with := partsOf(t, db, "coded"); with == 0 {
			t.Fatalf("%s: none of the %d parts of coded holds a dictionary", step, parts)
		}
		if parts, with := partsOf(t, db, "plain"); parts == 0 || with != 0 {
			t.Fatalf("%s: %d of the %d parts of plain hold a dictionary", step, with, parts)
		}
		for _, q := range []struct {
			text                 string
			aggregated, filtered bool
		}{
			{`stats count() as n by acct | sort - n, acct | head 5`, true, false},
			{`stats count() as n, distinct_count(acct) as accounts`, true, false},
			{`where like(acct, 'did:plc:a%') | stats count() as n by host | sort host`, false, true},
			{`where acct >= 'did:plc:x' | sort - n | head 3 | fields n, acct`, false, true},
		} {
			var answers [2]string
			for i, index := range []string{"coded", "plain"} {
				compiled, err := ppl.Compile("source=" + index + " | " + q.text)
				if err != nil {
					t.Fatalf("%s: %v", q.text, err)
				}
				res, err := db.Query(context.Background(), compiled.Plan, Options{Now: testNow.Add(time.Hour)})
				if err != nil || res.table == nil {
					t.Fatalf("%s: %s: %v", step, q.text, err)
				}
				answers[i] = render(res.Maps())
				st := res.table.Stats
				if byCode := index == "coded"; (st.AggregatedByCode > 0) != (byCode && q.aggregated) || (st.ColumnsFilteredByCode > 0) != (byCode && q.filtered) {
					t.Errorf("%s: %s over %s: %d blocks aggregated and %d columns filtered by code", step, q.text, index, st.AggregatedByCode, st.ColumnsFilteredByCode)
				}
			}
			if answers[0] != answers[1] || answers[0] == "" {
				t.Errorf("%s: %s\n coded %s\n plain %s", step, q.text, answers[0], answers[1])
			}
		}
		if got := ask(t, db, `source=coded | stats count() as n`); got != fmt.Sprintf("n=%d", events) {
			t.Fatalf("%s: coded holds %s", step, got)
		}
	}
	load(db, 0)
	check(db, "after the flushes", 24000)
	for _, index := range []string{"coded", "plain"} {
		if _, _, err := db.Compact(index); err != nil {
			t.Fatal(err)
		}
	}
	check(db, "after the compaction", 24000)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// A configuration that gives new indexes the other setting leaves both
	// as they are, and so do the merges under it.
	for _, dictionary := range []bool{true, false} {
		cfg := blocksConfig(dir)
		cfg.Store.Part.Dictionary = dictionary
		if db, err = Open(cfg); err != nil {
			t.Fatal(err)
		}
		for index, want := range map[string]bool{"coded": true, "plain": false} {
			if st, ok := db.Index(index); !ok || st.Settings.partDictionary() != want {
				t.Fatalf("%s reopened under part dictionaries %v: %+v, %v", index, dictionary, st.Settings, ok)
			}
		}
		events := 48000
		if !dictionary {
			events = 72000
		}
		load(db, events-24000)
		for _, index := range []string{"coded", "plain"} {
			if _, _, err := db.Compact(index); err != nil {
				t.Fatal(err)
			}
		}
		check(db, fmt.Sprintf("reopened under part dictionaries %v", dictionary), events)
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSettingsFileWithoutPartDictionaryIsAnIndexWithoutThem(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "old"), 0o755); err != nil {
		t.Fatal(err)
	}
	file := `{"sort_key": [], "time_fields": ["ts"], "partition": "1h0m0s"}`
	if err := os.WriteFile(filepath.Join(dir, "old", settingsName), []byte(file), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := blocksConfig(dir)
	cfg.Store.Part.Dictionary = true
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	off, on := false, true
	want := Settings{SortKey: []string{}, TimeFields: []string{"ts"}, Partition: time.Hour, PartDictionary: &off, WordIndex: &on, NgramFilter: &on}
	if st, ok := db.Index("old"); !ok || !reflect.DeepEqual(st.Settings, want) {
		t.Fatalf("the index of a settings file without part_dictionary: %+v, %v", st.Settings, ok)
	}
	// The same events give the parts of an index made under this
	// configuration dictionaries.
	for _, index := range []string{"old", "new"} {
		if _, err := appendTo(db, index, accountLines(0, 12000)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	if parts, with := partsOf(t, db, "old"); parts == 0 || with != 0 {
		t.Fatalf("%d of the %d parts of the index hold a dictionary", with, parts)
	}
	if parts, with := partsOf(t, db, "new"); with == 0 {
		t.Fatalf("none of the %d parts of an index made by ingest holds a dictionary", parts)
	}
}

// wordLines returns n lines of events whose messages repeat a few words, as
// many as blocks keep lists of.
func wordLines(from, n int) []byte {
	words := strings.Fields("error failed timeout payment order cache user retry connection refused upstream")
	var b strings.Builder
	for i := from; i < from+n; i++ {
		fmt.Fprintf(&b, `{"ts":%d,"host":"h%d","msg":"%s %s %s request %x"}`+"\n", testNow.UnixMilli()-int64(n-i), i%4,
			words[i%len(words)], words[i*7%len(words)], words[i*3%len(words)], uint64(i)*0x9e3779b97f4a7c15)
	}

	return []byte(b.String())
}

// listedBlocks returns the blocks with lists of words that the parts
// written since the index opened held, all tiers together.
func listedBlocks(t *testing.T, db *DB, index string) (listed, blocks int64) {
	t.Helper()
	st, ok := db.Index(index)
	if !ok {
		t.Fatalf("no index %s", index)
	}
	for _, w := range st.Writes {
		listed, blocks = listed+w.Indexed, blocks+w.Blocks
	}

	return listed, blocks
}

func TestWordIndexIsASettingOfAnIndex(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	db, err := Open(testConfig(dir))
	if err != nil {
		t.Fatal(err)
	}
	off, on := false, true
	if got, created, err := db.Create("listed", Settings{}); err != nil || !created || !got.wordIndex() {
		t.Fatalf("create without the setting: %+v, created %v, %v", got, created, err)
	}
	if got, created, err := db.Create("plain", Settings{WordIndex: &off}); err != nil || !created || got.wordIndex() {
		t.Fatalf("create without lists of words: %+v, created %v, %v", got, created, err)
	}
	for index, same := range map[string]*bool{"listed": &on, "plain": &off} {
		if _, created, err := db.Create(index, Settings{WordIndex: same}); err != nil || created {
			t.Fatalf("create %s again with its setting: created %v, %v", index, created, err)
		}
	}
	for index, other := range map[string]*bool{"listed": &off, "plain": &on} {
		if _, _, err := db.Create(index, Settings{WordIndex: other}); !errors.Is(err, ErrSettingsConflict) || !strings.Contains(err.Error(), "word_index") {
			t.Fatalf("create %s with the other setting: %v", index, err)
		}
	}

	// The same events in both, in two flushed runs that a compaction
	// merges: the merge lists the words of listed alone, and both answer
	// alike.
	for run := range 2 {
		for _, index := range []string{"listed", "plain"} {
			if _, err := appendTo(db, index, wordLines(run*20000, 20000)); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	for _, index := range []string{"listed", "plain"} {
		if _, _, err := db.Compact(index); err != nil {
			t.Fatal(err)
		}
	}
	if listed, blocks := listedBlocks(t, db, "listed"); listed == 0 {
		t.Fatalf("listed lists the words of none of its %d blocks written", blocks)
	}
	if listed, blocks := listedBlocks(t, db, "plain"); listed != 0 || blocks == 0 {
		t.Fatalf("plain lists the words of %d of its %d blocks written", listed, blocks)
	}
	for _, q := range []string{
		`where match(msg, 'error') | stats count() as n`,
		`where match(msg, 'timeout payment', operator='AND') | stats count() as n by host | sort host`,
		`where match(msg, 'refused') | sort - _time | head 3 | fields msg`,
	} {
		if a, b := ask(t, db, "source=listed | "+q), ask(t, db, "source=plain | "+q); a != b || a == "" {
			t.Errorf("%s\n listed %s\n plain  %s", q, a, b)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "plain", settingsName)); err != nil || !strings.Contains(string(data), `"word_index": false`) {
		t.Fatalf("the settings file of plain: %s, %v", data, err)
	}

	// A configuration that gives new indexes no lists leaves those that
	// exist as they were made; an index whose settings file predates the
	// setting has lists.
	if err := os.Mkdir(filepath.Join(dir, "old"), 0o755); err != nil {
		t.Fatal(err)
	}
	file := `{"sort_key": ["host"], "time_fields": ["ts"], "partition": "1h0m0s"}`
	if err := os.WriteFile(filepath.Join(dir, "old", settingsName), []byte(file), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := testConfig(dir)
	cfg.Store.Part.NoWordIndex = true
	if db, err = Open(cfg); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := appendTo(db, "fresh", wordLines(0, 10)); err != nil {
		t.Fatal(err)
	}
	for index, want := range map[string]bool{"listed": true, "plain": false, "old": true, "fresh": false} {
		if st, ok := db.Index(index); !ok || st.Settings.WordIndex == nil || *st.Settings.WordIndex != want {
			t.Fatalf("%s reopened: %+v, %v, want word_index %v", index, st.Settings, ok, want)
		}
	}
}

func TestRetentionOverrideSurvivesRestartAndReset(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.Retention = 24 * time.Hour
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()
	reopen := func() {
		t.Helper()
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		next, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		db = next
	}
	span, size := 3*time.Hour, int64(1024)
	original, _, err := db.Create("web", Settings{Retention: &span, RetentionSize: &size})
	if err != nil {
		t.Fatal(err)
	}
	reopen()
	check := func(want time.Duration, inherited bool) {
		t.Helper()
		st, ok := db.Index("web")
		if !ok || st.Retention != want || (st.Settings.Retention == nil) != inherited {
			t.Fatalf("want retention %s, inherited %v, got %+v", want, inherited, st)
		}
		st.Settings.Retention = original.Retention
		if !reflect.DeepEqual(st.Settings, original) {
			t.Fatalf("other settings changed: %+v", st.Settings)
		}
	}
	check(span, false)
	zero := time.Duration(0)
	if _, _, err := db.Create("web", Settings{Retention: &zero}); !errors.Is(err, ErrSettingsConflict) {
		t.Fatalf("conflicting create: %v", err)
	}
	if ok, err := db.SetRetention("web", &zero); !ok || err != nil {
		t.Fatalf("disable: %v %v", ok, err)
	}
	zero = time.Hour
	check(0, false)
	reopen()
	check(0, false)
	if ok, err := db.SetRetention("web", nil); !ok || err != nil {
		t.Fatalf("reset: %v %v", ok, err)
	}
	check(cfg.Retention, true)
	cfg.Retention *= 2
	reopen()
	check(cfg.Retention, true)
}

func TestRetentionUpdateFailureKeepsOldPolicy(t *testing.T) {
	cfg := testConfig(t.TempDir())
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	span := time.Hour
	if _, _, err := db.Create("web", Settings{Retention: &span}); err != nil {
		t.Fatal(err)
	}
	invalid := -time.Hour
	if _, err := db.SetRetention("web", &invalid); !errors.Is(err, ErrSettings) {
		t.Fatalf("negative retention: %v", err)
	}
	dir := filepath.Join(cfg.Dir, "web")
	tmp := filepath.Join(dir, settingsName+".tmp")
	if err := os.Mkdir(tmp, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmp, "keep"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := db.SetRetention("web", nil); err == nil {
		t.Fatal("expected a failed settings write")
	}
	st, ok := db.Index("web")
	settings, err := readSettings(dir)
	if !ok || st.Retention != span || err != nil || settings.EffectiveRetention(0) != span {
		t.Fatalf("policy changed after write failure: %+v %+v %v", st, settings, err)
	}
}

func TestReturnedSettingsCannotMutateRetention(t *testing.T) {
	db, err := Open(testConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for range 2 {
		s, _, err := db.Create("web", Settings{Retention: new(time.Hour)})
		if err != nil {
			t.Fatal(err)
		}
		*s.Retention = 0
		st, _ := db.Index("web")
		if st.Retention != time.Hour {
			t.Fatal("changing the Create result changed retention")
		}
		*st.Settings.Retention = 0
		st.Settings.SortKey[0] = "other"
	}
	if _, err := db.SetRetention("web", nil); err != nil {
		t.Fatal(err)
	}
	s, err := readSettings(filepath.Join(db.Dir(), "web"))
	if err != nil || s.SortKey[0] != "host" {
		t.Fatalf("persisted settings: %+v %v", s, err)
	}
}

func TestIndexMaxTimeRangeOverridePersistence(t *testing.T) {
	cfg := testConfig(t.TempDir())
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	reopen := func() {
		t.Helper()
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		db, err = Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
	}
	defer func() { _ = db.Close() }()

	if db.MaxTimeRangeSnapshot() != nil {
		t.Fatalf("expected nil snapshot when no index has override")
	}
	limit := 90 * 24 * time.Hour
	if _, _, err := db.Create("audit", Settings{MaxTimeRange: &limit}); err != nil {
		t.Fatalf("Create audit: %v", err)
	}
	if snap := db.MaxTimeRangeSnapshot(); snap == nil || !snap.HasPositive || snap.Overrides["audit"] != limit {
		t.Fatalf("unexpected snapshot after create: %+v", snap)
	}
	other := 30 * 24 * time.Hour
	if _, _, err := db.Create("audit", Settings{MaxTimeRange: &other}); !errors.Is(err, ErrSettingsConflict) {
		t.Fatalf("conflicting create: got %v, want ErrSettingsConflict", err)
	}
	reopen()
	if snap := db.MaxTimeRangeSnapshot(); snap == nil || !snap.HasPositive || snap.Overrides["audit"] != limit {
		t.Fatalf("unexpected snapshot after reopen: %+v", snap)
	}
	zero := time.Duration(0)
	if ok, err := db.SetMaxTimeRange("audit", &zero); !ok || err != nil {
		t.Fatalf("SetMaxTimeRange 0: ok=%v err=%v", ok, err)
	}
	if snap := db.MaxTimeRangeSnapshot(); snap == nil || snap.HasPositive || snap.Overrides["audit"] != 0 {
		t.Fatalf("unexpected snapshot after 0 override: %+v", snap)
	}
	if ok, err := db.SetMaxTimeRange("audit", nil); !ok || err != nil {
		t.Fatalf("SetMaxTimeRange nil: ok=%v err=%v", ok, err)
	}
	if db.MaxTimeRangeSnapshot() != nil {
		t.Fatalf("expected nil snapshot after clearing override")
	}
	reopen()
	if db.MaxTimeRangeSnapshot() != nil {
		t.Fatalf("expected nil snapshot after reopen with cleared override")
	}
}

func TestIndexWordIndexUpdateAndMixedParts(t *testing.T) {
	cfg := testConfig(t.TempDir())
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	reopen := func() {
		t.Helper()
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		db, err = Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
	}
	defer func() { _ = db.Close() }()

	off := false
	if _, _, err := db.Create("logs", Settings{WordIndex: &off}); err != nil {
		t.Fatalf("Create logs: %v", err)
	}
	if ok, err := db.SetWordIndex("missing", true); ok || err != nil {
		t.Fatalf("SetWordIndex missing: ok=%v err=%v", ok, err)
	}

	// Flip word_index on and verify persistence, Create conflict/match, and store option.
	if ok, err := db.SetWordIndex("logs", true); !ok || err != nil {
		t.Fatalf("SetWordIndex true: ok=%v err=%v", ok, err)
	}
	st, ok := db.Index("logs")
	if !ok || st.Settings.WordIndex == nil || !*st.Settings.WordIndex {
		t.Fatalf("after enable: ok=%v settings=%+v", ok, st.Settings)
	}
	if _, _, err := db.Create("logs", Settings{WordIndex: &off}); !errors.Is(err, ErrSettingsConflict) {
		t.Fatalf("Create with old word_index=false: got %v, want ErrSettingsConflict", err)
	}
	on := true
	if _, created, err := db.Create("logs", Settings{WordIndex: &on}); err != nil || created {
		t.Fatalf("Create with updated word_index=true: created=%v err=%v", created, err)
	}
	reopen()
	st, ok = db.Index("logs")
	if !ok || st.Settings.WordIndex == nil || !*st.Settings.WordIndex {
		t.Fatalf("after reopen enabled: ok=%v settings=%+v", ok, st.Settings)
	}

	// Atomic update of retention and word_index together.
	ret := 24 * time.Hour
	if ok, err := db.UpdateSettings("logs", SettingsPatch{
		SetRetention: true,
		Retention:    &ret,
		WordIndex:    &off,
	}); !ok || err != nil {
		t.Fatalf("UpdateSettings combined: ok=%v err=%v", ok, err)
	}
	reopen()
	st, ok = db.Index("logs")
	if !ok || st.Settings.WordIndex == nil || *st.Settings.WordIndex || st.Retention != ret {
		t.Fatalf("after combined reopen: ok=%v retention=%v settings=%+v", ok, st.Retention, st.Settings)
	}
}
