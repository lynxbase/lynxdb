package exec_test

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
)

// TestRecordReadAhead runs the PPL queries of the file at
// LYNXDB_READAHEAD_QUERIES over the index directory at
// LYNXDB_READAHEAD_STORE and logs, for each, the read-ahead requests that
// its blocks make, their bytes, and the code that made them. The test opens
// the directory as a store, so it is to be a copy. In the file, the last
// line "-- <name> ..." before a query names it, other lines are queries or
// blank, and unnamed queries are numbered #1, #2...;
// LYNXDB_READAHEAD_IDS, a comma-separated list of names, limits the run to
// those.
func TestRecordReadAhead(t *testing.T) {
	t.Parallel()
	dir, file := os.Getenv("LYNXDB_READAHEAD_STORE"), os.Getenv("LYNXDB_READAHEAD_QUERIES")
	if dir == "" || file == "" {
		t.Skip("LYNXDB_READAHEAD_STORE and LYNXDB_READAHEAD_QUERIES name the store and the queries")
	}
	var settings struct {
		SortKey    []string `json:"sort_key"`
		TimeFields []string `json:"time_fields"`
		Partition  string   `json:"partition"`
	}
	if data, err := os.ReadFile(filepath.Join(dir, "settings.json")); err == nil {
		if err := json.Unmarshal(data, &settings); err != nil {
			t.Fatal(err)
		}
	}
	partition, _ := time.ParseDuration(settings.Partition)
	s, err := colstore.OpenStore(dir, colstore.StoreOptions{SortKey: settings.SortKey, TimeFields: settings.TimeFields,
		Partition: partition, MergeFanIn: -1, FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	snap := s.Table().Snapshot()
	defer snap.Release()
	var mu sync.Mutex
	var requests, bytes int64
	by := map[string][2]int64{}
	for _, h := range snap.Parts() {
		h.Part.SetReadAhead(func(_, n int) {
			pc := make([]uintptr, 8)
			frames := runtime.CallersFrames(pc[:runtime.Callers(3, pc)])
			var chain []string
			for len(chain) < 3 {
				f, more := frames.Next()
				if name := f.Function[strings.LastIndex(f.Function, "/")+1:]; !strings.Contains(name, "advise") {
					chain = append(chain, name)
				}
				if !more {
					break
				}
			}
			mu.Lock()
			defer mu.Unlock()
			requests, bytes = requests+1, bytes+int64(n)
			o := by[strings.Join(chain, " < ")]
			by[strings.Join(chain, " < ")] = [2]int64{o[0] + 1, o[1] + int64(n)}
		})
	}
	ids := map[string]bool{}
	for _, id := range strings.Split(os.Getenv("LYNXDB_READAHEAD_IDS"), ",") {
		if id != "" {
			ids[id] = true
		}
	}
	f, err := os.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	named, tag := regexp.MustCompile(`^-- (\S+)`), ""
	lines := bufio.NewScanner(f)
	lines.Buffer(nil, 1<<20)
	for n := 1; lines.Scan(); {
		line := strings.TrimSpace(lines.Text())
		if m := named.FindStringSubmatch(line); m != nil {
			tag = m[1]
		}
		if line == "" || strings.HasPrefix(line, "--") {
			continue
		}
		name := tag
		if name == "" {
			name = "#" + strconv.Itoa(n)
		}
		tag, n = "", n+1
		if len(ids) > 0 && !ids[name] {
			continue
		}
		plan, err := pplPlan(line, time.Time{})
		if err != nil {
			t.Logf("%s: %v", name, err)

			continue
		}
		for _, h := range snap.Parts() {
			h.Part.ForgetReadAhead()
		}
		mu.Lock()
		requests, bytes = 0, 0
		clear(by)
		mu.Unlock()
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Forgetful: true})
		if err != nil {
			t.Logf("%s: %v", name, err)

			continue
		}
		mu.Lock()
		st := res.Stats
		t.Logf("%s: %d blocks, %d requests (%.2f a block), %d KiB", name, st.Blocks, requests,
			float64(requests)/float64(max(st.Blocks, 1)), bytes>>10)
		callers := make([]string, 0, len(by))
		for c := range by {
			callers = append(callers, c)
		}
		slices.SortFunc(callers, func(a, b string) int { return int(by[b][0] - by[a][0]) })
		for _, c := range callers {
			t.Logf("    %6d requests %8d KiB  %s", by[c][0], by[c][1]>>10, c)
		}
		mu.Unlock()
	}
}
