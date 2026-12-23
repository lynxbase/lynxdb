package rest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/event"
)

func TestIntegration_Query_ResultReuseStatsBypassAndHotReload(t *testing.T) {
	t.Parallel()
	cfg := config.DefaultConfig()
	cfg.Query.ResultCacheBytes = 16 * config.MB
	srv, cleanup := startTestServerWithConfig(t, Config{
		Query:         cfg.Query,
		RuntimeConfig: cfg,
	})
	defer cleanup()

	now := time.Now().UTC().Truncate(time.Hour)
	var events []*event.Event
	services := []string{"api", "auth", "billing"}
	for day := 2; day >= 0; day-- {
		for m := range 120 {
			ts := now.Add(-time.Duration(day)*24*time.Hour - time.Duration(m)*time.Minute - 10*time.Second)
			e := event.NewEvent(ts, "ok")
			e.Index = "logs"
			e.SetField("service", event.StringValue(services[m%len(services)]))
			e.SetField("latency_ms", event.IntValue(int64(10+m)))
			events = append(events, e)
		}
	}
	if err := srv.DB().AppendEvents(events); err != nil {
		t.Fatalf("AppendEvents: %v", err)
	}
	if err := srv.DB().Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	type queryResp struct {
		Data json.RawMessage `json:"data"`
		Meta struct {
			Stats struct {
				Blocks       int64 `json:"blocks"`
				ReusedBlocks int64 `json:"reused_blocks"`
			} `json:"stats"`
		} `json:"meta"`
	}

	postQuery := func(body map[string]any) queryResp {
		t.Helper()
		raw, _ := json.Marshal(body)
		resp, err := http.Post(fmt.Sprintf("http://%s/api/v1/query", srv.Addr()), "application/json", bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("POST query: %v", err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status=%d body=%s", resp.StatusCode, b)
		}
		var out queryResp
		if err := json.Unmarshal(b, &out); err != nil {
			t.Fatalf("unmarshal: %v body=%s", err, b)
		}
		return out
	}

	q := `source=logs earliest=-3d | stats p95(latency_ms) as p95, count() as n by span(_time, 1h) as bucket, service | sort bucket, service`

	// 1. Cold run: scans blocks, reused_blocks = 0.
	cold := postQuery(map[string]any{"q": q})
	if cold.Meta.Stats.ReusedBlocks != 0 || cold.Meta.Stats.Blocks == 0 {
		t.Fatalf("cold stats=%+v, want reused_blocks=0 blocks>0", cold.Meta.Stats)
	}

	// 2. Warm repeat: reuses committed blocks, identical data.
	warm := postQuery(map[string]any{"q": q})
	if warm.Meta.Stats.ReusedBlocks == 0 || warm.Meta.Stats.Blocks >= cold.Meta.Stats.Blocks {
		t.Fatalf("warm stats=%+v, want reused_blocks>0 and fewer opened blocks than cold=%+v",
			warm.Meta.Stats, cold.Meta.Stats)
	}
	if !bytes.Equal(warm.Data, cold.Data) {
		t.Fatalf("warm data differs from cold:\nwarm=%s\ncold=%s", warm.Data, cold.Data)
	}

	// 3. Per-request bypass via POST no_cache: true and GET ?no_cache=true.
	bypass := postQuery(map[string]any{"q": q, "no_cache": true})
	if bypass.Meta.Stats.ReusedBlocks != 0 || bypass.Meta.Stats.Blocks == 0 {
		t.Fatalf("no_cache POST stats=%+v, want reused_blocks=0 blocks>0", bypass.Meta.Stats)
	}
	if !bytes.Equal(bypass.Data, cold.Data) {
		t.Fatalf("no_cache data differs from cold")
	}

	getResp, err := http.Get(fmt.Sprintf("http://%s/api/v1/query?q=%s&no_cache=true", srv.Addr(), url.QueryEscape(q)))
	if err != nil {
		t.Fatalf("GET no_cache: %v", err)
	}
	defer getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(getResp.Body)
		t.Fatalf("GET no_cache status=%d body=%s", getResp.StatusCode, b)
	}
	var getOut queryResp
	if err := json.NewDecoder(getResp.Body).Decode(&getOut); err != nil {
		t.Fatalf("decode GET: %v", err)
	}
	if getOut.Meta.Stats.ReusedBlocks != 0 {
		t.Fatalf("GET no_cache reused_blocks=%d, want 0", getOut.Meta.Stats.ReusedBlocks)
	}

	// 4. Hot-reload query.result_cache_bytes to 0 disables reuse and clears cache.
	disabledCfg := *cfg
	disabledCfg.Query.ResultCacheBytes = 0
	restartReq, err := srv.ReloadConfig(&disabledCfg)
	if err != nil {
		t.Fatalf("ReloadConfig(0): %v", err)
	}
	if len(restartReq) != 0 {
		t.Fatalf("query.result_cache_bytes unexpectedly required restart: %v", restartReq)
	}
	if srv.DB().ResultCacheStats().Bytes != 0 {
		t.Fatalf("cache bytes=%d after disabling, want 0", srv.DB().ResultCacheStats().Bytes)
	}
	off := postQuery(map[string]any{"q": q})
	if off.Meta.Stats.ReusedBlocks != 0 || off.Meta.Stats.Blocks == 0 {
		t.Fatalf("disabled cache stats=%+v, want reused_blocks=0 blocks>0", off.Meta.Stats)
	}
}
