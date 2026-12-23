package mem

import (
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"testing"
	"time"
)

func TestGCPercentForALiveHeap(t *testing.T) {
	const allowance = 512 << 20
	for live, want := range map[uint64]int64{
		0:          100,
		64 << 20:   100,
		512 << 20:  100,
		1024 << 20: 50,
		2048 << 20: 25,
		8192 << 20: 20,
	} {
		if got := gcPercentFor(live, allowance); got != want {
			t.Errorf("a live heap of %d MB: %d%%, want %d%%", live>>20, got, want)
		}
	}
}

func TestGarbageAllowanceScaling(t *testing.T) {
	tests := []struct {
		name           string
		effectiveLimit int64
		want           int64
	}{
		{name: "unknown limit uses floor", effectiveLimit: 0, want: MinGarbageAllowance},
		{name: "4 GiB host uses 512 MiB floor", effectiveLimit: 4 << 30, want: MinGarbageAllowance},
		{name: "64 GiB effective scales to 8%", effectiveLimit: 64 << 30, want: pctOf(64<<30, 8)},
		{name: "100 GiB effective clamps at 8 GiB", effectiveLimit: 100 << 30, want: MaxGarbageAllowance},
		{name: "512 GiB effective clamps at 8 GiB", effectiveLimit: 512 << 30, want: MaxGarbageAllowance},
		{name: "MaxInt64 never overflows", effectiveLimit: math.MaxInt64, want: MaxGarbageAllowance},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := GarbageAllowance(tt.effectiveLimit); got != tt.want {
				t.Fatalf("GarbageAllowance(%d) = %d, want %d", tt.effectiveLimit, got, tt.want)
			}
		})
	}
}

func TestParseGOMEMLIMITAndEffectivePrecedence(t *testing.T) {
	const hostRAM = 128 << 30 // 128 GiB
	const wantAuto = (int64(hostRAM)/100)*85 + ((int64(hostRAM) % 100) * 85 / 100)

	tests := []struct {
		name    string
		env     string
		host    uint64
		want    int64
		wantSet bool
	}{
		{name: "unset uses 85% host RAM", env: "", host: hostRAM, want: wantAuto, wantSet: false},
		{name: "unset and unknown host RAM returns 0", env: "", host: 0, want: 0, wantSet: false},
		{name: "raw bytes", env: "1073741824", host: hostRAM, want: 1 << 30, wantSet: true},
		{name: "B suffix", env: "4096B", host: hostRAM, want: 4096, wantSet: true},
		{name: "KiB suffix", env: "512KiB", host: hostRAM, want: 512 << 10, wantSet: true},
		{name: "MiB suffix", env: "768MiB", host: hostRAM, want: 768 << 20, wantSet: true},
		{name: "GiB suffix overrides host RAM", env: "100GiB", host: hostRAM, want: 100 << 30, wantSet: true},
		{name: "TiB suffix", env: "2TiB", host: hostRAM, want: 2 << 40, wantSet: true},
		{name: "off keeps host-derived pool ceiling", env: "off", host: hostRAM, want: wantAuto, wantSet: true},
		{name: "malformed falls back to host RAM", env: "100GB", host: hostRAM, want: wantAuto, wantSet: false},
		{name: "negative rejected", env: "-10MiB", host: hostRAM, want: wantAuto, wantSet: false},
		{name: "overflow rejected", env: "9999999999TiB", host: hostRAM, want: wantAuto, wantSet: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, ok := parseGOMEMLIMIT(tt.env); ok != tt.wantSet {
				t.Fatalf("parseGOMEMLIMIT(%q) ok = %v, want %v", tt.env, ok, tt.wantSet)
			}
			if got := effectiveMemoryLimit(tt.env, tt.host); got != tt.want {
				t.Fatalf("effectiveMemoryLimit(%q, %d) = %d, want %d", tt.env, tt.host, got, tt.want)
			}
		})
	}

	t.Setenv("GOMEMLIMIT", "12GiB")
	if got := EffectiveMemoryLimit(); got != 12<<30 {
		t.Fatalf("EffectiveMemoryLimit() with GOMEMLIMIT=12GiB = %d, want %d", got, int64(12<<30))
	}
	if !HasGOMEMLIMIT() {
		t.Fatal("HasGOMEMLIMIT() = false with GOMEMLIMIT=12GiB")
	}
}

func TestCgroupMemory(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "jobs", "lynxdb", "worker"), 0o755); err != nil {
		t.Fatal(err)
	}
	for dir, limit := range map[string]string{
		"":                   "8192",
		"jobs":               "4096",
		"jobs/lynxdb":        "max",
		"jobs/lynxdb/worker": "6144",
	} {
		if err := os.WriteFile(filepath.Join(root, dir, "memory.max"), []byte(limit+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, tt := range []struct {
		membership string
		ram, want  uint64
	}{
		{"0::/\n", 16384, 8192},
		{"2:cpu:/\n0::/jobs/lynxdb\n", 16384, 4096},
		{"0::/jobs/lynxdb/worker\n", 16384, 4096},
		{"0::/jobs/lynxdb\n", 2048, 2048},
		{"", 16384, 8192},
	} {
		if got := cgroupMemory(root, tt.membership, tt.ram); got != tt.want {
			t.Errorf("membership %q, RAM %d: got %d, want %d", tt.membership, tt.ram, got, tt.want)
		}
	}
}

func currentGCPercent() int {
	p := debug.SetGCPercent(defaultGCPercent)
	debug.SetGCPercent(p)

	return p
}

// TestBoundGarbageFollowsTheLiveHeap requires the collector to start
// earlier while a large heap is live and at its default again without it.
func TestBoundGarbageFollowsTheLiveHeap(t *testing.T) {
	t.Setenv("GOGC", "")
	t.Setenv("GOMEMLIMIT", "")
	stop := BoundGarbage(8 << 20)
	defer stop()
	held := new([]byte)
	*held = make([]byte, 64<<20)
	settles := func(what string, ok func(int) bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !ok(currentGCPercent()) {
			if time.Now().After(deadline) {
				t.Fatalf("%s: the collector runs at %d%%", what, currentGCPercent())
			}
			runtime.GC()
			time.Sleep(time.Millisecond)
		}
	}
	settles("with 64 MB live against 8 MB allowed", func(p int) bool { return p == minGCPercent })
	runtime.KeepAlive(held)
	*held = nil
	settles("with the heap released", func(p int) bool { return p == defaultGCPercent })
	// A heap of pointers is collected about as often as by default.
	type node struct{ next, prev, up, down, left, right, self *node }
	nodes := new([]node)
	*nodes = make([]node, 1<<20)
	for i := range *nodes {
		n := &(*nodes)[(i+1)%len(*nodes)]
		(*nodes)[i] = node{n, n, n, n, n, n, n}
	}
	for range 5 {
		runtime.GC()
		time.Sleep(time.Millisecond)
	}
	if p := currentGCPercent(); p < 90 {
		t.Fatalf("with 56 MB of pointers live the collector runs at %d%%", p)
	}
	runtime.KeepAlive(nodes)
	stop()
	if p := currentGCPercent(); p != defaultGCPercent {
		t.Fatalf("after the bound ended the collector runs at %d%%", p)
	}
}

func TestBoundGarbageNoopWhenGOGCOrGOMEMLIMITSet(t *testing.T) {
	for _, tc := range []struct {
		key, val string
	}{
		{"GOGC", "100"},
		{"GOMEMLIMIT", "64GiB"},
		{"GOMEMLIMIT", "off"},
	} {
		t.Run(tc.key+"="+tc.val, func(t *testing.T) {
			t.Setenv("GOGC", "")
			t.Setenv("GOMEMLIMIT", "")
			t.Setenv(tc.key, tc.val)

			prev := debug.SetGCPercent(85)
			defer debug.SetGCPercent(prev)

			stop := BoundGarbage(1 << 20)
			held := make([]byte, 32<<20)
			for range 4 {
				runtime.GC()
				time.Sleep(time.Millisecond)
			}
			runtime.KeepAlive(held)
			if got := currentGCPercent(); got != 85 {
				t.Fatalf("GCPercent mutated to %d when %s=%s", got, tc.key, tc.val)
			}
			stop()
			if got := currentGCPercent(); got != 85 {
				t.Fatalf("stop() mutated GCPercent to %d when %s=%s", got, tc.key, tc.val)
			}
		})
	}
}

func TestConfigureRuntimeSetsAndRestoresMemoryLimit(t *testing.T) {
	origLimit := debug.SetMemoryLimit(-1)
	defer debug.SetMemoryLimit(origLimit)

	t.Run("sets limit when GOMEMLIMIT unset", func(t *testing.T) {
		t.Setenv("GOGC", "")
		t.Setenv("GOMEMLIMIT", "")

		const target = 4 << 30
		stop := ConfigureRuntime(target)
		if got := debug.SetMemoryLimit(-1); got != target {
			stop()
			t.Fatalf("SetMemoryLimit(-1) = %d, want %d", got, int64(target))
		}
		stop()
		stop() // idempotent
		if got := debug.SetMemoryLimit(-1); got != origLimit {
			t.Fatalf("after stop() SetMemoryLimit(-1) = %d, want %d", got, origLimit)
		}
	})

	t.Run("preserves operator GOMEMLIMIT", func(t *testing.T) {
		t.Setenv("GOGC", "")
		t.Setenv("GOMEMLIMIT", "16GiB")

		const sentinel = 6 << 30
		debug.SetMemoryLimit(sentinel)
		defer debug.SetMemoryLimit(origLimit)

		stop := ConfigureRuntime(12 << 30)
		if got := debug.SetMemoryLimit(-1); got != sentinel {
			stop()
			t.Fatalf("ConfigureRuntime overrode GOMEMLIMIT: got %d, want %d", got, int64(sentinel))
		}
		stop()
		if got := debug.SetMemoryLimit(-1); got != sentinel {
			t.Fatalf("stop() altered GOMEMLIMIT: got %d, want %d", got, int64(sentinel))
		}
	})
}

func BenchmarkBoundGarbageFixedVsScaled(b *testing.B) {
	b.Setenv("GOGC", "")
	b.Setenv("GOMEMLIMIT", "")

	effLimit := EffectiveMemoryLimit()
	if effLimit < 8<<30 {
		b.Skipf("requires >= 8 GiB effective memory limit (have %d)", effLimit)
	}

	// Hold a 2.5 GiB live working set (retained slabs + pointer metadata) so
	// fixed 512 MiB BoundGarbage clamps GOGC to 20 while scaled allowance keeps GOGC at 100.
	liveArena := make([]byte, 2304<<20)
	livePtrs := make([][]byte, 1<<18) // 262,144 slice headers + 1 KiB payloads = ~262 MiB scannable heap
	for i := range livePtrs {
		buf := make([]byte, 1024)
		buf[0] = byte(i)
		livePtrs[i] = buf
	}
	liveArena[0] = 1

	cases := []struct {
		name  string
		start func() func()
	}{
		{
			name:  "Fixed512MiB",
			start: func() func() { return BoundGarbage(MinGarbageAllowance) },
		},
		{
			name:  "ScaledConfigureRuntime",
			start: func() func() { return ConfigureRuntime(effLimit) },
		},
	}

	samples := []metrics.Sample{
		{Name: "/gc/cycles/total:gc-cycles"},
		{Name: "/cpu/classes/gc/total:cpu-seconds"},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			stop := tc.start()
			defer stop()
			for range 3 {
				runtime.GC()
				time.Sleep(2 * time.Millisecond)
			}

			b.ReportAllocs()
			metrics.Read(samples)
			gcStart := samples[0].Value.Uint64()
			cpuStart := samples[1].Value.Float64()

			var sink []byte
			var n int
			for b.Loop() {
				// Simulate 8 MiB of transient per-request query/ingest allocations.
				for range 32 {
					sink = make([]byte, 256<<10)
					sink[0] = byte(n)
				}
				n++
			}
			_ = sink

			metrics.Read(samples)
			gcDelta := float64(samples[0].Value.Uint64() - gcStart)
			cpuDeltaNs := (samples[1].Value.Float64() - cpuStart) * 1e9
			if n > 0 {
				b.ReportMetric(gcDelta*100/float64(n), "gc/100op")
				b.ReportMetric(cpuDeltaNs/float64(n), "gc-cpu-ns/op")
			}
		})
	}

	runtime.KeepAlive(liveArena)
	runtime.KeepAlive(livePtrs)
}
