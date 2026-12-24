package columnar

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

func TestApplyPreset_TracesDefaultsOverridesAndErrors(t *testing.T) {
	t.Parallel()

	// Empty preset leaves Settings untouched.
	base := Settings{Partition: 2 * time.Hour}
	got, err := ApplyPreset(PresetDefault, base)
	if err != nil || !reflect.DeepEqual(got, base) {
		t.Fatalf("PresetDefault: got %+v, err=%v", got, err)
	}

	// PresetTraces applies expected defaults.
	tr, err := ApplyPreset(PresetTraces, Settings{})
	if err != nil {
		t.Fatalf("PresetTraces: %v", err)
	}
	if tr.Partition != 6*time.Hour {
		t.Errorf("Partition = %v, want 6h", tr.Partition)
	}
	if !reflect.DeepEqual(tr.SortKey, []string{"trace_id"}) {
		t.Errorf("SortKey = %v, want [trace_id]", tr.SortKey)
	}
	if tr.PartDictionary == nil || !*tr.PartDictionary {
		t.Errorf("PartDictionary = %v, want true", tr.PartDictionary)
	}
	if tr.WordIndex == nil || !*tr.WordIndex {
		t.Errorf("WordIndex = %v, want true", tr.WordIndex)
	}
	if tr.NgramFilter == nil || !*tr.NgramFilter {
		t.Errorf("NgramFilter = %v, want true", tr.NgramFilter)
	}
	if tr.FoldIndexedAttributes == nil || !*tr.FoldIndexedAttributes {
		t.Errorf("FoldIndexedAttributes = %v, want true", tr.FoldIndexedAttributes)
	}

	// Explicit user fields override preset defaults.
	off := false
	over, err := ApplyPreset(PresetTraces, Settings{
		Partition:             time.Hour,
		SortKey:               []string{"service.name", "trace_id"},
		PartDictionary:        &off,
		FoldIndexedAttributes: &off,
	})
	if err != nil {
		t.Fatalf("PresetTraces with overrides: %v", err)
	}
	if over.Partition != time.Hour {
		t.Errorf("override Partition = %v, want 1h", over.Partition)
	}
	if !reflect.DeepEqual(over.SortKey, []string{"service.name", "trace_id"}) {
		t.Errorf("override SortKey = %v", over.SortKey)
	}
	if over.PartDictionary == nil || *over.PartDictionary {
		t.Errorf("override PartDictionary = %v, want false", over.PartDictionary)
	}
	if over.FoldIndexedAttributes == nil || *over.FoldIndexedAttributes {
		t.Errorf("override FoldIndexedAttributes = %v, want false", over.FoldIndexedAttributes)
	}
	if over.WordIndex == nil || !*over.WordIndex {
		t.Errorf("inherited WordIndex = %v, want true", over.WordIndex)
	}

	// Unknown preset fails wrapping ErrSettings.
	if _, err := ApplyPreset("metrics", Settings{}); !errors.Is(err, ErrSettings) {
		t.Fatalf("unknown preset err = %v, want ErrSettings", err)
	}
}

func TestAutoCreatePreset_ContextAndDefaultHook(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t.TempDir())
	cfg.Retention = 24 * time.Hour
	cfg.DefaultPresetForIndex = func(index string) string {
		if index == "traces" {
			return PresetTraces
		}
		return PresetDefault
	}
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Expired-only batch with preset context must NOT auto-create the index.
	expired := shred.NewBatch(shred.Options{})
	expired.NextRow()
	expired.PutStr(expired.FieldOfString("trace_id"), 0, "0102030405060708090a0b0c0d0e0f10")
	expired.AppendRows([]int64{time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()}, 64)
	ctx := WithAutoCreatePreset(context.Background(), PresetTraces)
	if _, err := db.AppendBatchContext(ctx, "tenant-traces", expired); err != nil {
		t.Fatal(err)
	}
	if _, ok := db.Index("tenant-traces"); ok {
		t.Fatal("expired-only batch auto-created tenant-traces")
	}

	// Live batch with preset context auto-creates with PresetTraces.
	live := shred.NewBatch(shred.Options{})
	live.NextRow()
	live.PutStr(live.FieldOfString("trace_id"), 0, "0102030405060708090a0b0c0d0e0f10")
	live.AppendRows([]int64{time.Now().UnixNano()}, 64)
	if _, err := db.AppendBatchContext(ctx, "tenant-traces", live); err != nil {
		t.Fatal(err)
	}
	st, ok := db.Index("tenant-traces")
	if !ok {
		t.Fatal("tenant-traces not created")
	}
	if st.Settings.Partition != 6*time.Hour || !reflect.DeepEqual(st.Settings.SortKey, []string{"trace_id"}) {
		t.Fatalf("tenant-traces settings = %+v", st.Settings)
	}

	// DefaultPresetForIndex applies on AppendBatchContext even without context preset.
	if _, err := db.AppendBatchContext(context.Background(), "traces", live); err != nil {
		t.Fatal(err)
	}
	st2, ok := db.Index("traces")
	if !ok {
		t.Fatal("traces not created")
	}
	if st2.Settings.Partition != 6*time.Hour || !reflect.DeepEqual(st2.Settings.SortKey, []string{"trace_id"}) {
		t.Fatalf("traces settings = %+v", st2.Settings)
	}
}
