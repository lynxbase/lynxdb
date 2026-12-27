package objstore

import (
	"bytes"
	"errors"
	"testing"
)

// rangeOnlyStore hides ObjectGetter to exercise the Head/GetRange fallback.
type rangeOnlyStore struct {
	Store
}

func TestGetObjectMaxBytes(t *testing.T) {
	local, err := NewLocalFSStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mem := NewMemStore()
	defer local.Close()
	defer mem.Close()
	payload := []byte("complete object")
	for _, tc := range []struct {
		name  string
		store Store
	}{
		{"memory", mem},
		{"local", local},
		{"fallback", &rangeOnlyStore{mem}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			if _, err := tc.store.Put(ctx, "object", bytes.NewReader(payload), PutOptions{ContentLength: int64(len(payload))}); err != nil {
				t.Fatal(err)
			}
			for _, limit := range []int64{0, int64(len(payload)), int64(len(payload) - 1)} {
				got, meta, err := GetObject(ctx, tc.store, "object", GetOptions{MaxBytes: limit})
				if limit > 0 && limit < int64(len(payload)) {
					if !errors.Is(err, ErrObjectTooLarge) || got != nil || IsUnavailable(err) || isBreakerFailure(err) {
						t.Fatalf("limit %d: body=%q err=%v", limit, got, err)
					}
				} else if err != nil || !bytes.Equal(got, payload) || meta.Size != int64(len(payload)) {
					t.Fatalf("limit %d: body=%q meta=%+v err=%v", limit, got, meta, err)
				}
			}
		})
	}
}
