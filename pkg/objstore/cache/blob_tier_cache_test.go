package cache

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestExtractLXPTSectionsClassifiesColdBlobRegion(t *testing.T) {
	t.Parallel()
	b := shred.NewBatch(shred.Options{})
	for i := range 32 {
		prompt := strings.Repeat(fmt.Sprintf("turn_%d_context_payload ", i), 512)
		doc := fmt.Sprintf(`{"model":"m1","tokens":%d,"prompt":%q}`, 100+i, prompt)
		if err := b.AddJSON([]byte(doc), int64(1_700_000_000_000_000_000)+int64(i)*1000); err != nil {
			t.Fatal(err)
		}
	}

	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{BlobTier: true})
	if err := w.WriteBatch(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	p, err := part.Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	coldOff, coldLen, ok := p.ColdBlobRange()
	if !ok || coldLen == 0 {
		t.Fatal("expected inline ColdBlobRange")
	}
	p.Close()

	secs, ok := ExtractLXPTSections(raw, 0, int64(len(raw)))
	if !ok {
		t.Fatal("ExtractLXPTSections failed on LXPT v1 blob-tier part")
	}
	foundCold := false
	for _, sc := range secs {
		if sc.Class == objstore.ClassTextBlob {
			if sc.Offset != int64(coldOff) || sc.Length != int64(coldLen) {
				t.Fatalf("ClassTextBlob span = [%d, +%d), want [%d, +%d)", sc.Offset, sc.Length, coldOff, coldLen)
			}
			foundCold = true
		}
	}
	if !foundCold {
		t.Fatalf("ExtractLXPTSections did not emit ClassTextBlob for [COLD REGION]: %+v", secs)
	}

	// Verify TieredReader automatically classifies cold reads as ClassTextBlob.
	store := objstore.NewMemStore()
	meta, err := store.Put(context.Background(), "parts/blob.part", bytes.NewReader(raw), objstore.PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	tr := NewTieredReader(store, nil, nil, meta)
	defer tr.Close()
	rp, err := part.OpenSource(context.Background(), tr, part.TailHint{})
	if err != nil {
		t.Fatal(err)
	}
	defer rp.Close()
	if cls := tr.classifyRange(context.Background(), int64(coldOff), 64); cls != objstore.ClassTextBlob {
		t.Fatalf("classifyRange(coldOff) = %v, want ClassTextBlob", cls)
	}
}
