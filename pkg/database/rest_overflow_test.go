package database

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
	"time"
)

func TestFieldsIncludesRestOverflowKeys(t *testing.T) {
	db, err := Open(Config{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var payload bytes.Buffer
	baseMS := time.Now().Add(-time.Minute).UnixMilli()
	for i := 0; i < 8300; i++ {
		fmt.Fprintf(&payload, `{"ts":%d,"attrs":{"k%d":"v%d"}}`+"\n", baseMS+int64(i), i, i)
	}
	fmt.Fprintf(&payload, `{"ts":%d,"level":"ERROR"}`+"\n", baseMS+9000)

	if _, err := db.AppendObjects("hikeys", payload.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	fields, ok := db.Fields("hikeys")
	if !ok {
		t.Fatal("hikeys index missing")
	}
	if !slices.Contains(fields, "attrs.k8200") || !slices.Contains(fields, "level") {
		t.Fatalf("Fields(hikeys) missing _rest overflow keys (k8200=%v level=%v)",
			slices.Contains(fields, "attrs.k8200"), slices.Contains(fields, "level"))
	}
}
