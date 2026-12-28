package database

import (
	"errors"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/wal"
)

type panicReader struct{ t *testing.T }

func (p panicReader) Read([]byte) (int, error) {
	p.t.Fatal("LoadParquetFrom read body before admission check")
	return 0, nil
}

func TestLoadParquetFromRejectsBeforeSpooling(t *testing.T) {
	db, err := Open(Config{
		Dir:          t.TempDir(),
		Backpressure: colstore.BackpressureConfig{MaxParts: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.AppendLines("seed", []byte("{\"a\":1}\n")); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	_, err = db.LoadParquetFrom(t.Context(), "logs", panicReader{t: t}, ParquetOptions{})
	var bp *colstore.BackpressureError
	if !errors.As(err, &bp) || bp.Reason != "max_parts" {
		t.Fatalf("LoadParquetFrom err = %v, want BackpressureError(max_parts)", err)
	}
}

func TestDurableBackpressureRecordsIngestOutcomes(t *testing.T) {
	db, err := Open(Config{
		Dir:          t.TempDir(),
		Backpressure: colstore.BackpressureConfig{MaxParts: 1, WaitTimeout: time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.AppendLines("seed", []byte("{\"a\":1}\n")); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	results, _, err := db.AppendMultiWithDurability(t.Context(), []DurableIndexInput{
		{Index: "idx1", Lines: []byte("{\"a\":1}\n{\"a\":2}\n")},
		{Index: "idx2", Lines: []byte("{\"b\":1}\n")},
	}, wal.DurabilityLocalWAL)
	var bp *colstore.BackpressureError
	if !errors.As(err, &bp) || bp.Reason != "max_parts" {
		t.Fatalf("AppendMultiWithDurability err = %v, want BackpressureError(max_parts)", err)
	}
	if len(results) != 2 || results[0].Unprocessed != 2 || results[1].Unprocessed != 1 {
		t.Fatalf("results = %+v, want [{Unprocessed:2} {Unprocessed:1}]", results)
	}
}
