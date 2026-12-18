package database

import (
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/event"
)

func TestAppendEvents(t *testing.T) {
	db := openTest(t, Config{})
	a := event.NewEvent(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), "a")
	a.Index = "x"
	b := event.NewEvent(time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC), "b")
	if err := db.AppendEvents([]*event.Event{a, b}); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	if got := db.Names(); len(got) != 2 || got[0] != "main" || got[1] != "x" {
		t.Fatalf("names: %v", got)
	}
	if got := run(t, db, "source=x | fields _time, _raw", QueryOptions{}); len(got) != 1 || got[0] != `{"_time":"2026-01-01T00:00:00Z","_raw":"a"}` {
		t.Fatalf("rows: %v", got)
	}
}

func TestIngestTotals(t *testing.T) {
	db := openTest(t, Config{Retention: time.Hour})
	const lines = "invalid\n\n{\"_time\":\"2000-01-01T00:00:00Z\"}\n{\"n\":1}\n"
	if _, err := db.AppendObjects("web", []byte(lines)); err != nil {
		t.Fatal(err)
	}
	st, _ := db.Index("web")
	if st.Ingested.Events != 1 || st.Ingested.Bytes != int64(len(lines)) || st.Ingested.Refused != 2 {
		t.Fatalf("first append: %+v", st.Ingested)
	}
	bad, good := event.NewEvent(time.Now(), "bad"), event.NewEvent(time.Now(), "ok")
	bad.Index, good.Index = "../missing", "web"
	totals, err := db.AppendEventsWithStats([]*event.Event{bad, good})
	if err == nil || totals.Events != 1 || totals.Refused != 1 || totals.Bytes <= 0 {
		t.Fatalf("mixed batch: %+v, %v", totals, err)
	}
	if _, err := db.Drop("web"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AppendLines("web", []byte("new")); err != nil {
		t.Fatal(err)
	}
	st, _ = db.Index("web")
	if st.Ingested.Events != 1 || st.Ingested.Bytes != 3 || st.Ingested.Refused != 0 {
		t.Fatalf("recreated: %+v", st.Ingested)
	}
}
