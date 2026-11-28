package database

import (
	"reflect"
	"testing"
)

func TestDottedKeyAndNestedObjectKeepEveryValue(t *testing.T) {
	db := openTest(t, Config{})
	lines := `{"id":1,"a.b":"flat","a":{"b":"nested"}}
{"id":2,"a":{"b":"only"}}
{"id":3,"a":{"b":"nested"},"a.b":"flat"}
`
	if done, err := db.AppendObjects("j", []byte(lines)); err != nil || done.Rows != 3 {
		t.Fatalf("append: %+v %v", done, err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	got := run(t, db, "source=j flat | sort id | fields id, a.b", QueryOptions{})
	want := []string{`{"id":1,"a.b":["flat","nested"]}`, `{"id":3,"a.b":["nested","flat"]}`}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("search for flat:\n got  %v\n want %v", got, want)
	}
	got = run(t, db, "source=j nested | sort id | fields id", QueryOptions{})
	if want := []string{`{"id":1}`, `{"id":3}`}; !reflect.DeepEqual(got, want) {
		t.Fatalf("search for nested: %v", got)
	}
	got = run(t, db, "source=j | where id = 2 | fields a.b", QueryOptions{})
	if want := []string{`{"a.b":"only"}`}; !reflect.DeepEqual(got, want) {
		t.Fatalf("an event without the clash: %v", got)
	}
}
