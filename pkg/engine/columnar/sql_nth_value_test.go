package columnar

import "testing"

func TestSQLNthValueFrameMembership(t *testing.T) {
	db, err := Open(Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, _, err := db.Create("main", Settings{}); err != nil {
		t.Fatal(err)
	}
	docs := []byte("{\"id\":1,\"n\":2}\n{\"id\":2,\"n\":1}\n{\"id\":3,\"n\":3}\n{\"id\":4}\n")
	if rejected, err := appendTo(db, "main", docs); err != nil || rejected != 0 {
		t.Fatalf("append: %d rejected, %v", rejected, err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	got := runSQLBoth(t, db, "SELECT id, NTH_VALUE(id, n) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS v FROM main ORDER BY id")
	const want = "id=int:1 v=int:2\nid=int:2 v=int:2\nid=int:3 v=null\nid=int:4 v=null"
	if got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
}
