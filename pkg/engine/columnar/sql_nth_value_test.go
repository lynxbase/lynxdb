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
	docs := []byte("{\"id\":1,\"n\":2}\n{\"id\":2,\"n\":1}\n{\"id\":3,\"n\":3}\n{\"id\":4,\"n\":9223372036854775807}\n{\"id\":5,\"n\":4294967297}\n{\"id\":6,\"n\":0}\n{\"id\":7,\"n\":-1}\n{\"id\":8}\n")
	if rejected, err := appendTo(db, "main", docs); err != nil || rejected != 0 {
		t.Fatalf("append: %d rejected, %v", rejected, err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	got := runSQLBoth(t, db, "SELECT id, NTH_VALUE(id, n) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS v FROM main ORDER BY id")
	const want = "id=int:1 v=int:2\nid=int:2 v=int:2\nid=int:3 v=null\nid=int:4 v=null\nid=int:5 v=null\nid=int:6 v=null\nid=int:7 v=null\nid=int:8 v=null"
	if got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
	gotEmpty := runSQLBoth(t, db, "SELECT id, NTH_VALUE(id, 1) OVER (ORDER BY id ROWS BETWEEN 6 FOLLOWING AND 7 FOLLOWING) AS v FROM main ORDER BY id")
	const wantEmpty = "id=int:1 v=int:7\nid=int:2 v=int:8\nid=int:3 v=null\nid=int:4 v=null\nid=int:5 v=null\nid=int:6 v=null\nid=int:7 v=null\nid=int:8 v=null"
	if gotEmpty != wantEmpty {
		t.Fatalf("empty frame got:\n%s\nwant:\n%s", gotEmpty, wantEmpty)
	}
}
