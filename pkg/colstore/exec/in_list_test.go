package exec_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
)

// A list of more strings than a filter takes as alternatives runs in the
// columnar plan wherever it stands, not only in a plain where: in eval, in
// if, and in a where above stats, with the null of a row that holds no
// string.
func TestLongStringListsRunColumnarOutsideAWhere(t *testing.T) {
	t.Parallel()
	docs := make([][]byte, 8192)
	for i := range docs {
		if i%10 == 9 {
			docs[i] = fmt.Appendf(nil, `{"ts":%d,"n":%d}`, 1_700_000_000_000_000+int64(i)*1000, i)

			continue
		}
		docs[i] = fmt.Appendf(nil, `{"ts":%d,"user":"u%d","n":%d}`, 1_700_000_000_000_000+int64(i)*1000, i%40, i)
	}
	snap := diffStore(t, docs, nil, "asasasc", false, 4096)
	var users []string
	for u := range 20 {
		users = append(users, fmt.Sprintf(`"u%d"`, 2*u))
	}
	list := "(" + strings.Join(users, ", ") + ")"
	var kept []string
	for u := range 20 {
		n := 0
		for i := range docs {
			if i%10 != 9 && i%40 == 2*u {
				n++
			}
		}
		kept = append(kept, fmt.Sprintf(`%d | "u%d"`, n, 2*u))
	}
	slices.Sort(kept)
	in, out, missing := 0, 0, 0
	for i := range docs {
		switch {
		case i%10 == 9:
			missing++
		case i%40%2 == 0:
			in++
		default:
			out++
		}
	}
	for _, c := range []struct {
		text string
		want []string
	}{
		{`source=x | eval f = user IN ` + list + ` | stats count() as n by f | sort f`,
			[]string{fmt.Sprintf("%d | null", missing), fmt.Sprintf("%d | false", out), fmt.Sprintf("%d | true", in)}},
		{`source=x | eval f = if(user IN ` + list + `, 1, 0) | stats sum(f) as s`, []string{fmt.Sprint(in)}},
		{`source=x | stats count() as n by user | where user IN ` + list, kept},
	} {
		plan, err := pplPlan(c.text, time.Time{})
		if err != nil {
			t.Fatalf("%s: %v", c.text, err)
		}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{})
		if err != nil {
			t.Fatalf("%s: %v", c.text, err)
		}
		got := resultRows(res)
		slices.Sort(got)
		slices.Sort(c.want)
		if !slices.Equal(got, c.want) {
			t.Errorf("%s:\n got  %v\n want %v", c.text, got, c.want)
		}
	}
}
