package exec

import (
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
)

// query.use returns UsePresence when a filter path reads neither values nor
// words (even under scanText), and wantedAhead returns UsePresence for
// non-filter paths that do not read values.
func TestQueryUsePresence(t *testing.T) {
	cases := []struct {
		agg   *aggPlan
		dedup *dedupPlan
	}{
		{nil, nil},
		{&aggPlan{}, nil},
		{nil, &dedupPlan{}},
	}
	for _, tc := range cases {
		q := &query{
			paths:    []string{"p", "v", "w", "b", "post_p", "post_v"},
			values:   []bool{false, true, false, true, false, true},
			words:    []bool{false, false, true, true, false, false},
			filtered: 4,
			agg:      tc.agg,
			dedup:    tc.dedup,
		}
		wantEarly := tc.agg == nil && tc.dedup == nil
		for _, scanText := range []bool{false, true} {
			use, early := q.use(0, scanText)
			if use != part.UsePresence || early != wantEarly {
				t.Fatalf("agg=%v dedup=%v scanText=%v: use(0)=(%d, %v), want (%d, %v)",
					tc.agg != nil, tc.dedup != nil, scanText, use, early, part.UsePresence, wantEarly)
			}
			use, _ = q.use(1, scanText)
			if use != part.UseValues {
				t.Fatalf("agg=%v dedup=%v scanText=%v: use(1)=%d, want UseValues", tc.agg != nil, tc.dedup != nil, scanText, use)
			}
		}
		w := &worker{
			q: q,
			x: &execution{},
			scratch: &scratch{
				pathID: []uint32{10, 11, 12, 13, 14, 15},
				pathOK: []bool{true, true, true, true, true, true},
			},
		}
		wants := w.wantedAhead(nil)
		got := map[uint32]part.Use{}
		for _, want := range wants {
			got[want.ID] = want.Use
		}
		if got[10] != part.UsePresence || got[14] != part.UsePresence || got[15] != part.UseValues {
			t.Fatalf("wantedAhead uses=%v, want 10=UsePresence 14=UsePresence 15=UseValues", got)
		}
	}
}
