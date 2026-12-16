package columnar

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/query"
)

// TestPresenceAndBooleanAgreement checks end-to-end columnar vs row-pipeline
// parity across presence filters, post-aggregate isnotnull/isnull, chart/timechart
// (usenull=false and usenull=true), trendline, presenceCount with/without time
// bounds and extra predicates, and three-valued compound boolean expressions.
func TestPresenceAndBooleanAgreement(t *testing.T) {
	t.Parallel()
	db := agreeDB(t)

	// Add a multi-block sorted index with sparse leaves, nested objects,
	// multi-kind columns, and absent blocks.
	if _, _, err := db.Create("presence", Settings{
		TimeFields: []string{"ts"},
		SortKey:    []string{"svc", "sev"},
	}); err != nil {
		t.Fatal(err)
	}
	var lines []string
	ts := int64(1_700_000_000_000_000)
	for i := 0; i < 300; i++ {
		ts += 1_000_000
		svc := "api"
		if i >= 150 {
			svc = "worker"
		}
		sev := "INFO"
		if i%5 == 0 {
			sev = "ERROR"
		} else if i%7 == 0 {
			sev = "WARN"
		}
		var b strings.Builder
		fmt.Fprintf(&b, `{"ts":%d,"svc":%q,"sev":%q,"code":%d`, ts, svc, sev, 200+(i%5)*100)
		if i < 150 && i%4 == 0 {
			fmt.Fprintf(&b, `,"err":"e%d","reply":{"parent":{"uri":"u%d","cid":"c%d"}}`, i, i, i)
		} else if i < 150 && i%11 == 0 {
			b.WriteString(`,"err":null,"reply":null`)
		}
		switch i % 6 {
		case 0:
			b.WriteString(`,"b1":true,"b2":false,"mixed":true`)
		case 1:
			b.WriteString(`,"b1":false,"b2":true,"mixed":false`)
		case 2:
			b.WriteString(`,"b1":true,"b2":null,"mixed":42`)
		case 3:
			b.WriteString(`,"b1":false,"mixed":"yes"`)
		case 4:
			b.WriteString(`,"b1":null,"b2":false,"mixed":null`)
		}
		b.WriteString("}")
		lines = append(lines, b.String())
	}
	if rejected, err := appendTo(db, "presence", []byte(strings.Join(lines, "\n")+"\n")); err != nil || rejected != 0 {
		t.Fatalf("append presence: %d rejected, %v", rejected, err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	queries := []string{
		// Leaf, nested object, multi-kind, and absent presence filters.
		`source=presence | where isnotnull(err) | stats count() as c`,
		`source=presence | where isnull(err) | stats count() as c`,
		`source=presence | where ispresent(err) | stats count() as c`,
		`source=presence | where isnotnull(reply) | stats count() as c`,
		`source=presence | where isnull(reply) | stats count() as c`,
		`source=presence | where isnotnull(reply.parent.uri) | stats count() as c`,
		`source=presence | where isnotnull(mixed) | stats count() as c`,
		`source=presence | where isnull(mixed) | stats count() as c`,
		`source=presence | where isnotnull(no_such_field) | stats count() as c`,
		`source=presence | where isnull(no_such_field) | stats count() as c`,
		// presenceCount with time bounds and extra predicates.
		`source=presence | where _time >= '2023-11-14 22:13:40' AND _time <= '2023-11-14 22:16:00' AND isnotnull(err) | stats count() as c`,
		`source=presence | where _time >= '2023-11-14 22:13:40' AND _time <= '2023-11-14 22:16:00' AND isnull(err) | stats count() as c`,
		`source=presence | where code >= 400 AND isnotnull(err) | stats count() as c`,
		`source=presence | where svc = 'api' AND isnotnull(err) | stats count() as c by sev | sort sev`,
		`source=presence | where svc = 'api' AND isnull(err) | stats count() as c by sev | sort sev`,
		// Post-aggregate isnotnull / isnull.
		`source=events | stats max(n) as m by host | where isnotnull(m) | sort host`,
		`source=events | stats max(n) as m by host | where isnull(m) | sort host`,
		`source=events | stats count() as c by a | where isnotnull(a) | sort a`,
		`source=events | stats count() as c by a | where isnull(a)`,
		`source=presence | stats max(code) as m, latest(err) as e by svc, sev | where isnotnull(e) | sort svc, sev`,
		`source=presence | stats max(code) as m, latest(err) as e by svc, sev | where isnull(e) | sort svc, sev`,
		// chart ... over, chart/timechart ... by with usenull=false and usenull=true.
		`source=presence | chart count() over svc`,
		`source=presence | chart count() over err`,
		`source=presence | chart count() over svc by sev`,
		`source=presence | chart usenull=false count() over svc by err`,
		`source=presence | chart usenull=true count() over svc by err`,
		`source=presence | timechart span=1m count() by sev`,
		`source=presence | timechart span=1m usenull=false count() by err`,
		`source=presence | timechart span=1m usenull=true count() by err`,
		// trendline (emits NOT is_null).
		`source=events | sort k | trendline sma(2, n) as t | fields k, t`,
		`source=presence | sort _time | trendline sma(3, code) as avg_code | fields _time, avg_code`,
		// Three-valued compound boolean expressions in eval and where.
		`source=presence | eval a = b1 AND b2, o = b1 OR b2, n = NOT b1, eq = (b1 = b2), ne = (b1 != b2), ef = (b1 = false), mx = (mixed AND b1), mo = (mixed OR b2), me = (mixed = true) | fields _time, a, o, n, eq, ne, ef, mx, mo, me | sort _time`,
		`source=presence | where (b1 AND b2) OR (NOT b1 AND b2 = false) | stats count() as c`,
		`source=presence | where NOT (b1 OR b2) | stats count() as c`,
		`source=presence | where (b1 = false) AND isnotnull(err) | stats count() as c`,
		`source=events | eval p = isnotnull(a), q = isnull(a), c = (ok = false) OR isnotnull(http) | fields k, p, q, c | sort k`,
	}

	for _, text := range queries {
		t.Run(text, func(t *testing.T) {
			if diff := agree(db, text); diff != "" {
				t.Fatalf("%s\n%s", text, diff)
			}
		})
	}

	// Verify post-aggregate isnotnull/isnull stay inside colstore/exec
	// (meta.stats populated by columnar scan, not falling back to pipeline).
	for _, text := range []string{
		`source=events | stats max(n) as m by host | where isnotnull(m)`,
		`source=events | stats max(n) as m by host | where isnull(m)`,
	} {
		compiled, err := query.Compile(text)
		if err != nil {
			t.Fatalf("compile %s: %v", text, err)
		}
		res, err := Run(context.Background(), compiled.Plan, db, Options{Now: testNow, Workers: 1})
		if err != nil {
			t.Fatalf("run %s: %v", text, err)
		}
		if _, ok := res.Stats(); !ok {
			t.Fatalf("%s: expected columnar ScanStats, got none (fell back to row pipeline)", text)
		}
	}
}
