package parser

import (
	"testing"

	"github.com/lynxbase/lynxdb/pkg/sql/ast"
)

func FuzzParse(f *testing.F) {
	seeds := []string{
		"SELECT 1",
		"SELECT * FROM hits;",
		"SELECT SearchPhrase, MIN(URL), MIN(Title), COUNT(*) AS c, COUNT(DISTINCT UserID) FROM hits WHERE Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10;",
		"SELECT Timestamp, ServiceName, Body, BM25(otel_logs_idx.tableoid) AS score FROM otel_logs_idx WHERE Body @@ ts_all(['failed', 'order']) ORDER BY BM25(otel_logs_idx.tableoid) DESC LIMIT 100;",
		"SELECT count(*) FROM (SELECT DISTINCT TraceId FROM otel_logs_idx WHERE TraceId <> '' AND Body @@ 'failed') a WHERE EXISTS (SELECT 1 FROM otel_logs_idx b WHERE b.TraceId = a.TraceId AND b.ServiceName = 'payment');",
		"SELECT * EXCLUDE (a, b) REPLACE (x + 1 AS x) FROM s3('s3://b/*.parquet', region = 'eu-north-1') GROUP BY ALL QUALIFY row_number() OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) = 1 ORDER BY ALL DESC NULLS LAST",
		"SELECT quantile(0.99)(latency_ms), data::JSON->'a'->>'b', arr[0]::INT[], INTERVAL '5' MINUTE FROM app-*",
		"SELECT id, BM25(body, 'err', 1.2, 0.75), SCORE() FROM logs WHERE MATCH(body, 'err') AND MATCH_PHRASE(body, 'out of memory', 1) AND body @@@ 'panic'",
		"WITH RECURSIVE t(n) AS MATERIALIZED (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 10) SELECT * FROM t",
		"EXPLAIN ANALYZE FORMAT JSON SELECT 1",
		"DESCRIBE s3('s3://b/k.parquet')",
		"SHOW TABLES LIKE 'otel%'",
		"SELCT a FROM t GROPU BY a",
		"SELECT 1; SELECT 2",
		"SELECT /* nested /* comment */ */ E'a\\nb''c' FROM \"a.b\"",
		"",
		"((((",
		"SELECT 'unterminated",
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, src string) {
		stmt, err := Parse(src)
		if err == nil && stmt != nil {
			start, end := stmt.Span()
			if start.Offset < 0 || end.Offset < start.Offset || end.Offset > len(src) {
				t.Fatalf("invalid span [%d, %d] for len=%d", start.Offset, end.Offset, len(src))
			}
			_ = ast.Statement(stmt)
		}
		expr, err := ParseExpr(src)
		if err == nil && expr != nil {
			start, end := expr.Span()
			if start.Offset < 0 || end.Offset < start.Offset || end.Offset > len(src) {
				t.Fatalf("invalid expr span [%d, %d] for len=%d", start.Offset, end.Offset, len(src))
			}
		}
	})
}
