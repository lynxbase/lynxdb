package sql

import (
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/buildinfo"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/sql/ast"
)

// directScalarFuncs maps lowercase SQL function names onto registered IR
// scalar function names with identical argument order and semantics.
var directScalarFuncs = map[string]string{
	// Math
	"abs": "abs", "ceil": "ceil", "ceiling": "ceil", "floor": "floor",
	"round": "round", "rint": "rint", "sqrt": "sqrt", "cbrt": "cbrt",
	"pow": "pow", "power": "pow", "exp": "exp", "expm1": "expm1",
	"ln": "ln", "log": "log", "log2": "log2", "log10": "log10",
	"mod": "mod", "modulus": "mod", "sign": "sign", "signum": "sign",
	"sin": "sin", "cos": "cos", "tan": "tan", "asin": "asin", "acos": "acos",
	"atan": "atan", "atan2": "atan2", "cot": "cot", "sinh": "sinh", "cosh": "cosh",
	"degrees": "degrees", "radians": "radians", "pi": "pi", "e": "e",
	"rand": "rand", "random": "rand", "conv": "conv", "crc32": "crc32",
	"greatest": "greatest", "least": "least",

	// String
	"concat": "concat", "concat_ws": "concat_ws",
	"length": "length", "char_length": "length", "character_length": "length", "len": "length",
	"octet_length": "octet_length", "byte_length": "octet_length",
	"lower": "lower", "lcase": "lower", "upper": "upper", "ucase": "upper",
	"trim": "trim", "btrim": "trim", "ltrim": "ltrim", "rtrim": "rtrim",
	"reverse": "reverse", "left": "left", "right": "right",
	"substring": "substring", "substr": "substring",
	"locate": "locate", "position": "locate",
	"ascii": "ascii", "strcmp": "strcmp",
	"regexp_match": "regexp_match", "regexp_matches": "regexp_match",
	"regexp_replace": "regexp_replace", "regexp_replace_first": "regexp_replace_first",
	"regexp_extract": "regexp_extract", "contains": "contains",

	// Condition
	"coalesce": "coalesce", "ifnull": "coalesce", "nvl": "coalesce",
	"is_null": "is_null", "isnull": "is_null",
	"is_empty": "is_empty", "is_blank": "is_blank",

	// Conversion & crypto
	"tostring": "tostring", "tonumber": "tonumber", "parse_json": "parse_json",
	"md5": "md5", "sha1": "sha1", "sha2": "sha2",

	// Datetime
	"now": "now", "current_timestamp": "now", "localtimestamp": "now", "utc_timestamp": "now",
	"sysdate": "sysdate", "curdate": "curdate", "current_date": "curdate", "utc_date": "curdate",
	"curtime": "curtime", "current_time": "curtime", "utc_time": "curtime",
	"date": "date", "time": "time", "timestamp": "timestamp", "datetime": "datetime",
	"addtime": "addtime", "subtime": "subtime", "convert_tz": "convert_tz",
	"date_format": "date_format", "time_format": "time_format",
	"strftime": "strftime", "str_to_date": "str_to_date",
	"datediff": "datediff", "timediff": "timediff",
	"timestampadd": "timestampadd", "timestampdiff": "timestampdiff",
	"year": "year", "quarter": "quarter", "month": "month", "day": "day",
	"dayofmonth": "day", "dayofweek": "dayofweek", "weekday": "weekday",
	"dayofyear": "dayofyear", "hour": "hour", "minute": "minute",
	"minute_of_day": "minute_of_day", "second": "second", "microsecond": "microsecond",
	"to_days": "to_days", "to_seconds": "to_seconds", "time_to_sec": "time_to_sec",
	"dayname": "dayname", "monthname": "monthname", "last_day": "last_day",
	"week": "week", "yearweek": "yearweek", "from_days": "from_days",
	"from_unixtime": "from_unixtime", "to_timestamp": "from_unixtime",
	"makedate": "makedate", "maketime": "maketime",
	"period_add": "period_add", "period_diff": "period_diff",
	"sec_to_time": "sec_to_time", "unix_timestamp": "unix_timestamp",

	// IP
	"cidrmatch": "cidrmatch",

	// JSON
	"json": "json", "json_valid": "json_valid", "json_object": "json_object",
	"json_array": "json_array", "json_array_length": "json_array_length",
	"json_extract": "json_extract", "json_delete": "json_delete",
	"json_set": "json_set", "json_append": "json_append",
	"json_extend": "json_extend", "json_keys": "json_keys",

	// Collection
	"array": "array", "array_length": "array_length", "cardinality": "array_length",
	"split": "split", "string_to_array": "split",
	"mvjoin": "mvjoin", "array_to_string": "mvjoin",
	"mvappend": "mvappend", "mvdedup": "mvdedup", "mvfind": "mvfind",
	"mvindex": "mvindex", "mvzip": "mvzip",

	// System
	"typeof": "typeof", "pg_typeof": "typeof",
}

// aggregateFuncs lists lowercase SQL aggregate function names.
var aggregateFuncs = map[string]string{
	"count":                 "count",
	"sum":                   "sum",
	"avg":                   "avg",
	"mean":                  "avg",
	"min":                   "min",
	"max":                   "max",
	"var_samp":              "var_samp",
	"variance":              "var_samp",
	"var_pop":               "var_pop",
	"stddev_samp":           "stddev_samp",
	"stddev":                "stddev_samp",
	"std":                   "stddev_samp",
	"stddev_pop":            "stddev_pop",
	"distinct_count":        "distinct_count",
	"dc":                    "distinct_count",
	"uniqexact":             "distinct_count",
	"distinct_count_approx": "distinct_count_approx",
	"approx_count_distinct": "distinct_count_approx",
	"uniq":                  "distinct_count_approx",
	"uniqhll12":             "distinct_count_approx",
	"uniqcombined":          "distinct_count_approx",
	"earliest":              "earliest",
	"arg_min":               "earliest",
	"latest":                "latest",
	"arg_max":               "latest",
	"first":                 "first",
	"any":                   "first",
	"any_value":             "first",
	"last":                  "last",
	"take":                  "take",
	"list":                  "list",
	"array_agg":             "list",
	"values":                "values",
	"median":                "percentile",
	"percentile":            "percentile",
	"percentile_approx":     "percentile",
	"percentile_cont":       "percentile",
	"percentile_disc":       "percentile",
	"quantile":              "percentile",
	"quantileexact":         "percentile",
	"quantiletdigest":       "percentile",
	"approx_quantile":       "percentile",
	"quantiles":             "percentile",
}

// windowOnlyFuncs lists lowercase SQL window-only function names.
var windowOnlyFuncs = map[string]string{
	"row_number":  "row_number",
	"rank":        "rank",
	"dense_rank":  "dense_rank",
	"ntile":       "ntile",
	"lag":         "lag",
	"lead":        "lead",
	"first_value": "first_value",
	"last_value":  "last_value",
}

func isAggregateName(name string) bool {
	_, ok := aggregateFuncs[strings.ToLower(name)]
	return ok
}

func isWindowOnlyName(name string) bool {
	_, ok := windowOnlyFuncs[strings.ToLower(name)]
	return ok
}

// lowerScalarCall lowers a non-aggregate, non-window SQL function call.
func (b *exprBinder) lowerScalarCall(n *ast.CallExpr) (ir.Expr, error) {
	// ParadeDB / SereneDB score helper: pdb.score(id) -> float placeholder until #202.
	if qual := n.Qualifier(); len(qual) > 0 {
		qname := strings.ToLower(joinIdentParts(qual))
		lname := strings.ToLower(n.Name)
		if (qname == "pdb" || qname == "paradedb") && lname == "score" {
			return ir.FloatLit(0.0), nil
		}
		return nil, unsupportedFunction(n, "unknown qualified function %s.%s", joinIdentParts(qual), n.Name)
	}

	lname := strings.ToLower(n.Name)
	switch lname {
	case "version":
		if _, err := b.bindArgs(n, n.Args, 0, 0); err != nil {
			return nil, err
		}
		return ir.StringLit(buildinfo.Version), nil

	case "nullif":
		args, err := b.bindArgs(n, n.Args, 2, 2)
		if err != nil {
			return nil, err
		}
		eq := &ir.Binary{Op: ir.OpEq, L: args[0], R: args[1], T: ir.Bool}
		return &ir.Case{Whens: []ir.When{{Cond: eq, Then: ir.NullLit()}}, Else: args[0], T: args[0].Type()}, nil

	case "if":
		args, err := b.bindArgs(n, n.Args, 3, 3)
		if err != nil {
			return nil, err
		}
		if err := requireBool(n.Args[0], args[0]); err != nil {
			return nil, err
		}
		t := ir.Unify(args[1].Type(), args[2].Type())
		return &ir.Case{Whens: []ir.When{{Cond: args[0], Then: args[1]}}, Else: args[2], T: t}, nil

	case "ilike":
		args, err := b.bindArgs(n, n.Args, 2, 2)
		if err != nil {
			return nil, err
		}
		return b.checkedCall(n, "like", []ir.Expr{args[0], args[1], ir.BoolLit(false)})

	case "like":
		args, err := b.bindArgs(n, n.Args, 2, 3)
		if err != nil {
			return nil, err
		}
		if len(args) == 2 {
			args = append(args, ir.BoolLit(true))
		}
		return b.checkedCall(n, "like", args)

	case "date_trunc":
		return b.lowerDateTrunc(n)

	case "time_bucket":
		return b.lowerTimeBucket(n)

	case "date_part":
		args, err := b.bindArgs(n, n.Args, 2, 2)
		if err != nil {
			return nil, err
		}
		unit, ok := constString(args[0])
		if !ok {
			return nil, semanticErr(n.Args[0], "date_part: unit must be a string literal")
		}
		return b.checkedCall(n, "extract", []ir.Expr{ir.StringLit(strings.ToLower(unit)), args[1]})

	case "extract":
		args, err := b.bindArgs(n, n.Args, 2, 2)
		if err != nil {
			return nil, err
		}
		unit, ok := constString(args[0])
		if !ok {
			return nil, semanticErr(n.Args[0], "extract: unit must be a string literal")
		}
		return b.checkedCall(n, "extract", []ir.Expr{ir.StringLit(strings.ToLower(unit)), args[1]})

	case "strpos", "instr":
		args, err := b.bindArgs(n, n.Args, 2, 2)
		if err != nil {
			return nil, err
		}
		// SQL strpos(str, sub) has reversed argument order from IR locate(sub, str).
		return b.checkedCall(n, "locate", []ir.Expr{args[1], args[0]})

	case "replace":
		args, err := b.bindArgs(n, n.Args, 3, 3)
		if err != nil {
			return nil, err
		}
		oldStr, ok1 := constString(args[1])
		newStr, ok2 := constString(args[2])
		if !ok1 || !ok2 {
			return nil, semanticErr(n, "replace: pattern and replacement must be string literals")
		}
		// Escape regex metacharacters and replacement backreferences for literal replace.
		pat := regexp.QuoteMeta(oldStr)
		repl := strings.ReplaceAll(strings.ReplaceAll(newStr, `\`, `\\`), `$`, `\$`)
		return b.checkedCall(n, "regexp_replace", []ir.Expr{args[0], ir.StringLit(pat), ir.StringLit(repl)})

	case "json_extract_string", "json_value":
		args, err := b.bindArgs(n, n.Args, 2, -1)
		if err != nil {
			return nil, err
		}
		call, err := b.checkedCall(n, "json_extract", args)
		if err != nil {
			return nil, err
		}
		return &ir.Cast{X: call, To: ir.String}, nil

	case "date_add", "date_sub":
		return b.lowerDateAddSub(n, lname == "date_sub")

	case "not_null", "isnotnull":
		args, err := b.bindArgs(n, n.Args, 1, 1)
		if err != nil {
			return nil, err
		}
		call, err := b.checkedCall(n, "is_null", args)
		if err != nil {
			return nil, err
		}
		return &ir.Unary{Op: ir.OpNot, X: call, T: ir.Bool}, nil
	}

	if irName, ok := directScalarFuncs[lname]; ok {
		args, err := b.bindArgs(n, n.Args, 0, -1)
		if err != nil {
			return nil, err
		}
		return b.checkedCall(n, irName, args)
	}

	if isAggregateName(lname) {
		return nil, semanticErr(n, "aggregate function %s is not allowed in this context", n.Name)
	}
	if isWindowOnlyName(lname) {
		return nil, semanticErr(n, "window function %s requires an OVER clause", n.Name)
	}
	return nil, unsupportedFunction(n, "unknown SQL function %s", n.Name)
}

// lowerDateTrunc lowers DATE_TRUNC('minute', ts) onto ir.time_bucket(ts, 1, "m").
func (b *exprBinder) lowerDateTrunc(n *ast.CallExpr) (ir.Expr, error) {
	args, err := b.bindArgs(n, n.Args, 2, 2)
	if err != nil {
		return nil, err
	}
	rawUnit, ok := constString(args[0])
	if !ok {
		return nil, semanticErr(n.Args[0], "date_trunc: unit must be a string literal")
	}
	unit, ok := mapBucketUnit(rawUnit)
	if !ok {
		return nil, semanticErr(n.Args[0], "date_trunc: unsupported unit %q", rawUnit)
	}
	return b.checkedCall(n, "time_bucket", []ir.Expr{args[1], ir.IntLit(1), ir.StringLit(unit)})
}

// lowerTimeBucket lowers time_bucket('1m', ts) or time_bucket(ts, 1, 'm') onto
// ir.time_bucket(ts, count, unit).
func (b *exprBinder) lowerTimeBucket(n *ast.CallExpr) (ir.Expr, error) {
	if len(n.Args) == 3 {
		args, err := b.bindArgs(n, n.Args, 3, 3)
		if err != nil {
			return nil, err
		}
		rawUnit, ok := constString(args[2])
		if !ok {
			return nil, semanticErr(n.Args[2], "time_bucket: unit must be a string literal")
		}
		unit, ok := mapBucketUnit(rawUnit)
		if !ok {
			return nil, semanticErr(n.Args[2], "time_bucket: unsupported unit %q", rawUnit)
		}
		return b.checkedCall(n, "time_bucket", []ir.Expr{args[0], args[1], ir.StringLit(unit)})
	}
	if len(n.Args) != 2 {
		return nil, typeErr(n, "time_bucket expects 2 or 3 arguments, got %d", len(n.Args))
	}
	ts, err := b.expr(n.Args[1])
	if err != nil {
		return nil, err
	}
	count, unit, err := parseBucketInterval(n.Args[0])
	if err != nil {
		return nil, err
	}
	return b.checkedCall(n, "time_bucket", []ir.Expr{ts, ir.IntLit(count), ir.StringLit(unit)})
}

func (b *exprBinder) lowerDateAddSub(n *ast.CallExpr, sub bool) (ir.Expr, error) {
	if len(n.Args) == 3 {
		args, err := b.bindArgs(n, n.Args, 3, 3)
		if err != nil {
			return nil, err
		}
		unitStr, ok := constString(args[0])
		if ok {
			// DuckDB/SQL form: date_add('day', 5, ts) or date_add(ts, 5, 'day')
			if cal, ok := mapCalendarUnit(unitStr); ok {
				amt := args[1]
				if sub {
					amt = &ir.Unary{Op: ir.OpNeg, X: amt, T: amt.Type()}
				}
				return b.checkedCall(n, "date_add", []ir.Expr{args[2], amt, ir.StringLit(cal)})
			}
		}
		unitStr, ok = constString(args[2])
		if !ok {
			return nil, semanticErr(n.Args[2], "date_add: unit must be a string literal")
		}
		cal, ok := mapCalendarUnit(unitStr)
		if !ok {
			return nil, semanticErr(n.Args[2], "date_add: unsupported unit %q", unitStr)
		}
		amt := args[1]
		if sub {
			amt = &ir.Unary{Op: ir.OpNeg, X: amt, T: amt.Type()}
		}
		return b.checkedCall(n, "date_add", []ir.Expr{args[0], amt, ir.StringLit(cal)})
	}
	if len(n.Args) == 2 {
		if iv, ok := n.Args[1].(*ast.IntervalLit); ok {
			ts, err := b.expr(n.Args[0])
			if err != nil {
				return nil, err
			}
			amt, unit, err := parseIntervalParts(iv)
			if err != nil {
				return nil, err
			}
			if sub {
				amt = -amt
			}
			return b.checkedCall(n, "date_add", []ir.Expr{ts, ir.IntLit(amt), ir.StringLit(unit)})
		}
	}
	return nil, typeErr(n, "%s expects (timestamp, interval) or (timestamp, n, unit)", n.Name)
}

func mapBucketUnit(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "ms", "millisecond", "milliseconds", "msec", "msecs":
		return "ms", true
	case "s", "sec", "secs", "second", "seconds":
		return "s", true
	case "m", "min", "mins", "minute", "minutes":
		return "m", true
	case "h", "hr", "hrs", "hour", "hours":
		return "h", true
	case "d", "day", "days":
		return "d", true
	case "w", "wk", "wks", "week", "weeks":
		return "w", true
	case "mon", "mons", "month", "months":
		return "mon", true
	case "q", "qtr", "qtrs", "quarter", "quarters":
		return "q", true
	case "y", "yr", "yrs", "year", "years":
		return "y", true
	default:
		return "", false
	}
}

func mapCalendarUnit(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "us", "microsecond", "microseconds":
		return "microsecond", true
	case "ms", "millisecond", "milliseconds":
		return "millisecond", true
	case "s", "sec", "secs", "second", "seconds":
		return "second", true
	case "m", "min", "mins", "minute", "minutes":
		return "minute", true
	case "h", "hr", "hrs", "hour", "hours":
		return "hour", true
	case "d", "day", "days":
		return "day", true
	case "w", "wk", "wks", "week", "weeks":
		return "week", true
	case "mon", "mons", "month", "months":
		return "month", true
	case "q", "qtr", "qtrs", "quarter", "quarters":
		return "quarter", true
	case "y", "yr", "yrs", "year", "years":
		return "year", true
	default:
		return "", false
	}
}

func parseBucketInterval(e ast.Expr) (int64, string, error) {
	switch x := e.(type) {
	case *ast.StringLit:
		return parseDurationString(e, x.Value)
	case *ast.IntervalLit:
		n, calUnit, err := parseIntervalParts(x)
		if err != nil {
			return 0, "", err
		}
		if n <= 0 {
			return 0, "", semanticErr(e, "time_bucket: interval must be positive")
		}
		u, ok := mapBucketUnit(calUnit)
		if !ok {
			return 0, "", semanticErr(e, "time_bucket: unsupported interval unit %q", calUnit)
		}
		return n, u, nil
	default:
		return 0, "", semanticErr(e, "time_bucket: first argument must be a constant duration string or INTERVAL")
	}
}

func parseDurationString(n spannable, raw string) (int64, string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, "", semanticErr(n, "time_bucket: empty duration string")
	}
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i == 0 || i == len(s) {
		return 0, "", semanticErr(n, "time_bucket: invalid duration %q", raw)
	}
	count, err := strconv.ParseInt(s[:i], 10, 64)
	if err != nil || count <= 0 {
		return 0, "", semanticErr(n, "time_bucket: duration count must be a positive integer")
	}
	unit, ok := mapBucketUnit(s[i:])
	if !ok {
		return 0, "", semanticErr(n, "time_bucket: unsupported duration unit %q", strings.TrimSpace(s[i:]))
	}
	return count, unit, nil
}

func parseIntervalParts(iv *ast.IntervalLit) (int64, string, error) {
	var amt int64
	unit := iv.Unit
	switch v := iv.Value.(type) {
	case *ast.IntLit:
		amt = v.Value
	case *ast.UnaryExpr:
		if v.Op == ast.UnaryMinus {
			if il, ok := v.Expr.(*ast.IntLit); ok {
				amt = -il.Value
			} else {
				return 0, "", semanticErr(iv, "interval value must be an integer or string literal")
			}
		} else if v.Op == ast.UnaryPlus {
			if il, ok := v.Expr.(*ast.IntLit); ok {
				amt = il.Value
			} else {
				return 0, "", semanticErr(iv, "interval value must be an integer or string literal")
			}
		} else {
			return 0, "", semanticErr(iv, "interval value must be an integer or string literal")
		}
	case *ast.StringLit:
		text := strings.TrimSpace(v.Value)
		if unit == "" {
			// Split "5 minutes" or "5m"
			fields := strings.Fields(text)
			if len(fields) == 2 {
				n, err := strconv.ParseInt(fields[0], 10, 64)
				if err != nil {
					return 0, "", semanticErr(iv, "invalid interval %q", v.Value)
				}
				amt = n
				unit = fields[1]
			} else if len(fields) == 1 {
				sign := int64(1)
				s := fields[0]
				if strings.HasPrefix(s, "-") {
					sign = -1
					s = s[1:]
				} else if strings.HasPrefix(s, "+") {
					s = s[1:]
				}
				i := 0
				for i < len(s) && s[i] >= '0' && s[i] <= '9' {
					i++
				}
				if i == 0 || i == len(s) {
					return 0, "", semanticErr(iv, "invalid interval %q", v.Value)
				}
				n, err := strconv.ParseInt(s[:i], 10, 64)
				if err != nil {
					return 0, "", semanticErr(iv, "invalid interval %q", v.Value)
				}
				amt = sign * n
				unit = s[i:]
			} else {
				return 0, "", semanticErr(iv, "invalid interval %q", v.Value)
			}
		} else {
			n, err := strconv.ParseInt(text, 10, 64)
			if err != nil {
				return 0, "", semanticErr(iv, "invalid interval value %q", v.Value)
			}
			amt = n
		}
	default:
		return 0, "", semanticErr(iv, "interval value must be a constant")
	}
	cal, ok := mapCalendarUnit(unit)
	if !ok {
		return 0, "", semanticErr(iv, "unsupported interval unit %q", unit)
	}
	return amt, cal, nil
}

func fixedIntervalDuration(amt int64, calUnit string) (time.Duration, bool) {
	switch calUnit {
	case "microsecond":
		return time.Duration(amt) * time.Microsecond, true
	case "millisecond":
		return time.Duration(amt) * time.Millisecond, true
	case "second":
		return time.Duration(amt) * time.Second, true
	case "minute":
		return time.Duration(amt) * time.Minute, true
	case "hour":
		return time.Duration(amt) * time.Hour, true
	case "day":
		return time.Duration(amt) * 24 * time.Hour, true
	case "week":
		return time.Duration(amt) * 7 * 24 * time.Hour, true
	default:
		return 0, false
	}
}

func mapSQLType(t ast.TypeName) (ir.Type, error) {
	name := strings.ToUpper(strings.TrimSpace(t.Name))
	var base ir.Type
	switch name {
	case "INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "INT2", "INT4", "INT8",
		"INT32", "INT64", "SIGNED", "UINT8", "UINT16", "UINT32", "UINT64", "HUGEINT":
		base = ir.Int
	case "FLOAT", "FLOAT4", "FLOAT8", "FLOAT32", "FLOAT64", "DOUBLE", "DOUBLE PRECISION",
		"REAL", "DECIMAL", "NUMERIC":
		base = ir.Float
	case "STRING", "TEXT", "VARCHAR", "CHAR", "CHARACTER", "CHARACTER VARYING", "NVARCHAR", "UUID":
		base = ir.String
	case "BOOL", "BOOLEAN":
		base = ir.Bool
	case "TIMESTAMP", "TIMESTAMPTZ", "TIMESTAMP_NS", "TIMESTAMP_MS", "TIMESTAMP_US", "TIMESTAMP_S",
		"TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITHOUT TIME ZONE", "DATETIME", "DATE":
		base = ir.Timestamp
	case "TIME", "TIME WITH TIME ZONE", "TIME WITHOUT TIME ZONE", "INTERVAL", "DURATION":
		base = ir.Duration
	case "JSON", "JSONB", "VARIANT", "ANY":
		base = ir.Any
	case "OBJECT", "MAP", "STRUCT":
		base = ir.Object
	default:
		return ir.Any, errPos(ErrType, t.Start, t.End, "unsupported SQL type %s", t.Name)
	}
	if t.Array {
		return ir.ArrayOf(base), nil
	}
	return base, nil
}

// lowerAggCall lowers a SQL aggregate *ast.CallExpr into an *ir.AggCall.
func (b *exprBinder) lowerAggCall(n *ast.CallExpr) (*ir.AggCall, error) {
	lname := strings.ToLower(n.Name)

	var filterExpr ir.Expr
	if f := n.Filter(); f != nil {
		var err error
		filterExpr, err = b.expr(f)
		if err != nil {
			return nil, err
		}
		if err := requireBool(f, filterExpr); err != nil {
			return nil, err
		}
	}

	switch lname {
	case "count":
		if n.Distinct {
			if len(n.Args) != 1 {
				return nil, typeErr(n, "count(DISTINCT ...) expects 1 argument, got %d", len(n.Args))
			}
			arg, err := b.expr(n.Args[0])
			if err != nil {
				return nil, err
			}
			call, err := b.checkedAgg(n, "distinct_count", []ir.Expr{arg})
			if err != nil {
				return nil, err
			}
			call.Filter = filterExpr
			return call, nil
		}
		if len(n.Args) == 0 {
			call, err := b.checkedAgg(n, "count", nil)
			if err != nil {
				return nil, err
			}
			call.Filter = filterExpr
			return call, nil
		}
		if len(n.Args) > 1 {
			return nil, typeErr(n, "count expects at most 1 argument, got %d", len(n.Args))
		}
		if _, isStar := n.Args[0].(*ast.StarExpr); isStar {
			call, err := b.checkedAgg(n, "count", nil)
			if err != nil {
				return nil, err
			}
			call.Filter = filterExpr
			return call, nil
		}
		// Non-null constant literal in COUNT(1) counts every row.
		if isNonNullConstLit(n.Args[0]) {
			call, err := b.checkedAgg(n, "count", nil)
			if err != nil {
				return nil, err
			}
			call.Filter = filterExpr
			return call, nil
		}
		arg, err := b.expr(n.Args[0])
		if err != nil {
			return nil, err
		}
		call, err := b.checkedAgg(n, "count", []ir.Expr{arg})
		if err != nil {
			return nil, err
		}
		call.Filter = filterExpr
		return call, nil

	case "median":
		args, err := b.bindArgs(n, n.Args, 1, 1)
		if err != nil {
			return nil, err
		}
		call, err := b.checkedAgg(n, "percentile", []ir.Expr{args[0], ir.FloatLit(50.0)})
		if err != nil {
			return nil, err
		}
		call.Filter = filterExpr
		return call, nil

	case "percentile_cont", "percentile_disc":
		if !n.WithinGroup() || len(n.OrderBy()) != 1 {
			return nil, semanticErr(n, "%s requires WITHIN GROUP (ORDER BY expr)", n.Name)
		}
		if len(n.Args) != 1 {
			return nil, typeErr(n, "%s expects 1 quantile argument", n.Name)
		}
		q, err := b.constQuantile(n.Args[0])
		if err != nil {
			return nil, err
		}
		target, err := b.expr(n.OrderBy()[0].Expr)
		if err != nil {
			return nil, err
		}
		call, err := b.checkedAgg(n, "percentile", []ir.Expr{target, ir.FloatLit(q * 100.0)})
		if err != nil {
			return nil, err
		}
		call.Filter = filterExpr
		return call, nil

	case "approx_quantile", "quantile", "quantileexact", "quantiletdigest":
		if len(n.Args) != 2 {
			return nil, typeErr(n, "%s expects 2 arguments (expr, quantile)", n.Name)
		}
		target, err := b.expr(n.Args[0])
		if err != nil {
			return nil, err
		}
		q, err := b.constQuantile(n.Args[1])
		if err != nil {
			return nil, err
		}
		call, err := b.checkedAgg(n, "percentile", []ir.Expr{target, ir.FloatLit(q * 100.0)})
		if err != nil {
			return nil, err
		}
		call.Filter = filterExpr
		return call, nil

	case "percentile", "percentile_approx":
		if len(n.Args) != 2 {
			return nil, typeErr(n, "%s expects 2 arguments (expr, percent)", n.Name)
		}
		target, err := b.expr(n.Args[0])
		if err != nil {
			return nil, err
		}
		pct, err := b.constFloat(n.Args[1])
		if err != nil || pct < 0 || pct > 100 {
			return nil, typeErr(n.Args[1], "%s: percent must be a number in [0, 100]", n.Name)
		}
		call, err := b.checkedAgg(n, "percentile", []ir.Expr{target, ir.FloatLit(pct)})
		if err != nil {
			return nil, err
		}
		call.Filter = filterExpr
		return call, nil

	case "take":
		args, err := b.bindArgs(n, n.Args, 1, 2)
		if err != nil {
			return nil, err
		}
		if len(args) == 1 {
			args = append(args, ir.IntLit(10))
		}
		call, err := b.checkedAgg(n, "take", args)
		if err != nil {
			return nil, err
		}
		call.Filter = filterExpr
		return call, nil
	}

	irName, ok := aggregateFuncs[lname]
	if !ok {
		return nil, unsupportedFunction(n, "unknown aggregate function %s", n.Name)
	}
	if n.Distinct {
		return nil, unsupportedFeature(n, "%s(DISTINCT ...) is not supported; use COUNT(DISTINCT ...)", n.Name)
	}
	args, err := b.bindArgs(n, n.Args, 0, -1)
	if err != nil {
		return nil, err
	}
	if (irName == "earliest" || irName == "latest") && len(args) == 1 {
		args = append(args, &ir.FieldRef{Name: ir.TimeColumn, T: ir.Timestamp})
	}
	call, err := b.checkedAgg(n, irName, args)
	if err != nil {
		return nil, err
	}
	call.Filter = filterExpr
	return call, nil
}

// lowerParamAggCall lowers ClickHouse-style parametric aggregates such as
// quantile(0.99)(x). quantiles(q1, q2)(x) is expanded by the expression binder.
func (b *exprBinder) lowerParamAggCall(n *ast.ParamCallExpr) (*ir.AggCall, error) {
	lname := strings.ToLower(n.Name)
	switch lname {
	case "quantile", "quantileexact", "quantiletdigest":
		if len(n.Params) != 1 {
			return nil, typeErr(n, "%s expects 1 quantile parameter, got %d", n.Name, len(n.Params))
		}
		if len(n.Args) != 1 {
			return nil, typeErr(n, "%s expects 1 value argument, got %d", n.Name, len(n.Args))
		}
		q, err := b.constQuantile(n.Params[0])
		if err != nil {
			return nil, err
		}
		target, err := b.expr(n.Args[0])
		if err != nil {
			return nil, err
		}
		call, err := b.checkedAgg(n, "percentile", []ir.Expr{target, ir.FloatLit(q * 100.0)})
		if err != nil {
			return nil, err
		}
		if n.Filter != nil {
			f, err := b.expr(n.Filter)
			if err != nil {
				return nil, err
			}
			if err := requireBool(n.Filter, f); err != nil {
				return nil, err
			}
			call.Filter = f
		}
		return call, nil
	default:
		return nil, unsupportedFunction(n, "unknown parametric aggregate %s", n.Name)
	}
}

// lowerWindowFuncCall lowers the function inside a WindowExpr (either a
// window-only function like row_number/lag/lead or any aggregate function).
func (b *exprBinder) lowerWindowFuncCall(w *ast.WindowExpr) (*ir.AggCall, error) {
	switch c := w.Call.(type) {
	case *ast.CallExpr:
		lname := strings.ToLower(c.Name)
		if irName, ok := windowOnlyFuncs[lname]; ok {
			if c.Filter() != nil {
				return nil, semanticErr(c, "window function %s does not support FILTER", c.Name)
			}
			args, err := b.bindArgs(c, c.Args, 0, -1)
			if err != nil {
				return nil, err
			}
			return b.checkedWindow(c, irName, args)
		}
		return b.lowerAggCall(c)
	case *ast.ParamCallExpr:
		return b.lowerParamAggCall(c)
	default:
		return nil, semanticErr(w, "invalid window function call")
	}
}

func (b *exprBinder) constQuantile(e ast.Expr) (float64, error) {
	q, err := b.constFloat(e)
	if err != nil || q < 0 || q > 1 {
		return 0, typeErr(e, "quantile parameter must be a constant number in [0, 1]")
	}
	return q, nil
}

func (b *exprBinder) constFloat(e ast.Expr) (float64, error) {
	switch x := e.(type) {
	case *ast.IntLit:
		return float64(x.Value), nil
	case *ast.FloatLit:
		return x.Value, nil
	case *ast.UnaryExpr:
		v, err := b.constFloat(x.Expr)
		if err != nil {
			return 0, err
		}
		if x.Op == ast.UnaryMinus {
			return -v, nil
		}
		if x.Op == ast.UnaryPlus {
			return v, nil
		}
	}
	return 0, typeErr(e, "expected a constant number")
}

func isNonNullConstLit(e ast.Expr) bool {
	switch e.(type) {
	case *ast.IntLit, *ast.FloatLit, *ast.StringLit, *ast.BoolLit:
		return true
	}
	return false
}

func constString(e ir.Expr) (string, bool) {
	lit, ok := e.(*ir.Literal)
	if !ok {
		return "", false
	}
	s, ok := lit.V.(string)
	return s, ok
}

func (b *exprBinder) bindArgs(n spannable, raw []ast.Expr, minArgs, maxArgs int) ([]ir.Expr, error) {
	if len(raw) < minArgs || (maxArgs >= 0 && len(raw) > maxArgs) {
		return nil, typeErr(n, "wrong number of arguments: got %d", len(raw))
	}
	out := make([]ir.Expr, len(raw))
	for i, a := range raw {
		e, err := b.expr(a)
		if err != nil {
			return nil, err
		}
		out[i] = e
	}
	return out, nil
}

func (b *exprBinder) checkedCall(n spannable, name string, args []ir.Expr) (ir.Expr, error) {
	f := ir.MustFunc(name)
	types := make([]ir.Type, len(args))
	for i, a := range args {
		types[i] = a.Type()
		if prm, ok := f.ParamFor(i); ok && prm.Const {
			if _, lit := a.(*ir.Literal); !lit {
				return nil, semanticErr(n, "%s: argument %d must be a constant", name, i+1)
			}
		}
	}
	t, err := f.Check(types)
	if err != nil {
		return nil, typeErr(n, "%v", err)
	}
	return &ir.Call{Func: f, Args: args, T: t}, nil
}

func (b *exprBinder) checkedAgg(n spannable, name string, args []ir.Expr) (*ir.AggCall, error) {
	f := ir.MustFunc(name)
	types := make([]ir.Type, len(args))
	for i, a := range args {
		types[i] = a.Type()
		if prm, ok := f.ParamFor(i); ok && prm.Const {
			if _, lit := a.(*ir.Literal); !lit {
				return nil, semanticErr(n, "%s: argument %d must be a constant", name, i+1)
			}
		}
	}
	t, err := f.Check(types)
	if err != nil {
		return nil, typeErr(n, "%v", err)
	}
	return &ir.AggCall{Func: f, Args: args, T: t}, nil
}

func (b *exprBinder) checkedWindow(n spannable, name string, args []ir.Expr) (*ir.AggCall, error) {
	return b.checkedAgg(n, name, args)
}

// FuncCatalogEntry describes a function supported by the SQL frontend for
// catalog introspection (system.functions).
type FuncCatalogEntry struct {
	Name        string
	IR          string
	Category    string // "scalar", "aggregate", "window", "table"
	Description string
}

// Functions returns all functions registered in the SQL frontend, including
// scalar aliases/lowerings, aggregates, window functions, and table functions.
func Functions() []FuncCatalogEntry {
	out := make([]FuncCatalogEntry, 0, len(directScalarFuncs)+len(aggregateFuncs)+len(windowOnlyFuncs)+24)
	for name, irName := range directScalarFuncs {
		desc := ""
		if f, ok := ir.LookupFunc(irName); ok {
			desc = f.Doc
		}
		out = append(out, FuncCatalogEntry{
			Name:        name,
			IR:          irName,
			Category:    "scalar",
			Description: desc,
		})
	}
	loweredScalars := []struct {
		name, irName, desc string
	}{
		{"version", "", "Return the LynxDB server version string."},
		{"nullif", "", "Return null when the first and second arguments are equal, otherwise the first argument."},
		{"if", "", "Return the second argument when the condition is true, otherwise the third argument."},
		{"ilike", "like", "Case-insensitive SQL LIKE pattern match."},
		{"like", "like", "Case-sensitive SQL LIKE pattern match."},
		{"date_trunc", "time_bucket", "Truncate a timestamp to the specified calendar or time unit."},
		{"time_bucket", "time_bucket", "Bucket a timestamp into fixed-width intervals."},
		{"date_part", "extract", "Extract a calendar or time field from a timestamp."},
		{"extract", "extract", "Extract a calendar or time field from a timestamp."},
		{"strpos", "locate", "Return the 1-based position of a substring within a string."},
		{"instr", "locate", "Return the 1-based position of a substring within a string."},
		{"replace", "regexp_replace", "Replace all occurrences of a literal substring."},
		{"json_extract_string", "json_extract", "Extract a JSON path value as a string."},
		{"json_value", "json_extract", "Extract a scalar JSON path value as a string."},
		{"date_add", "timestampadd", "Add an interval to a date or timestamp."},
		{"date_sub", "timestampadd", "Subtract an interval from a date or timestamp."},
		{"not_null", "is_null", "Report whether an expression is non-null."},
		{"isnotnull", "is_null", "Report whether an expression is non-null."},
	}
	for _, ls := range loweredScalars {
		desc := ls.desc
		if desc == "" && ls.irName != "" {
			if f, ok := ir.LookupFunc(ls.irName); ok {
				desc = f.Doc
			}
		}
		out = append(out, FuncCatalogEntry{
			Name:        ls.name,
			IR:          ls.irName,
			Category:    "scalar",
			Description: desc,
		})
	}
	for name, irName := range aggregateFuncs {
		desc := ""
		if f, ok := ir.LookupFunc(irName); ok {
			desc = f.Doc
		}
		out = append(out, FuncCatalogEntry{
			Name:        name,
			IR:          irName,
			Category:    "aggregate",
			Description: desc,
		})
	}
	for name, irName := range windowOnlyFuncs {
		desc := ""
		if f, ok := ir.LookupFunc(irName); ok {
			desc = f.Doc
		}
		out = append(out, FuncCatalogEntry{
			Name:        name,
			IR:          irName,
			Category:    "window",
			Description: desc,
		})
	}
	tableFuncs := []struct {
		name, desc string
	}{
		{"s3", "Scan Parquet or NDJSON objects from an S3 URI."},
		{"parquet", "Scan local or remote Apache Parquet files."},
		{"iceberg", "Scan an Apache Iceberg v2/v3 table from S3 or a REST catalog."},
		{"ndjson", "Scan newline-delimited JSON files."},
	}
	for _, tf := range tableFuncs {
		out = append(out, FuncCatalogEntry{
			Name:        tf.name,
			Category:    "table",
			Description: tf.desc,
		})
	}

	return out
}
