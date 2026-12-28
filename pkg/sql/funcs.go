package sql

import (
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/buildinfo"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ppl/grok"
	"github.com/lynxbase/lynxdb/pkg/sql/ast"
)

// defaultLogPatternRegex masks UUIDs, IPv4 addresses, hex literals, and
// numeric tokens (including values with unit suffixes like 450ms) with <*>
// for log template clustering.
const defaultLogPatternRegex = `[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}|(?:\d{1,3}\.){3}\d{1,3}|0[xX][0-9a-fA-F]+|\b\d+(?:\.\d+)?`

// namedGroupCompatRe rewrites Perl/PCRE (?<name>...) to RE2 (?P<name>...).
var namedGroupCompatRe = regexp.MustCompile(`\(\?<([A-Za-z_][A-Za-z0-9_]*)>`)

func normalizeNamedGroups(pat string) string {
	return namedGroupCompatRe.ReplaceAllString(pat, "(?P<$1>")
}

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
	"regexp_match": "regexp_match", "regexp_matches": "regexp_match", "regexp_like": "regexp_match",
	"regexp_replace": "regexp_replace", "regexp_replace_first": "regexp_replace_first",
	"wildcard_replace": "wildcard_replace",
	"contains":         "contains",
	"starts_with":      "starts_with", "startswith": "starts_with",
	"ends_with": "ends_with", "endswith": "ends_with",
	"split_part": "split_part",
	"lpad":       "lpad", "rpad": "rpad", "repeat": "repeat",
	"url_protocol": "url_protocol", "protocol": "url_protocol",
	"url_host": "url_host", "domain": "url_host",
	"url_path": "url_path", "path": "url_path",
	"url_query": "url_query", "querystring": "url_query",
	"url_param": "url_param", "extracturlparameter": "url_param",

	// Condition
	"coalesce": "coalesce", "ifnull": "coalesce", "nvl": "coalesce",
	"is_null": "is_null", "isnull": "is_null",
	"is_empty": "is_empty", "empty": "is_empty", "is_blank": "is_blank",

	// Conversion & crypto
	"tostring": "tostring", "tonumber": "tonumber", "parse_json": "parse_json",
	"convert_auto": "convert_auto", "convert_num": "convert_num",
	"rmcomma": "rmcomma", "rmunit": "rmunit", "memk": "memk",
	"dur2sec": "dur2sec", "parse_duration": "dur2sec",
	"mstime": "mstime", "ctime": "ctime", "mktime": "mktime",
	"format_bytes": "format_bytes", "formatreadablesize": "format_bytes",
	"md5": "md5", "sha1": "sha1", "sha2": "sha2",

	// Datetime
	"now": "now", "current_timestamp": "now", "localtimestamp": "now", "utc_timestamp": "now",
	"sysdate": "sysdate", "curdate": "curdate", "current_date": "curdate", "utc_date": "curdate",
	"curtime": "curtime", "current_time": "curtime", "utc_time": "curtime",
	"date": "date", "time": "time", "timestamp": "timestamp", "datetime": "datetime",
	"addtime": "addtime", "subtime": "subtime", "convert_tz": "convert_tz",
	"date_format": "date_format", "time_format": "time_format",
	"strftime": "strftime", "str_to_date": "str_to_date", "get_format": "get_format",
	"timediff":     "timediff",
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
	"sec_to_time":    "sec_to_time",
	"unix_timestamp": "unix_timestamp", "epoch": "unix_timestamp", "tounixtimestamp": "unix_timestamp",

	// Bucketing
	"num_bucket": "num_bucket", "width_bucket": "width_bucket",

	// IP
	"cidrmatch": "cidrmatch", "isipaddressinrange": "cidrmatch",
	"is_ipv4": "is_ipv4", "isipv4string": "is_ipv4",
	"is_ipv6": "is_ipv6", "isipv6string": "is_ipv6",
	"is_private_ip": "is_private_ip",
	"ipv4_to_int":   "ipv4_to_int", "ipv4stringtonum": "ipv4_to_int",
	"int_to_ipv4": "int_to_ipv4", "ipv4numtostring": "int_to_ipv4",

	// JSON
	"json": "json", "json_valid": "json_valid", "json_object": "json_object",
	"json_array": "json_array", "json_array_length": "json_array_length",
	"json_extract": "json_extract", "json_delete": "json_delete",
	"json_set": "json_set", "json_append": "json_append",
	"json_extend": "json_extend", "json_keys": "json_keys",

	// Collection
	"array": "array", "array_length": "array_length", "cardinality": "array_length", "mvcount": "array_length",
	"split": "split", "string_to_array": "split", "string_split": "split",
	"mvjoin": "mvjoin", "array_to_string": "mvjoin", "array_join": "mvjoin",
	"mvappend": "mvappend", "mvdedup": "mvdedup", "array_distinct": "mvdedup",
	"mvfind": "mvfind", "mvindex": "mvindex", "mvzip": "mvzip",
	"array_contains": "array_contains", "has": "array_contains",
	"array_position": "array_position", "indexof": "array_position",
	"array_slice": "array_slice",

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
	"estdc":                 "distinct_count_approx",
	"uniq":                  "distinct_count_approx",
	"uniqhll12":             "distinct_count_approx",
	"uniqcombined":          "distinct_count_approx",
	"earliest":              "earliest",
	"arg_min":               "arg_min",
	"argmin":                "arg_min",
	"latest":                "latest",
	"arg_max":               "arg_max",
	"argmax":                "arg_max",
	"first":                 "first",
	"any":                   "first",
	"any_value":             "first",
	"last":                  "last",
	"take":                  "take",
	"list":                  "list",
	"array_agg":             "list",
	"values":                "values",
	"string_agg":            "list",
	"group_concat":          "list",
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
	// Splunk-style percentile shorthands
	"p50":    "percentile",
	"p75":    "percentile",
	"p90":    "percentile",
	"p95":    "percentile",
	"p99":    "percentile",
	"p995":   "percentile",
	"p99_5":  "percentile",
	"p999":   "percentile",
	"p99_9":  "percentile",
	"p99_99": "percentile",
	// ClickHouse-style conditional *If aggregates
	"countif":      "count",
	"count_if":     "count",
	"sumif":        "sum",
	"avgif":        "avg",
	"minif":        "min",
	"maxif":        "max",
	"uniqif":       "distinct_count_approx",
	"uniqexactif":  "distinct_count",
	"dcif":         "distinct_count",
	"stddevif":     "stddev_samp",
	"stddevsampif": "stddev_samp",
	"stddevpopif":  "stddev_pop",
	"varsampif":    "var_samp",
	"varpopif":     "var_pop",
	"medianif":     "percentile",
	"anyif":        "first",
	"firstif":      "first",
	"lastif":       "last",
	"p50if":        "percentile",
	"p75if":        "percentile",
	"p90if":        "percentile",
	"p95if":        "percentile",
	"p99if":        "percentile",
	"p999if":       "percentile",
}

// percentileShorthands maps Splunk-style pNN function names to percentages in [0, 100].
var percentileShorthands = map[string]float64{
	"p50":    50,
	"p75":    75,
	"p90":    90,
	"p95":    95,
	"p99":    99,
	"p995":   99.5,
	"p99_5":  99.5,
	"p999":   99.9,
	"p99_9":  99.9,
	"p99_99": 99.99,
}

// windowOnlyFuncs lists lowercase SQL window-only function names.
var windowOnlyFuncs = map[string]string{
	"row_number":          "row_number",
	"rank":                "rank",
	"dense_rank":          "dense_rank",
	"percent_rank":        "percent_rank",
	"cume_dist":           "cume_dist",
	"ntile":               "ntile",
	"lag":                 "lag",
	"lead":                "lead",
	"first_value":         "first_value",
	"last_value":          "last_value",
	"nth_value":           "nth_value",
	"moving_avg":          "moving_avg",
	"sma":                 "moving_avg",
	"weighted_moving_avg": "weighted_moving_avg",
	"wma":                 "weighted_moving_avg",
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
	// ParadeDB identifies the scored document by its primary key.
	if qual := n.Qualifier(); len(qual) > 0 {
		qname := strings.ToLower(joinIdentParts(qual))
		lname := strings.ToLower(n.Name)
		if (qname == "pdb" || qname == "paradedb") && lname == "score" {
			if len(n.Args) != 1 {
				return nil, typeErr(n, "pdb.score expects a document key")
			}
			if _, err := b.resolveMatchField(n.Args[0]); err != nil {
				return nil, err
			}
			return b.implicitScore(n)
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

	case "notempty":
		args, err := b.bindArgs(n, n.Args, 1, 1)
		if err != nil {
			return nil, err
		}
		call, err := b.checkedCall(n, "is_empty", args)
		if err != nil {
			return nil, err
		}
		return &ir.Unary{Op: ir.OpNot, X: call, T: ir.Bool}, nil

	case "zeroifnull":
		args, err := b.bindArgs(n, n.Args, 1, 1)
		if err != nil {
			return nil, err
		}
		return b.checkedCall(n, "coalesce", []ir.Expr{args[0], ir.IntLit(0)})

	case "nullifzero":
		args, err := b.bindArgs(n, n.Args, 1, 1)
		if err != nil {
			return nil, err
		}
		eq := &ir.Binary{Op: ir.OpEq, L: args[0], R: ir.IntLit(0), T: ir.Bool}
		return &ir.Case{Whens: []ir.When{{Cond: eq, Then: ir.NullLit()}}, Else: args[0], T: args[0].Type()}, nil

	case "clamp":
		args, err := b.bindArgs(n, n.Args, 3, 3)
		if err != nil {
			return nil, err
		}
		hi, err := b.checkedCall(n, "greatest", []ir.Expr{args[0], args[1]})
		if err != nil {
			return nil, err
		}
		return b.checkedCall(n, "least", []ir.Expr{hi, args[2]})

	case "multiif":
		if len(n.Args) < 3 || len(n.Args)%2 == 0 {
			return nil, typeErr(n, "multiIf expects an odd number of arguments >= 3 (cond1, val1, ..., else)")
		}
		args, err := b.bindArgs(n, n.Args, 3, -1)
		if err != nil {
			return nil, err
		}
		whens := make([]ir.When, 0, len(args)/2)
		resType := ir.Null
		for i := 0; i < len(args)-1; i += 2 {
			if err := requireBool(n.Args[i], args[i]); err != nil {
				return nil, err
			}
			whens = append(whens, ir.When{Cond: args[i], Then: args[i+1]})
			resType = ir.Unify(resType, args[i+1].Type())
		}
		elseExpr := args[len(args)-1]
		resType = ir.Unify(resType, elseExpr.Type())
		return &ir.Case{Whens: whens, Else: elseExpr, T: resType}, nil

	case "regexp_extract":
		return b.lowerRegexpExtract(n, false)

	case "regexp_extract_all", "extractall":
		return b.lowerRegexpExtract(n, true)

	case "regexp_extract_groups":
		args, err := b.bindArgs(n, n.Args, 2, 2)
		if err != nil {
			return nil, err
		}
		pat, ok := constString(args[1])
		if !ok {
			return nil, semanticErr(n.Args[1], "regexp_extract_groups: pattern must be a string literal")
		}
		pat = normalizeNamedGroups(pat)
		re, err := regexp.Compile(pat)
		if err != nil {
			return nil, semanticErr(n.Args[1], "invalid regular expression: %v", err)
		}
		hasNamed := false
		for _, nm := range re.SubexpNames()[1:] {
			if nm != "" {
				hasNamed = true
				break
			}
		}
		if !hasNamed {
			return nil, semanticErr(n.Args[1], "regexp_extract_groups: pattern must contain at least one named capture group (?P<name>...)")
		}
		return b.checkedCall(n, "regexp_extract_groups", []ir.Expr{args[0], ir.StringLit(pat)})

	case "grok", "grok_extract":
		return b.lowerGrok(n, false)

	case "grok_parse":
		return b.lowerGrok(n, true)

	case "grok_match":
		args, err := b.bindArgs(n, n.Args, 2, 2)
		if err != nil {
			return nil, err
		}
		pat, ok := constString(args[1])
		if !ok {
			return nil, semanticErr(n.Args[1], "grok_match: pattern must be a string literal")
		}
		compiled, err := grok.Compile(pat)
		if err != nil {
			return nil, semanticErr(n.Args[1], "%v", err)
		}
		return b.checkedCall(n, "regexp_match", []ir.Expr{args[0], ir.StringLit(compiled.Regex)})

	case "log_pattern":
		args, err := b.bindArgs(n, n.Args, 1, 2)
		if err != nil {
			return nil, err
		}
		pat := defaultLogPatternRegex
		if len(args) == 2 {
			p, ok := constString(args[1])
			if !ok {
				return nil, semanticErr(n.Args[1], "log_pattern: custom pattern must be a string literal")
			}
			if _, err := regexp.Compile(p); err != nil {
				return nil, semanticErr(n.Args[1], "invalid regular expression: %v", err)
			}
			pat = p
		}
		return b.checkedCall(n, "regexp_replace", []ir.Expr{args[0], ir.StringLit(pat), ir.StringLit("<*>")})

	case "tostartofsecond":
		return b.lowerStartOf(n, 1, "s")
	case "tostartofminute":
		return b.lowerStartOf(n, 1, "m")
	case "tostartoffiveminutes":
		return b.lowerStartOf(n, 5, "m")
	case "tostartoftenminutes":
		return b.lowerStartOf(n, 10, "m")
	case "tostartoffifteenminutes":
		return b.lowerStartOf(n, 15, "m")
	case "tostartofhour":
		return b.lowerStartOf(n, 1, "h")
	case "tostartofday":
		return b.lowerStartOf(n, 1, "d")
	case "tostartofweek":
		return b.lowerStartOf(n, 1, "w")
	case "tostartofmonth":
		return b.lowerStartOf(n, 1, "mon")
	case "tostartofquarter":
		return b.lowerStartOf(n, 1, "q")
	case "tostartofyear":
		return b.lowerStartOf(n, 1, "y")

	case "tostartofinterval":
		if len(n.Args) != 2 {
			return nil, typeErr(n, "toStartOfInterval expects 2 arguments (timestamp, interval), got %d", len(n.Args))
		}
		ts, err := b.expr(n.Args[0])
		if err != nil {
			return nil, err
		}
		count, unit, err := parseBucketInterval(n.Args[1])
		if err != nil {
			return nil, err
		}
		return b.checkedCall(n, "time_bucket", []ir.Expr{ts, ir.IntLit(count), ir.StringLit(unit)})

	case "bin", "bucket":
		return b.lowerBinBucket(n)

	case "date_diff", "datediff":
		if len(n.Args) == 3 {
			args, err := b.bindArgs(n, n.Args, 3, 3)
			if err != nil {
				return nil, err
			}
			unitStr, ok := constString(args[0])
			if !ok {
				return nil, semanticErr(n.Args[0], "%s: unit must be a string literal", n.Name)
			}
			cal, ok := mapCalendarUnit(unitStr)
			if !ok {
				return nil, semanticErr(n.Args[0], "%s: unsupported unit %q", n.Name, unitStr)
			}
			return b.checkedCall(n, "timestampdiff", []ir.Expr{ir.StringLit(cal), args[1], args[2]})
		}
		if lname == "datediff" && len(n.Args) == 2 {
			args, err := b.bindArgs(n, n.Args, 2, 2)
			if err != nil {
				return nil, err
			}
			return b.checkedCall(n, "datediff", args)
		}
		return nil, typeErr(n, "%s expects (unit, start, end) or (date1, date2)", n.Name)

	case "epoch_ms":
		args, err := b.bindArgs(n, n.Args, 0, 1)
		if err != nil {
			return nil, err
		}
		ts, err := b.checkedCall(n, "unix_timestamp", args)
		if err != nil {
			return nil, err
		}
		ms := &ir.Binary{Op: ir.OpMul, L: ts, R: ir.FloatLit(1000.0), T: ir.Float}
		return &ir.Cast{X: ms, To: ir.Int}, nil

	case "format_duration", "formatreadabletimedelta":
		args, err := b.bindArgs(n, n.Args, 1, 1)
		if err != nil {
			return nil, err
		}
		return b.checkedCall(n, "tostring", []ir.Expr{args[0], ir.StringLit("duration")})

	case "splitbychar", "splitbystring":
		args, err := b.bindArgs(n, n.Args, 2, 2)
		if err != nil {
			return nil, err
		}
		// ClickHouse splitByChar(sep, s) has reversed argument order from IR split(s, sep).
		return b.checkedCall(n, "split", []ir.Expr{args[1], args[0]})

	case "json_extract_int":
		return b.lowerTypedJSONExtract(n, ir.Int)

	case "json_extract_float":
		return b.lowerTypedJSONExtract(n, ir.Float)

	case "json_extract_bool":
		return b.lowerTypedJSONExtract(n, ir.Bool)

	case "json_exists", "jsonhas":
		args, err := b.bindArgs(n, n.Args, 2, -1)
		if err != nil {
			return nil, err
		}
		ex, err := b.checkedCall(n, "json_extract", args)
		if err != nil {
			return nil, err
		}
		isN, err := b.checkedCall(n, "is_null", []ir.Expr{ex})
		if err != nil {
			return nil, err
		}
		return &ir.Unary{Op: ir.OpNot, X: isN, T: ir.Bool}, nil

	case "json_type":
		args, err := b.bindArgs(n, n.Args, 1, 2)
		if err != nil {
			return nil, err
		}
		var target ir.Expr
		if len(args) == 1 {
			target, err = b.checkedCall(n, "parse_json", args)
		} else {
			target, err = b.checkedCall(n, "json_extract", args)
		}
		if err != nil {
			return nil, err
		}
		return b.checkedCall(n, "typeof", []ir.Expr{target})

	case "unnest":
		return nil, semanticErr(n, "unnest() is only supported as a top-level SELECT item or in FROM / CROSS JOIN")
	}

	if hof, ok, err := b.lowerHOFCall(lname, n); ok || err != nil {
		return hof, err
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

// lowerTimeBucket lowers time_bucket('1m', ts), time_bucket(ts, '1m'),
// time_bucket(INTERVAL ..., ts), time_bucket(ts, INTERVAL ...), or
// time_bucket(ts, 1, 'm') onto ir.time_bucket(ts, count, unit).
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
	// Accept either (interval, ts) [DuckDB/TimescaleDB] or (ts, interval).
	if count, unit, err := parseBucketInterval(n.Args[0]); err == nil {
		ts, err := b.expr(n.Args[1])
		if err != nil {
			return nil, err
		}
		return b.checkedCall(n, "time_bucket", []ir.Expr{ts, ir.IntLit(count), ir.StringLit(unit)})
	}
	if count, unit, err := parseBucketInterval(n.Args[1]); err == nil {
		ts, err := b.expr(n.Args[0])
		if err != nil {
			return nil, err
		}
		return b.checkedCall(n, "time_bucket", []ir.Expr{ts, ir.IntLit(count), ir.StringLit(unit)})
	}
	_, _, err := parseBucketInterval(n.Args[0])
	return nil, err
}

func (b *exprBinder) lowerStartOf(n *ast.CallExpr, count int64, unit string) (ir.Expr, error) {
	args, err := b.bindArgs(n, n.Args, 1, 1)
	if err != nil {
		return nil, err
	}
	return b.checkedCall(n, "time_bucket", []ir.Expr{args[0], ir.IntLit(count), ir.StringLit(unit)})
}

func (b *exprBinder) lowerBinBucket(n *ast.CallExpr) (ir.Expr, error) {
	if len(n.Args) != 2 {
		return nil, typeErr(n, "%s expects 2 arguments (expr, span_or_width), got %d", n.Name, len(n.Args))
	}
	val, err := b.expr(n.Args[0])
	if err != nil {
		return nil, err
	}
	switch n.Args[1].(type) {
	case *ast.StringLit, *ast.IntervalLit:
		count, unit, err := parseBucketInterval(n.Args[1])
		if err != nil {
			return nil, err
		}
		return b.checkedCall(n, "time_bucket", []ir.Expr{val, ir.IntLit(count), ir.StringLit(unit)})
	default:
		w, err := b.expr(n.Args[1])
		if err != nil {
			return nil, err
		}
		return b.checkedCall(n, "num_bucket", []ir.Expr{val, w})
	}
}

func (b *exprBinder) lowerTypedJSONExtract(n *ast.CallExpr, target ir.Type) (ir.Expr, error) {
	args, err := b.bindArgs(n, n.Args, 2, -1)
	if err != nil {
		return nil, err
	}
	call, err := b.checkedCall(n, "json_extract", args)
	if err != nil {
		return nil, err
	}
	return &ir.Cast{X: call, To: target}, nil
}

func (b *exprBinder) lowerRegexpExtract(n *ast.CallExpr, all bool) (ir.Expr, error) {
	args, err := b.bindArgs(n, n.Args, 2, 3)
	if err != nil {
		return nil, err
	}
	pat, ok := constString(args[1])
	if !ok {
		return nil, semanticErr(n.Args[1], "%s: pattern must be a string literal", n.Name)
	}
	pat = normalizeNamedGroups(pat)
	re, err := regexp.Compile(pat)
	if err != nil {
		return nil, semanticErr(n.Args[1], "invalid regular expression: %v", err)
	}
	irName := "regexp_extract"
	if all {
		irName = "regexp_extract_all"
	}
	if len(args) == 2 {
		return b.checkedCall(n, irName, []ir.Expr{args[0], ir.StringLit(pat)})
	}
	// Third argument may be either an integer group index or a string group name.
	if name, isStr := constString(args[2]); isStr {
		idx := re.SubexpIndex(name)
		if idx < 0 {
			return nil, semanticErr(n.Args[2], "%s: capture group %q not found in pattern", n.Name, name)
		}
		return b.checkedCall(n, irName, []ir.Expr{args[0], ir.StringLit(pat), ir.IntLit(int64(idx))})
	}
	return b.checkedCall(n, irName, []ir.Expr{args[0], ir.StringLit(pat), args[2]})
}

func (b *exprBinder) lowerGrok(n *ast.CallExpr, forceObject bool) (ir.Expr, error) {
	maxArgs := 3
	if forceObject {
		maxArgs = 2
	}
	args, err := b.bindArgs(n, n.Args, 2, maxArgs)
	if err != nil {
		return nil, err
	}
	pat, ok := constString(args[1])
	if !ok {
		return nil, semanticErr(n.Args[1], "%s: pattern must be a string literal", n.Name)
	}
	compiled, err := grok.Compile(pat)
	if err != nil {
		return nil, semanticErr(n.Args[1], "%v", err)
	}
	if len(args) == 3 {
		field, ok := constString(args[2])
		if !ok {
			return nil, semanticErr(n.Args[2], "%s: field name must be a string literal", n.Name)
		}
		re, err := regexp.Compile(compiled.Regex)
		if err != nil {
			return nil, semanticErr(n.Args[1], "%v", err)
		}
		idx := re.SubexpIndex(field)
		if idx < 0 {
			return nil, semanticErr(n.Args[2], "%s: field %q is not captured by grok pattern (available: %s)",
				n.Name, field, strings.Join(compiled.Fields, ", "))
		}
		return b.checkedCall(n, "regexp_extract", []ir.Expr{args[0], ir.StringLit(compiled.Regex), ir.IntLit(int64(idx))})
	}
	if !forceObject && len(compiled.Fields) == 1 {
		return b.checkedCall(n, "regexp_extract", []ir.Expr{args[0], ir.StringLit(compiled.Regex), ir.IntLit(1)})
	}
	if len(compiled.Fields) == 0 {
		return nil, semanticErr(n.Args[1], "%s: pattern does not capture any named fields", n.Name)
	}
	return b.checkedCall(n, "regexp_extract_groups", []ir.Expr{args[0], ir.StringLit(compiled.Regex)})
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
		if v.Overflow {
			return 0, "", typeErr(v, "integer literal %s overflows int64", v.Raw)
		}
		amt = v.Value
	case *ast.UnaryExpr:
		if v.Op == ast.UnaryMinus {
			if isMinInt64Magnitude(v.Expr) {
				amt = math.MinInt64
			} else if il, ok := v.Expr.(*ast.IntLit); ok {
				if il.Overflow {
					return 0, "", typeErr(il, "integer literal %s overflows int64", il.Raw)
				}
				amt = -il.Value
			} else {
				return 0, "", semanticErr(iv, "interval value must be an integer or string literal")
			}
		} else if v.Op == ast.UnaryPlus {
			if il, ok := v.Expr.(*ast.IntLit); ok {
				if il.Overflow {
					return 0, "", typeErr(il, "integer literal %s overflows int64", il.Raw)
				}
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

	case "list", "array_agg":
		if n.Distinct {
			args, err := b.bindArgs(n, n.Args, 1, 1)
			if err != nil {
				return nil, err
			}
			call, err := b.checkedAgg(n, "values", args)
			if err != nil {
				return nil, err
			}
			call.Filter = filterExpr
			return call, nil
		}

	case "countif", "count_if":
		args, err := b.bindArgs(n, n.Args, 1, 1)
		if err != nil {
			return nil, err
		}
		if err := requireBool(n.Args[0], args[0]); err != nil {
			return nil, err
		}
		call, err := b.checkedAgg(n, "count", nil)
		if err != nil {
			return nil, err
		}
		call.Filter = combineFilters(filterExpr, args[0])
		return call, nil
	}

	// Splunk-style pNN shorthands (p50, p75, p90, p95, p99, p995, p999, p99_99).
	if pct, ok := percentileShorthands[lname]; ok {
		if n.Distinct {
			return nil, unsupportedFeature(n, "%s(DISTINCT ...) is not supported", n.Name)
		}
		args, err := b.bindArgs(n, n.Args, 1, 1)
		if err != nil {
			return nil, err
		}
		call, err := b.checkedAgg(n, "percentile", []ir.Expr{args[0], ir.FloatLit(pct)})
		if err != nil {
			return nil, err
		}
		call.Filter = filterExpr
		return call, nil
	}

	// ClickHouse-style *If conditional aggregates (sumIf(x, cond), avgIf(x, cond), p95If(x, cond), ...).
	if strings.HasSuffix(lname, "if") && lname != "if" {
		if irAgg, ok := aggregateFuncs[lname]; ok {
			if n.Distinct {
				return nil, unsupportedFeature(n, "%s(DISTINCT ...) is not supported", n.Name)
			}
			args, err := b.bindArgs(n, n.Args, 2, 2)
			if err != nil {
				return nil, err
			}
			if err := requireBool(n.Args[1], args[1]); err != nil {
				return nil, err
			}
			aggArgs := []ir.Expr{args[0]}
			if irAgg == "percentile" {
				base := strings.TrimSuffix(lname, "if")
				pct := 50.0
				if p, isShort := percentileShorthands[base]; isShort {
					pct = p
				}
				aggArgs = append(aggArgs, ir.FloatLit(pct))
			}
			call, err := b.checkedAgg(n, irAgg, aggArgs)
			if err != nil {
				return nil, err
			}
			call.Filter = combineFilters(filterExpr, args[1])
			return call, nil
		}
	}

	irName, ok := aggregateFuncs[lname]
	if !ok {
		return nil, unsupportedFunction(n, "unknown aggregate function %s", n.Name)
	}
	if n.Distinct {
		return nil, unsupportedFeature(n, "%s(DISTINCT ...) is not supported; use COUNT(DISTINCT ...) or ARRAY_AGG(DISTINCT ...)", n.Name)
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

func combineFilters(a, b ir.Expr) ir.Expr {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return &ir.Binary{Op: ir.OpAnd, L: a, R: b, T: ir.Bool}
}

// lowerParamAggCall lowers ClickHouse-style parametric aggregates such as
// quantile(0.99)(x) and quantileIf(0.99)(x, cond). quantiles(q1, q2)(x) is
// expanded by the expression binder.
func (b *exprBinder) lowerParamAggCall(n *ast.ParamCallExpr) (*ir.AggCall, error) {
	lname := strings.ToLower(n.Name)
	switch lname {
	case "quantile", "quantileexact", "quantiletdigest",
		"quantileif", "quantileexactif", "quantiletdigestif":
		isIf := strings.HasSuffix(lname, "if")
		if len(n.Params) != 1 {
			return nil, typeErr(n, "%s expects 1 quantile parameter, got %d", n.Name, len(n.Params))
		}
		wantArgs := 1
		if isIf {
			wantArgs = 2
		}
		if len(n.Args) != wantArgs {
			return nil, typeErr(n, "%s expects %d argument(s), got %d", n.Name, wantArgs, len(n.Args))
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
		if isIf {
			cond, err := b.expr(n.Args[1])
			if err != nil {
				return nil, err
			}
			if err := requireBool(n.Args[1], cond); err != nil {
				return nil, err
			}
			call.Filter = cond
		}
		if n.Filter != nil {
			f, err := b.expr(n.Filter)
			if err != nil {
				return nil, err
			}
			if err := requireBool(n.Filter, f); err != nil {
				return nil, err
			}
			call.Filter = combineFilters(call.Filter, f)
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
		if x.Overflow {
			return 0, typeErr(x, "integer literal %s overflows int64", x.Raw)
		}
		return float64(x.Value), nil
	case *ast.FloatLit:
		return x.Value, nil
	case *ast.UnaryExpr:
		if x.Op == ast.UnaryMinus && isMinInt64Magnitude(x.Expr) {
			return float64(math.MinInt64), nil
		}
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

func normLambdaParamType(t ir.Type) ir.Type {
	if t.Kind == ir.KindNull {
		return ir.Any
	}
	return t
}

func (b *exprBinder) bindLambda(fnName string, arg ast.Expr, paramTypes []ir.Type, minParams, maxParams int) (*ir.Lambda, error) {
	l, ok := arg.(*ast.LambdaExpr)
	if !ok {
		return nil, semanticErr(arg, "%s: expected a lambda expression", fnName)
	}
	if len(l.Params) < minParams || len(l.Params) > maxParams {
		if minParams == maxParams {
			return nil, semanticErr(l, "%s: lambda expects %d parameter(s), got %d", fnName, minParams, len(l.Params))
		}
		return nil, semanticErr(l, "%s: lambda expects %d..%d parameters, got %d", fnName, minParams, maxParams, len(l.Params))
	}
	for i, name := range l.Params {
		for j := 0; j < i; j++ {
			if l.Params[j] == name {
				return nil, semanticErr(l, "duplicate lambda parameter %q", name)
			}
		}
	}
	if exprHasAgg(l.Body) {
		return nil, semanticErr(l, "aggregate functions are not allowed inside lambda expressions")
	}
	if exprHasWindow(l.Body) {
		return nil, semanticErr(l, "window functions are not allowed inside lambda expressions")
	}

	params := make([]*ir.LambdaParam, len(l.Params))
	nextParams := make([]*ir.LambdaParam, 0, len(b.lambdaParams)+len(l.Params))
	nextParams = append(nextParams, b.lambdaParams...)
	for i, name := range l.Params {
		pt := ir.Any
		if i < len(paramTypes) {
			pt = normLambdaParamType(paramTypes[i])
		}
		lp := &ir.LambdaParam{Name: name, T: pt}
		params[i] = lp
		nextParams = append(nextParams, lp)
	}

	inner := *b
	inner.lambdaParams = nextParams
	body, err := inner.expr(l.Body)
	if err != nil {
		return nil, err
	}
	return &ir.Lambda{Params: params, Body: body}, nil
}

// lowerHOFCall lowers higher-order array functions (supporting both SQL/DuckDB
// (array, lambda) order and ClickHouse (lambda, array) order), plus 1-arg
// array_sort / arraySort / arrayReverseSort overloads.
func (b *exprBinder) lowerHOFCall(lname string, n *ast.CallExpr) (ir.Expr, bool, error) {
	bindArrAndPred := func(swapped bool, irName string) (ir.Expr, error) {
		if len(n.Args) != 2 {
			return nil, typeErr(n, "%s expects 2 arguments, got %d", n.Name, len(n.Args))
		}
		arrAST, lamAST := n.Args[0], n.Args[1]
		if swapped {
			lamAST, arrAST = n.Args[0], n.Args[1]
		}
		if _, ok := lamAST.(*ast.LambdaExpr); !ok {
			return nil, semanticErr(lamAST, "%s: expected a lambda expression", n.Name)
		}
		arr, err := b.expr(arrAST)
		if err != nil {
			return nil, err
		}
		lam, err := b.bindLambda(n.Name, lamAST, []ir.Type{arr.Type().ElemType()}, 1, 1)
		if err != nil {
			return nil, err
		}
		if err := requireBool(lamAST.(*ast.LambdaExpr).Body, lam.Body); err != nil {
			return nil, err
		}
		return b.checkedCall(n, irName, []ir.Expr{arr, lam})
	}

	switch lname {
	// 1. Filter
	case "array_filter", "list_filter":
		e, err := bindArrAndPred(false, "filter")
		return e, true, err
	case "arrayfilter":
		e, err := bindArrAndPred(true, "filter")
		return e, true, err

	// 2. Transform / Map
	case "array_transform", "array_map", "list_transform", "list_apply", "transform", "arraymap":
		if len(n.Args) != 2 {
			return nil, true, typeErr(n, "%s expects 2 arguments, got %d", n.Name, len(n.Args))
		}
		arrAST, lamAST := n.Args[0], n.Args[1]
		if lname == "arraymap" {
			lamAST, arrAST = n.Args[0], n.Args[1]
		}
		if _, ok := lamAST.(*ast.LambdaExpr); !ok {
			return nil, true, semanticErr(lamAST, "%s: expected a lambda expression", n.Name)
		}
		arr, err := b.expr(arrAST)
		if err != nil {
			return nil, true, err
		}
		lam, err := b.bindLambda(n.Name, lamAST, []ir.Type{arr.Type().ElemType(), ir.Int}, 1, 2)
		if err != nil {
			return nil, true, err
		}
		e, err := b.checkedCall(n, "transform", []ir.Expr{arr, lam})
		if err != nil {
			return nil, true, err
		}
		elemOut := normLambdaParamType(lam.Body.Type())
		e.(*ir.Call).T = ir.ArrayOf(elemOut)
		return e, true, nil

	// 3. Existential quantifier
	case "array_exists", "list_any", "any_match":
		e, err := bindArrAndPred(false, "exists")
		return e, true, err
	case "arrayexists":
		e, err := bindArrAndPred(true, "exists")
		return e, true, err

	// 4. Universal quantifier
	case "array_all", "forall", "list_all", "all_match":
		e, err := bindArrAndPred(false, "forall")
		return e, true, err
	case "arrayall":
		e, err := bindArrAndPred(true, "forall")
		return e, true, err

	// 5. Negated existential
	case "array_none", "none_match":
		ex, err := bindArrAndPred(false, "exists")
		if err != nil {
			return nil, true, err
		}
		return &ir.Unary{Op: ir.OpNot, X: ex, T: ir.Bool}, true, nil

	// 6. Fold / Reduce
	case "array_reduce", "list_reduce", "reduce":
		if len(n.Args) < 3 || len(n.Args) > 4 {
			return nil, true, typeErr(n, "%s expects 3 or 4 arguments (array, init, combine [, finish]), got %d", n.Name, len(n.Args))
		}
		arr, err := b.expr(n.Args[0])
		if err != nil {
			return nil, true, err
		}
		initExpr, err := b.expr(n.Args[1])
		if err != nil {
			return nil, true, err
		}
		combine, err := b.bindLambda(n.Name, n.Args[2], []ir.Type{initExpr.Type(), arr.Type().ElemType()}, 2, 2)
		if err != nil {
			return nil, true, err
		}
		accType := ir.Unify(initExpr.Type(), combine.Body.Type())
		args := []ir.Expr{arr, initExpr, combine}
		resType := accType
		if len(n.Args) == 4 {
			finish, err := b.bindLambda(n.Name, n.Args[3], []ir.Type{accType}, 1, 1)
			if err != nil {
				return nil, true, err
			}
			args = append(args, finish)
			resType = finish.Body.Type()
		}
		e, err := b.checkedCall(n, "reduce", args)
		if err != nil {
			return nil, true, err
		}
		e.(*ir.Call).T = normLambdaParamType(resType)
		return e, true, nil

	// 7. Conditional count
	case "array_count":
		e, err := bindArrAndPred(false, "array_count")
		return e, true, err
	case "arraycount":
		e, err := bindArrAndPred(true, "array_count")
		return e, true, err

	// 8. First matching element
	case "array_first":
		e, err := bindArrAndPred(false, "array_first")
		return e, true, err
	case "arrayfirst":
		e, err := bindArrAndPred(true, "array_first")
		return e, true, err

	// 9. First matching 1-based index
	case "array_first_index":
		e, err := bindArrAndPred(false, "array_first_index")
		return e, true, err
	case "arrayfirstindex":
		e, err := bindArrAndPred(true, "array_first_index")
		return e, true, err

	// 10. Sort by key & overloaded 1-arg / 2-arg array_sort, arraySort, arrayReverseSort
	case "array_sort_by":
		if len(n.Args) < 2 || len(n.Args) > 3 {
			return nil, true, typeErr(n, "array_sort_by expects 2 or 3 arguments (array, key_lambda [, desc]), got %d", len(n.Args))
		}
		arr, err := b.expr(n.Args[0])
		if err != nil {
			return nil, true, err
		}
		lam, err := b.bindLambda(n.Name, n.Args[1], []ir.Type{arr.Type().ElemType()}, 1, 1)
		if err != nil {
			return nil, true, err
		}
		args := []ir.Expr{arr, lam}
		if len(n.Args) == 3 {
			descExpr, err := b.expr(n.Args[2])
			if err != nil {
				return nil, true, err
			}
			lit, isLit := descExpr.(*ir.Literal)
			if !isLit {
				return nil, true, semanticErr(n.Args[2], "array_sort_by: argument 3 (desc) must be a boolean constant")
			}
			if _, isBool := lit.V.(bool); !isBool {
				return nil, true, typeErr(n.Args[2], "array_sort_by: argument 3 (desc) must be a boolean constant, got %s", descExpr.Type())
			}
			args = append(args, descExpr)
		}
		e, err := b.checkedCall(n, "array_sort_by", args)
		return e, true, err

	case "array_sort":
		switch len(n.Args) {
		case 1:
			arr, err := b.expr(n.Args[0])
			if err != nil {
				return nil, true, err
			}
			e, err := b.checkedCall(n, "array_sort", []ir.Expr{arr})
			return e, true, err
		case 2:
			arr, err := b.expr(n.Args[0])
			if err != nil {
				return nil, true, err
			}
			lam, err := b.bindLambda(n.Name, n.Args[1], []ir.Type{arr.Type().ElemType()}, 1, 1)
			if err != nil {
				return nil, true, err
			}
			e, err := b.checkedCall(n, "array_sort_by", []ir.Expr{arr, lam})
			return e, true, err
		default:
			return nil, true, typeErr(n, "array_sort expects 1 or 2 arguments, got %d", len(n.Args))
		}

	case "arraysort":
		switch len(n.Args) {
		case 1:
			arr, err := b.expr(n.Args[0])
			if err != nil {
				return nil, true, err
			}
			e, err := b.checkedCall(n, "array_sort", []ir.Expr{arr})
			return e, true, err
		case 2:
			if _, ok := n.Args[0].(*ast.LambdaExpr); !ok {
				return nil, true, semanticErr(n.Args[0], "%s: expected a lambda expression", n.Name)
			}
			arr, err := b.expr(n.Args[1])
			if err != nil {
				return nil, true, err
			}
			lam, err := b.bindLambda(n.Name, n.Args[0], []ir.Type{arr.Type().ElemType()}, 1, 1)
			if err != nil {
				return nil, true, err
			}
			e, err := b.checkedCall(n, "array_sort_by", []ir.Expr{arr, lam})
			return e, true, err
		default:
			return nil, true, typeErr(n, "arraySort expects 1 or 2 arguments, got %d", len(n.Args))
		}

	case "arrayreversesort":
		switch len(n.Args) {
		case 1:
			arr, err := b.expr(n.Args[0])
			if err != nil {
				return nil, true, err
			}
			p := &ir.LambdaParam{Name: "x", T: normLambdaParamType(arr.Type().ElemType())}
			idLam := &ir.Lambda{Params: []*ir.LambdaParam{p}, Body: p}
			e, err := b.checkedCall(n, "array_sort_by", []ir.Expr{arr, idLam, ir.BoolLit(true)})
			return e, true, err
		case 2:
			if _, ok := n.Args[0].(*ast.LambdaExpr); !ok {
				return nil, true, semanticErr(n.Args[0], "%s: expected a lambda expression", n.Name)
			}
			arr, err := b.expr(n.Args[1])
			if err != nil {
				return nil, true, err
			}
			lam, err := b.bindLambda(n.Name, n.Args[0], []ir.Type{arr.Type().ElemType()}, 1, 1)
			if err != nil {
				return nil, true, err
			}
			e, err := b.checkedCall(n, "array_sort_by", []ir.Expr{arr, lam, ir.BoolLit(true)})
			return e, true, err
		default:
			return nil, true, typeErr(n, "arrayReverseSort expects 1 or 2 arguments, got %d", len(n.Args))
		}
	}

	return nil, false, nil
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
		{"notempty", "is_empty", "Report whether a string is non-null and non-empty."},
		{"zeroifnull", "coalesce", "Return 0 when the argument is null, otherwise the argument."},
		{"nullifzero", "", "Return null when the argument equals 0, otherwise the argument."},
		{"clamp", "least", "Clamp a value between lower and upper bounds."},
		{"multiif", "", "Evaluate condition-value pairs in order and return the matching value or trailing default."},
		{"regexp_extract", "regexp_extract", "Extract a numbered or named capture group from the first regex match."},
		{"regexp_extract_all", "regexp_extract_all", "Extract all non-overlapping regex matches (or a capture group) into an array."},
		{"extractall", "regexp_extract_all", "Extract all non-overlapping regex matches into an array."},
		{"regexp_extract_groups", "regexp_extract_groups", "Extract all named regex capture groups into an object."},
		{"grok", "regexp_extract", "Extract one field or an object of fields using a Grok pattern."},
		{"grok_extract", "regexp_extract", "Extract one field or an object of fields using a Grok pattern."},
		{"grok_parse", "regexp_extract_groups", "Parse a string into an object of all fields captured by a Grok pattern."},
		{"grok_match", "regexp_match", "Report whether a string matches a Grok pattern."},
		{"log_pattern", "regexp_replace", "Replace variable tokens (UUIDs, IPs, hex, numbers) with <*> for log template clustering."},
		{"bin", "time_bucket", "Bucket a timestamp by duration/interval or a number by fixed width."},
		{"bucket", "time_bucket", "Bucket a timestamp by duration/interval or a number by fixed width."},
		{"tostartofsecond", "time_bucket", "Truncate a timestamp to the start of its second."},
		{"tostartofminute", "time_bucket", "Truncate a timestamp to the start of its minute."},
		{"tostartoffiveminutes", "time_bucket", "Truncate a timestamp to the start of its 5-minute interval."},
		{"tostartoftenminutes", "time_bucket", "Truncate a timestamp to the start of its 10-minute interval."},
		{"tostartoffifteenminutes", "time_bucket", "Truncate a timestamp to the start of its 15-minute interval."},
		{"tostartofhour", "time_bucket", "Truncate a timestamp to the start of its hour."},
		{"tostartofday", "time_bucket", "Truncate a timestamp to the start of its day."},
		{"tostartofweek", "time_bucket", "Truncate a timestamp to the start of its week."},
		{"tostartofmonth", "time_bucket", "Truncate a timestamp to the start of its month."},
		{"tostartofquarter", "time_bucket", "Truncate a timestamp to the start of its quarter."},
		{"tostartofyear", "time_bucket", "Truncate a timestamp to the start of its year."},
		{"tostartofinterval", "time_bucket", "Truncate a timestamp to a fixed-width interval."},
		{"datediff", "datediff", "Whole days between two dates, or whole units with (unit, start, end)."},
		{"date_diff", "timestampdiff", "Whole units from start to end timestamp."},
		{"epoch_ms", "unix_timestamp", "Milliseconds since the Unix epoch."},
		{"format_duration", "tostring", "Format seconds as a human-readable duration."},
		{"formatreadabletimedelta", "tostring", "Format seconds as a human-readable duration."},
		{"splitbychar", "split", "Split a string by delimiter (ClickHouse argument order: sep, str)."},
		{"splitbystring", "split", "Split a string by delimiter (ClickHouse argument order: sep, str)."},
		{"json_extract_int", "json_extract", "Extract a JSON path value as an integer."},
		{"json_extract_float", "json_extract", "Extract a JSON path value as a float."},
		{"json_extract_bool", "json_extract", "Extract a JSON path value as a boolean."},
		{"json_exists", "json_extract", "Report whether a JSON path exists and is non-null."},
		{"jsonhas", "json_extract", "Report whether a JSON path exists and is non-null."},
		{"json_type", "typeof", "Return the JSON value type at the root or a JSON path."},
		// Higher-order array functions & overloaded array sort functions
		{"array_filter", "filter", "Return elements of an array for which the predicate lambda evaluates to true."},
		{"list_filter", "filter", "Return elements of an array for which the predicate lambda evaluates to true."},
		{"arrayfilter", "filter", "Return elements of an array matching the predicate lambda (ClickHouse argument order: lambda, array)."},
		{"array_transform", "transform", "Apply a 1-arg (elem) or 2-arg (elem, 0-based index) lambda to every element of an array."},
		{"array_map", "transform", "Apply a 1-arg (elem) or 2-arg (elem, 0-based index) lambda to every element of an array."},
		{"list_transform", "transform", "Apply a 1-arg (elem) or 2-arg (elem, 0-based index) lambda to every element of an array."},
		{"list_apply", "transform", "Apply a 1-arg (elem) or 2-arg (elem, 0-based index) lambda to every element of an array."},
		{"transform", "transform", "Apply a 1-arg (elem) or 2-arg (elem, 0-based index) lambda to every element of an array."},
		{"arraymap", "transform", "Apply a 1-arg or 2-arg lambda to every element of an array (ClickHouse argument order: lambda, array)."},
		{"array_exists", "exists", "Report whether any element of an array satisfies the predicate lambda (Kleene 3-valued logic)."},
		{"list_any", "exists", "Report whether any element of an array satisfies the predicate lambda (Kleene 3-valued logic)."},
		{"any_match", "exists", "Report whether any element of an array satisfies the predicate lambda (Kleene 3-valued logic)."},
		{"arrayexists", "exists", "Report whether any element of an array satisfies the predicate lambda (ClickHouse argument order: lambda, array)."},
		{"array_all", "forall", "Report whether every element of an array satisfies the predicate lambda (Kleene 3-valued logic)."},
		{"forall", "forall", "Report whether every element of an array satisfies the predicate lambda (Kleene 3-valued logic)."},
		{"list_all", "forall", "Report whether every element of an array satisfies the predicate lambda (Kleene 3-valued logic)."},
		{"all_match", "forall", "Report whether every element of an array satisfies the predicate lambda (Kleene 3-valued logic)."},
		{"arrayall", "forall", "Report whether every element of an array satisfies the predicate lambda (ClickHouse argument order: lambda, array)."},
		{"array_none", "exists", "Report whether no element of an array satisfies the predicate lambda (Kleene 3-valued logic)."},
		{"none_match", "exists", "Report whether no element of an array satisfies the predicate lambda (Kleene 3-valued logic)."},
		{"array_reduce", "reduce", "Left-fold an array from init using (acc, elem) -> combine and an optional acc -> finish lambda."},
		{"list_reduce", "reduce", "Left-fold an array from init using (acc, elem) -> combine and an optional acc -> finish lambda."},
		{"reduce", "reduce", "Left-fold an array from init using (acc, elem) -> combine and an optional acc -> finish lambda."},
		{"array_count", "array_count", "Count elements of an array for which the predicate lambda evaluates to true."},
		{"arraycount", "array_count", "Count elements of an array matching the predicate lambda (ClickHouse argument order: lambda, array)."},
		{"array_first", "array_first", "Return the first element of an array for which the predicate lambda evaluates to true, or null."},
		{"arrayfirst", "array_first", "Return the first element matching the predicate lambda (ClickHouse argument order: lambda, array)."},
		{"array_first_index", "array_first_index", "Return the 1-based index of the first element matching the predicate lambda, or 0."},
		{"arrayfirstindex", "array_first_index", "Return the 1-based index of the first element matching the predicate lambda (ClickHouse argument order: lambda, array)."},
		{"array_sort_by", "array_sort_by", "Stably sort an array by a key-extractor lambda (ascending by default, or descending when desc is true), with null keys last."},
		{"array_sort", "array_sort", "Sort an array in ascending order, or stably sort by a key-extractor lambda."},
		{"arraysort", "array_sort_by", "Sort an array ascending, or stably sort by a key lambda (ClickHouse argument order: [lambda,] array)."},
		{"arrayreversesort", "array_sort_by", "Sort an array descending, or stably sort descending by a key lambda (ClickHouse argument order: [lambda,] array)."},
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
