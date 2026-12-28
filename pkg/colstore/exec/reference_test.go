package exec_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"math/big"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// The reference evaluator runs a plan one row at a time over the parsed
// documents, following the rules in the package documentation and nothing
// of the executor's code.

// refRow maps a flattened path to the value a document holds there.
type refRow map[string]exec.Value

// flatten parses one JSON object into a row; timeField names the member
// that becomes the row time.
func flatten(t testing.TB, doc []byte, timeField string) refRow {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(doc))
	dec.UseNumber()
	var v map[string]any
	if err := dec.Decode(&v); err != nil {
		t.Fatalf("reference: %v in %s", err, doc)
	}
	row := refRow{}
	flattenInto(row, "", v)
	ts := int64(0)
	if tv, ok := row[timeField]; ok && tv.Kind == vec.KindInt {
		ts = shred.EpochNanos(tv.Int)
	}
	row[part.TimePath] = exec.Value{Kind: vec.KindInt, Int: ts}

	return row
}

func flattenInto(row refRow, prefix string, obj map[string]any) {
	for name, v := range obj {
		path := prefix + name
		switch v := v.(type) {
		case map[string]any:
			if len(v) == 0 {
				row[path] = exec.Value{Kind: vec.KindVariant, Bytes: appendVariant(nil, v)}

				continue
			}
			flattenInto(row, path+".", v)
		case string:
			row[path] = exec.Value{Kind: vec.KindString, Bytes: []byte(v)}
		case bool:
			row[path] = exec.Value{Kind: vec.KindBool, Bool: v}
		case json.Number:
			if i, err := strconv.ParseInt(v.String(), 10, 64); err == nil {
				row[path] = exec.Value{Kind: vec.KindInt, Int: i}
			} else if f, err := strconv.ParseFloat(v.String(), 64); err == nil {
				row[path] = exec.Value{Kind: vec.KindFloat, Float: f}
			}
		case nil:
			row[path] = exec.Value{Kind: vec.KindNull}
		default:
			// An array keeps its elements, which a search over every field
			// reads.
			row[path] = exec.Value{Kind: vec.KindVariant, Bytes: appendVariant(nil, v)}
		}
	}
}

// appendVariant appends a decoded JSON value in the variant encoding.
func appendVariant(dst []byte, v any) []byte {
	switch v := v.(type) {
	case nil:
		return variant.AppendNull(dst)
	case bool:
		return variant.AppendBool(dst, v)
	case string:
		return variant.AppendString(dst, []byte(v))
	case json.Number:
		return variant.AppendNumber(dst, []byte(v.String()))
	case []any:
		dst, mark := variant.BeginArray(dst)
		for _, e := range v {
			dst = appendVariant(dst, e)
		}

		return variant.End(dst, mark)
	case map[string]any:
		dst, mark := variant.BeginObject(dst)
		for _, k := range slices.Sorted(maps.Keys(v)) {
			dst = appendVariant(variant.AppendKey(dst, []byte(k)), v[k])
		}

		return variant.End(dst, mark)
	}

	return dst
}

var refEmptyObject = appendVariant(nil, map[string]any{})

func refHasMember(row refRow, path string) bool {
	prefix := path + "."
	for k := range row {
		if strings.HasPrefix(k, prefix) {
			return true
		}
	}

	return false
}

// refObjectFromMembers reconstructs a shredded object at path from flattened
// row members into a canonical variant Value.
func refObjectFromMembers(row refRow, path string) (exec.Value, bool) {
	prefix := path + "."
	var root map[string]any
	for k, v := range row {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		if root == nil {
			root = map[string]any{}
		}
		rel := k[len(prefix):]
		cur := root
		for {
			dot := strings.IndexByte(rel, '.')
			if dot < 0 {
				cur[rel] = refExecValueToGo(v)

				break
			}
			head := rel[:dot]
			rel = rel[dot+1:]
			next, ok := cur[head].(map[string]any)
			if !ok {
				next = map[string]any{}
				cur[head] = next
			}
			cur = next
		}
	}
	if root == nil {
		return exec.Value{}, false
	}

	return exec.Value{Kind: vec.KindVariant, Bytes: appendVariant(nil, root)}, true
}

func refExecValueToGo(v exec.Value) any {
	switch v.Kind {
	case vec.KindBool:
		return v.Bool
	case vec.KindInt:
		return json.Number(strconv.FormatInt(v.Int, 10))
	case vec.KindFloat:
		return json.Number(strconv.FormatFloat(v.Float, 'g', -1, 64))
	case vec.KindString:
		return string(v.Bytes)
	case vec.KindVariant:
		text, err := variant.AppendJSON(nil, v.Bytes)
		if err != nil {
			return nil
		}
		dec := json.NewDecoder(bytes.NewReader(text))
		dec.UseNumber()
		var out any
		if dec.Decode(&out) != nil {
			return nil
		}

		return out
	}

	return nil
}

// refValue evaluates a value expression for a row of the table.
func refValue(e *exec.Expr, row refRow) exec.Value {
	switch e.Op {
	case exec.OpColumn:
		v, ok := row[e.Path]
		if !ok || v.Kind == vec.KindNull || (e.Kind != exec.KindAny && v.Kind != e.Kind) {
			return exec.Value{}
		}

		return v
	case exec.OpLiteral:
		return e.Value
	}
	args := make([]exec.Value, len(e.Args))
	for i, a := range e.Args {
		args[i] = refValue(a, row)
		// A function or a literal without a value is null, not missing.
		if a.Op != exec.OpColumn && args[i].Kind == exec.KindAny {
			args[i].Kind = vec.KindNull
		}
		switch e.Op {
		case exec.OpIsNull:
			// A reference to every kind tells a null from a missing value.
			if a.Op == exec.OpColumn && a.Kind == exec.KindAny {
				args[i] = row[a.Path]
			}
		case exec.OpIsMissing:
			if a.Op == exec.OpColumn {
				if a.Kind == exec.KindAny {
					args[i] = row[a.Path]
				}
				if args[i].Kind == exec.KindAny && (a.Kind == exec.KindAny || a.Kind == vec.KindVariant) && refHasMember(row, a.Path) {
					args[i] = exec.Value{Kind: vec.KindVariant, Bytes: refEmptyObject}
				}
			}
		case exec.OpFunc:
			if a.Op == exec.OpColumn && a.Kind == exec.KindAny {
				args[i] = row[a.Path]
				if args[i].Kind == exec.KindAny && refHasMember(row, a.Path) {
					args[i] = exec.Value{Kind: vec.KindVariant, Bytes: refEmptyObject}
				}
			}
		case exec.OpJSONExtract:
			if a.Op == exec.OpColumn && (a.Kind == exec.KindAny || a.Kind == vec.KindVariant) && args[i].Kind == exec.KindAny {
				if obj, ok := refObjectFromMembers(row, a.Path); ok {
					args[i] = obj
				}
			}
		}
	}

	return refApply(e, args)
}

func refBool(b bool) exec.Value { return exec.Value{Kind: vec.KindBool, Bool: b} }

func refText(s string) exec.Value { return exec.Value{Kind: vec.KindString, Bytes: []byte(s)} }

// refApply applies a scalar function to the values of its arguments.
func refApply(e *exec.Expr, args []exec.Value) exec.Value {
	switch e.Op {
	case exec.OpFunc:
		v, _ := e.NewFunc()(args, nil)

		return v
	case exec.OpIn:
		if args[0].Kind != vec.KindString {
			return exec.Value{Kind: vec.KindNull}
		}
		_, found := e.Set[string(args[0].Bytes)]

		return refBool(found)
	case exec.OpInNum:
		switch args[0].Kind {
		case vec.KindInt:
			return refBool(e.Nums.HasInt(args[0].Int))
		case vec.KindFloat:
			if args[0].Float != args[0].Float {
				return exec.Value{Kind: vec.KindNull}
			}

			return refBool(e.Nums.HasFloat(args[0].Float))
		}

		return exec.Value{Kind: vec.KindNull}
	case exec.OpLength, exec.OpByteLength:
		byteLen := e.Op == exec.OpByteLength
		switch a := args[0]; a.Kind {
		case vec.KindString:
			if byteLen {
				return exec.Value{Kind: vec.KindInt, Int: int64(len(a.Bytes))}
			}

			return exec.Value{Kind: vec.KindInt, Int: int64(utf8.RuneCount(a.Bytes))}
		case vec.KindInt:
			return exec.Value{Kind: vec.KindInt, Int: int64(len(strconv.FormatInt(a.Int, 10)))}
		case vec.KindFloat:
			s := strconv.FormatFloat(a.Float, 'g', -1, 64)
			if !math.IsInf(a.Float, 0) && !math.IsNaN(a.Float) && !strings.ContainsAny(s, "e.") {
				s += ".0"
			}

			return exec.Value{Kind: vec.KindInt, Int: int64(len(s))}
		case vec.KindBool:
			return exec.Value{Kind: vec.KindInt, Int: int64(len(strconv.FormatBool(a.Bool)))}
		case vec.KindVariant:
			if len(a.Bytes) == 0 || a.Bytes[0] == 0x00 {
				return exec.Value{Kind: vec.KindNull}
			}
			text, err := variant.AppendJSON(nil, a.Bytes)
			if err != nil {
				return exec.Value{Kind: vec.KindNull}
			}
			dec := json.NewDecoder(bytes.NewReader(text))
			dec.UseNumber()
			var x any
			if dec.Decode(&x) != nil {
				return exec.Value{Kind: vec.KindNull}
			}
			if a.Bytes[0] == 0x06 || a.Bytes[0] == 0x07 {
				j, err := json.Marshal(x)
				if err != nil {
					return exec.Value{Kind: vec.KindInt, Int: 0}
				}
				if byteLen {
					return exec.Value{Kind: vec.KindInt, Int: int64(len(j))}
				}

				return exec.Value{Kind: vec.KindInt, Int: int64(utf8.RuneCount(j))}
			}
			switch v := x.(type) {
			case nil:
				return exec.Value{Kind: vec.KindNull}
			case bool:
				return exec.Value{Kind: vec.KindInt, Int: int64(len(strconv.FormatBool(v)))}
			case string:
				if byteLen {
					return exec.Value{Kind: vec.KindInt, Int: int64(len(v))}
				}

				return exec.Value{Kind: vec.KindInt, Int: int64(utf8.RuneCountInString(v))}
			case json.Number:
				if n, err := v.Int64(); err == nil {
					return exec.Value{Kind: vec.KindInt, Int: int64(len(strconv.FormatInt(n, 10)))}
				}
				if f, err := v.Float64(); err == nil {
					s := strconv.FormatFloat(f, 'g', -1, 64)
					if !math.IsInf(f, 0) && !math.IsNaN(f) && !strings.ContainsAny(s, "e.") {
						s += ".0"
					}

					return exec.Value{Kind: vec.KindInt, Int: int64(len(s))}
				}
				if byteLen {
					return exec.Value{Kind: vec.KindInt, Int: int64(len(v.String()))}
				}

				return exec.Value{Kind: vec.KindInt, Int: int64(utf8.RuneCountInString(v.String()))}
			}
		}

		return exec.Value{Kind: vec.KindNull}
	case exec.OpExtract:
		var text []byte
		switch a := args[0]; a.Kind {
		case vec.KindString:
			text = a.Bytes
		case vec.KindInt:
			text = strconv.AppendInt(nil, a.Int, 10)
		case vec.KindFloat:
			text = strconv.AppendFloat(nil, a.Float, 'g', -1, 64)
			if e.IRText && !math.IsInf(a.Float, 0) && !math.IsNaN(a.Float) &&
				bytes.IndexByte(text, 'e') < 0 && bytes.IndexByte(text, '.') < 0 {
				text = append(text, ".0"...)
			}
		case vec.KindBool:
			text = strconv.AppendBool(nil, a.Bool)
		case vec.KindVariant:
			if len(a.Bytes) > 0 && a.Bytes[0] != 0x00 {
				if e.IRText {
					raw, err := variant.AppendJSON(nil, a.Bytes)
					if err == nil {
						dec := json.NewDecoder(bytes.NewReader(raw))
						dec.UseNumber()
						var x any
						if dec.Decode(&x) == nil {
							if a.Bytes[0] == 0x06 || a.Bytes[0] == 0x07 {
								text, _ = json.Marshal(x)
							} else {
								switch v := x.(type) {
								case bool:
									text = strconv.AppendBool(nil, v)
								case string:
									text = []byte(v)
								case json.Number:
									if n, err := v.Int64(); err == nil {
										text = strconv.AppendInt(nil, n, 10)
									} else if f, err := v.Float64(); err == nil {
										s := strconv.FormatFloat(f, 'g', -1, 64)
										if !math.IsInf(f, 0) && !math.IsNaN(f) && !strings.ContainsAny(s, "e.") {
											s += ".0"
										}
										text = []byte(s)
									} else {
										text = []byte(v.String())
									}
								}
							}
						}
					}
				} else {
					text, _ = variant.AppendJSON(nil, a.Bytes)
				}
			}
		}
		if text == nil {
			if e.EmptyOnMiss {
				return refText("")
			}

			return exec.Value{Kind: vec.KindNull}
		}
		m := e.Regex.Re.FindSubmatchIndex(text)
		if m == nil {
			if e.EmptyOnMiss {
				return refText("")
			}

			return exec.Value{Kind: vec.KindNull}
		}
		gi := e.Group * 2
		if gi+1 >= len(m) || m[gi] < 0 {
			return refText("")
		}

		return refText(string(text[m[gi]:m[gi+1]]))
	case exec.OpRegexpReplace:
		var text []byte
		switch a := args[0]; a.Kind {
		case vec.KindString:
			text = a.Bytes
		case vec.KindInt:
			text = strconv.AppendInt(nil, a.Int, 10)
		case vec.KindFloat:
			text = strconv.AppendFloat(nil, a.Float, 'g', -1, 64)
			if !math.IsInf(a.Float, 0) && !math.IsNaN(a.Float) &&
				bytes.IndexByte(text, 'e') < 0 && bytes.IndexByte(text, '.') < 0 {
				text = append(text, ".0"...)
			}
		case vec.KindBool:
			text = strconv.AppendBool(nil, a.Bool)
		case vec.KindVariant:
			if len(a.Bytes) > 0 && a.Bytes[0] != 0x00 {
				raw, err := variant.AppendJSON(nil, a.Bytes)
				if err == nil {
					dec := json.NewDecoder(bytes.NewReader(raw))
					dec.UseNumber()
					var x any
					if dec.Decode(&x) == nil {
						if a.Bytes[0] == 0x06 || a.Bytes[0] == 0x07 {
							text, _ = json.Marshal(x)
						} else {
							switch v := x.(type) {
							case bool:
								text = strconv.AppendBool(nil, v)
							case string:
								text = []byte(v)
							case json.Number:
								if n, err := v.Int64(); err == nil {
									text = strconv.AppendInt(nil, n, 10)
								} else if f, err := v.Float64(); err == nil {
									s := strconv.FormatFloat(f, 'g', -1, 64)
									if !math.IsInf(f, 0) && !math.IsNaN(f) && !strings.ContainsAny(s, "e.") {
										s += ".0"
									}
									text = []byte(s)
								} else {
									text = []byte(v.String())
								}
							}
						}
					}
				}
			}
		}
		if text == nil {
			return exec.Value{Kind: vec.KindNull}
		}
		re := regexp.MustCompile(e.Replace.Pattern)
		tmpl := e.Replace.Template
		if tmpl == "" && e.Replace.Replacer != nil {
			tmpl = e.Replace.Replacer.Template()
		}
		if e.Replace.FirstOnly {
			m := re.FindSubmatchIndex(text)
			if m == nil {
				return refText(string(text))
			}
			var out []byte
			out = append(out, text[:m[0]]...)
			out = re.Expand(out, []byte(tmpl), text, m)
			out = append(out, text[m[1]:]...)

			return refText(string(out))
		}

		return refText(string(re.ReplaceAll(text, []byte(tmpl))))
	case exec.OpJSONExtract:
		var ev exec.JSONEvaluator
		v, _ := ev.EvalSpec(e.JSON, args[0], nil)

		return v
	}
	null := exec.Value{}
	isString := func(v exec.Value) bool { return v.Kind == vec.KindString }
	a := args[0]
	var b exec.Value
	if len(args) > 1 {
		b = args[1]
	}
	switch e.Op {
	case exec.OpHourOfDay:
		if a.Kind != vec.KindInt {
			return null
		}

		return exec.Value{Kind: vec.KindInt, Int: int64(time.Unix(0, a.Int).UTC().Hour())}
	case exec.OpMinuteOfHour:
		if a.Kind != vec.KindInt {
			return null
		}

		return exec.Value{Kind: vec.KindInt, Int: int64(time.Unix(0, a.Int).UTC().Minute())}
	case exec.OpSecondOfMinute:
		if a.Kind != vec.KindInt {
			return null
		}

		return exec.Value{Kind: vec.KindInt, Int: int64(time.Unix(0, a.Int).UTC().Second())}
	case exec.OpDayOfMonth:
		if a.Kind != vec.KindInt {
			return null
		}

		return exec.Value{Kind: vec.KindInt, Int: int64(time.Unix(0, a.Int).UTC().Day())}
	case exec.OpMonthOfYear:
		if a.Kind != vec.KindInt {
			return null
		}

		return exec.Value{Kind: vec.KindInt, Int: int64(time.Unix(0, a.Int).UTC().Month())}
	case exec.OpYear:
		if a.Kind != vec.KindInt {
			return null
		}

		return exec.Value{Kind: vec.KindInt, Int: int64(time.Unix(0, a.Int).UTC().Year())}
	case exec.OpAdd:
		if isString(a) && isString(b) {
			return refText(string(a.Bytes) + string(b.Bytes))
		}

		return refArith(e.Op, a, b)
	case exec.OpNeg:
		n, ok := refNumeric(a)
		if !ok {
			return null
		}
		if n.Kind == vec.KindInt {
			return exec.Value{Kind: vec.KindInt, Int: -n.Int}
		}

		return exec.Value{Kind: vec.KindFloat, Float: -n.Float}
	case exec.OpSub, exec.OpMul, exec.OpDiv:
		return refArith(e.Op, a, b)
	case exec.OpMod:
		if a.Kind != vec.KindInt || b.Kind != vec.KindInt || b.Int == 0 {
			return null
		}

		return exec.Value{Kind: vec.KindInt, Int: int64(new(big.Int).Rem(big.NewInt(a.Int), big.NewInt(b.Int)).Int64())}
	case exec.OpBin:
		x, okx := refNumber(a)
		w, okw := refNumber(b)
		if !okx || !okw || !(w > 0) {
			return null
		}
		if a.Kind == vec.KindInt && b.Kind == vec.KindInt {
			q := new(big.Int)
			q.Div(big.NewInt(a.Int), big.NewInt(b.Int))

			return exec.Value{Kind: vec.KindInt, Int: q.Mul(q, big.NewInt(b.Int)).Int64()}
		}

		return exec.Value{Kind: vec.KindFloat, Float: math.Floor(x/w) * w}
	case exec.OpIf:
		switch {
		case a.Kind != vec.KindBool:
			return null
		case a.Bool:
			return b
		}

		return args[2]
	case exec.OpCase:
		for i := 0; i+1 < len(args); i += 2 {
			if args[i].Kind == vec.KindBool && args[i].Bool {
				return args[i+1]
			}
		}
		if len(args)%2 == 1 {
			return args[len(args)-1]
		}

		return null
	case exec.OpCoalesce:
		for _, v := range args {
			if !v.IsNull() {
				return v
			}
		}

		return null
	case exec.OpIsNull:
		return refBool(a.Kind == vec.KindNull)
	case exec.OpIsMissing:
		return refBool(a.Kind == exec.KindAny)
	case exec.OpEq, exec.OpNe, exec.OpLt, exec.OpLe, exec.OpGt, exec.OpGe:
		c, ok := refSameSort(a, b)
		if !ok {
			return null
		}

		return refBool(refCompare(e.Op, c))
	case exec.OpAnd, exec.OpOr:
		unknown := false
		for _, v := range args {
			switch {
			case v.Kind != vec.KindBool:
				unknown = true
			case v.Bool == (e.Op == exec.OpOr):
				return v
			}
		}
		if unknown {
			return null
		}

		return refBool(e.Op == exec.OpAnd)
	case exec.OpNot:
		if a.Kind != vec.KindBool {
			return null
		}

		return refBool(!a.Bool)
	case exec.OpLower, exec.OpUpper:
		s, ok := refCanonicalText(a)
		if !ok {
			return null
		}
		if e.Op == exec.OpUpper {
			return refText(strings.ToUpper(s))
		}

		return refText(strings.ToLower(s))
	case exec.OpConcat:
		var b strings.Builder
		for _, arg := range args {
			s, ok := refCanonicalText(arg)
			if !ok {
				return null
			}
			b.WriteString(s)
		}

		return refText(b.String())
	case exec.OpSubstr:
		for _, arg := range args {
			if arg.IsNull() || (arg.Kind == vec.KindVariant && (len(arg.Bytes) == 0 || arg.Bytes[0] == 0x00)) {
				return null
			}
		}
		s, ok := refCanonicalText(args[0])
		if !ok {
			return null
		}
		start, ok := refNumInt(args[1])
		if !ok {
			return null
		}
		if start == 0 {
			return refText("")
		}
		runes := []rune(s)
		count := int64(len(runes))
		var from int64
		if start > 0 {
			from = start - 1
		} else {
			from = count + start
		}
		if from < 0 || from >= count {
			return refText("")
		}
		to := count
		if len(args) > 2 {
			l, ok := refNumInt(args[2])
			if !ok {
				return null
			}
			if l < 0 {
				return refText("")
			}
			if from+l < to {
				to = from + l
			}
			if to < from {
				return null
			}
		}

		return refText(string(runes[from:to]))
	}
	if !isString(a) {
		return null
	}
	text := string(a.Bytes)
	switch e.Op {
	case exec.OpMatch:
		return refBool(e.Pattern.Match(a.Bytes))
	case exec.OpIndexOf:
		if !isString(b) || !strings.Contains(text, string(b.Bytes)) {
			return null
		}

		return exec.Value{Kind: vec.KindInt, Int: int64(len([]rune(strings.SplitN(text, string(b.Bytes), 2)[0])))}
	}

	return null
}

// refSameSort orders two numbers, two strings or two booleans.
func refCanonicalText(a exec.Value) (string, bool) {
	switch a.Kind {
	case vec.KindString:
		return string(a.Bytes), true
	case vec.KindInt:
		return strconv.FormatInt(a.Int, 10), true
	case vec.KindFloat:
		s := strconv.FormatFloat(a.Float, 'g', -1, 64)
		if !math.IsInf(a.Float, 0) && !math.IsNaN(a.Float) && !strings.ContainsAny(s, "e.") {
			s += ".0"
		}

		return s, true
	case vec.KindBool:
		return strconv.FormatBool(a.Bool), true
	case vec.KindVariant:
		if len(a.Bytes) == 0 || a.Bytes[0] == 0x00 {
			return "", false
		}
		raw, err := variant.AppendJSON(nil, a.Bytes)
		if err != nil {
			return "", false
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		var x any
		if dec.Decode(&x) != nil {
			return "", false
		}
		if a.Bytes[0] == 0x06 || a.Bytes[0] == 0x07 {
			j, err := json.Marshal(x)
			if err != nil {
				return "", true
			}

			return string(j), true
		}
		switch v := x.(type) {
		case nil:
			return "", false
		case bool:
			return strconv.FormatBool(v), true
		case string:
			return v, true
		case json.Number:
			if n, err := v.Int64(); err == nil {
				return strconv.FormatInt(n, 10), true
			}
			if f, err := v.Float64(); err == nil {
				s := strconv.FormatFloat(f, 'g', -1, 64)
				if !math.IsInf(f, 0) && !math.IsNaN(f) && !strings.ContainsAny(s, "e.") {
					s += ".0"
				}

				return s, true
			}

			return v.String(), true
		}
	}

	return "", false
}

func refNumInt(v exec.Value) (int64, bool) {
	switch v.Kind {
	case vec.KindInt:
		return v.Int, true
	case vec.KindFloat:
		if math.IsNaN(v.Float) || math.IsInf(v.Float, 0) {
			return 0, false
		}
		switch {
		case v.Float >= 1<<63:
			return math.MaxInt64, true
		case v.Float < -(1 << 63):
			return math.MinInt64, true
		}

		return int64(v.Float), true
	case vec.KindBool:
		return boolInt(v.Bool), true
	case vec.KindString:
		s := strings.TrimSpace(string(v.Bytes))
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return n, true
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			switch {
			case f >= 1<<63:
				return math.MaxInt64, true
			case f < -(1 << 63):
				return math.MinInt64, true
			}

			return int64(f), true
		}
	}

	return 0, false
}

func refSameSort(a, b exec.Value) (int, bool) {
	switch {
	case a.Kind == vec.KindString && b.Kind == vec.KindString:
		return bytes.Compare(a.Bytes, b.Bytes), true
	case a.Kind == vec.KindBool && b.Kind == vec.KindBool:
		return int(boolInt(a.Bool) - boolInt(b.Bool)), true
	case a.Kind == vec.KindInt && b.Kind == vec.KindInt:
		return cmpInt(a.Int, b.Int), true
	}
	if n, ok := refNumeric(a); ok {
		a = n
	}
	if n, ok := refNumeric(b); ok {
		b = n
	}
	switch {
	case a.Kind == vec.KindInt && b.Kind == vec.KindInt:
		return cmpInt(a.Int, b.Int), true
	case a.Kind == vec.KindInt && b.Kind == vec.KindFloat:
		if math.IsNaN(b.Float) {
			return 0, false
		}

		return refCompareIntFloat(a.Int, b.Float), true
	case a.Kind == vec.KindFloat && b.Kind == vec.KindInt:
		if math.IsNaN(a.Float) {
			return 0, false
		}

		return -refCompareIntFloat(b.Int, a.Float), true
	}
	x, okx := refNumber(a)
	y, oky := refNumber(b)
	switch {
	case !okx || !oky || math.IsNaN(x) || math.IsNaN(y):
		return 0, false
	case x < y:
		return -1, true
	case x > y:
		return 1, true
	}

	return 0, true
}

func refCompareIntFloat(i int64, f float64) int {
	const limit = 9223372036854775808.0
	if f < -limit {
		return 1
	}
	if f >= limit {
		return -1
	}
	t := math.Trunc(f)
	ti := int64(t)
	if i < ti {
		return -1
	}
	if i > ti {
		return 1
	}
	if f > t {
		return -1
	}
	if f < t {
		return 1
	}

	return 0
}

// refNumeric reads a string that holds a number, with white space around
// it, as that number.
func refNumeric(v exec.Value) (exec.Value, bool) {
	switch v.Kind {
	case vec.KindInt, vec.KindFloat:
		return v, true
	case vec.KindString:
		s := strings.TrimSpace(string(v.Bytes))
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return exec.Value{Kind: vec.KindInt, Int: n}, true
		}
		if strings.ContainsFunc(s, func(r rune) bool { return !strings.ContainsRune("0123456789+-.eE", r) }) {
			return exec.Value{}, false
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return exec.Value{Kind: vec.KindFloat, Float: f}, true
		}
	}

	return exec.Value{}, false
}

func refArith(op exec.Op, a, b exec.Value) exec.Value {
	var ok bool
	if a, ok = refNumeric(a); !ok {
		return exec.Value{}
	}
	if b, ok = refNumeric(b); !ok {
		return exec.Value{}
	}
	if a.Kind == vec.KindInt && b.Kind == vec.KindInt {
		switch op {
		case exec.OpAdd:
			return exec.Value{Kind: vec.KindInt, Int: a.Int + b.Int}
		case exec.OpSub:
			return exec.Value{Kind: vec.KindInt, Int: a.Int - b.Int}
		case exec.OpMul:
			return exec.Value{Kind: vec.KindInt, Int: a.Int * b.Int}
		}
		if b.Int == 0 {
			return exec.Value{}
		}

		return exec.Value{Kind: vec.KindInt, Int: a.Int / b.Int}
	}
	x, okx := refNumber(a)
	y, oky := refNumber(b)
	if !okx || !oky {
		return exec.Value{}
	}
	switch op {
	case exec.OpAdd:
		x += y
	case exec.OpSub:
		x -= y
	case exec.OpMul:
		x *= y
	default:
		if y == 0 {
			return exec.Value{}
		}
		x /= y
	}

	return exec.Value{Kind: vec.KindFloat, Float: x}
}

func refNumber(v exec.Value) (float64, bool) {
	switch v.Kind {
	case vec.KindInt:
		return float64(v.Int), true
	case vec.KindFloat:
		return v.Float, true
	}

	return 0, false
}

func refCompare(op exec.Op, c int) bool {
	switch op {
	case exec.OpEq:
		return c == 0
	case exec.OpNe:
		return c != 0
	case exec.OpLt:
		return c < 0
	case exec.OpLe:
		return c <= 0
	case exec.OpGt:
		return c > 0
	}

	return c >= 0
}

// refTrue evaluates a filter for a row.
func refTrue(e *exec.Expr, row refRow) bool {
	switch e.Op {
	case exec.OpAnd:
		for _, a := range e.Args {
			if !refTrue(a, row) {
				return false
			}
		}

		return true
	case exec.OpOr:
		for _, a := range e.Args {
			if refTrue(a, row) {
				return true
			}
		}

		return false
	case exec.OpNot:
		return !refTrue(e.Args[0], row)
	case exec.OpAtLeast:
		held := int64(0)
		for _, a := range e.Args {
			if refTrue(a, row) {
				held++
			}
		}

		return held >= e.Value.Int
	case exec.OpMatchAny:
		number, numbered := e.Pattern.Number()
		for _, v := range row {
			if v.Kind == vec.KindString && e.Pattern.Match(v.Bytes) {
				return true
			}
			// A word of digits is the size of an integer or the whole
			// part of a float.
			if numbered && ((v.Kind == vec.KindInt && (v.Int == number || v.Int == -number)) ||
				(v.Kind == vec.KindFloat && math.Trunc(math.Abs(v.Float)) == float64(number))) {
				return true
			}
			if v.Kind == vec.KindVariant {
				found := false
				variant.ForEachString(v.Bytes, func(s []byte) { found = found || e.Pattern.Match(s) })
				if found {
					return true
				}
			}
		}

		return false
	case exec.OpColumn:
		v := refValue(e, row)

		return v.Kind == vec.KindBool && v.Bool
	case exec.OpLiteral:
		return e.Value.Bool
	case exec.OpEq, exec.OpNe, exec.OpLt, exec.OpLe, exec.OpGt, exec.OpGe:
	default:
		v := refValue(e, row)

		return v.Kind == vec.KindBool && v.Bool
	}
	a, b, op := e.Args[0], e.Args[1], e.Op
	if a.Op == exec.OpLiteral && b.Op == exec.OpColumn {
		a, b = b, a
		switch op {
		case exec.OpLt:
			op = exec.OpGt
		case exec.OpLe:
			op = exec.OpGe
		case exec.OpGt:
			op = exec.OpLt
		case exec.OpGe:
			op = exec.OpLe
		}
	}
	if a.Op != exec.OpColumn || b.Op != exec.OpLiteral {
		v := refValue(e, row)

		return v.Kind == vec.KindBool && v.Bool
	}
	v, lit := refValue(a, row), b.Value
	switch {
	case lit.Kind == vec.KindString && v.Kind == vec.KindString:
		return refCompare(op, bytes.Compare(v.Bytes, lit.Bytes))
	case lit.Kind == vec.KindBool && v.Kind == vec.KindBool:
		return (v.Bool == lit.Bool) == (op == exec.OpEq)
	case lit.Kind == vec.KindInt && v.Kind == vec.KindInt:
		return refCompare(op, cmpInt(v.Int, lit.Int))
	}
	// A string compared with a number is the number it holds.
	if n, ok := refNumeric(v); ok {
		v = n
	}
	if n, ok := refNumeric(lit); ok {
		lit = n
	}
	if v.Kind == vec.KindInt && lit.Kind == vec.KindInt {
		return refCompare(op, cmpInt(v.Int, lit.Int))
	}
	x, okx := refNumber(v)
	y, oky := refNumber(lit)
	if !okx || !oky {
		return false
	}
	switch op {
	case exec.OpEq:
		return x == y
	case exec.OpNe:
		return x != y
	case exec.OpLt:
		return x < y
	case exec.OpLe:
		return x <= y
	case exec.OpGt:
		return x > y
	}

	return x >= y
}

func cmpInt(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}

	return 0
}

// refKey renders a value so that equal values of equal kinds, and only
// those, render alike.
// refKeyValue returns the value of a group key and what tells its group
// apart: a null and a missing key form one group with a null key.
func refKeyValue(e *exec.Expr, row refRow) (exec.Value, string) {
	if e.Op == exec.OpColumn {
		v, ok := row[e.Path]
		if !ok || v.Kind == vec.KindNull || (e.Kind != exec.KindAny && v.Kind != e.Kind) {
			return exec.Value{}, "null"
		}

		v = refWhole(v)

		return v, refKey(v)
	}
	v := refWhole(refValue(e, row))
	if v.IsNull() {
		return exec.Value{}, "null"
	}

	return v, refKey(v)
}

// refWhole gives a float that equals an integer as that integer: a number
// is one key and one distinct value whichever kind it is stored as.
func refWhole(v exec.Value) exec.Value {
	if v.Kind == vec.KindFloat && v.Float >= -1<<63 && v.Float < 1<<63 && float64(int64(v.Float)) == v.Float {
		return exec.Value{Kind: vec.KindInt, Int: int64(v.Float)}
	}

	return v
}

func refKey(v exec.Value) string {
	switch v = refWhole(v); v.Kind {
	case vec.KindBool:
		return fmt.Sprintf("b:%v", v.Bool)
	case vec.KindInt:
		return fmt.Sprintf("i:%d", v.Int)
	case vec.KindFloat:
		return fmt.Sprintf("f:%016x", math.Float64bits(v.Float))
	case vec.KindString:
		return "s:" + string(v.Bytes)
	case vec.KindVariant:
		return "v:" + string(v.Bytes)
	}

	return "null"
}

type refGroup struct {
	keys []exec.Value
	aggs []refAgg
}

type refAgg struct {
	rows, values, ints, floats int64
	sumInt                     vec.Int128
	minInt, maxInt             int64
	sumFloat, minFloat, maxFlt float64
	distinct                   map[string]struct{}
	numbers                    []float64
	strs                       int64
	minStr, maxStr             string
	hashes                     map[uint64]struct{}
	// The values of the first and the last row with one, and of the rows
	// with the smallest and the largest time.
	first, last, earliest, latest exec.Value
	minTime, maxTime              int64
	// The value in the row that an ArgMin or an ArgMax chose and what
	// ordered it, and the value of the group's first row.
	arg, argBy exec.Value
	firstRow   exec.Value
}

// refRun evaluates a plan over rows and returns its output rows and column
// names.
// refRowNumber is the path that holds the number of a row while the fields
// of the rows that an aggregate picked are looked up.
const refRowNumber = "\x00row"

// refRest replaces the last value of every row, the number of the row of
// kept that it came from, by the fields of that row that the projection
// neither names nor hides, in the order of their names.
func refRest(out [][]exec.Value, names []string, kept []refRow, prj *exec.Project) ([][]exec.Value, []string) {
	hidden := append(append(slices.Clone(names), prj.Except...), refRowNumber)
	shown := func(path string) bool {
		if len(prj.Under) > 0 {
			// Only the members of the objects, less those named already.
			for _, o := range prj.Under {
				if strings.HasPrefix(path, o+".") {
					return !slices.Contains(hidden, path)
				}
			}

			return false
		}
		for _, h := range hidden {
			if path == h || strings.HasPrefix(path, h+".") {
				return false
			}
		}

		return true
	}
	seen := map[string]bool{}
	var fields []string
	for _, row := range out {
		for path := range kept[row[len(row)-1].Int] {
			if !seen[path] && shown(path) {
				seen[path] = true
				fields = append(fields, path)
			}
		}
	}
	sort.Strings(fields)
	for i, row := range out {
		from := kept[row[len(row)-1].Int]
		row = row[:len(row)-1]
		for _, path := range fields {
			row = append(row, from[path])
		}
		out[i] = row
	}

	return out, append(names, fields...)
}

func refRun(rows []refRow, plan exec.Node) ([][]exec.Value, []string) {
	srt, _ := plan.(*exec.Sort)
	if srt != nil {
		plan = srt.Input
	}
	prj, _ := plan.(*exec.Project)
	if prj != nil {
		plan = prj.Input
	}
	flt, _ := plan.(*exec.Filter)
	if flt != nil {
		plan = flt.Input
	}
	agg, _ := plan.(*exec.Aggregate)
	if agg != nil {
		plan = agg.Input
	}
	scan := plan.(*exec.Scan)
	if agg != nil && prj != nil && prj.Rest {
		// The pick that the fields follow gives the number of its row.
		numbered := make([]refRow, len(rows))
		for i, row := range rows {
			numbered[i] = maps.Clone(row)
			numbered[i][refRowNumber] = exec.Value{Kind: vec.KindInt, Int: int64(i)}
		}
		rows = numbered
		picked := *agg
		picked.Aggs = slices.Clone(agg.Aggs)
		for i, a := range picked.Aggs {
			if a.Name == prj.Exprs[len(prj.Exprs)-1].Expr.Path {
				picked.Aggs[i].Arg = exec.Col(refRowNumber, vec.KindInt)
			}
		}
		agg = &picked
	}
	var kept []refRow
	for _, row := range rows {
		if scan.Filter == nil || refTrue(scan.Filter, row) {
			kept = append(kept, row)
		}
	}

	var out [][]exec.Value
	var names []string
	switch {
	case agg != nil:
		out, names = refAggregate(kept, agg)
		if flt != nil {
			var passed [][]exec.Value
			for _, row := range out {
				named := refRow{}
				for i, name := range names {
					named[name] = row[i]
				}
				if refHaving(refTotals(flt.Cond, out, names), named) {
					passed = append(passed, row)
				}
			}
			out = passed
		}
		if prj != nil {
			in, inNames := out, names
			out, names = nil, nil
			for _, e := range prj.Exprs {
				names = append(names, e.Name)
			}
			for _, row := range in {
				named := refRow{}
				for i, name := range inNames {
					named[name] = row[i]
				}
				var res []exec.Value
				for _, e := range prj.Exprs {
					res = append(res, refPost(refTotals(e.Expr, in, inNames), named))
				}
				out = append(out, res)
			}
		}
	default:
		for _, e := range prj.Exprs {
			names = append(names, e.Name)
		}
		for i, row := range kept {
			var res []exec.Value
			for _, e := range prj.Exprs {
				res = append(res, refValue(e.Expr, row))
			}
			if prj.Rest {
				// The row's number, which refRest replaces by its fields.
				res = append(res, exec.Value{Kind: vec.KindInt, Int: int64(i)})
			}
			out = append(out, res)
		}
	}
	rest := func(out [][]exec.Value, names []string) ([][]exec.Value, []string) {
		switch {
		case prj != nil && prj.Rest && agg != nil:
			out, names = refRest(out, names[:len(names)-1], rows, prj)
		case prj != nil && prj.Rest:
			out, names = refRest(out, names, kept, prj)
		}
		if srt == nil || len(srt.Hide) == 0 {
			return out, names
		}
		var shown []int
		for c, name := range names {
			if !slices.Contains(srt.Hide, name) {
				shown = append(shown, c)
			}
		}
		for i, row := range out {
			left := make([]exec.Value, len(shown))
			for j, c := range shown {
				left[j] = row[c]
			}
			out[i] = left
		}
		left := make([]string, len(shown))
		for j, c := range shown {
			left[j] = names[c]
		}

		return out, left
	}
	if srt == nil {
		return rest(out, names)
	}
	var rowOrder []int
	if prj != nil && agg == nil {
		rowOrder = make([]int, len(kept))
		for i := range rowOrder {
			rowOrder[i] = i
		}
	}
	if len(srt.By) > 0 {
		cols := make([]int, len(srt.By))
		for i, o := range srt.By {
			for c, name := range names {
				if name == o.Column {
					cols[i] = c
				}
			}
		}
		perm := make([]int, len(out))
		for i := range perm {
			perm[i] = i
		}
		sort.SliceStable(perm, func(i, j int) bool {
			a, b := perm[i], perm[j]
			for k, o := range srt.By {
				if c := refOrder(out[a][cols[k]], out[b][cols[k]], o); c != 0 {
					return c < 0
				}
			}

			return false
		})
		sortedOut := make([][]exec.Value, len(out))
		for i, p := range perm {
			sortedOut[i] = out[p]
		}
		out = sortedOut
		if rowOrder != nil {
			sortedOrder := make([]int, len(rowOrder))
			for i, p := range perm {
				sortedOrder[i] = rowOrder[p]
			}
			rowOrder = sortedOrder
		}
	}
	if srt.Dedup != nil {
		seen := map[string]int{}
		var keyBuf []byte
		deduped := out[:0]
		for i, row := range out {
			src := kept[rowOrder[i]]
			keyBuf = keyBuf[:0]
			nullKey := false
			for _, k := range srt.Dedup.Keys {
				v := refValue(k, src)
				if v.IsNull() {
					nullKey = true

					break
				}
				keyBuf = exec.AppendKey(keyBuf, v)
			}
			if nullKey {
				if srt.Dedup.KeepNull {
					deduped = append(deduped, row)
				}

				continue
			}
			ks := string(keyBuf)
			if seen[ks] < srt.Dedup.Count {
				seen[ks]++
				deduped = append(deduped, row)
			}
		}
		out = deduped
	}
	if srt.Limit > 0 && len(out) > srt.Limit {
		out = out[:srt.Limit]
	}

	return rest(out, names)
}

// refTotals returns e with every Total replaced by the sum of its column
// over rows.
func refTotals(e *exec.Expr, rows [][]exec.Value, names []string) *exec.Expr {
	if e.Op == exec.OpTotal {
		var whole vec.Int128
		fsum, floats, any := 0.0, false, false
		for _, row := range rows {
			for c, name := range names {
				if name != e.Args[0].Path {
					continue
				}
				switch row[c].Kind {
				case vec.KindInt:
					whole.AddInt64(row[c].Int)
					any = true
				case vec.KindFloat:
					fsum, floats, any = fsum+row[c].Float, true, true
				default:
					if x, ok := refNumber(row[c]); ok {
						fsum, floats, any = fsum+x, true, true
					}
				}
			}
		}
		switch {
		case !any:
			return &exec.Expr{Op: exec.OpLiteral}
		case !floats:
			if v, ok := whole.Int64(); ok {
				return exec.Int(v)
			}
		}

		return exec.Float(whole.Float64() + fsum)
	}
	if len(e.Args) == 0 {
		return e
	}
	out := *e
	out.Args = make([]*exec.Expr, len(e.Args))
	for i, a := range e.Args {
		out.Args[i] = refTotals(a, rows, names)
	}

	return &out
}

// refHaving evaluates a filter over an aggregate's row.
func refHaving(e *exec.Expr, row refRow) bool {
	switch e.Op {
	case exec.OpAnd:
		for _, a := range e.Args {
			if !refHaving(a, row) {
				return false
			}
		}

		return true
	case exec.OpOr:
		for _, a := range e.Args {
			if refHaving(a, row) {
				return true
			}
		}

		return false
	case exec.OpNot:
		return !refHaving(e.Args[0], row)
	case exec.OpAtLeast:
		held := int64(0)
		for _, a := range e.Args {
			if refHaving(a, row) {
				held++
			}
		}

		return held >= e.Value.Int
	case exec.OpFunc, exec.OpIsNull, exec.OpIsMissing:
		v := refPost(e, row)

		return v.Kind == vec.KindBool && v.Bool
	}
	a, b := refPost(e.Args[0], row), refPost(e.Args[1], row)
	if a.IsNull() || b.IsNull() || refRank(a.Kind) != refRank(b.Kind) || a.Kind == vec.KindVariant {
		return false
	}

	return refCompare(e.Op, refOrder(a, b, exec.Order{}))
}

// refPost evaluates a projection over an aggregate's row.
func refPost(e *exec.Expr, row refRow) exec.Value {
	switch e.Op {
	case exec.OpColumn:
		return row[e.Path]
	case exec.OpLiteral:
		return e.Value
	}
	args := make([]exec.Value, len(e.Args))
	for i, a := range e.Args {
		if args[i] = refPost(a, row); args[i].Kind == exec.KindAny {
			args[i].Kind = vec.KindNull
		}
	}

	return refApply(e, args)
}

func refRank(k vec.Kind) int {
	switch k {
	case vec.KindBool:
		return 1
	case vec.KindInt, vec.KindFloat:
		return 2
	case vec.KindString:
		return 3
	}

	return 4
}

// refOrder orders two values for a sort column: nulls at the end the column
// asks for, then booleans, numbers, strings.
func refOrder(a, b exec.Value, o exec.Order) int {
	desc, null := o.Desc, 1
	if o.NullsFirst {
		null = -1
	}
	switch {
	case a.IsNull() && b.IsNull():
		return 0
	case a.IsNull():
		return null
	case b.IsNull():
		return -null
	}
	// When Lexical is not set, a string that holds a number sorts as that
	// number, after a number of the same value.
	na, nb := a, b
	ra, rb := refRank(a.Kind), refRank(b.Kind)
	if !o.Lexical {
		if n, ok := refNumeric(a); ok && a.Kind == vec.KindString {
			na, ra = n, 2
		}
		if n, ok := refNumeric(b); ok && b.Kind == vec.KindString {
			nb, rb = n, 2
		}
	}
	c := cmpInt(int64(ra), int64(rb))
	if c == 0 {
		switch ra {
		case 1:
			c = cmpInt(boolInt(a.Bool), boolInt(b.Bool))
		case 2:
			x, _ := refNumber(na)
			y, _ := refNumber(nb)
			switch {
			case na.Kind == vec.KindInt && nb.Kind == vec.KindInt:
				c = cmpInt(na.Int, nb.Int)
			case x < y:
				c = -1
			case x > y:
				c = 1
			}
			if c == 0 {
				c = cmpInt(boolInt(a.Kind == vec.KindString), boolInt(b.Kind == vec.KindString))
			}
			if c == 0 && a.Kind == vec.KindString {
				c = bytes.Compare(a.Bytes, b.Bytes)
			}
		default:
			c = bytes.Compare(a.Bytes, b.Bytes)
		}
	}
	if desc {
		return -c
	}

	return c
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}

	return 0
}

func refAggregate(rows []refRow, agg *exec.Aggregate) ([][]exec.Value, []string) {
	var names []string
	for _, k := range agg.Keys {
		names = append(names, k.Name)
	}
	for _, a := range agg.Aggs {
		names = append(names, a.Name)
	}
	groups := map[string]*refGroup{}
	var order []*refGroup
	floats := make([]bool, len(agg.Aggs))
	for _, row := range rows {
		var keys []exec.Value
		var id strings.Builder
		for _, k := range agg.Keys {
			v, name := refKeyValue(k.Expr, row)
			keys = append(keys, v)
			id.WriteString(strconv.Quote(name))
		}
		g := groups[id.String()]
		if g == nil {
			g = &refGroup{keys: keys, aggs: make([]refAgg, len(agg.Aggs))}
			for i := range g.aggs {
				g.aggs[i] = refAgg{minInt: math.MaxInt64, maxInt: math.MinInt64, minFloat: math.Inf(1), maxFlt: math.Inf(-1), distinct: map[string]struct{}{}}
			}
			groups[id.String()] = g
			order = append(order, g)
		}
		for i, a := range agg.Aggs {
			st := &g.aggs[i]
			st.rows++
			if a.Arg == nil {
				continue
			}
			v := refValue(a.Arg, row)
			if a.Func == exec.Count {
				v = refCountValue(a.Arg, row)
			}
			if st.rows == 1 {
				st.firstRow = v
			}
			if v.IsNull() {
				continue
			}
			if a.Func == exec.ArgMin || a.Func == exec.ArgMax {
				by := refValue(a.By, row)
				if _, ok := refNumber(by); ok {
					c := 1
					if !st.argBy.IsNull() {
						c = refOrder(by, st.argBy, exec.Order{Desc: a.Func == exec.ArgMin})
					}
					// Of rows that tie, an ArgMin keeps the first and an
					// ArgMax the last.
					if c > 0 || (c == 0 && a.Func == exec.ArgMax) {
						st.arg, st.argBy = v, by
					}
				}
			}
			st.values++
			if a.Func == exec.ApproxDistinct {
				if st.hashes == nil {
					st.hashes = map[uint64]struct{}{}
				}
				st.hashes[exec.DistinctHash(v)] = struct{}{}
			}
			st.distinct[refKey(v)] = struct{}{}
			if at := row[part.TimePath].Int; st.values == 1 {
				st.first, st.earliest, st.latest, st.minTime, st.maxTime = v, v, v, at, at
			} else if at < st.minTime {
				st.earliest, st.minTime = v, at
			} else if at > st.maxTime {
				st.latest, st.maxTime = v, at
			}
			st.last = v
			switch v.Kind {
			case vec.KindInt:
				st.numbers = append(st.numbers, float64(v.Int))
				st.ints++
				st.sumInt.AddInt64(v.Int)
				st.minInt, st.maxInt = min(st.minInt, v.Int), max(st.maxInt, v.Int)
			case vec.KindFloat:
				st.numbers = append(st.numbers, v.Float)
				floats[i] = true
				st.floats++
				st.sumFloat += v.Float
				st.minFloat, st.maxFlt = min(st.minFloat, v.Float), max(st.maxFlt, v.Float)
			case vec.KindString:
				s := string(v.Bytes)
				if n, ok := refNumeric(v); ok && n.Kind == vec.KindInt {
					st.numbers = append(st.numbers, float64(n.Int))
					st.ints++
					st.sumInt.AddInt64(n.Int)
					st.minInt, st.maxInt = min(st.minInt, n.Int), max(st.maxInt, n.Int)

					break
				} else if ok {
					st.numbers = append(st.numbers, n.Float)
					floats[i] = true
					st.floats++
					st.sumFloat += n.Float
					st.minFloat, st.maxFlt = min(st.minFloat, n.Float), max(st.maxFlt, n.Float)

					break
				}
				if st.strs == 0 {
					st.minStr, st.maxStr = s, s
				}
				st.strs++
				st.minStr, st.maxStr = min(st.minStr, s), max(st.maxStr, s)
			}
		}
	}
	if len(agg.Keys) == 0 && len(order) == 0 {
		g := &refGroup{aggs: make([]refAgg, len(agg.Aggs))}
		order = append(order, g)
	}
	var out [][]exec.Value
	for _, g := range order {
		row := append([]exec.Value(nil), g.keys...)
		for i, a := range agg.Aggs {
			row = append(row, refFinish(a, &g.aggs[i], floats[i]))
		}
		out = append(out, row)
	}

	return out, names
}

func refCountValue(e *exec.Expr, row refRow) exec.Value {
	if e.Op == exec.OpColumn && (e.Kind == exec.KindAny || e.Kind == vec.KindVariant) {
		v, ok := row[e.Path]
		if !ok && refHasMember(row, e.Path) {
			return exec.Value{Kind: vec.KindVariant, Bytes: refEmptyObject}
		}
		if !ok || v.Kind == vec.KindNull || (e.Kind != exec.KindAny && v.Kind != e.Kind) {
			return exec.Value{}
		}

		return v
	}
	if e.Op == exec.OpIf && len(e.Args) == 3 {
		cond := refValue(e.Args[0], row)
		if cond.Kind != vec.KindBool {
			return exec.Value{}
		}
		if cond.Bool {
			return refCountValue(e.Args[1], row)
		}

		return refCountValue(e.Args[2], row)
	}

	return refValue(e, row)
}

func refFinish(a exec.Agg, st *refAgg, float bool) exec.Value {
	intValue := func(v int64) exec.Value { return exec.Value{Kind: vec.KindInt, Int: v} }
	floatValue := func(v float64) exec.Value { return exec.Value{Kind: vec.KindFloat, Float: v} }
	n := st.ints + st.floats
	switch a.Func {
	case exec.Count:
		if a.Arg == nil {
			return intValue(st.rows)
		}

		return intValue(st.values)
	case exec.CountDistinct:
		return intValue(int64(len(st.distinct)))
	case exec.First:
		return st.first
	case exec.Last:
		return st.last
	case exec.Earliest:
		return st.earliest
	case exec.Latest:
		return st.latest
	case exec.AnyValue:
		return st.first
	case exec.ApproxDistinct:
		return intValue(exec.DistinctEstimate(st.hashes))
	case exec.Percentile:
		if n == 0 {
			return exec.Value{}
		}
		sorted := append([]float64(nil), st.numbers...)
		sort.Float64s(sorted)
		distinct := 0
		for i, x := range sorted {
			if x != 0 && (i == 0 || x != sorted[i-1]) {
				distinct++
			}
		}
		exact := sorted[min(uint64(a.P/100*float64(n)), uint64(n-1))]
		if distinct > exec.SketchExactValues {
			exact = exec.SketchValue(exact)
		}

		return floatValue(exact)
	case exec.ArgMin, exec.ArgMax:
		return st.arg
	case exec.FirstRow:
		return st.firstRow
	case exec.Min:
		// Numbers sort before strings.
		if n == 0 && st.strs > 0 {
			return refText(st.minStr)
		}
	case exec.Max:
		if st.strs > 0 {
			return refText(st.maxStr)
		}
	}
	if n == 0 {
		return exec.Value{}
	}
	switch a.Func {
	case exec.Avg:
		return floatValue((st.sumInt.Float64() + st.sumFloat) / float64(n))
	case exec.Var, exec.Stdev, exec.VarPop, exec.StdevPop:
		div := n
		if a.Func == exec.Var || a.Func == exec.Stdev {
			div--
		}
		if div < 1 {
			return exec.Value{}
		}
		mean, spread := 0.0, 0.0
		for _, x := range st.numbers {
			mean += x
		}
		mean /= float64(n)
		for _, x := range st.numbers {
			spread += (x - mean) * (x - mean)
		}
		if a.Func == exec.Var || a.Func == exec.VarPop {
			return floatValue(spread / float64(div))
		}

		return floatValue(math.Sqrt(spread / float64(div)))
	case exec.Sum:
		if !float || st.floats == 0 {
			if v, ok := st.sumInt.Int64(); ok {
				return intValue(v)
			}
		}

		return floatValue(st.sumInt.Float64() + st.sumFloat)
	case exec.Min:
		switch {
		case !float || st.floats == 0:
			return intValue(st.minInt)
		case st.ints == 0:
			return floatValue(st.minFloat)
		case !math.IsNaN(st.minFloat) && refCompareIntFloat(st.minInt, st.minFloat) < 0 && refCompareIntFloat(st.minInt, float64(st.minInt)) != 0:
			return intValue(st.minInt)
		}

		return floatValue(min(float64(st.minInt), st.minFloat))
	}
	switch {
	case !float || st.floats == 0:
		return intValue(st.maxInt)
	case st.ints == 0:
		return floatValue(st.maxFlt)
	case !math.IsNaN(st.maxFlt) && refCompareIntFloat(st.maxInt, st.maxFlt) > 0 && refCompareIntFloat(st.maxInt, float64(st.maxInt)) != 0:
		return intValue(st.maxInt)
	}

	return floatValue(max(float64(st.maxInt), st.maxFlt))
}
