package exec_test

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// shout is a function of the caller's: the upper case of a string between
// marks, the number of an integer as text, "none" for a null and "absent"
// for a field that the row does not hold.
func shout(made *atomic.Int64) func() exec.Func {
	return func() exec.Func {
		if made != nil {
			made.Add(1)
		}

		return func(args []exec.Value, buf []byte) (exec.Value, []byte) {
			switch v := args[0]; v.Kind {
			case vec.KindString:
				buf = append(append(append(buf, '<'), bytes.ToUpper(v.Bytes)...), '>')
			case vec.KindInt:
				buf = strconv.AppendInt(buf, v.Int, 10)
			case vec.KindNull:
				buf = append(buf, "none"...)
			case exec.KindAny:
				buf = append(buf, "absent"...)
			default:
				return exec.Value{}, buf
			}
			for _, more := range args[1:] {
				buf = append(append(buf, '+'), more.Bytes...)
			}

			return exec.Value{Kind: vec.KindString, Bytes: buf}, buf
		}
	}
}

// longer is true for strings of more bytes than the second argument says.
func longer() exec.Func {
	return func(args []exec.Value, buf []byte) (exec.Value, []byte) {
		if args[0].Kind != vec.KindString || args[1].Kind != vec.KindInt {
			return exec.Value{}, buf
		}

		return exec.Value{Kind: vec.KindBool, Bool: int64(len(args[0].Bytes)) > args[1].Int}, buf
	}
}

// TestAggregatesOfFunctionsOfOneArgument requires that aggregates of
// different functions of one argument each compute their own, and that
// calls of one name with the same arguments are computed once.
func TestAggregatesOfFunctionsOfOneArgument(t *testing.T) {
	plan := func(aggs ...exec.Agg) exec.Node {
		return &exec.Aggregate{Input: &exec.Scan{}, Keys: keys("kind"), Aggs: aggs}
	}
	eachLayout(t, 3000, func(t *testing.T, snap *colstore.Snapshot, rows []refRow, workers int) {
		check(t, snap, rows, plan(
			exec.Agg{Name: "lo", Func: exec.Min, Arg: fn("lower", anyOf("user"))},
			exec.Agg{Name: "hi", Func: exec.Max, Arg: fn("upper", anyOf("user"))},
			exec.Agg{Name: "loud", Func: exec.Max, Arg: exec.Call(shout(nil), anyOf("user"))},
			exec.Agg{Name: "len", Func: exec.Sum, Arg: fn("length", anyOf("user"))},
			exec.Agg{Name: "first", Func: exec.Sum, Arg: fn("ascii", anyOf("user"))}), false, workers)
	})

	tbl := buildTable(t, synthDocs(300, 1), "ts", layout{blockRows: 64, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()
	// made counts the functions made for the calls of shout in the plan.
	made := func(name string, calls int) int64 {
		var n atomic.Int64
		aggs := make([]exec.Agg, calls)
		for i := range aggs {
			arg := exec.Call(shout(&n), anyOf("user"))
			arg.Name = name
			aggs[i] = exec.Agg{Name: strconv.Itoa(i), Func: exec.Max, Arg: arg}
		}
		if _, err := exec.Run(context.Background(), snap, plan(aggs...), exec.Options{Workers: 1}); err != nil {
			t.Fatal(err)
		}

		return n.Load()
	}
	once := made("shout", 1)
	if once == 0 {
		t.Fatal("the function was never made")
	}
	if twice := made("shout", 2); twice != once {
		t.Errorf("two calls of one name made %d functions, one call %d", twice, once)
	}
	if twice := made("", 2); twice != 2*once {
		t.Errorf("two calls without a name made %d functions, one call %d", twice, once)
	}
}

func TestFunctionsOfTheCaller(t *testing.T) {
	var made atomic.Int64
	count := []exec.Agg{{Name: "n", Func: exec.Count}}
	cases := map[string]exec.Node{
		"a key of a dictionary column": &exec.Aggregate{Input: &exec.Scan{}, Keys: []exec.Named{named("k", exec.Call(shout(&made), anyOf("kind")))}, Aggs: count},
		"a key of a column of many values": &exec.Aggregate{Input: &exec.Scan{Filter: exec.Lt(num("id"), exec.Int(400))},
			Keys: []exec.Named{named("k", exec.Call(shout(nil), anyOf("user"), exec.Str("x")))}, Aggs: count},
		"a key of a column of several kinds": &exec.Aggregate{Input: &exec.Scan{}, Keys: []exec.Named{named("k", exec.Call(shout(nil), anyOf("n")))}, Aggs: count},
		"an argument that is a function":     &exec.Aggregate{Input: &exec.Scan{}, Keys: []exec.Named{named("k", exec.Call(shout(nil), fn("upper", anyOf("coll")), anyOf("op")))}, Aggs: count},
		"rows": &exec.Sort{Input: &exec.Project{Input: &exec.Scan{}, Exprs: []exec.Named{named("id", num("id")), named("m", exec.Call(shout(nil), anyOf("msg")))}},
			By: []exec.Order{{Column: "id"}}, Limit: 50},
		"a filter":                  &exec.Aggregate{Input: &exec.Scan{Filter: exec.And(exec.Call(longer, anyOf("msg"), exec.Int(20)), exec.Eq(anyOf("kind"), exec.Str("commit")))}, Aggs: count},
		"a filter that is not true": &exec.Aggregate{Input: &exec.Scan{Filter: exec.Not(exec.Call(longer, anyOf("msg"), exec.Int(20)))}, Aggs: count},
		"an aggregate of a function": &exec.Aggregate{Input: &exec.Scan{}, Keys: keys("kind"),
			Aggs: []exec.Agg{{Name: "least", Func: exec.Min, Arg: exec.Call(shout(nil), anyOf("coll"))}, {Name: "kinds", Func: exec.CountDistinct, Arg: exec.Call(shout(nil), anyOf("op"))}}},
		"above an aggregate": &exec.Sort{Input: &exec.Project{Input: &exec.Filter{
			Input: &exec.Aggregate{Input: &exec.Scan{}, Keys: keys("coll"), Aggs: []exec.Agg{{Name: "n", Func: exec.Count}, {Name: "last", Func: exec.Max, Arg: anyOf("msg")}}},
			Cond:  exec.And(exec.Call(longer, anyOf("last"), exec.Int(3)), exec.Gt(anyOf("n"), exec.Int(1)))},
			Exprs: []exec.Named{named("coll", anyOf("coll")), named("loud", exec.Call(shout(nil), anyOf("last"), anyOf("coll")))}}, By: []exec.Order{{Column: "coll"}}},
	}
	eachLayout(t, 3000, func(t *testing.T, snap *colstore.Snapshot, rows []refRow, workers int) {
		for name, plan := range cases {
			t.Run(name, func(t *testing.T) {
				_, sorted := plan.(*exec.Sort)
				check(t, snap, rows, plan, sorted, workers)
			})
		}
	})
	if made.Load() == 0 {
		t.Fatal("the function of a key was never made")
	}
	tbl := buildTable(t, synthDocs(10, 1), "ts", layout{blockRows: 64, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()
	for name, e := range map[string]*exec.Expr{"without an implementation": exec.Call(nil, anyOf("kind")), "without arguments": exec.Call(shout(nil))} {
		plan := &exec.Project{Input: &exec.Scan{}, Exprs: []exec.Named{named("x", e)}}
		if _, err := exec.Run(context.Background(), snap, plan, exec.Options{}); !errors.Is(err, exec.ErrUnsupported) {
			t.Errorf("a function %s: %v", name, err)
		}
	}
}

// TestComputedStringsPastFourGiB requires that a query whose expression gives
// the rows of one block more than 4 GiB of strings fails with an error that
// names the limit.
func TestComputedStringsPastFourGiB(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("needs an int of 64 bits")
	}
	// 1 << 32 bytes, written so that the test compiles where int has 32
	// bits. Nothing writes them, so their memory stays unused.
	huge := make([]byte, 1<<(strconv.IntSize/2))
	t.Cleanup(func() {
		huge = nil
		runtime.GC()
	})
	giant := func() exec.Func {
		return func(_ []exec.Value, buf []byte) (exec.Value, []byte) {
			return exec.Value{Kind: vec.KindString, Bytes: huge}, buf
		}
	}
	tbl := buildTable(t, synthDocs(200, 1), "ts", layout{blockRows: 64, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()
	count := []exec.Agg{{Name: "n", Func: exec.Count}}
	for name, plan := range map[string]exec.Node{
		"a key":                   &exec.Aggregate{Input: &exec.Scan{}, Keys: []exec.Named{named("k", exec.Call(giant, anyOf("user")))}, Aggs: count},
		"a key over a dictionary": &exec.Aggregate{Input: &exec.Scan{}, Keys: []exec.Named{named("k", exec.Call(giant, anyOf("kind")))}, Aggs: count},
		"an argument":             &exec.Aggregate{Input: &exec.Scan{}, Aggs: []exec.Agg{{Name: "m", Func: exec.Max, Arg: exec.Call(giant, anyOf("user"))}}},
		"a filter":                &exec.Aggregate{Input: &exec.Scan{Filter: exec.Eq(exec.Call(giant, anyOf("user")), exec.Str("x"))}, Aggs: count},
	} {
		if _, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2}); !errors.Is(err, exec.ErrComputedStrings) {
			t.Errorf("%s: got %v, want %v", name, err, exec.ErrComputedStrings)
		}
	}
}
