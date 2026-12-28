package irfunc

import (
	"hash/crc32"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func floatFn(f func(float64) float64) impl {
	return strict(func(_ *ctx, a []val) val {
		x, ok := numFloat(a[0])
		if !ok {
			return null
		}
		r := f(x)
		if math.IsNaN(r) || math.IsInf(r, 0) {
			return null
		}
		return floatVal(r)
	})
}

func positive(f func(float64) float64) func(float64) float64 {
	return func(x float64) float64 {
		if x <= 0 {
			return math.NaN()
		}
		return f(x)
	}
}

var pow10Uint = [...]uint64{
	1,
	10,
	100,
	1_000,
	10_000,
	100_000,
	1_000_000,
	10_000_000,
	100_000_000,
	1_000_000_000,
	10_000_000_000,
	100_000_000_000,
	1_000_000_000_000,
	10_000_000_000_000,
	100_000_000_000_000,
	1_000_000_000_000_000,
	10_000_000_000_000_000,
	100_000_000_000_000_000,
	1_000_000_000_000_000_000,
}

func roundInt64(n, d int64) (int64, bool) {
	if d >= 0 {
		return n, true
	}
	if d <= -20 {
		return 0, true
	}
	neg := n < 0
	var u uint64
	if neg {
		u = uint64(-n)
	} else {
		u = uint64(n)
	}
	if d == -19 {
		if u < 5_000_000_000_000_000_000 {
			return 0, true
		}
		return 0, false
	}
	scale := pow10Uint[-d]
	q, rem := u/scale, u%scale
	if rem >= scale/2 {
		q++
	}
	// 2^63 is not divisible by 10, so q*scale fits in int64 iff q*scale <= MaxInt64.
	if q > math.MaxInt64/scale {
		return 0, false
	}
	res := int64(q * scale)
	if neg {
		return -res, true
	}
	return res, true
}

func roundFloat64(x float64, d int64) (float64, bool) {
	if math.IsNaN(x) || math.IsInf(x, 0) {
		return 0, false
	}
	if d == 0 {
		return math.Round(x), true
	}
	if d > 0 {
		if x == 0 || x == math.Trunc(x) {
			return x, true
		}
		// A binary64 value with exponent exp has ULP 2^(exp-52), so multiplying
		// by 10^d = 2^d * 5^d is already an exact integer whenever d >= 52 - exp.
		exp := math.Ilogb(x)
		if d > 324 || d >= int64(52-exp) {
			return x, true
		}
		// Scale only the fractional part so large integer parts do not lose
		// precision or overflow when multiplied by 10^d.
		intPart, frac := math.Modf(x)
		if d <= 308 {
			p := math.Pow(10, float64(d))
			return intPart + math.Round(frac*p)/p, true
		}
		// 308 < d <= 324 and d < 52 - exp implies exp < -256 (|x| < 1e-77),
		// so scaling in two steps by 1e200 and 10^(d-200) cannot overflow.
		const p1 = 1e200
		p2 := math.Pow(10, float64(d-200))
		return intPart + (math.Round((frac*p1)*p2)/p2)/p1, true
	}
	if d <= -309 {
		return math.Copysign(0, x), true
	}
	q := math.Pow(10, float64(-d))
	r := math.Round(x/q) * q
	if math.IsInf(r, 0) {
		return 0, false
	}
	return r, true
}

func init() {
	fixed("abs", strict(func(_ *ctx, a []val) val {
		if a[0].k == kInt {
			n := a[0].n
			if n == math.MinInt64 {
				return null
			}
			if n < 0 {
				n = -n
			}
			return intVal(n)
		}
		f, ok := numFloat(a[0])
		if !ok {
			return null
		}
		return floatVal(math.Abs(f))
	}))
	roundTo := func(f func(float64) float64) impl {
		return strict(func(_ *ctx, a []val) val {
			if a[0].k == kInt {
				return a[0]
			}
			x, ok := numFloat(a[0])
			if !ok || math.IsNaN(x) || math.IsInf(x, 0) {
				return null
			}
			return intVal(toInt(f(x)))
		})
	}
	fixed("ceil", roundTo(math.Ceil))
	fixed("floor", roundTo(math.Floor))
	fixed("round", strict(func(_ *ctx, a []val) val {
		d := int64(0)
		if len(a) > 1 {
			var ok bool
			if d, ok = numInt(a[1]); !ok {
				return null
			}
		}
		if a[0].k == kInt {
			v, ok := roundInt64(a[0].n, d)
			if !ok {
				return null
			}
			return intVal(v)
		}
		x, ok := numFloat(a[0])
		if !ok {
			return null
		}
		v, ok := roundFloat64(x, d)
		if !ok {
			return null
		}
		return floatVal(v)
	}))
	fixed("rint", floatFn(math.RoundToEven))
	fixed("sqrt", floatFn(math.Sqrt))
	fixed("cbrt", floatFn(math.Cbrt))
	fixed("exp", floatFn(math.Exp))
	fixed("expm1", floatFn(math.Expm1))
	fixed("ln", floatFn(positive(math.Log)))
	fixed("log2", floatFn(positive(math.Log2)))
	fixed("log10", floatFn(positive(math.Log10)))
	fixed("log", strict(func(_ *ctx, a []val) val {
		x, ok := numFloat(a[len(a)-1])
		if !ok || x <= 0 {
			return null
		}
		if len(a) == 1 {
			return floatVal(math.Log(x))
		}
		b, ok := numFloat(a[0])
		if !ok || b <= 0 || b == 1 {
			return null
		}
		return floatVal(math.Log(x) / math.Log(b))
	}))
	fixed("pow", strict(func(_ *ctx, a []val) val {
		x, ok1 := numFloat(a[0])
		y, ok2 := numFloat(a[1])
		r := math.Pow(x, y)
		if !ok1 || !ok2 || math.IsNaN(r) || math.IsInf(r, 0) {
			return null
		}
		return floatVal(r)
	}))
	fixed("mod", func(_ *ctx, a []val) val {
		x, y := numericPair(a[0], a[1])
		switch {
		case x.k == kInt && y.k == kInt:
			if y.n == 0 {
				return null
			}
			return intVal(x.n % y.n)
		case x.k == kDur && y.k == kDur:
			if y.n == 0 {
				return null
			}
			return durVal(x.dur() % y.dur())
		}
		return null
	})
	fixed("sign", strict(func(_ *ctx, a []val) val {
		x, ok := numFloat(a[0])
		if !ok {
			return null
		}
		switch {
		case x > 0:
			return intVal(1)
		case x < 0:
			return intVal(-1)
		}
		return intVal(0)
	}))
	for name, f := range map[string]func(float64) float64{
		"sin": math.Sin, "cos": math.Cos, "tan": math.Tan, "asin": math.Asin, "acos": math.Acos,
		"sinh": math.Sinh, "cosh": math.Cosh, "degrees": func(x float64) float64 { return x * 180 / math.Pi },
		"radians": func(x float64) float64 { return x * math.Pi / 180 }, "cot": func(x float64) float64 { return 1 / math.Tan(x) },
	} {
		fixed(name, floatFn(f))
	}
	atan := strict(func(_ *ctx, a []val) val {
		y, ok := numFloat(a[0])
		if !ok {
			return null
		}
		if len(a) == 1 {
			return floatVal(math.Atan(y))
		}
		x, ok := numFloat(a[1])
		if !ok {
			return null
		}
		return floatVal(math.Atan2(y, x))
	})
	fixed("atan", atan)
	fixed("atan2", atan)
	fixed("pi", func(*ctx, []val) val { return floatVal(math.Pi) })
	fixed("e", func(*ctx, []val) val { return floatVal(math.E) })
	fixed("conv", strict(func(c *ctx, a []val) val {
		s, ok := c.str(a[0])
		from, ok1 := numInt(a[1])
		to, ok2 := numInt(a[2])
		if !ok || !ok1 || !ok2 || from < 2 || from > 36 || to < 2 || to > 36 {
			return null
		}
		n, err := strconv.ParseInt(strings.TrimSpace(s), int(from), 64)
		if err != nil {
			return null
		}
		start := len(c.out)
		c.out = strconv.AppendInt(c.out, n, int(to))
		return c.result(start)
	}))
	fixed("crc32", strFn(func(_ *ctx, s string) val { return intVal(int64(crc32.ChecksumIEEE(stringBytes(s)))) }))
	sumAvg := func(avg bool) impl {
		return strict(func(_ *ctx, a []val) val {
			allInt := true
			var fsum float64
			var isum vec.Int128
			for _, v := range a {
				if v.k == kInt {
					isum.AddInt64(v.n)
					continue
				}
				f, ok := numFloat(v)
				if !ok {
					return null
				}
				allInt = false
				fsum += f
			}
			if avg {
				return floatVal((isum.Float64() + fsum) / float64(len(a)))
			}
			if allInt {
				if n, ok := isum.Int64(); ok {
					return intVal(n)
				}
			}
			return floatVal(isum.Float64() + fsum)
		})
	}
	fixed("scalar_sum", sumAvg(false))
	fixed("scalar_avg", sumAvg(true))
	extreme := func(greater bool) func(*ir.Call) (func() impl, error) {
		return func(call *ir.Call) (func() impl, error) {
			widenFloat := call != nil && call.T.Kind == ir.KindFloat
			fn := func(_ *ctx, a []val) val {
				best := null
				for _, v := range a {
					if v.k == kNull {
						continue
					}
					if best.k == kNull {
						best = v
						continue
					}
					x, y := numericPair(v, best)
					cmp, isNull := strictCompare(x, y)
					if isNull {
						continue
					}
					if (greater && cmp > 0) || (!greater && cmp < 0) {
						best = v
					}
				}
				if widenFloat && best.k == kInt {
					return floatVal(float64(best.n))
				}
				return best
			}
			return func() impl { return fn }, nil
		}
	}
	def("greatest", extreme(true))
	def("least", extreme(false))
	fixed("num_bucket", strict(func(_ *ctx, a []val) val {
		if a[0].k == kInt && a[1].k == kInt && a[1].n > 0 {
			x, w := a[0].n, a[1].n
			q := x / w
			if x%w != 0 && x < 0 {
				q--
			}
			return intVal(q * w)
		}
		x, ok1 := numFloat(a[0])
		w, ok2 := numFloat(a[1])
		if !ok1 || !ok2 || w <= 0 {
			return null
		}
		return floatVal(math.Floor(x/w) * w)
	}))
}

func init() {
	// A seed makes the numbers of one computation of the call repeat from
	// query to query; without one, they come from the shared source.
	def("rand", func(call *ir.Call) (func() impl, error) {
		seed, seeded := constInt(call, 0)

		return func() impl {
			var r *rand.Rand
			if seeded {
				r = rand.New(rand.NewPCG(uint64(seed), uint64(seed)))
			}

			return func(*ctx, []val) val {
				if r != nil {
					return floatVal(r.Float64())
				}

				return floatVal(rand.Float64())
			}
		}, nil
	})
}
