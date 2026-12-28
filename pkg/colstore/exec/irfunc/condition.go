package irfunc

import (
	"net"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

var typeNames = [...]string{
	kNull: "null", kStr: "string", kInt: "int", kFloat: "float", kBool: "bool",
	kTime: "timestamp", kDur: "duration", kArray: "array", kObject: "object",
}

func init() {
	fixed("is_null", func(_ *ctx, a []val) val { return boolVal(a[0].k == kNull) })
	fixed("is_empty", func(c *ctx, a []val) val {
		if a[0].k == kNull {
			return boolVal(true)
		}
		return boolVal(a[0].k == kStr && a[0].s == "")
	})
	fixed("is_blank", func(_ *ctx, a []val) val {
		if a[0].k == kNull {
			return boolVal(true)
		}
		return boolVal(a[0].k == kStr && strings.TrimSpace(a[0].s) == "")
	})
	fixed("coalesce", func(_ *ctx, a []val) val {
		for _, v := range a {
			if v.k != kNull {
				return v
			}
		}
		return null
	})
	fixed("number_equals", func(_ *ctx, a []val) val {
		if !a[0].isNum() || !a[1].isNum() {
			return null
		}
		switch {
		case a[0].k == kInt && a[1].k == kInt:
			return boolVal(a[0].n == a[1].n)
		case a[0].k == kInt:
			return boolVal(intEqualsFloat(a[0].n, a[1].f))
		case a[1].k == kInt:
			return boolVal(intEqualsFloat(a[1].n, a[0].f))
		default:
			return boolVal(a[0].f == a[1].f)
		}
	})
	fixed("at_least", func(_ *ctx, a []val) val {
		// The conditions that are not known may still make up the number.
		need, unknown := a[0].n, int64(0)
		for _, v := range a[1:] {
			switch v.k {
			case kBool:
				need -= v.n
			case kNull:
				unknown++
			}
		}
		if need > 0 && need <= unknown {
			return null
		}
		return boolVal(need <= 0)
	})
	fixed("typeof", func(_ *ctx, a []val) val { return strVal(typeNames[a[0].k]) })
	def("cidrmatch", func(*ir.Call) (func() impl, error) {
		return func() impl {
			var lastText string
			var last *net.IPNet
			return strict(func(c *ctx, a []val) val {
				ipText, ok1 := c.str(a[0])
				cidr, ok2 := c.str(a[1])
				if !ok1 || !ok2 {
					return null
				}
				ip := net.ParseIP(strings.TrimSpace(ipText))
				if cidr != lastText || last == nil {
					_, block, err := net.ParseCIDR(strings.TrimSpace(cidr))
					if err != nil {
						return null
					}
					lastText, last = strings.Clone(cidr), block
				}
				if ip == nil {
					return null
				}
				return boolVal(last.Contains(ip))
			})
		}, nil
	})
}
