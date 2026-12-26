package irfunc

import (
	"fmt"
	"math"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

const maxRepeatLen = 1 << 20 // 1 MiB safety cap for repeat/lpad/rpad

func init() {
	registerAnalyticsString()
	registerAnalyticsURL()
	registerAnalyticsIP()
	registerAnalyticsArray()
	registerAnalyticsBucketing()
}

func registerAnalyticsString() {
	fixed("starts_with", strict(func(c *ctx, a []val) val {
		s, ok1 := c.str(a[0])
		pre, ok2 := c.str(a[1])
		if !ok1 || !ok2 {
			return null
		}
		return boolVal(strings.HasPrefix(s, pre))
	}))
	fixed("ends_with", strict(func(c *ctx, a []val) val {
		s, ok1 := c.str(a[0])
		suf, ok2 := c.str(a[1])
		if !ok1 || !ok2 {
			return null
		}
		return boolVal(strings.HasSuffix(s, suf))
	}))
	fixed("split_part", strict(func(c *ctx, a []val) val {
		s, ok1 := c.str(a[0])
		sep, ok2 := c.str(a[1])
		idx, ok3 := numInt(a[2])
		if !ok1 || !ok2 || !ok3 {
			return null
		}
		if idx == 0 {
			return strVal("")
		}
		parts := strings.Split(s, sep)
		n := int64(len(parts))
		var pos int64
		if idx > 0 {
			pos = idx - 1
		} else {
			pos = n + idx
		}
		if pos < 0 || pos >= n {
			return strVal("")
		}
		return strVal(parts[pos])
	}))
	padFn := func(left bool) impl {
		return strict(func(c *ctx, a []val) val {
			s, ok1 := c.str(a[0])
			target, ok2 := numInt(a[1])
			if !ok1 || !ok2 {
				return null
			}
			if target <= 0 {
				return strVal("")
			}
			pad := " "
			if len(a) > 2 {
				p, ok := c.str(a[2])
				if !ok {
					return null
				}
				pad = p
			}
			sRunes := int64(utf8.RuneCountInString(s))
			if sRunes >= target {
				return c.runes(s, 0, target)
			}
			if pad == "" {
				return strVal(s)
			}
			padRunes := int64(utf8.RuneCountInString(pad))
			need := target - sRunes
			if need > maxRepeatLen || int64(len(s)) > maxRepeatLen {
				return null
			}
			full := need / padRunes
			rem := need % padRunes
			if full > (maxRepeatLen-int64(len(s)))/int64(len(pad)) {
				return null
			}
			remBytes := 0
			if rem > 0 {
				var i int64
				for off := range pad {
					if i == rem {
						remBytes = off
						break
					}
					i++
				}
			}
			if int64(len(s))+full*int64(len(pad))+int64(remBytes) > maxRepeatLen {
				return null
			}
			start := len(c.out)
			appendPad := func() {
				for range full {
					c.out = append(c.out, pad...)
				}
				if remBytes > 0 {
					c.out = append(c.out, pad[:remBytes]...)
				}
			}
			if left {
				appendPad()
				c.out = append(c.out, s...)
			} else {
				c.out = append(c.out, s...)
				appendPad()
			}
			return c.result(start)
		})
	}
	fixed("lpad", padFn(true))
	fixed("rpad", padFn(false))
	fixed("repeat", strict(func(c *ctx, a []val) val {
		s, ok1 := c.str(a[0])
		n, ok2 := numInt(a[1])
		if !ok1 || !ok2 {
			return null
		}
		if n <= 0 || s == "" {
			return strVal("")
		}
		if n > maxRepeatLen || int64(len(s)) > maxRepeatLen || n > maxRepeatLen/int64(len(s)) {
			return null
		}
		start := len(c.out)
		c.out = slices.Grow(c.out, len(s)*int(n))
		for range n {
			c.out = append(c.out, s...)
		}
		return c.result(start)
	}))
	def("regexp_extract_all", func(call *ir.Call) (func() impl, error) {
		pattern, ok := constString(call, 1)
		if !ok {
			return nil, errorf("regexp_extract_all needs a constant pattern")
		}
		re, err := regexp.Compile(pattern)
		if err != nil {
			return nil, err
		}
		group, _ := constInt(call, 2)
		f := strFn(func(c *ctx, s string) val {
			if group < 0 || int(group) > re.NumSubexp() {
				return c.encoded(kArray, []any{})
			}
			matches := re.FindAllStringSubmatch(s, -1)
			out := make([]any, 0, len(matches))
			g := int(group)
			for _, m := range matches {
				if g < len(m) {
					out = append(out, m[g])
				}
			}
			return c.encoded(kArray, out)
		})
		return func() impl { return first(f) }, nil
	})
	def("regexp_extract_groups", func(call *ir.Call) (func() impl, error) {
		pattern, ok := constString(call, 1)
		if !ok {
			return nil, errorf("regexp_extract_groups needs a constant pattern")
		}
		re, err := regexp.Compile(pattern)
		if err != nil {
			return nil, err
		}
		type namedGroup struct {
			name string
			idx  int
		}
		names := re.SubexpNames()
		var groups []namedGroup
		for i := 1; i < len(names); i++ {
			if names[i] != "" {
				groups = append(groups, namedGroup{name: names[i], idx: i})
			}
		}
		f := strFn(func(c *ctx, s string) val {
			m := re.FindStringSubmatchIndex(s)
			if m == nil {
				return null
			}
			obj := make(map[string]any, len(groups))
			for _, g := range groups {
				lo, hi := m[g.idx*2], m[g.idx*2+1]
				if lo >= 0 && hi >= lo {
					obj[g.name] = s[lo:hi]
				} else {
					obj[g.name] = nil
				}
			}
			return c.encoded(kObject, obj)
		})
		return func() impl { return first(f) }, nil
	})
}

func parseLogURL(raw string) (*url.URL, bool) {
	if raw == "" {
		return nil, false
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, false
	}
	return u, true
}

func registerAnalyticsURL() {
	fixed("url_protocol", strFn(func(_ *ctx, s string) val {
		u, ok := parseLogURL(s)
		if !ok {
			return strVal("")
		}
		return strVal(u.Scheme)
	}))
	fixed("url_host", strFn(func(_ *ctx, s string) val {
		u, ok := parseLogURL(s)
		if !ok {
			return strVal("")
		}
		return strVal(u.Hostname())
	}))
	fixed("url_path", strFn(func(_ *ctx, s string) val {
		u, ok := parseLogURL(s)
		if !ok {
			return strVal("")
		}
		return strVal(u.Path)
	}))
	fixed("url_query", strFn(func(_ *ctx, s string) val {
		u, ok := parseLogURL(s)
		if !ok {
			return strVal("")
		}
		return strVal(u.RawQuery)
	}))
	fixed("url_param", strict(func(c *ctx, a []val) val {
		raw, ok1 := c.str(a[0])
		name, ok2 := c.str(a[1])
		if !ok1 || !ok2 {
			return null
		}
		u, ok := parseLogURL(raw)
		if !ok || u.RawQuery == "" {
			return null
		}
		q, err := url.ParseQuery(u.RawQuery)
		if err != nil {
			return null
		}
		vals, exists := q[name]
		if !exists || len(vals) == 0 {
			return null
		}
		return strVal(vals[0])
	}))
}

func registerAnalyticsIP() {
	fixed("is_ipv4", strFn(func(_ *ctx, s string) val {
		addr, err := netip.ParseAddr(strings.TrimSpace(s))
		return boolVal(err == nil && addr.Is4())
	}))
	fixed("is_ipv6", strFn(func(_ *ctx, s string) val {
		addr, err := netip.ParseAddr(strings.TrimSpace(s))
		return boolVal(err == nil && addr.Is6())
	}))
	fixed("is_private_ip", strFn(func(_ *ctx, s string) val {
		addr, err := netip.ParseAddr(strings.TrimSpace(s))
		if err != nil {
			return null
		}
		return boolVal(addr.IsPrivate() || addr.IsLoopback() || addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast())
	}))
	fixed("ipv4_to_int", strFn(func(_ *ctx, s string) val {
		addr, err := netip.ParseAddr(strings.TrimSpace(s))
		if err != nil || !addr.Is4() {
			return null
		}
		b := addr.As4()
		n := uint32(b[0])<<24 | uint32(b[1])<<16 | uint32(b[2])<<8 | uint32(b[3])
		return intVal(int64(n))
	}))
	fixed("int_to_ipv4", strict(func(_ *ctx, a []val) val {
		n, ok := numInt(a[0])
		if !ok || n < 0 || n > math.MaxUint32 {
			return null
		}
		addr := netip.AddrFrom4([4]byte{
			byte(n >> 24),
			byte(n >> 16),
			byte(n >> 8),
			byte(n),
		})
		return strVal(addr.String())
	}))
}

func registerAnalyticsArray() {
	fixed("array_contains", strict(func(_ *ctx, a []val) val {
		if a[0].k != kArray {
			return boolVal(elemsEqual(leaf(a[0]), leaf(a[1])))
		}
		target := leaf(a[1])
		for _, e := range elements(a[0]) {
			if elemsEqual(e, target) {
				return boolVal(true)
			}
		}
		return boolVal(false)
	}))
	fixed("array_position", strict(func(_ *ctx, a []val) val {
		if a[0].k != kArray {
			return null
		}
		target := leaf(a[1])
		for i, e := range elements(a[0]) {
			if elemsEqual(e, target) {
				return intVal(int64(i + 1))
			}
		}
		return intVal(0)
	}))
	fixed("array_sort", strict(func(c *ctx, a []val) val {
		if a[0].k != kArray {
			return a[0]
		}
		src := elements(a[0])
		out := make([]any, len(src))
		copy(out, src)
		slices.SortFunc(out, compareElems)
		return c.encoded(kArray, out)
	}))
	fixed("array_slice", strict(func(c *ctx, a []val) val {
		if a[0].k != kArray {
			return null
		}
		elems := elements(a[0])
		n := int64(len(elems))
		start, ok := numInt(a[1])
		if !ok {
			return null
		}
		var from int64
		switch {
		case start > 0:
			from = start - 1
		case start < 0:
			from = n + start
		default:
			return c.encoded(kArray, []any{})
		}
		if from < 0 {
			from = 0
		}
		if from >= n {
			return c.encoded(kArray, []any{})
		}
		to := n
		if len(a) > 2 {
			length, ok := numInt(a[2])
			if !ok {
				return null
			}
			if length <= 0 {
				return c.encoded(kArray, []any{})
			}
			if length < to-from {
				to = from + length
			}
		}
		return c.encoded(kArray, elems[from:to])
	}))
}

func registerAnalyticsBucketing() {
	fixed("width_bucket", strict(func(_ *ctx, a []val) val {
		x, ok1 := numFloat(a[0])
		lo, ok2 := numFloat(a[1])
		hi, ok3 := numFloat(a[2])
		cnt, ok4 := numInt(a[3])
		if !ok1 || !ok2 || !ok3 || !ok4 || cnt <= 0 || cnt == math.MaxInt64 ||
			math.IsNaN(x) || math.IsNaN(lo) || math.IsNaN(hi) || math.IsInf(lo, 0) || math.IsInf(hi, 0) || hi <= lo {
			return null
		}
		if x < lo {
			return intVal(0)
		}
		if x >= hi {
			return intVal(cnt + 1)
		}
		b := int64(math.Floor((x-lo)/(hi-lo)*float64(cnt))) + 1
		if b < 1 {
			b = 1
		}
		if b > cnt {
			b = cnt
		}
		return intVal(b)
	}))
	fixed("format_bytes", strict(func(_ *ctx, a []val) val {
		n, ok := numFloat(a[0])
		if !ok || math.IsNaN(n) || math.IsInf(n, 0) {
			return null
		}
		sign := ""
		if n < 0 {
			sign = "-"
			n = -n
		}
		units := []string{"B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"}
		idx := 0
		for n >= 1024 && idx < len(units)-1 {
			n /= 1024
			idx++
		}
		if idx == 0 {
			return strVal(fmt.Sprintf("%s%.0f %s", sign, n, units[idx]))
		}
		return strVal(fmt.Sprintf("%s%.2f %s", sign, n, units[idx]))
	}))
}
