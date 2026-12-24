package lexer

import (
	"strconv"
	"unicode/utf8"
)

// ValIdx sentinel encodings for pointer-free CompactToken value slicing.
const (
	valNone  int32 = -4 // empty value (punctuation, EOF, Illegal)
	valParam int32 = -3 // src[StartOff+1 : EndOff] ($1, $name)
	valInner int32 = -2 // src[StartOff+1 : EndOff-1] (unescaped '...', "...", `...`)
	valRaw   int32 = -1 // src[StartOff : EndOff] (unquoted Ident, Int, Float)
)

// CompactToken is a 32-byte, pointer-free lexical token for zero-barrier
// pooled scanning in pkg/sql/parser. Because it contains no Go pointers, Go's
// allocator places []CompactToken in noscan spans and skips GC write barriers
// and pool-release clearing.
type CompactToken struct {
	StartOff  int32
	EndOff    int32
	StartLine int32
	StartCol  int32
	EndLine   int32
	EndCol    int32
	ValIdx    int32
	Kind      Kind
	Quoted    bool
	KW        Keyword
}

// StartPos unpacks the start Pos of t.
func (t CompactToken) StartPos() Pos {
	return Pos{Offset: int(t.StartOff), Line: int(t.StartLine), Col: int(t.StartCol)}
}

// EndPos unpacks the end Pos of t.
func (t CompactToken) EndPos() Pos {
	return Pos{Offset: int(t.EndOff), Line: int(t.EndLine), Col: int(t.EndCol)}
}

// Raw returns the zero-copy source slice of t.
func (t CompactToken) Raw(src string) string {
	return src[t.StartOff:t.EndOff]
}

// Value returns the unescaped value of t, slicing src zero-copy when no escape
// processing was required.
func (t CompactToken) Value(src string, unescaped []string) string {
	switch t.ValIdx {
	case valRaw:
		return src[t.StartOff:t.EndOff]
	case valInner:
		return src[t.StartOff+1 : t.EndOff-1]
	case valParam:
		return src[t.StartOff+1 : t.EndOff]
	case valNone:
		return ""
	default:
		return unescaped[t.ValIdx]
	}
}

// Is reports whether t is an unquoted Ident matching ASCII uppercase kw.
func (t CompactToken) Is(src, kw string) bool {
	if t.Kind != Ident || t.Quoted || int(t.EndOff-t.StartOff) != len(kw) {
		return false
	}
	return eqUpper(src[t.StartOff:t.EndOff], kw)
}

// AppendCompactTokensLimit tokenizes src into pointer-free CompactTokens,
// appending to dst and unescaped. Callers must enforce len(src) <= math.MaxInt32.
func AppendCompactTokensLimit(dst []CompactToken, unescaped []string, src string, maxTokens int) ([]CompactToken, []string, []*Error) {
	est := len(src)/3 + 16
	if maxTokens > 0 && est > maxTokens+1 {
		est = maxTokens + 1
	}
	if cap(dst)-len(dst) < est {
		grown := make([]CompactToken, len(dst), len(dst)+est)
		copy(grown, dst)
		dst = grown
	}
	base := len(dst)
	toks := dst
	n := len(src)
	off := 0
	line := 1
	col := 1
	var errs []*Error

	for {
		for off < n {
			c := src[off]
			if c > ' ' {
				break
			}
			if c == ' ' || c == '\t' || c == '\r' || c == '\f' || c == '\v' {
				off++
				col++
				continue
			}
			if c == '\n' {
				off++
				line++
				col = 1
				continue
			}
			break
		}
		if off >= n {
			toks = append(toks, CompactToken{
				StartOff: int32(off), EndOff: int32(off),
				StartLine: int32(line), EndLine: int32(line),
				StartCol: int32(col), EndCol: int32(col),
				ValIdx: valNone, Kind: EOF,
			})
			return toks, unescaped, errs
		}

		c := src[off]
		if c == '-' && off+1 < n && src[off+1] == '-' {
			off += 2
			col += 2
			l := scanner{src: src, off: off, line: line, col: col, errs: errs}
			l.skipLineComment()
			off, line, col, errs = l.off, l.line, l.col, l.errs
			continue
		}
		if c == '/' && off+1 < n && src[off+1] == '*' {
			l := scanner{src: src, off: off, line: line, col: col, errs: errs}
			l.skipBlockComment()
			off, line, col, errs = l.off, l.line, l.col, l.errs
			continue
		}

		if maxTokens > 0 && len(toks)-base >= maxTokens {
			p := Pos{Offset: off, Line: line, Col: col}
			errs = append(errs, &Error{
				Pos: p,
				End: p,
				Msg: "query exceeds maximum token limit of " + strconv.Itoa(maxTokens),
			})
			toks = append(toks, CompactToken{
				StartOff: int32(off), EndOff: int32(off),
				StartLine: int32(line), EndLine: int32(line),
				StartCol: int32(col), EndCol: int32(col),
				ValIdx: valNone, Kind: EOF,
			})
			return toks, unescaped, errs
		}

		ti := len(toks)
		if ti == cap(toks) {
			grown := make([]CompactToken, ti+1, ti*2+16)
			copy(grown, toks)
			toks = grown
		} else {
			toks = toks[:ti+1]
		}
		tok := &toks[ti]
		sOff := off
		sLine := line
		sCol := col
		cls := charClass[c]

		if cls&clsIdentStart != 0 {
			if (c == 'E' || c == 'e') && off+1 < n && src[off+1] == '\'' {
				var full Token
				l := scanner{src: src, off: off, line: line, col: col, errs: errs}
				l.escapeString(&full, Pos{Offset: sOff, Line: sLine, Col: sCol})
				off, line, col, errs = l.off, l.line, l.col, l.errs
				valIdx := valNone
				if full.Kind == String {
					valIdx = int32(len(unescaped))
					unescaped = append(unescaped, full.Value)
				}
				*tok = CompactToken{
					StartOff: int32(sOff), EndOff: int32(off),
					StartLine: int32(sLine), EndLine: int32(line),
					StartCol: int32(sCol), EndCol: int32(col),
					ValIdx: valIdx, Kind: full.Kind,
				}
				continue
			}
			i := off + 1
			for i < n && charClass[src[i]]&clsIdentPart != 0 {
				i++
			}
			col += i - off
			off = i
			*tok = CompactToken{
				StartOff: int32(sOff), EndOff: int32(i),
				StartLine: int32(sLine), EndLine: int32(line),
				StartCol: int32(sCol), EndCol: int32(col),
				ValIdx: valRaw, Kind: Ident, KW: lookupKeyword(src[sOff:i]),
			}
			continue
		}

		if cls&clsDigit != 0 {
			i := off + 1
			for i < n && charClass[src[i]]&clsDigit != 0 {
				i++
			}
			if i >= n || (src[i] != '.' && src[i] != 'e' && src[i] != 'E' &&
				(c != '0' || i != off+1 || (src[i] != 'x' && src[i] != 'X'))) {
				col += i - off
				off = i
				*tok = CompactToken{
					StartOff: int32(sOff), EndOff: int32(i),
					StartLine: int32(sLine), EndLine: int32(line),
					StartCol: int32(sCol), EndCol: int32(col),
					ValIdx: valRaw, Kind: Int,
				}
				continue
			}
			var full Token
			l := scanner{src: src, off: off, line: line, col: col, errs: errs}
			l.number(&full, Pos{Offset: sOff, Line: sLine, Col: sCol})
			off, line, col, errs = l.off, l.line, l.col, l.errs
			valIdx := valRaw
			if full.Kind == Illegal {
				valIdx = valNone
			}
			*tok = CompactToken{
				StartOff: int32(sOff), EndOff: int32(off),
				StartLine: int32(sLine), EndLine: int32(line),
				StartCol: int32(sCol), EndCol: int32(col),
				ValIdx: valIdx, Kind: full.Kind,
			}
			continue
		}

		if k := pureSinglePunct[c]; k != EOF {
			off++
			col++
			*tok = CompactToken{
				StartOff: int32(sOff), EndOff: int32(off),
				StartLine: int32(sLine), EndLine: int32(line),
				StartCol: int32(sCol), EndCol: int32(col),
				ValIdx: valNone, Kind: k,
			}
			continue
		}

		if c == '\'' {
			body := off + 1
			i := body
			fast := false
			for i < n {
				sc := src[i]
				if sc == '\'' {
					if i+1 < n && src[i+1] == '\'' {
						break
					}
					col += i + 1 - off
					off = i + 1
					*tok = CompactToken{
						StartOff: int32(sOff), EndOff: int32(off),
						StartLine: int32(sLine), EndLine: int32(line),
						StartCol: int32(sCol), EndCol: int32(col),
						ValIdx: valInner, Kind: String,
					}
					fast = true
					break
				}
				if sc == '\n' || sc >= utf8.RuneSelf {
					break
				}
				i++
			}
			if fast {
				continue
			}
			var full Token
			l := scanner{src: src, off: off, line: line, col: col, errs: errs}
			l.sqlStringSlow(&full, Pos{Offset: sOff, Line: sLine, Col: sCol})
			off, line, col, errs = l.off, l.line, l.col, l.errs
			valIdx := valNone
			if full.Kind == String {
				valIdx = int32(len(unescaped))
				unescaped = append(unescaped, full.Value)
			}
			*tok = CompactToken{
				StartOff: int32(sOff), EndOff: int32(off),
				StartLine: int32(sLine), EndLine: int32(line),
				StartCol: int32(sCol), EndCol: int32(col),
				ValIdx: valIdx, Kind: full.Kind,
			}
			continue
		}

		// Remaining punctuation, multi-char operators, quoted identifiers, params, and decimals.
		var full Token
		prevAllows := false
		if ti > base {
			prev := &toks[ti-1]
			if int(prev.EndOff) == off && (prev.Kind == Ident || prev.Kind == RParen || prev.Kind == RBracket) {
				prevAllows = true
			}
		}
		l := scanner{src: src, off: off, line: line, col: col, errs: errs}
		if c == '.' && charClass[l.peekByte(1)]&clsDigit != 0 && !prevAllows {
			l.number(&full, Pos{Offset: sOff, Line: sLine, Col: sCol})
		} else if c == '.' {
			l.off++
			l.col++
			l.emitPunct(&full, Dot, Pos{Offset: sOff, Line: sLine, Col: sCol})
		} else {
			l.nextSlow(&full, Pos{Offset: sOff, Line: sLine, Col: sCol})
		}
		off, line, col, errs = l.off, l.line, l.col, l.errs
		valIdx := valNone
		switch full.Kind {
		case Ident:
			if full.Quoted {
				if len(full.Value) == off-sOff-2 && full.Value == src[sOff+1:off-1] {
					valIdx = valInner
				} else {
					valIdx = int32(len(unescaped))
					unescaped = append(unescaped, full.Value)
				}
			} else {
				valIdx = valRaw
			}
		case Int, Float:
			valIdx = valRaw
		case Param:
			valIdx = valParam
		case String:
			valIdx = int32(len(unescaped))
			unescaped = append(unescaped, full.Value)
		}
		*tok = CompactToken{
			StartOff: int32(sOff), EndOff: int32(off),
			StartLine: int32(sLine), EndLine: int32(line),
			StartCol: int32(sCol), EndCol: int32(col),
			ValIdx: valIdx, Kind: full.Kind, Quoted: full.Quoted, KW: full.KW,
		}
	}
}
