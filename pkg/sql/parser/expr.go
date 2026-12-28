package parser

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/sql/ast"
	"github.com/lynxbase/lynxdb/pkg/sql/lexer"
)

// Pratt operator precedence levels.
const (
	precNone    = 0
	precOr      = 1  // OR
	precAnd     = 2  // AND
	precNot     = 3  // Prefix NOT
	precCompare = 4  // =, !=, <>, <, <=, >, >=, <=>, IS, IN, BETWEEN, LIKE, ILIKE, @@@, @@
	precConcat  = 5  // ||, ##
	precAdd     = 6  // +, -
	precMul     = 7  // *, /, %
	precUnary   = 8  // Prefix +, -
	precAccess  = 9  // ->, ->>, []
	precCast    = 10 // ::
)

// Pratt operator precedence tables for O(1) infix/exit checks.
var kindPrec = [64]uint8{
	lexer.DoubleColon:  precCast,
	lexer.Arrow:        precAccess,
	lexer.ArrowText:    precAccess,
	lexer.LBracket:     precAccess,
	lexer.Star:         precMul,
	lexer.Slash:        precMul,
	lexer.Percent:      precMul,
	lexer.Plus:         precAdd,
	lexer.Minus:        precAdd,
	lexer.Concat:       precConcat,
	lexer.HashHash:     precConcat,
	lexer.Eq:           precCompare,
	lexer.NotEq:        precCompare,
	lexer.Lt:           precCompare,
	lexer.Le:           precCompare,
	lexer.Gt:           precCompare,
	lexer.Ge:           precCompare,
	lexer.NullSafeEq:   precCompare,
	lexer.AtAt:         precCompare,
	lexer.MatchOp:      precCompare,
	lexer.Tilde:        precCompare,
	lexer.TildeStar:    precCompare,
	lexer.NotTilde:     precCompare,
	lexer.NotTildeStar: precCompare,
}

var kwPrec = [128]uint8{
	lexer.KWOr:      precOr,
	lexer.KWAnd:     precAnd,
	lexer.KWIs:      precCompare,
	lexer.KWNot:     precCompare,
	lexer.KWIn:      precCompare,
	lexer.KWBetween: precCompare,
	lexer.KWLike:    precCompare,
	lexer.KWILike:   precCompare,
	lexer.KWRegexp:  precCompare,
	lexer.KWRlike:   precCompare,
}

func (p *parser) parseExprList() []ast.Expr {
	base := len(p.exprScratch)
	for {
		p.exprScratch = append(p.exprScratch, p.parseExpr(0))
		if !p.accept(lexer.Comma) {
			break
		}
	}
	n := len(p.exprScratch) - base
	out := p.arena.allocExprs(n)
	copy(out, p.exprScratch[base:])
	clear(p.exprScratch[base:])
	p.exprScratch = p.exprScratch[:base]
	return out
}

func (p *parser) parseExpr(minPrec int) ast.Expr {
	p.enter()
	left := p.parsePrefix()

	for {
		t := &p.toks[p.i]
		var prec uint8
		if t.Kind == lexer.Ident {
			prec = kwPrec[t.KW]
		} else {
			prec = kindPrec[t.Kind]
		}
		if prec == 0 || int(prec) < minPrec {
			p.depth--
			return left
		}

		switch t.Kind {
		case lexer.Plus, lexer.Minus:
			op := ast.OpAdd
			if t.Kind == lexer.Minus {
				op = ast.OpSub
			}
			p.i++
			left = p.makeBinary(op, left, p.parseExpr(precAdd+1))
			continue

		case lexer.Star, lexer.Slash, lexer.Percent:
			op := ast.OpMul
			if t.Kind == lexer.Slash {
				op = ast.OpDiv
			} else if t.Kind == lexer.Percent {
				op = ast.OpMod
			}
			p.i++
			left = p.makeBinary(op, left, p.parseExpr(precMul+1))
			continue

		case lexer.Eq, lexer.NotEq, lexer.Lt, lexer.Le, lexer.Gt, lexer.Ge, lexer.NullSafeEq, lexer.AtAt,
			lexer.Tilde, lexer.TildeStar, lexer.NotTilde, lexer.NotTildeStar:
			op := tokenBinaryOp(t.Kind)
			p.i++
			left = p.makeBinary(op, left, p.parseExpr(precCompare+1))
			if p.atNonAssocCompare() {
				p.depth--
				return left
			}
			continue

		case lexer.Ident:
			switch t.KW {
			case lexer.KWAnd:
				p.i++
				left = p.makeBinary(ast.OpAnd, left, p.parseExpr(precAnd+1))
				continue
			case lexer.KWOr:
				p.i++
				left = p.makeBinary(ast.OpOr, left, p.parseExpr(precOr+1))
				continue
			default:
				if nextLeft, ok := p.parseCompareKeyword(left); ok {
					left = nextLeft
					if p.atNonAssocCompare() {
						p.depth--
						return left
					}
					continue
				}
				p.depth--
				return left
			}

		case lexer.DoubleColon:
			p.i++
			typ := p.parseTypeName()
			ls, _ := left.Span()
			c := &ast.CastExpr{
				Expr:    left,
				Type:    typ,
				Postfix: true,
			}
			c.SetSpan(ls, typ.End)
			left = c
			continue

		case lexer.Arrow, lexer.ArrowText:
			asText := t.Kind == lexer.ArrowText
			p.i++
			right := p.parseExpr(precAccess + 1)
			ls, _ := left.Span()
			_, re := right.Span()
			j := &ast.JSONAccessExpr{
				Base:   left,
				Path:   right,
				AsText: asText,
			}
			j.SetSpan(ls, re)
			left = j
			continue

		case lexer.LBracket:
			p.i++
			idx := p.parseExpr(0)
			endTok := p.expect(lexer.RBracket)
			ls, _ := left.Span()
			s := &ast.SubscriptExpr{
				Base:  left,
				Index: idx,
			}
			s.SetSpan(ls, endTok.EndPos())
			left = s
			continue

		case lexer.Concat, lexer.HashHash:
			op := ast.OpConcat
			if t.Kind == lexer.HashHash {
				op = ast.OpHashHash
			}
			p.i++
			left = p.makeBinary(op, left, p.parseExpr(precConcat+1))
			continue

		case lexer.MatchOp:
			p.i++
			right := p.parseExpr(precCompare + 1)
			ls, _ := left.Span()
			_, re := right.Span()
			m := &ast.MatchExpr{
				Column:   left,
				Query:    right,
				Operator: true,
			}
			m.SetSpan(ls, re)
			left = m
			if p.atNonAssocCompare() {
				p.depth--
				return left
			}
			continue
		}
		p.depth--
		return left
	}
}

func (p *parser) atNonAssocCompare() bool {
	switch p.toks[p.i].Kind {
	case lexer.Eq, lexer.NotEq, lexer.Lt, lexer.Le, lexer.Gt, lexer.Ge, lexer.NullSafeEq, lexer.AtAt, lexer.MatchOp,
		lexer.Tilde, lexer.TildeStar, lexer.NotTilde, lexer.NotTildeStar:
		return true
	}
	return false
}

func tokenBinaryOp(k lexer.Kind) ast.BinaryOp {
	switch k {
	case lexer.Eq:
		return ast.OpEq
	case lexer.NotEq:
		return ast.OpNotEq
	case lexer.Lt:
		return ast.OpLt
	case lexer.Le:
		return ast.OpLe
	case lexer.Gt:
		return ast.OpGt
	case lexer.Ge:
		return ast.OpGe
	case lexer.NullSafeEq:
		return ast.OpNullSafeEq
	case lexer.AtAt:
		return ast.OpAtAt
	case lexer.Tilde:
		return ast.OpRegexMatch
	case lexer.NotTilde:
		return ast.OpRegexNotMatch
	case lexer.TildeStar:
		return ast.OpRegexIMatch
	case lexer.NotTildeStar:
		return ast.OpRegexINotMatch
	default:
		return 0
	}
}

func (p *parser) makeBinary(op ast.BinaryOp, left, right ast.Expr) *ast.BinaryExpr {
	ls, _ := left.Span()
	_, re := right.Span()
	b := p.arena.newBinaryExpr()
	b.Op = op
	b.Left = left
	b.Right = right
	b.SetSpan(ls, re)
	return b
}

func (p *parser) parseCompareKeyword(left ast.Expr) (ast.Expr, bool) {
	t := p.peek()
	ls, _ := left.Span()

	if t.KW == lexer.KWIs {
		p.i++
		not := p.acceptKW(lexer.KWNot)
		switch {
		case p.acceptKW(lexer.KWNull):
			n := &ast.IsNullExpr{Expr: left, Not: not}
			n.SetSpan(ls, p.prevEnd())
			return n, true
		case p.acceptKW(lexer.KWTrue):
			b := &ast.IsBoolExpr{Expr: left, Value: true, Not: not}
			b.SetSpan(ls, p.prevEnd())
			return b, true
		case p.acceptKW(lexer.KWFalse):
			b := &ast.IsBoolExpr{Expr: left, Value: false, Not: not}
			b.SetSpan(ls, p.prevEnd())
			return b, true
		case p.acceptKW(lexer.KWDistinct):
			p.expectKW(lexer.KWFrom)
			right := p.parseExpr(precCompare + 1)
			op := ast.OpDistinctFrom
			if not {
				op = ast.OpNotDistinctFrom
			}
			return p.makeBinary(op, left, right), true
		default:
			p.fail(p.peek(), "", "NULL", "TRUE", "FALSE", "DISTINCT")
		}
	}

	not := false
	if t.KW == lexer.KWNot {
		nkw := p.peekAt(1).KW
		if nkw != lexer.KWIn && nkw != lexer.KWBetween && nkw != lexer.KWLike && nkw != lexer.KWILike &&
			nkw != lexer.KWRegexp && nkw != lexer.KWRlike {
			return nil, false
		}
		p.i++
		not = true
		t = p.peek()
	}

	switch t.KW {
	case lexer.KWIn:
		p.i++
		p.expect(lexer.LParen)
		if p.atKW(lexer.KWSelect) || p.atKW(lexer.KWWith) {
			sub := p.parseQuery()
			endTok := p.expect(lexer.RParen)
			in := &ast.InExpr{Expr: left, Subquery: sub, Not: not}
			in.SetSpan(ls, endTok.EndPos())
			return in, true
		}
		var list []ast.Expr
		if !p.at(lexer.RParen) {
			list = p.parseExprList()
		}
		endTok := p.expect(lexer.RParen)
		in := &ast.InExpr{Expr: left, List: list, Not: not}
		in.SetSpan(ls, endTok.EndPos())
		return in, true

	case lexer.KWBetween:
		p.i++
		sym := p.acceptKW(lexer.KWSymmetric)
		low := p.parseExpr(precConcat)
		p.expectKW(lexer.KWAnd)
		high := p.parseExpr(precConcat)
		_, he := high.Span()
		bw := &ast.BetweenExpr{
			Expr:      left,
			Low:       low,
			High:      high,
			Not:       not,
			Symmetric: sym,
		}
		bw.SetSpan(ls, he)
		return bw, true

	case lexer.KWLike, lexer.KWILike:
		ilike := t.KW == lexer.KWILike
		p.i++
		pat := p.parseExpr(precConcat)
		var esc ast.Expr
		if p.acceptKW(lexer.KWEscape) {
			esc = p.parseExpr(precConcat)
		}
		lk := &ast.LikeExpr{
			Expr:    left,
			Pattern: pat,
			Escape:  esc,
			ILike:   ilike,
			Not:     not,
		}
		lk.SetSpan(ls, p.prevEnd())
		return lk, true

	case lexer.KWRegexp, lexer.KWRlike:
		p.i++
		right := p.parseExpr(precConcat)
		op := ast.OpRegexMatch
		if not {
			op = ast.OpRegexNotMatch
		}
		return p.makeBinary(op, left, right), true
	}

	return nil, false
}

func (p *parser) parsePrefix() ast.Expr {
	t := &p.toks[p.i]
	switch t.Kind {
	case lexer.Ident:
		if t.KW != lexer.KWNone {
			if expr, ok := p.parseKeywordPrefix(t); ok {
				return expr
			}
		}
		return p.parseIdentOrCall()

	case lexer.Int:
		p.i++
		return p.makeIntLit(t)

	case lexer.String:
		p.i++
		s := p.arena.newStringLit()
		s.Value = p.tokVal(t)
		s.SetSpan(t.StartPos(), t.EndPos())
		return s

	case lexer.Float:
		p.i++
		raw := p.tokRaw(t)
		val, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			p.fail(t, "invalid floating-point literal")
		}
		f := &ast.FloatLit{Raw: raw, Value: val}
		f.SetSpan(t.StartPos(), t.EndPos())
		return f

	case lexer.Question:
		p.i++
		pe := &ast.ParamExpr{Raw: p.tokRaw(t)}
		pe.SetSpan(t.StartPos(), t.EndPos())
		return pe

	case lexer.Param:
		p.i++
		val := p.tokVal(t)
		pe := &ast.ParamExpr{Raw: p.tokRaw(t)}
		pe.SetSpan(t.StartPos(), t.EndPos())
		if idx, err := strconv.Atoi(val); err == nil && idx > 0 {
			pe.Index = idx
		} else {
			pe.Name = val
		}
		return pe

	case lexer.Plus, lexer.Minus:
		op := ast.UnaryPlus
		if t.Kind == lexer.Minus {
			op = ast.UnaryMinus
		}
		start := t.StartPos()
		p.i++
		operand := p.parseExpr(precUnary)
		_, oe := operand.Span()
		u := &ast.UnaryExpr{Op: op, Expr: operand}
		u.SetSpan(start, oe)
		return u

	case lexer.Star:
		p.i++
		st := &ast.StarExpr{}
		st.SetSpan(t.StartPos(), t.EndPos())
		return st

	case lexer.LBracket:
		return p.parseArrayLit(t.StartPos())

	case lexer.LParen:
		return p.parseParenExpr()
	}

	p.fail(t, "expected an expression", "expression")
	return nil
}

func (p *parser) makeIntLit(t *lexer.CompactToken) *ast.IntLit {
	s := p.src[t.StartOff:t.EndOff]
	lit := p.arena.newIntLit()
	lit.Raw = s
	lit.SetSpan(t.StartPos(), t.EndPos())

	if len(s) >= 2 && s[0] == '0' && (s[1] == 'x' || s[1] == 'X') {
		v, err := strconv.ParseInt(s[2:], 16, 64)
		if err != nil {
			if numErr, ok := err.(*strconv.NumError); ok && numErr.Err == strconv.ErrRange {
				lit.Overflow = true
			} else {
				p.fail(t, "invalid integer literal")
			}
		}
		lit.Value = v
		return lit
	}

	// Fast path for decimal integers guaranteed not to overflow int64.
	if len(s) > 0 && len(s) <= 18 {
		var v int64
		for i := 0; i < len(s); i++ {
			v = v*10 + int64(s[i]-'0')
		}
		lit.Value = v
		return lit
	}

	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		if numErr, ok := err.(*strconv.NumError); ok && numErr.Err == strconv.ErrRange {
			lit.Overflow = true
		} else {
			p.fail(t, "invalid integer literal")
		}
	}
	lit.Value = v
	return lit
}

func (p *parser) parseArrayLit(start lexer.Pos) *ast.ArrayLit {
	p.expect(lexer.LBracket)
	var elems []ast.Expr
	if !p.at(lexer.RBracket) {
		elems = p.parseExprList()
	}
	endTok := p.expect(lexer.RBracket)
	arr := &ast.ArrayLit{Elems: elems}
	arr.SetSpan(start, endTok.EndPos())
	return arr
}

func (p *parser) parseParenExpr() ast.Expr {
	start := p.next().StartPos() // (
	if p.atKW(lexer.KWSelect) || p.atKW(lexer.KWWith) {
		sub := p.parseQuery()
		endTok := p.expect(lexer.RParen)
		sq := &ast.SubqueryExpr{Query: sub}
		sq.SetSpan(start, endTok.EndPos())
		return sq
	}
	first := p.parseExpr(0)
	if p.accept(lexer.Comma) {
		base := len(p.exprScratch)
		p.exprScratch = append(p.exprScratch, first)
		for {
			p.exprScratch = append(p.exprScratch, p.parseExpr(0))
			if !p.accept(lexer.Comma) {
				break
			}
		}
		endTok := p.expect(lexer.RParen)
		n := len(p.exprScratch) - base
		out := p.arena.allocExprs(n)
		copy(out, p.exprScratch[base:])
		clear(p.exprScratch[base:])
		p.exprScratch = p.exprScratch[:base]
		tup := &ast.TupleExpr{Elems: out}
		tup.SetSpan(start, endTok.EndPos())
		return tup
	}
	p.expect(lexer.RParen)
	return first
}

func (p *parser) parseKeywordPrefix(t *lexer.CompactToken) (ast.Expr, bool) {
	switch t.KW {
	case lexer.KWTrue:
		p.i++
		b := &ast.BoolLit{Value: true}
		b.SetSpan(t.StartPos(), t.EndPos())
		return b, true
	case lexer.KWFalse:
		p.i++
		b := &ast.BoolLit{Value: false}
		b.SetSpan(t.StartPos(), t.EndPos())
		return b, true
	case lexer.KWNull:
		p.i++
		n := &ast.NullLit{}
		n.SetSpan(t.StartPos(), t.EndPos())
		return n, true
	case lexer.KWNot:
		start := t.StartPos()
		p.i++
		if p.atKW(lexer.KWExists) && p.peekAt(1).Kind == lexer.LParen {
			p.i += 2
			sub := p.parseQuery()
			endTok := p.expect(lexer.RParen)
			ex := &ast.ExistsExpr{Query: sub, Not: true}
			ex.SetSpan(start, endTok.EndPos())
			return ex, true
		}
		operand := p.parseExpr(precNot)
		_, oe := operand.Span()
		u := &ast.UnaryExpr{Op: ast.UnaryNot, Expr: operand}
		u.SetSpan(start, oe)
		return u, true
	case lexer.KWExists:
		if p.peekAt(1).Kind == lexer.LParen {
			start := t.StartPos()
			p.i += 2
			sub := p.parseQuery()
			endTok := p.expect(lexer.RParen)
			ex := &ast.ExistsExpr{Query: sub}
			ex.SetSpan(start, endTok.EndPos())
			return ex, true
		}
	case lexer.KWCase:
		return p.parseCaseExpr(), true
	case lexer.KWCast:
		if p.peekAt(1).Kind == lexer.LParen {
			return p.parseCastExpr(false), true
		}
	case lexer.KWTryCast:
		if p.peekAt(1).Kind == lexer.LParen {
			return p.parseCastExpr(true), true
		}
	case lexer.KWExtract:
		if p.peekAt(1).Kind == lexer.LParen {
			return p.parseExtractExpr(), true
		}
	case lexer.KWArray:
		if p.peekAt(1).Kind == lexer.LBracket {
			start := p.next().StartPos()
			return p.parseArrayLit(start), true
		}
	case lexer.KWInterval:
		if p.startsIntervalLit() {
			return p.parseIntervalLit(), true
		}
	case lexer.KWTimestamp, lexer.KWTimestamptz, lexer.KWDate, lexer.KWTime, lexer.KWUUID:
		if p.peekAt(1).Kind == lexer.String {
			start := t.StartPos()
			typName := t.KW.String()
			p.i++
			str := p.next()
			tl := &ast.TypedLit{
				Type:  typName,
				Value: p.tokVal(str),
			}
			tl.SetSpan(start, str.EndPos())
			return tl, true
		}
	}
	return nil, false
}

func (p *parser) startsIntervalLit() bool {
	switch p.peekAt(1).Kind {
	case lexer.String, lexer.Int, lexer.Float, lexer.Plus, lexer.Minus, lexer.LParen:
		return true
	}
	return false
}

func (p *parser) parseIntervalLit() *ast.IntervalLit {
	start := p.next().StartPos() // INTERVAL
	val := p.parseExpr(precAdd)
	unit := ""
	if p.at(lexer.Ident) && !p.peek().Quoted && p.isIntervalUnit(p.peek()) {
		unit = upperASCII(p.tokRaw(p.next()))
	}
	iv := &ast.IntervalLit{
		Value: val,
		Unit:  unit,
	}
	iv.SetSpan(start, p.prevEnd())
	return iv
}

func (p *parser) isIntervalUnit(t *lexer.CompactToken) bool {
	return t.Is(p.src, "NANOSECOND") || t.Is(p.src, "NANOSECONDS") ||
		t.Is(p.src, "MICROSECOND") || t.Is(p.src, "MICROSECONDS") ||
		t.Is(p.src, "MILLISECOND") || t.Is(p.src, "MILLISECONDS") ||
		t.Is(p.src, "SECOND") || t.Is(p.src, "SECONDS") ||
		t.Is(p.src, "MINUTE") || t.Is(p.src, "MINUTES") ||
		t.Is(p.src, "HOUR") || t.Is(p.src, "HOURS") ||
		t.Is(p.src, "DAY") || t.Is(p.src, "DAYS") ||
		t.Is(p.src, "WEEK") || t.Is(p.src, "WEEKS") ||
		t.Is(p.src, "MONTH") || t.Is(p.src, "MONTHS") ||
		t.Is(p.src, "QUARTER") || t.Is(p.src, "QUARTERS") ||
		t.Is(p.src, "YEAR") || t.Is(p.src, "YEARS")
}

func (p *parser) parseCaseExpr() *ast.CaseExpr {
	start := p.next().StartPos() // CASE
	c := &ast.CaseExpr{}
	if !p.atKW(lexer.KWWhen) {
		c.Operand = p.parseExpr(0)
	}
	for p.acceptKW(lexer.KWWhen) {
		wStart := p.peekAt(-1).StartPos()
		cond := p.parseExpr(0)
		p.expectKW(lexer.KWThen)
		res := p.parseExpr(0)
		c.Whens = append(c.Whens, ast.WhenClause{
			Cond:   cond,
			Result: res,
			Start:  wStart,
			End:    p.prevEnd(),
		})
	}
	if len(c.Whens) == 0 {
		p.fail(p.peek(), "", "WHEN")
	}
	if p.acceptKW(lexer.KWElse) {
		c.Else = p.parseExpr(0)
	}
	endTok := p.expectKW(lexer.KWEnd)
	c.SetSpan(start, endTok.EndPos())
	return c
}

func (p *parser) parseCastExpr(try bool) *ast.CastExpr {
	start := p.next().StartPos() // CAST or TRY_CAST
	p.expect(lexer.LParen)
	expr := p.parseExpr(0)
	p.expectKW(lexer.KWAs)
	typ := p.parseTypeName()
	endTok := p.expect(lexer.RParen)
	c := &ast.CastExpr{
		Expr: expr,
		Type: typ,
		Try:  try,
	}
	c.SetSpan(start, endTok.EndPos())
	return c
}

func (p *parser) parseExtractExpr() *ast.ExtractExpr {
	start := p.next().StartPos() // EXTRACT
	p.expect(lexer.LParen)
	fieldTok := p.expect(lexer.Ident)
	p.expectKW(lexer.KWFrom)
	expr := p.parseExpr(0)
	endTok := p.expect(lexer.RParen)
	e := &ast.ExtractExpr{
		Field: upperASCII(p.tokVal(fieldTok)),
		Expr:  expr,
	}
	e.SetSpan(start, endTok.EndPos())
	return e
}

func (p *parser) parseTypeName() ast.TypeName {
	start := p.peek().StartPos()
	nameTok := p.expect(lexer.Ident)
	name := upperASCII(p.tokVal(nameTok))

	switch name {
	case "DOUBLE":
		if p.acceptKW(lexer.KWPrecision) {
			name = "DOUBLE PRECISION"
		}
	case "CHARACTER":
		if p.acceptKW(lexer.KWVarying) {
			name = "CHARACTER VARYING"
		}
	}

	var params []string
	if p.accept(lexer.LParen) {
		for {
			t := p.peek()
			if t.Kind != lexer.Int && t.Kind != lexer.Ident {
				p.fail(t, "expected type parameter", "integer", "identifier")
			}
			params = append(params, p.tokVal(p.next()))
			if !p.accept(lexer.Comma) {
				break
			}
		}
		p.expect(lexer.RParen)
	}

	if name == "TIMESTAMP" || name == "TIME" {
		if p.acceptKW(lexer.KWWith) {
			p.expectKW(lexer.KWTime)
			p.expectKW(lexer.KWZone)
			name += " WITH TIME ZONE"
		} else if p.acceptKW(lexer.KWWithout) {
			p.expectKW(lexer.KWTime)
			p.expectKW(lexer.KWZone)
			name += " WITHOUT TIME ZONE"
		}
	}

	array := false
	if p.at(lexer.LBracket) && p.peekAt(1).Kind == lexer.RBracket {
		p.i += 2
		array = true
	}

	return ast.TypeName{
		Name:   name,
		Params: params,
		Array:  array,
		Start:  start,
		End:    p.prevEnd(),
	}
}

func (p *parser) parseIdentOrCall() ast.Expr {
	first := &p.toks[p.i]
	start := first.StartPos()
	p.i++

	nt := &p.toks[p.i]
	if nt.Kind != lexer.Dot && nt.Kind != lexer.LParen {
		a := &p.arena
		if len(a.identParts) == cap(a.identParts) {
			a.growIdentParts(1)
		}
		pi := len(a.identParts)
		a.identParts = a.identParts[:pi+1]
		a.identParts[pi] = ast.IdentPart{Name: p.tokVal(first), Quoted: first.Quoted}
		ref := a.newIdentRef()
		ref.Parts = a.identParts[pi : pi+1 : pi+1]
		ref.SetSpan(start, first.EndPos())
		return ref
	}

	if nt.Kind == lexer.LParen {
		return p.parseCall(start, nil, first)
	}

	var stack [4]ast.IdentPart
	parts := append(stack[:0], ast.IdentPart{Name: p.tokVal(first), Quoted: first.Quoted})
	for p.accept(lexer.Dot) {
		if p.accept(lexer.Star) {
			out := p.arena.allocIdentParts(len(parts))
			copy(out, parts)
			st := &ast.StarExpr{Table: out}
			st.SetSpan(start, p.prevEnd())
			return st
		}
		seg := p.expect(lexer.Ident)
		if p.at(lexer.LParen) {
			qual := p.arena.allocIdentParts(len(parts))
			copy(qual, parts)
			return p.parseCall(start, qual, seg)
		}
		parts = append(parts, ast.IdentPart{Name: p.tokVal(seg), Quoted: seg.Quoted})
	}
	out := p.arena.allocIdentParts(len(parts))
	copy(out, parts)
	ref := p.arena.newIdentRef()
	ref.Parts = out
	ref.SetSpan(start, p.prevEnd())
	return ref
}

func (p *parser) parseCall(start lexer.Pos, qual []ast.IdentPart, nameTok *lexer.CompactToken) ast.Expr {
	if len(qual) == 0 && nameTok.KW != lexer.KWNone {
		switch nameTok.KW {
		case lexer.KWMatch:
			return p.parseMatchFunc(start, false)
		case lexer.KWMatchPhrase:
			return p.parseMatchFunc(start, true)
		case lexer.KWBM25:
			return p.parseBM25Func(start)
		case lexer.KWScore:
			return p.parseScoreFunc(start)
		}
	}

	// Caller verified p.toks[p.i].Kind == lexer.LParen.
	p.i++
	distinct := false
	if kw := p.toks[p.i].KW; kw == lexer.KWDistinct {
		distinct = true
		p.i++
	} else if kw == lexer.KWAll {
		p.i++
	}

	// Fast path for single-argument function calls (SUM(x), COUNT(*), MIN(x), ...).
	cur := &p.toks[p.i]
	canFastArg0 := cur.Kind != lexer.RParen
	if canFastArg0 {
		if cur.Kind == lexer.Ident {
			if nk := p.toks[p.i+1].Kind; (nk == lexer.FatArrow || nk == lexer.Arrow) && !cur.Quoted {
				canFastArg0 = nk != lexer.FatArrow && !p.startsIdentLambdaFirstArg(qual, nameTok, cur)
			}
		} else if cur.Kind == lexer.LParen {
			canFastArg0 = !p.atParenLambdaArrow()
		}
	}
	if canFastArg0 {
		arg0 := p.parseExpr(0)
		if p.toks[p.i].Kind == lexer.RParen {
			endPos := p.toks[p.i].EndPos()
			p.i++
			a := &p.arena
			if len(a.exprs) == cap(a.exprs) {
				a.growExprs(1)
			}
			ei := len(a.exprs)
			a.exprs = a.exprs[:ei+1]
			a.exprs[ei] = arg0
			args := a.exprs[ei : ei+1 : ei+1]

			nt := &p.toks[p.i]
			if nt.Kind != lexer.LParen && kwFlags[nt.KW]&kwMaskCallSuffix == 0 {
				call := a.newCallExpr()
				call.Name = p.tokVal(nameTok)
				call.Distinct = distinct
				call.Args = args
				if len(qual) > 0 {
					call.Extra = &ast.CallExtra{Qualifier: qual}
				}
				call.SetSpan(start, endPos)
				return call
			}
			return p.finishCall(start, qual, nameTok, distinct, args, nil, nil)
		}
		base := len(p.exprScratch)
		p.exprScratch = append(p.exprScratch, arg0)
		return p.parseCallRest(start, qual, nameTok, distinct, base, true)
	}

	base := len(p.exprScratch)
	return p.parseCallRest(start, qual, nameTok, distinct, base, false)
}

func (p *parser) startsIdentLambdaFirstArg(qual []ast.IdentPart, nameTok *lexer.CompactToken, cur *lexer.CompactToken) bool {
	if len(qual) != 0 || nameTok.Quoted || !isLambdaParamIdent(cur) {
		return false
	}
	fnName := p.src[nameTok.StartOff:nameTok.EndOff]
	if lambdaArgMask(fnName)&1 == 0 {
		return false
	}
	return !isOverloadedSortHOF(fnName) || p.callHasComma()
}

// lambdaArgMask returns a bitmask of 0-indexed argument positions that accept
// a lambda expression for known higher-order array functions (supporting both
// DuckDB/SQL/PPL and ClickHouse argument orders).
func lambdaArgMask(funcName string) uint8 {
	const (
		arg0     = 1 << 0
		arg1     = 1 << 1
		arg2And3 = (1 << 2) | (1 << 3)
	)
	if len(funcName) < 6 || len(funcName) > 17 {
		return 0
	}
	c0 := funcName[0] | 0x20
	switch len(funcName) {
	case 6:
		if c0 == 'f' && strings.EqualFold(funcName, "forall") {
			return arg1
		}
		if c0 == 'r' && strings.EqualFold(funcName, "reduce") {
			return arg2And3
		}
	case 8:
		if c0 == 'l' && (strings.EqualFold(funcName, "list_any") || strings.EqualFold(funcName, "list_all")) {
			return arg1
		}
		if c0 == 'a' && (strings.EqualFold(funcName, "arraymap") || strings.EqualFold(funcName, "arrayall")) {
			return arg0
		}
	case 9:
		if c0 == 't' && strings.EqualFold(funcName, "transform") {
			return arg1
		}
		if c0 == 'a' {
			if strings.EqualFold(funcName, "array_map") ||
				strings.EqualFold(funcName, "any_match") ||
				strings.EqualFold(funcName, "all_match") ||
				strings.EqualFold(funcName, "array_all") {
				return arg1
			}
			if strings.EqualFold(funcName, "arraysort") {
				return arg0
			}
		}
	case 10:
		if (c0 == 'l' && strings.EqualFold(funcName, "list_apply")) ||
			(c0 == 'n' && strings.EqualFold(funcName, "none_match")) {
			return arg1
		}
		if c0 == 'a' {
			if strings.EqualFold(funcName, "array_none") || strings.EqualFold(funcName, "array_sort") {
				return arg1
			}
			if strings.EqualFold(funcName, "arraycount") || strings.EqualFold(funcName, "arrayfirst") {
				return arg0
			}
		}
	case 11:
		if c0 == 'l' {
			if strings.EqualFold(funcName, "list_filter") {
				return arg1
			}
			if strings.EqualFold(funcName, "list_reduce") {
				return arg2And3
			}
		}
		if c0 == 'a' {
			if strings.EqualFold(funcName, "array_count") || strings.EqualFold(funcName, "array_first") {
				return arg1
			}
			if strings.EqualFold(funcName, "arrayfilter") || strings.EqualFold(funcName, "arrayexists") {
				return arg0
			}
		}
	case 12:
		if c0 == 'a' {
			if strings.EqualFold(funcName, "array_filter") || strings.EqualFold(funcName, "array_exists") {
				return arg1
			}
			if strings.EqualFold(funcName, "array_reduce") {
				return arg2And3
			}
		}
	case 13:
		if c0 == 'a' && strings.EqualFold(funcName, "array_sort_by") {
			return arg1
		}
	case 14:
		if c0 == 'l' && strings.EqualFold(funcName, "list_transform") {
			return arg1
		}
	case 15:
		if c0 == 'a' {
			if strings.EqualFold(funcName, "array_transform") {
				return arg1
			}
			if strings.EqualFold(funcName, "arrayfirstindex") {
				return arg0
			}
		}
	case 16:
		if c0 == 'a' && strings.EqualFold(funcName, "arrayreversesort") {
			return arg0
		}
	case 17:
		if c0 == 'a' && strings.EqualFold(funcName, "array_first_index") {
			return arg1
		}
	}
	return 0
}

func isOverloadedSortHOF(funcName string) bool {
	return (len(funcName) == 9 && strings.EqualFold(funcName, "arraysort")) ||
		(len(funcName) == 16 && strings.EqualFold(funcName, "arrayreversesort"))
}

func isLambdaParamIdent(t *lexer.CompactToken) bool {
	if t.Kind != lexer.Ident || t.Quoted {
		return false
	}
	switch t.KW {
	case lexer.KWNull, lexer.KWTrue, lexer.KWFalse, lexer.KWNot, lexer.KWCase, lexer.KWSelect, lexer.KWWith:
		return false
	}
	return true
}

func (p *parser) callHasComma() bool {
	depth := 0
	for k := p.i; k < len(p.toks); k++ {
		switch p.toks[k].Kind {
		case lexer.LParen, lexer.LBracket:
			depth++
		case lexer.RParen, lexer.RBracket:
			if depth == 0 {
				return false
			}
			depth--
		case lexer.Comma:
			if depth == 0 {
				return true
			}
		case lexer.EOF:
			return false
		}
	}
	return false
}

// atParenLambdaArrow reports whether p.toks[p.i:] starts with () -> or
// (ident [, ident]*) -> without mutating parser state.
func (p *parser) atParenLambdaArrow() bool {
	j := p.i + 1
	if p.toks[j].Kind == lexer.RParen {
		return p.toks[j+1].Kind == lexer.Arrow
	}
	if !isLambdaParamIdent(&p.toks[j]) {
		return false
	}
	j++
	for p.toks[j].Kind == lexer.Comma {
		j++
		if !isLambdaParamIdent(&p.toks[j]) {
			return false
		}
		j++
	}
	return p.toks[j].Kind == lexer.RParen && p.toks[j+1].Kind == lexer.Arrow
}

type lambda1Alloc struct {
	node   ast.LambdaExpr
	params [1]string
}

type lambda2Alloc struct {
	node   ast.LambdaExpr
	params [2]string
}

func newLambdaExpr(params []string, body ast.Expr, start, end lexer.Pos) *ast.LambdaExpr {
	switch len(params) {
	case 1:
		a := new(lambda1Alloc)
		a.params[0] = params[0]
		a.node.Params = a.params[:1:1]
		a.node.Body = body
		a.node.SetSpan(start, end)
		return &a.node
	case 2:
		a := new(lambda2Alloc)
		a.params[0] = params[0]
		a.params[1] = params[1]
		a.node.Params = a.params[:2:2]
		a.node.Body = body
		a.node.SetSpan(start, end)
		return &a.node
	default:
		out := make([]string, len(params))
		copy(out, params)
		lam := &ast.LambdaExpr{
			Params: out,
			Body:   body,
		}
		lam.SetSpan(start, end)
		return lam
	}
}

func (p *parser) tryParseLambdaArg(allowSingle bool) (*ast.LambdaExpr, bool) {
	cur := &p.toks[p.i]
	if allowSingle && isLambdaParamIdent(cur) && p.toks[p.i+1].Kind == lexer.Arrow {
		start := cur.StartPos()
		param := p.tokVal(cur)
		p.i += 2 // ident ->
		body := p.parseExpr(0)
		_, be := body.Span()
		a := new(lambda1Alloc)
		a.params[0] = param
		a.node.Params = a.params[:1:1]
		a.node.Body = body
		a.node.SetSpan(start, be)
		return &a.node, true
	}

	if cur.Kind != lexer.LParen {
		return nil, false
	}
	j := p.i + 1
	if p.toks[j].Kind == lexer.RParen && p.toks[j+1].Kind == lexer.Arrow {
		p.fail(&p.toks[j], "lambda expression requires at least one parameter", "identifier")
	}
	if !isLambdaParamIdent(&p.toks[j]) {
		return nil, false
	}
	count := 1
	j++
	for p.toks[j].Kind == lexer.Comma {
		j++
		if !isLambdaParamIdent(&p.toks[j]) {
			return nil, false
		}
		count++
		j++
	}
	if p.toks[j].Kind != lexer.RParen || p.toks[j+1].Kind != lexer.Arrow {
		return nil, false
	}
	if count == 1 && !allowSingle {
		return nil, false
	}

	start := cur.StartPos()
	var stack [4]string
	params := stack[:0]
	if count > len(stack) {
		params = make([]string, 0, count)
	}
	k := p.i + 1
	for idx := 0; idx < count; idx++ {
		tok := &p.toks[k]
		name := p.tokVal(tok)
		for prev := 0; prev < idx; prev++ {
			if params[prev] == name {
				p.fail(tok, fmt.Sprintf("duplicate lambda parameter %q", name))
			}
		}
		params = append(params, name)
		k += 2 // skip ident and ',' or ')'
	}
	p.i = j + 2 // skip past ')' and '->'
	body := p.parseExpr(0)
	_, be := body.Span()
	return newLambdaExpr(params, body, start, be), true
}

func (p *parser) parseCallArg(fnName string, mask uint8, idx int) ast.Expr {
	allowSingle := idx < 8 && (mask&(1<<idx)) != 0
	if allowSingle && idx == 0 && isOverloadedSortHOF(fnName) && !p.callHasComma() {
		allowSingle = false
	}
	if allowSingle || p.toks[p.i].Kind == lexer.LParen {
		if lam, ok := p.tryParseLambdaArg(allowSingle); ok {
			return lam
		}
	}
	return p.parseExpr(0)
}

func (p *parser) parseCallRest(start lexer.Pos, qual []ast.IdentPart, nameTok *lexer.CompactToken, distinct bool, base int, hadFirst bool) ast.Expr {
	var namedArgs []ast.NamedArg
	var inCallOrder []ast.OrderItem
	var fnName string
	var mask uint8
	if len(qual) == 0 && !nameTok.Quoted {
		fnName = p.src[nameTok.StartOff:nameTok.EndOff]
		mask = lambdaArgMask(fnName)
	}

	if hadFirst {
		argIdx := 1
		for p.accept(lexer.Comma) {
			if p.at(lexer.Ident) && !p.peek().Quoted && p.peekAt(1).Kind == lexer.FatArrow {
				aStart := p.peek().StartPos()
				aName := p.tokVal(p.next())
				p.i++ // =>
				val := p.parseExpr(0)
				namedArgs = append(namedArgs, ast.NamedArg{
					Name:  aName,
					Value: val,
					Start: aStart,
					End:   p.prevEnd(),
				})
			} else if mask == 0 && p.toks[p.i].Kind != lexer.LParen {
				p.exprScratch = append(p.exprScratch, p.parseExpr(0))
				argIdx++
			} else {
				p.exprScratch = append(p.exprScratch, p.parseCallArg(fnName, mask, argIdx))
				argIdx++
			}
		}
		if p.acceptKW(lexer.KWOrder) {
			p.expectKW(lexer.KWBy)
			inCallOrder = p.parseOrderItems()
		}
	} else if !p.at(lexer.RParen) {
		argIdx := 0
		for {
			if p.at(lexer.Ident) && !p.peek().Quoted && p.peekAt(1).Kind == lexer.FatArrow {
				aStart := p.peek().StartPos()
				aName := p.tokVal(p.next())
				p.i++ // =>
				val := p.parseExpr(0)
				namedArgs = append(namedArgs, ast.NamedArg{
					Name:  aName,
					Value: val,
					Start: aStart,
					End:   p.prevEnd(),
				})
			} else if mask == 0 && p.toks[p.i].Kind != lexer.LParen {
				p.exprScratch = append(p.exprScratch, p.parseExpr(0))
				argIdx++
			} else {
				p.exprScratch = append(p.exprScratch, p.parseCallArg(fnName, mask, argIdx))
				argIdx++
			}
			if !p.accept(lexer.Comma) {
				break
			}
		}
		if p.acceptKW(lexer.KWOrder) {
			p.expectKW(lexer.KWBy)
			inCallOrder = p.parseOrderItems()
		}
	}
	p.expect(lexer.RParen)

	argCount := len(p.exprScratch) - base
	var args []ast.Expr
	if argCount > 0 {
		args = p.arena.allocExprs(argCount)
		copy(args, p.exprScratch[base:])
		clear(p.exprScratch[base:])
		p.exprScratch = p.exprScratch[:base]
	}

	return p.finishCall(start, qual, nameTok, distinct, args, namedArgs, inCallOrder)
}

func (p *parser) finishCall(start lexer.Pos, qual []ast.IdentPart, nameTok *lexer.CompactToken, distinct bool, args []ast.Expr, namedArgs []ast.NamedArg, inCallOrder []ast.OrderItem) ast.Expr {
	// ClickHouse parametric aggregate: fn(params...)(args...)
	if len(qual) == 0 && len(namedArgs) == 0 && len(inCallOrder) == 0 && !distinct && p.at(lexer.LParen) {
		p.i++ // (
		pDistinct := false
		if p.acceptKW(lexer.KWDistinct) {
			pDistinct = true
		}
		var callArgs []ast.Expr
		if !p.at(lexer.RParen) {
			callArgs = p.parseExprList()
		}
		p.expect(lexer.RParen)
		pc := &ast.ParamCallExpr{
			Name:     p.tokVal(nameTok),
			Params:   args,
			Args:     callArgs,
			Distinct: pDistinct,
		}
		if p.atKW(lexer.KWFilter) {
			pc.Filter = p.parseFilterClause()
		}
		pc.SetSpan(start, p.prevEnd())
		return p.maybeParseOver(pc, start)
	}

	call := p.arena.newCallExpr()
	call.Name = p.tokVal(nameTok)
	call.Distinct = distinct
	call.Args = args

	var filter ast.Expr
	withinGroup := false
	if p.acceptKW(lexer.KWWithin) {
		p.expectKW(lexer.KWGroup)
		p.expect(lexer.LParen)
		p.expectKW(lexer.KWOrder)
		p.expectKW(lexer.KWBy)
		inCallOrder = p.parseOrderItems()
		withinGroup = true
		p.expect(lexer.RParen)
	}
	if p.atKW(lexer.KWFilter) {
		filter = p.parseFilterClause()
	}
	if len(qual) > 0 || len(namedArgs) > 0 || len(inCallOrder) > 0 || filter != nil || withinGroup {
		call.Extra = &ast.CallExtra{
			Qualifier:   qual,
			NamedArgs:   namedArgs,
			OrderBy:     inCallOrder,
			Filter:      filter,
			WithinGroup: withinGroup,
		}
	}
	call.SetSpan(start, p.prevEnd())
	return p.maybeParseOver(call, start)
}

func (p *parser) parseFilterClause() ast.Expr {
	p.expectKW(lexer.KWFilter)
	p.expect(lexer.LParen)
	p.expectKW(lexer.KWWhere)
	cond := p.parseExpr(0)
	p.expect(lexer.RParen)
	return cond
}

func (p *parser) maybeParseOver(call ast.Expr, start lexer.Pos) ast.Expr {
	if !p.acceptKW(lexer.KWOver) {
		return call
	}
	w := &ast.WindowExpr{Call: call}
	if p.at(lexer.LParen) {
		spec := p.parseWindowSpec()
		w.Spec = &spec
	} else {
		w.WindowName = p.tokVal(p.expect(lexer.Ident))
	}
	w.SetSpan(start, p.prevEnd())
	return w
}

func (p *parser) parseMatchFunc(start lexer.Pos, phrase bool) *ast.MatchExpr {
	p.expect(lexer.LParen)
	col := p.parseExpr(0)
	p.expect(lexer.Comma)
	query := p.parseExpr(0)
	m := &ast.MatchExpr{
		Column: col,
		Query:  query,
		Phrase: phrase,
	}
	for p.accept(lexer.Comma) {
		if p.at(lexer.Ident) && !p.peek().Quoted &&
			(p.peekAt(1).Kind == lexer.Eq || p.peekAt(1).Kind == lexer.FatArrow) {
			aStart := p.peek().StartPos()
			aName := p.tokVal(p.next())
			p.i++
			val := p.parseExpr(0)
			m.NamedOpts = append(m.NamedOpts, ast.NamedArg{
				Name:  aName,
				Value: val,
				Start: aStart,
				End:   p.prevEnd(),
			})
		} else {
			m.Options = append(m.Options, p.parseExpr(0))
		}
	}
	endTok := p.expect(lexer.RParen)
	m.SetSpan(start, endTok.EndPos())
	return m
}

func (p *parser) parseBM25Func(start lexer.Pos) *ast.BM25Expr {
	p.expect(lexer.LParen)
	args := p.parseExprList()
	endTok := p.expect(lexer.RParen)
	b := &ast.BM25Expr{Args: args}
	if len(args) >= 1 {
		b.Column = args[0]
	}
	if len(args) >= 2 {
		b.Query = args[1]
	}
	if len(args) >= 3 {
		b.K1 = args[2]
	}
	if len(args) >= 4 {
		b.B = args[3]
	}
	b.SetSpan(start, endTok.EndPos())
	return b
}

func (p *parser) parseScoreFunc(start lexer.Pos) *ast.ScoreExpr {
	p.expect(lexer.LParen)
	var args []ast.Expr
	if !p.at(lexer.RParen) {
		args = p.parseExprList()
	}
	endTok := p.expect(lexer.RParen)
	sc := &ast.ScoreExpr{Args: args}
	sc.SetSpan(start, endTok.EndPos())
	return sc
}
