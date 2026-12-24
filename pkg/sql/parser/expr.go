package parser

import (
	"strconv"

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
		switch t.Kind {
		case lexer.DoubleColon:
			if precCast < minPrec {
				p.leave()
				return left
			}
			p.i++
			typ := p.parseTypeName()
			ls, _ := left.Span()
			left = &ast.CastExpr{
				Expr:    left,
				Type:    typ,
				Postfix: true,
				Start:   ls,
				End:     typ.End,
			}
			continue

		case lexer.Arrow, lexer.ArrowText:
			if precAccess < minPrec {
				p.leave()
				return left
			}
			asText := t.Kind == lexer.ArrowText
			p.i++
			right := p.parseExpr(precAccess + 1)
			ls, _ := left.Span()
			_, re := right.Span()
			left = &ast.JSONAccessExpr{
				Base:   left,
				Path:   right,
				AsText: asText,
				Start:  ls,
				End:    re,
			}
			continue

		case lexer.LBracket:
			if precAccess < minPrec {
				p.leave()
				return left
			}
			p.i++
			idx := p.parseExpr(0)
			endTok := p.expect(lexer.RBracket)
			ls, _ := left.Span()
			left = &ast.SubscriptExpr{
				Base:  left,
				Index: idx,
				Start: ls,
				End:   endTok.End,
			}
			continue

		case lexer.Star, lexer.Slash, lexer.Percent:
			if precMul < minPrec {
				p.leave()
				return left
			}
			op := ast.OpMul
			if t.Kind == lexer.Slash {
				op = ast.OpDiv
			} else if t.Kind == lexer.Percent {
				op = ast.OpMod
			}
			p.i++
			left = p.makeBinary(op, left, p.parseExpr(precMul+1))
			continue

		case lexer.Plus, lexer.Minus:
			if precAdd < minPrec {
				p.leave()
				return left
			}
			op := ast.OpAdd
			if t.Kind == lexer.Minus {
				op = ast.OpSub
			}
			p.i++
			left = p.makeBinary(op, left, p.parseExpr(precAdd+1))
			continue

		case lexer.Concat, lexer.HashHash:
			if precConcat < minPrec {
				p.leave()
				return left
			}
			op := ast.OpConcat
			if t.Kind == lexer.HashHash {
				op = ast.OpHashHash
			}
			p.i++
			left = p.makeBinary(op, left, p.parseExpr(precConcat+1))
			continue

		case lexer.Eq, lexer.NotEq, lexer.Lt, lexer.Le, lexer.Gt, lexer.Ge, lexer.NullSafeEq, lexer.AtAt:
			if precCompare < minPrec {
				p.leave()
				return left
			}
			op := tokenBinaryOp(t.Kind)
			p.i++
			left = p.makeBinary(op, left, p.parseExpr(precCompare+1))
			if p.atNonAssocCompare() {
				p.leave()
				return left
			}
			continue

		case lexer.MatchOp:
			if precCompare < minPrec {
				p.leave()
				return left
			}
			p.i++
			right := p.parseExpr(precCompare + 1)
			ls, _ := left.Span()
			_, re := right.Span()
			left = &ast.MatchExpr{
				Column:   left,
				Query:    right,
				Operator: true,
				Start:    ls,
				End:      re,
			}
			if p.atNonAssocCompare() {
				p.leave()
				return left
			}
			continue

		case lexer.Ident:
			switch t.KW {
			case lexer.KWOr:
				if precOr < minPrec {
					p.leave()
					return left
				}
				p.i++
				left = p.makeBinary(ast.OpOr, left, p.parseExpr(precOr+1))
				continue
			case lexer.KWAnd:
				if precAnd < minPrec {
					p.leave()
					return left
				}
				p.i++
				left = p.makeBinary(ast.OpAnd, left, p.parseExpr(precAnd+1))
				continue
			case lexer.KWIs, lexer.KWNot, lexer.KWIn, lexer.KWBetween, lexer.KWLike, lexer.KWILike:
				if precCompare >= minPrec {
					if nextLeft, ok := p.parseCompareKeyword(left); ok {
						left = nextLeft
						if p.atNonAssocCompare() {
							p.leave()
							return left
						}
						continue
					}
				}
			}
		}
		p.leave()
		return left
	}
}

func (p *parser) atNonAssocCompare() bool {
	switch p.toks[p.i].Kind {
	case lexer.Eq, lexer.NotEq, lexer.Lt, lexer.Le, lexer.Gt, lexer.Ge, lexer.NullSafeEq, lexer.AtAt, lexer.MatchOp:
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
	b.Start = ls
	b.End = re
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
			return &ast.IsNullExpr{Expr: left, Not: not, Start: ls, End: p.prevEnd()}, true
		case p.acceptKW(lexer.KWTrue):
			return &ast.IsBoolExpr{Expr: left, Value: true, Not: not, Start: ls, End: p.prevEnd()}, true
		case p.acceptKW(lexer.KWFalse):
			return &ast.IsBoolExpr{Expr: left, Value: false, Not: not, Start: ls, End: p.prevEnd()}, true
		default:
			p.fail(p.peek(), "", "NULL", "TRUE", "FALSE")
		}
	}

	not := false
	if t.KW == lexer.KWNot {
		nkw := p.peekAt(1).KW
		if nkw != lexer.KWIn && nkw != lexer.KWBetween && nkw != lexer.KWLike && nkw != lexer.KWILike {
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
			return &ast.InExpr{Expr: left, Subquery: sub, Not: not, Start: ls, End: endTok.End}, true
		}
		var list []ast.Expr
		if !p.at(lexer.RParen) {
			list = p.parseExprList()
		}
		endTok := p.expect(lexer.RParen)
		return &ast.InExpr{Expr: left, List: list, Not: not, Start: ls, End: endTok.End}, true

	case lexer.KWBetween:
		p.i++
		sym := p.acceptKW(lexer.KWSymmetric)
		low := p.parseExpr(precConcat)
		p.expectKW(lexer.KWAnd)
		high := p.parseExpr(precConcat)
		_, he := high.Span()
		return &ast.BetweenExpr{
			Expr:      left,
			Low:       low,
			High:      high,
			Not:       not,
			Symmetric: sym,
			Start:     ls,
			End:       he,
		}, true

	case lexer.KWLike, lexer.KWILike:
		ilike := t.KW == lexer.KWILike
		p.i++
		pat := p.parseExpr(precConcat)
		var esc ast.Expr
		if p.acceptKW(lexer.KWEscape) {
			esc = p.parseExpr(precConcat)
		}
		return &ast.LikeExpr{
			Expr:    left,
			Pattern: pat,
			Escape:  esc,
			ILike:   ilike,
			Not:     not,
			Start:   ls,
			End:     p.prevEnd(),
		}, true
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
		s.Value = t.Value
		s.Start = t.Pos
		s.End = t.End
		return s

	case lexer.Float:
		p.i++
		val, err := strconv.ParseFloat(t.Value, 64)
		if err != nil {
			p.fail(t, "invalid floating-point literal")
		}
		return &ast.FloatLit{Raw: t.Raw, Value: val, Start: t.Pos, End: t.End}

	case lexer.Question:
		p.i++
		return &ast.ParamExpr{Raw: t.Raw, Start: t.Pos, End: t.End}

	case lexer.Param:
		p.i++
		pe := &ast.ParamExpr{Raw: t.Raw, Start: t.Pos, End: t.End}
		if idx, err := strconv.Atoi(t.Value); err == nil && idx > 0 {
			pe.Index = idx
		} else {
			pe.Name = t.Value
		}
		return pe

	case lexer.Plus, lexer.Minus:
		op := ast.UnaryPlus
		if t.Kind == lexer.Minus {
			op = ast.UnaryMinus
		}
		p.i++
		operand := p.parseExpr(precUnary)
		_, oe := operand.Span()
		return &ast.UnaryExpr{Op: op, Expr: operand, Start: t.Pos, End: oe}

	case lexer.Star:
		p.i++
		return &ast.StarExpr{Start: t.Pos, End: t.End}

	case lexer.LBracket:
		return p.parseArrayLit(t.Pos)

	case lexer.LParen:
		return p.parseParenExpr()
	}

	p.fail(t, "expected an expression", "expression")
	return nil
}

func (p *parser) makeIntLit(t *lexer.Token) *ast.IntLit {
	s := t.Value
	lit := p.arena.newIntLit()
	lit.Raw = t.Raw
	lit.Start = t.Pos
	lit.End = t.End

	// Fast path for decimal integers guaranteed not to overflow int64.
	if len(s) > 0 && len(s) <= 18 && (s[0] != '0' || len(s) == 1) {
		var v int64
		for i := 0; i < len(s); i++ {
			v = v*10 + int64(s[i]-'0')
		}
		lit.Value = v
		return lit
	}

	v, err := strconv.ParseInt(s, 0, 64)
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
	return &ast.ArrayLit{Elems: elems, Start: start, End: endTok.End}
}

func (p *parser) parseParenExpr() ast.Expr {
	start := p.next().Pos // (
	if p.atKW(lexer.KWSelect) || p.atKW(lexer.KWWith) {
		sub := p.parseQuery()
		endTok := p.expect(lexer.RParen)
		return &ast.SubqueryExpr{Query: sub, Start: start, End: endTok.End}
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
		return &ast.TupleExpr{Elems: out, Start: start, End: endTok.End}
	}
	p.expect(lexer.RParen)
	return first
}

func (p *parser) parseKeywordPrefix(t *lexer.Token) (ast.Expr, bool) {
	switch t.KW {
	case lexer.KWTrue:
		p.i++
		return &ast.BoolLit{Value: true, Start: t.Pos, End: t.End}, true
	case lexer.KWFalse:
		p.i++
		return &ast.BoolLit{Value: false, Start: t.Pos, End: t.End}, true
	case lexer.KWNull:
		p.i++
		return &ast.NullLit{Start: t.Pos, End: t.End}, true
	case lexer.KWNot:
		p.i++
		if p.atKW(lexer.KWExists) && p.peekAt(1).Kind == lexer.LParen {
			p.i += 2
			sub := p.parseQuery()
			endTok := p.expect(lexer.RParen)
			return &ast.ExistsExpr{Query: sub, Not: true, Start: t.Pos, End: endTok.End}, true
		}
		operand := p.parseExpr(precNot)
		_, oe := operand.Span()
		return &ast.UnaryExpr{Op: ast.UnaryNot, Expr: operand, Start: t.Pos, End: oe}, true
	case lexer.KWExists:
		if p.peekAt(1).Kind == lexer.LParen {
			p.i += 2
			sub := p.parseQuery()
			endTok := p.expect(lexer.RParen)
			return &ast.ExistsExpr{Query: sub, Start: t.Pos, End: endTok.End}, true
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
			start := p.next().Pos
			return p.parseArrayLit(start), true
		}
	case lexer.KWInterval:
		if p.startsIntervalLit() {
			return p.parseIntervalLit(), true
		}
	case lexer.KWTimestamp, lexer.KWTimestamptz, lexer.KWDate, lexer.KWTime, lexer.KWUUID:
		if p.peekAt(1).Kind == lexer.String {
			p.i++
			str := p.next()
			return &ast.TypedLit{
				Type:  t.KW.String(),
				Value: str.Value,
				Start: t.Pos,
				End:   str.End,
			}, true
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
	start := p.next().Pos // INTERVAL
	val := p.parseExpr(precAdd)
	unit := ""
	if p.at(lexer.Ident) && !p.peek().Quoted && isIntervalUnit(p.peek()) {
		unit = upperASCII(p.next().Raw)
	}
	return &ast.IntervalLit{
		Value: val,
		Unit:  unit,
		Start: start,
		End:   p.prevEnd(),
	}
}

func isIntervalUnit(t *lexer.Token) bool {
	return t.Is("NANOSECOND") || t.Is("NANOSECONDS") ||
		t.Is("MICROSECOND") || t.Is("MICROSECONDS") ||
		t.Is("MILLISECOND") || t.Is("MILLISECONDS") ||
		t.Is("SECOND") || t.Is("SECONDS") ||
		t.Is("MINUTE") || t.Is("MINUTES") ||
		t.Is("HOUR") || t.Is("HOURS") ||
		t.Is("DAY") || t.Is("DAYS") ||
		t.Is("WEEK") || t.Is("WEEKS") ||
		t.Is("MONTH") || t.Is("MONTHS") ||
		t.Is("QUARTER") || t.Is("QUARTERS") ||
		t.Is("YEAR") || t.Is("YEARS")
}

func (p *parser) parseCaseExpr() *ast.CaseExpr {
	start := p.next().Pos // CASE
	c := &ast.CaseExpr{Start: start}
	if !p.atKW(lexer.KWWhen) {
		c.Operand = p.parseExpr(0)
	}
	for p.acceptKW(lexer.KWWhen) {
		wStart := p.peekAt(-1).Pos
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
	c.End = endTok.End
	return c
}

func (p *parser) parseCastExpr(try bool) *ast.CastExpr {
	start := p.next().Pos // CAST or TRY_CAST
	p.expect(lexer.LParen)
	expr := p.parseExpr(0)
	p.expectKW(lexer.KWAs)
	typ := p.parseTypeName()
	endTok := p.expect(lexer.RParen)
	return &ast.CastExpr{
		Expr:  expr,
		Type:  typ,
		Try:   try,
		Start: start,
		End:   endTok.End,
	}
}

func (p *parser) parseExtractExpr() *ast.ExtractExpr {
	start := p.next().Pos // EXTRACT
	p.expect(lexer.LParen)
	fieldTok := p.expect(lexer.Ident)
	p.expectKW(lexer.KWFrom)
	expr := p.parseExpr(0)
	endTok := p.expect(lexer.RParen)
	return &ast.ExtractExpr{
		Field: upperASCII(fieldTok.Value),
		Expr:  expr,
		Start: start,
		End:   endTok.End,
	}
}

func (p *parser) parseTypeName() ast.TypeName {
	start := p.peek().Pos
	nameTok := p.expect(lexer.Ident)
	name := upperASCII(nameTok.Value)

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
			params = append(params, p.next().Value)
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
	start := first.Pos
	p.i++

	nt := &p.toks[p.i]
	if nt.Kind != lexer.Dot && nt.Kind != lexer.LParen {
		parts := p.arena.allocIdentParts(1)
		parts[0] = ast.IdentPart{Name: first.Value, Quoted: first.Quoted}
		ref := p.arena.newIdentRef()
		ref.Parts = parts
		ref.Start = start
		ref.End = first.End
		return ref
	}

	if nt.Kind == lexer.LParen {
		return p.parseCall(start, nil, first)
	}

	var stack [4]ast.IdentPart
	parts := append(stack[:0], ast.IdentPart{Name: first.Value, Quoted: first.Quoted})
	for p.accept(lexer.Dot) {
		if p.accept(lexer.Star) {
			out := p.arena.allocIdentParts(len(parts))
			copy(out, parts)
			return &ast.StarExpr{Table: out, Start: start, End: p.prevEnd()}
		}
		seg := p.expect(lexer.Ident)
		if p.at(lexer.LParen) {
			qual := p.arena.allocIdentParts(len(parts))
			copy(qual, parts)
			return p.parseCall(start, qual, seg)
		}
		parts = append(parts, ast.IdentPart{Name: seg.Value, Quoted: seg.Quoted})
	}
	out := p.arena.allocIdentParts(len(parts))
	copy(out, parts)
	ref := p.arena.newIdentRef()
	ref.Parts = out
	ref.Start = start
	ref.End = p.prevEnd()
	return ref
}

func (p *parser) parseCall(start lexer.Pos, qual []ast.IdentPart, nameTok *lexer.Token) ast.Expr {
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

	p.expect(lexer.LParen)
	distinct := false
	if p.acceptKW(lexer.KWDistinct) {
		distinct = true
	} else {
		p.acceptKW(lexer.KWAll)
	}

	base := len(p.exprScratch)
	var namedArgs []ast.NamedArg
	var inCallOrder []ast.OrderItem

	if !p.at(lexer.RParen) {
		for {
			if p.at(lexer.Ident) && !p.peek().Quoted && p.peekAt(1).Kind == lexer.FatArrow {
				aStart := p.peek().Pos
				aName := p.next().Value
				p.i++ // =>
				val := p.parseExpr(0)
				namedArgs = append(namedArgs, ast.NamedArg{
					Name:  aName,
					Value: val,
					Start: aStart,
					End:   p.prevEnd(),
				})
			} else {
				p.exprScratch = append(p.exprScratch, p.parseExpr(0))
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
			Name:     nameTok.Value,
			Params:   args,
			Args:     callArgs,
			Distinct: pDistinct,
			Start:    start,
		}
		if p.atKW(lexer.KWFilter) {
			pc.Filter = p.parseFilterClause()
		}
		pc.End = p.prevEnd()
		return p.maybeParseOver(pc, start)
	}

	call := p.arena.newCallExpr()
	call.Qualifier = qual
	call.Name = nameTok.Value
	call.Distinct = distinct
	call.Args = args
	call.NamedArgs = namedArgs
	call.OrderBy = inCallOrder
	call.Start = start

	if p.acceptKW(lexer.KWWithin) {
		p.expectKW(lexer.KWGroup)
		p.expect(lexer.LParen)
		p.expectKW(lexer.KWOrder)
		p.expectKW(lexer.KWBy)
		call.OrderBy = p.parseOrderItems()
		call.WithinGroup = true
		p.expect(lexer.RParen)
	}
	if p.atKW(lexer.KWFilter) {
		call.Filter = p.parseFilterClause()
	}
	call.End = p.prevEnd()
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
	w := &ast.WindowExpr{Call: call, Start: start}
	if p.at(lexer.LParen) {
		spec := p.parseWindowSpec()
		w.Spec = &spec
	} else {
		w.WindowName = p.expect(lexer.Ident).Value
	}
	w.End = p.prevEnd()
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
		Start:  start,
	}
	for p.accept(lexer.Comma) {
		if p.at(lexer.Ident) && !p.peek().Quoted &&
			(p.peekAt(1).Kind == lexer.Eq || p.peekAt(1).Kind == lexer.FatArrow) {
			aStart := p.peek().Pos
			aName := p.next().Value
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
	m.End = endTok.End
	return m
}

func (p *parser) parseBM25Func(start lexer.Pos) *ast.BM25Expr {
	p.expect(lexer.LParen)
	args := p.parseExprList()
	endTok := p.expect(lexer.RParen)
	b := &ast.BM25Expr{
		Args:  args,
		Start: start,
		End:   endTok.End,
	}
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
	return b
}

func (p *parser) parseScoreFunc(start lexer.Pos) *ast.ScoreExpr {
	p.expect(lexer.LParen)
	var args []ast.Expr
	if !p.at(lexer.RParen) {
		args = p.parseExprList()
	}
	endTok := p.expect(lexer.RParen)
	return &ast.ScoreExpr{
		Args:  args,
		Start: start,
		End:   endTok.End,
	}
}
