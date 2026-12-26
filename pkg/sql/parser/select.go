package parser

import (
	"strings"

	"github.com/lynxbase/lynxdb/pkg/sql/ast"
	"github.com/lynxbase/lynxdb/pkg/sql/lexer"
)

// Keyword classification bitmasks for O(1) clause-boundary checks.
const (
	kwMaskSelectStopper = 1 << iota
	kwMaskTableStopper
	kwMaskGroupAllEnd
	kwMaskOrderAllEnd
	kwMaskCallSuffix
)

var kwFlags = [128]uint8{
	lexer.KWFrom:      kwMaskSelectStopper,
	lexer.KWWhere:     kwMaskSelectStopper | kwMaskTableStopper,
	lexer.KWGroup:     kwMaskSelectStopper | kwMaskTableStopper,
	lexer.KWHaving:    kwMaskSelectStopper | kwMaskTableStopper | kwMaskGroupAllEnd,
	lexer.KWWindow:    kwMaskSelectStopper | kwMaskTableStopper | kwMaskGroupAllEnd,
	lexer.KWQualify:   kwMaskSelectStopper | kwMaskTableStopper | kwMaskGroupAllEnd,
	lexer.KWUnion:     kwMaskSelectStopper | kwMaskTableStopper | kwMaskGroupAllEnd,
	lexer.KWIntersect: kwMaskSelectStopper | kwMaskTableStopper | kwMaskGroupAllEnd,
	lexer.KWExcept:    kwMaskSelectStopper | kwMaskTableStopper | kwMaskGroupAllEnd,
	lexer.KWOrder:     kwMaskSelectStopper | kwMaskTableStopper | kwMaskGroupAllEnd,
	lexer.KWLimit:     kwMaskSelectStopper | kwMaskTableStopper | kwMaskGroupAllEnd | kwMaskOrderAllEnd,
	lexer.KWOffset:    kwMaskSelectStopper | kwMaskTableStopper | kwMaskGroupAllEnd | kwMaskOrderAllEnd,
	lexer.KWFetch:     kwMaskSelectStopper | kwMaskTableStopper,
	lexer.KWFor:       kwMaskSelectStopper | kwMaskTableStopper,
	lexer.KWInto:      kwMaskSelectStopper,
	lexer.KWWhen:      kwMaskSelectStopper,
	lexer.KWThen:      kwMaskSelectStopper,
	lexer.KWElse:      kwMaskSelectStopper,
	lexer.KWEnd:       kwMaskSelectStopper,
	lexer.KWJoin:      kwMaskTableStopper,
	lexer.KWInner:     kwMaskTableStopper,
	lexer.KWLeft:      kwMaskTableStopper,
	lexer.KWRight:     kwMaskTableStopper,
	lexer.KWFull:      kwMaskTableStopper,
	lexer.KWCross:     kwMaskTableStopper,
	lexer.KWSemi:      kwMaskTableStopper,
	lexer.KWAnti:      kwMaskTableStopper,
	lexer.KWNatural:   kwMaskTableStopper,
	lexer.KWOn:        kwMaskTableStopper,
	lexer.KWUsing:     kwMaskTableStopper,
	lexer.KWAsc:       kwMaskOrderAllEnd,
	lexer.KWDesc:      kwMaskOrderAllEnd,
	lexer.KWNulls:     kwMaskOrderAllEnd,
	lexer.KWWithin:    kwMaskCallSuffix,
	lexer.KWFilter:    kwMaskCallSuffix,
	lexer.KWOver:      kwMaskCallSuffix,
}

func (p *parser) parseExplain() *ast.ExplainStmt {
	p.enter()
	defer p.leave()
	start := p.next().StartPos() // EXPLAIN
	ex := &ast.ExplainStmt{Start: start}

	if p.accept(lexer.LParen) {
		for {
			t := p.peek()
			switch t.KW {
			case lexer.KWAnalyze:
				p.next()
				ex.Analyze = true
				if p.atKW(lexer.KWTrue) || p.atKW(lexer.KWFalse) {
					ex.Analyze = p.next().KW == lexer.KWTrue
				}
			case lexer.KWFormat:
				p.next()
				ft := p.expect(lexer.Ident)
				ex.Format = strings.ToLower(p.tokVal(ft))
			default:
				p.fail(t, "unknown EXPLAIN option", "ANALYZE", "FORMAT")
			}
			if !p.accept(lexer.Comma) {
				break
			}
		}
		p.expect(lexer.RParen)
	} else {
		for {
			if p.acceptKW(lexer.KWAnalyze) {
				ex.Analyze = true
				continue
			}
			if p.acceptKW(lexer.KWFormat) {
				ft := p.expect(lexer.Ident)
				ex.Format = strings.ToLower(p.tokVal(ft))
				continue
			}
			break
		}
	}

	ex.Stmt = p.parseTopStatement()
	ex.End = p.prevEnd()
	return ex
}

func (p *parser) parseDescribe() *ast.DescribeStmt {
	p.enter()
	defer p.leave()
	start := p.next().StartPos() // DESCRIBE or DESC
	p.acceptKW(lexer.KWTable)
	target := p.parseTableFactor()
	return &ast.DescribeStmt{
		Target: target,
		Start:  start,
		End:    p.prevEnd(),
	}
}

func (p *parser) parseShow() ast.Statement {
	p.enter()
	defer p.leave()
	start := p.next().StartPos() // SHOW
	if p.acceptWord("LAKE") {
		p.expectWord("INDEXERS")
		like := ""
		if p.acceptKW(lexer.KWLike) {
			like = p.tokVal(p.expect(lexer.String))
		}
		return &ast.ShowLakeIndexersStmt{
			Like:  like,
			Start: start,
			End:   p.prevEnd(),
		}
	}
	if p.acceptWord("CREATE") {
		p.expectWord("LAKE")
		p.expectWord("INDEXER")
		name := p.parseLakeIndexerName()
		return &ast.ShowCreateLakeIndexerStmt{
			Name:  name,
			Start: start,
			End:   p.prevEnd(),
		}
	}
	p.expectKW(lexer.KWTables)
	if p.acceptKW(lexer.KWFrom) || p.acceptKW(lexer.KWIn) {
		p.expect(lexer.Ident)
	}
	like := ""
	if p.acceptKW(lexer.KWLike) {
		like = p.tokVal(p.expect(lexer.String))
	}
	return &ast.ShowTablesStmt{
		Like:  like,
		Start: start,
		End:   p.prevEnd(),
	}
}

func (p *parser) parseSystem() ast.Statement {
	p.enter()
	defer p.leave()
	start := p.next().StartPos() // SYSTEM
	t1 := p.peek()
	if t1.Kind != lexer.Ident || t1.Quoted {
		p.fail(t1, "", "FLUSH", "PAUSE", "RESUME", "BACKFILL")
	}
	raw1 := p.tokRaw(t1)
	switch {
	case strings.EqualFold(raw1, "FLUSH"):
		p.next()
		if p.acceptWord("LOGS") {
			return &ast.SystemFlushLogsStmt{
				Start: start,
				End:   p.prevEnd(),
			}
		}
		if p.acceptWord("LAKE") {
			p.expectWord("INDEXER")
			name := p.parseLakeIndexerName()
			return &ast.SystemLakeIndexerStmt{
				Action: "flush",
				Name:   name,
				Start:  start,
				End:    p.prevEnd(),
			}
		}
		p.fail(p.peek(), "", "LOGS", "LAKE")
		return nil

	case strings.EqualFold(raw1, "PAUSE"),
		strings.EqualFold(raw1, "RESUME"),
		strings.EqualFold(raw1, "BACKFILL"):
		p.next()
		p.expectWord("LAKE")
		p.expectWord("INDEXER")
		name := p.parseLakeIndexerName()
		return &ast.SystemLakeIndexerStmt{
			Action: strings.ToLower(raw1),
			Name:   name,
			Start:  start,
			End:    p.prevEnd(),
		}

	default:
		p.fail(t1, "", "FLUSH", "PAUSE", "RESUME", "BACKFILL")
		return nil
	}
}

func (p *parser) parseQuery() *ast.QueryStmt {
	p.enter()
	start := p.peek().StartPos()
	q := p.arena.newQueryStmt()
	q.Start = start

	if p.acceptKW(lexer.KWWith) {
		if p.acceptKW(lexer.KWRecursive) {
			q.Recursive = true
		}
		q.With = p.parseCTEs()
	}

	q.Body = p.parseSetOp()
	p.parseQueryModifiers(q)
	q.End = p.prevEnd()
	p.leave()
	return q
}

func (p *parser) parseCTEs() []ast.CTEDef {
	var ctes []ast.CTEDef
	for {
		cteStart := p.peek().StartPos()
		name := p.tokVal(p.expect(lexer.Ident))
		var cols []string
		if p.accept(lexer.LParen) {
			cols = append(cols, p.tokVal(p.expect(lexer.Ident)))
			for p.accept(lexer.Comma) {
				cols = append(cols, p.tokVal(p.expect(lexer.Ident)))
			}
			p.expect(lexer.RParen)
		}
		p.expectKW(lexer.KWAs)
		mat := ast.MaterializedDefault
		if p.acceptKW(lexer.KWNot) {
			p.expectKW(lexer.KWMaterialized)
			mat = ast.MaterializedNo
		} else if p.acceptKW(lexer.KWMaterialized) {
			mat = ast.MaterializedYes
		}
		p.expect(lexer.LParen)
		sub := p.parseQuery()
		p.expect(lexer.RParen)
		ctes = append(ctes, ast.CTEDef{
			Name:         name,
			Columns:      cols,
			Materialized: mat,
			Query:        sub,
			Start:        cteStart,
			End:          p.prevEnd(),
		})
		if !p.accept(lexer.Comma) {
			break
		}
	}
	return ctes
}

// parseSetOp parses UNION / EXCEPT (lowest) over INTERSECT (higher).
func (p *parser) parseSetOp() ast.QueryBody {
	left := p.parseIntersect()
	for {
		var op ast.SetOpKind
		switch p.peek().KW {
		case lexer.KWUnion:
			op = ast.SetUnion
		case lexer.KWExcept:
			op = ast.SetExcept
		default:
			return left
		}
		p.next()
		all := false
		if p.acceptKW(lexer.KWAll) {
			all = true
		} else {
			p.acceptKW(lexer.KWDistinct)
		}
		right := p.parseIntersect()
		ls, _ := left.Span()
		_, re := right.Span()
		left = &ast.SetOpBody{
			Op:    op,
			All:   all,
			Left:  left,
			Right: right,
			Start: ls,
			End:   re,
		}
	}
}

func (p *parser) parseIntersect() ast.QueryBody {
	left := p.parseQueryTerm()
	for p.acceptKW(lexer.KWIntersect) {
		all := false
		if p.acceptKW(lexer.KWAll) {
			all = true
		} else {
			p.acceptKW(lexer.KWDistinct)
		}
		right := p.parseQueryTerm()
		ls, _ := left.Span()
		_, re := right.Span()
		left = &ast.SetOpBody{
			Op:    ast.SetIntersect,
			All:   all,
			Left:  left,
			Right: right,
			Start: ls,
			End:   re,
		}
	}
	return left
}

func (p *parser) parseQueryTerm() ast.QueryBody {
	if p.accept(lexer.LParen) {
		sub := p.parseQuery()
		p.expect(lexer.RParen)
		return sub
	}
	return p.parseSelect()
}

func (p *parser) parseQueryModifiers(q *ast.QueryStmt) {
	if p.acceptKW(lexer.KWOrder) {
		p.expectKW(lexer.KWBy)
		if p.atKW(lexer.KWAll) && p.isOrderByAllEnd(1) {
			p.next()
			q.OrderAll = true
			if p.acceptKW(lexer.KWDesc) {
				q.OrderAllDesc = true
			} else {
				p.acceptKW(lexer.KWAsc)
			}
			if p.acceptKW(lexer.KWNulls) {
				if p.acceptKW(lexer.KWFirst) {
					q.OrderAllNullsFirst = boolPtr(true)
				} else if p.acceptKW(lexer.KWLast) {
					q.OrderAllNullsFirst = boolPtr(false)
				} else {
					p.fail(p.peek(), "", "FIRST", "LAST")
				}
			}
		} else {
			q.OrderBy = p.parseOrderItems()
		}
	}
	for {
		if q.Limit == nil && p.acceptKW(lexer.KWLimit) {
			if p.acceptKW(lexer.KWAll) {
				continue
			}
			limExpr := p.parseExpr(0)
			var offExpr ast.Expr
			if q.LimitBy == nil && p.atKW(lexer.KWOffset) {
				p.next()
				candOff := p.parseExpr(0)
				if p.acceptKW(lexer.KWRows) || p.acceptKW(lexer.KWRow) {
					q.Limit = limExpr
					q.Offset = candOff
					continue
				}
				if p.atKW(lexer.KWBy) {
					offExpr = candOff
				} else {
					q.Limit = limExpr
					q.Offset = candOff
					continue
				}
			}
			if q.LimitBy == nil && p.acceptKW(lexer.KWBy) {
				q.LimitByCount = limExpr
				q.LimitByOffset = offExpr
				q.LimitBy = p.parseExprList()
				continue
			}
			q.Limit = limExpr
			continue
		}
		if q.Offset == nil && p.acceptKW(lexer.KWOffset) {
			q.Offset = p.parseExpr(0)
			if !p.acceptKW(lexer.KWRows) {
				p.acceptKW(lexer.KWRow)
			}
			continue
		}
		break
	}
}

func (p *parser) isOrderByAllEnd(offset int) bool {
	t := p.peekAt(offset)
	switch t.Kind {
	case lexer.EOF, lexer.Semicolon, lexer.RParen:
		return true
	case lexer.Ident:
		return kwFlags[t.KW]&kwMaskOrderAllEnd != 0
	}
	return false
}

func (p *parser) parseSelect() *ast.SelectBody {
	p.enter()
	start := p.expectKW(lexer.KWSelect).StartPos()
	sel := p.arena.newSelectBody()
	sel.Start = start

	if p.acceptKW(lexer.KWDistinct) {
		sel.Distinct = true
		if p.atKW(lexer.KWOn) && p.peekAt(1).Kind == lexer.LParen {
			p.i += 2
			sel.DistinctOn = p.parseExprList()
			p.expect(lexer.RParen)
		}
	} else {
		p.acceptKW(lexer.KWAll)
	}

	sel.Targets = p.parseSelectList()

	if p.acceptKW(lexer.KWFrom) {
		sel.From = p.parseFromList()
	}
	if p.acceptKW(lexer.KWWhere) {
		sel.Where = p.parseExpr(0)
	}
	if p.acceptKW(lexer.KWGroup) {
		p.expectKW(lexer.KWBy)
		if p.atKW(lexer.KWAll) && p.isGroupByAllEnd(1) {
			p.i++
			sel.GroupAll = true
		} else {
			sel.GroupBy = p.parseExprList()
		}
	}
	if p.acceptKW(lexer.KWHaving) {
		sel.Having = p.parseExpr(0)
	}
	if p.acceptKW(lexer.KWWindow) {
		sel.Windows = p.parseNamedWindows()
	}
	if p.acceptKW(lexer.KWQualify) {
		sel.Qualify = p.parseExpr(0)
	}

	sel.End = p.prevEnd()
	p.leave()
	return sel
}

func (p *parser) isGroupByAllEnd(offset int) bool {
	t := p.peekAt(offset)
	switch t.Kind {
	case lexer.EOF, lexer.Semicolon, lexer.RParen:
		return true
	case lexer.Ident:
		return kwFlags[t.KW]&kwMaskGroupAllEnd != 0
	}
	return false
}

func (p *parser) parseSelectList() []ast.SelectItem {
	base := len(p.selScratch)
	for {
		idx := len(p.selScratch)
		if idx == cap(p.selScratch) {
			grown := make([]ast.SelectItem, idx+1, max(idx*2, 16))
			copy(grown, p.selScratch)
			p.selScratch = grown
		} else {
			p.selScratch = p.selScratch[:idx+1]
		}
		p.parseSelectItemAt(idx)
		if p.toks[p.i].Kind != lexer.Comma {
			break
		}
		p.i++
	}
	n := len(p.selScratch) - base
	out := p.arena.allocSelectItems(n)
	copy(out, p.selScratch[base:])
	clear(p.selScratch[base:])
	p.selScratch = p.selScratch[:base]
	return out
}

func (p *parser) parseSelectItemAt(idx int) {
	t := &p.toks[p.i]
	start := t.StartPos()

	if t.Kind == lexer.Star {
		p.i++
		var item ast.SelectItem
		item.Star = true
		p.parseStarModifiers(&item)
		item.SetSpan(start, p.prevEnd())
		p.selScratch[idx] = item
		return
	}

	if t.Kind == lexer.Ident && p.toks[p.i+1].Kind == lexer.Dot && p.isQualifiedStar() {
		parts := p.parseQualifiedStarPrefix()
		p.expect(lexer.Star)
		var item ast.SelectItem
		item.Star = true
		item.StarSpec = &ast.StarSpec{Table: parts}
		p.parseStarModifiers(&item)
		item.SetSpan(start, p.prevEnd())
		p.selScratch[idx] = item
		return
	}

	expr := p.parseExpr(0)
	// Index p.selScratch after parseExpr so nested scalar subqueries may grow
	// p.selScratch without invalidating the destination pointer.
	item := &p.selScratch[idx]
	item.Expr = expr

	nt := &p.toks[p.i]
	if nt.Kind == lexer.Ident {
		if nt.KW == lexer.KWAs {
			p.i++
			at := p.expect(lexer.Ident)
			item.Alias = p.tokVal(at)
			item.AliasQuoted = at.Quoted
		} else if p.canBeSelectBareAlias() {
			p.i++
			item.Alias = p.tokVal(nt)
			item.AliasQuoted = nt.Quoted
		}
	}
	item.SetSpan(start, p.prevEnd())
}

func (p *parser) isQualifiedStar() bool {
	i := 0
	for {
		if p.peekAt(i+1).Kind != lexer.Dot {
			return false
		}
		next := p.peekAt(i + 2)
		if next.Kind == lexer.Star {
			return true
		}
		if next.Kind != lexer.Ident {
			return false
		}
		i += 2
	}
}

func (p *parser) parseQualifiedStarPrefix() []ast.IdentPart {
	var stack [4]ast.IdentPart
	parts := stack[:0]
	for {
		t := p.expect(lexer.Ident)
		parts = append(parts, ast.IdentPart{Name: p.tokVal(t), Quoted: t.Quoted})
		p.expect(lexer.Dot)
		if p.at(lexer.Star) {
			break
		}
	}
	out := p.arena.allocIdentParts(len(parts))
	copy(out, parts)
	return out
}

func (p *parser) parseStarModifiers(item *ast.SelectItem) {
	for {
		if p.acceptKW(lexer.KWExclude) {
			if item.StarSpec == nil {
				item.StarSpec = &ast.StarSpec{}
			}
			if p.accept(lexer.LParen) {
				item.StarSpec.Exclude = append(item.StarSpec.Exclude, p.tokVal(p.expect(lexer.Ident)))
				for p.accept(lexer.Comma) {
					item.StarSpec.Exclude = append(item.StarSpec.Exclude, p.tokVal(p.expect(lexer.Ident)))
				}
				p.expect(lexer.RParen)
			} else {
				item.StarSpec.Exclude = append(item.StarSpec.Exclude, p.tokVal(p.expect(lexer.Ident)))
			}
			continue
		}
		if p.acceptKW(lexer.KWReplace) {
			if item.StarSpec == nil {
				item.StarSpec = &ast.StarSpec{}
			}
			p.expect(lexer.LParen)
			for {
				rStart := p.peek().StartPos()
				expr := p.parseExpr(0)
				p.expectKW(lexer.KWAs)
				alias := p.tokVal(p.expect(lexer.Ident))
				item.StarSpec.Replace = append(item.StarSpec.Replace, ast.ReplaceItem{
					Expr:  expr,
					Alias: alias,
					Start: rStart,
					End:   p.prevEnd(),
				})
				if !p.accept(lexer.Comma) {
					break
				}
			}
			p.expect(lexer.RParen)
			continue
		}
		break
	}
}

func (p *parser) canBeSelectBareAlias() bool {
	t := p.peek()
	if kwFlags[t.KW]&kwMaskSelectStopper != 0 {
		return false
	}
	next := p.peekAt(1)
	switch next.Kind {
	case lexer.Comma, lexer.RParen, lexer.Semicolon, lexer.EOF:
		return true
	case lexer.Ident:
		return kwFlags[next.KW]&kwMaskSelectStopper != 0
	}
	return false
}

func (p *parser) parseFromList() []ast.TableRef {
	var stack [4]ast.TableRef
	refs := stack[:0]
	for {
		refs = append(refs, p.parseTableRef())
		if !p.accept(lexer.Comma) {
			break
		}
	}
	out := p.arena.allocTableRefs(len(refs))
	copy(out, refs)
	return out
}

func (p *parser) parseTableRef() ast.TableRef {
	left := p.parseTableFactor()
	for {
		kind, natural, ok := p.acceptJoinPrefix()
		if !ok {
			return left
		}
		right := p.parseTableFactor()
		ls, _ := left.Span()
		j := &ast.JoinRef{
			Kind:    kind,
			Natural: natural,
			Left:    left,
			Right:   right,
			Start:   ls,
		}
		if p.acceptKW(lexer.KWOn) {
			j.On = p.parseExpr(0)
		} else if p.acceptKW(lexer.KWUsing) {
			p.expect(lexer.LParen)
			j.Using = append(j.Using, p.tokVal(p.expect(lexer.Ident)))
			for p.accept(lexer.Comma) {
				j.Using = append(j.Using, p.tokVal(p.expect(lexer.Ident)))
			}
			p.expect(lexer.RParen)
		}
		j.End = p.prevEnd()
		left = j
	}
}

func (p *parser) acceptJoinPrefix() (ast.JoinKind, bool, bool) {
	natural := false
	save := p.i
	if p.acceptKW(lexer.KWNatural) {
		natural = true
	}
	switch p.peek().KW {
	case lexer.KWJoin:
		p.i++
		return ast.JoinInner, natural, true
	case lexer.KWInner:
		p.i++
		p.expectKW(lexer.KWJoin)
		return ast.JoinInner, natural, true
	case lexer.KWCross:
		p.i++
		p.expectKW(lexer.KWJoin)
		return ast.JoinCross, natural, true
	case lexer.KWLeft:
		p.i++
		if p.acceptKW(lexer.KWSemi) {
			p.expectKW(lexer.KWJoin)
			return ast.JoinSemi, natural, true
		}
		if p.acceptKW(lexer.KWAnti) {
			p.expectKW(lexer.KWJoin)
			return ast.JoinAnti, natural, true
		}
		p.acceptKW(lexer.KWOuter)
		p.expectKW(lexer.KWJoin)
		return ast.JoinLeft, natural, true
	case lexer.KWRight:
		p.i++
		if p.acceptKW(lexer.KWSemi) {
			p.expectKW(lexer.KWJoin)
			return ast.JoinRightSemi, natural, true
		}
		if p.acceptKW(lexer.KWAnti) {
			p.expectKW(lexer.KWJoin)
			return ast.JoinRightAnti, natural, true
		}
		p.acceptKW(lexer.KWOuter)
		p.expectKW(lexer.KWJoin)
		return ast.JoinRight, natural, true
	case lexer.KWFull:
		p.i++
		p.acceptKW(lexer.KWOuter)
		p.expectKW(lexer.KWJoin)
		return ast.JoinFull, natural, true
	case lexer.KWSemi:
		p.i++
		p.expectKW(lexer.KWJoin)
		return ast.JoinSemi, natural, true
	case lexer.KWAnti:
		p.i++
		p.expectKW(lexer.KWJoin)
		return ast.JoinAnti, natural, true
	}
	if natural {
		p.i = save
		p.fail(p.peek(), "", "JOIN")
	}
	return 0, false, false
}

func (p *parser) parseTableFactor() ast.TableRef {
	p.enter()

	if p.at(lexer.LParen) {
		start := p.next().StartPos()
		if p.atKW(lexer.KWSelect) || p.atKW(lexer.KWWith) || p.at(lexer.LParen) && p.looksLikeSubquery() {
			sub := p.parseQuery()
			p.expect(lexer.RParen)
			alias, cols := p.parseTableAlias()
			p.leave()
			return &ast.SubqueryRef{
				Query:   sub,
				Alias:   alias,
				Columns: cols,
				Start:   start,
				End:     p.prevEnd(),
			}
		}
		ref := p.parseTableRef()
		p.expect(lexer.RParen)
		p.leave()
		return ref
	}

	start := p.peek().StartPos()
	if p.at(lexer.Ident) && p.peekAt(1).Kind == lexer.LParen {
		tf := p.parseTableFunc(start)
		p.leave()
		return tf
	}

	parts := p.parseTableNameParts()
	alias, cols := p.parseTableAlias()
	tn := p.arena.newTableName()
	tn.Parts = parts
	tn.Alias = alias
	tn.Columns = cols
	tn.Start = start
	tn.End = p.prevEnd()
	p.leave()
	return tn
}

func (p *parser) looksLikeSubquery() bool {
	for i := 0; i < 16; i++ {
		t := p.peekAt(i)
		if t.Kind == lexer.LParen {
			continue
		}
		return t.KW == lexer.KWSelect || t.KW == lexer.KWWith
	}
	return false
}

func (p *parser) parseTableNameParts() []ast.IdentPart {
	var stack [4]ast.IdentPart
	parts := stack[:0]
	for {
		parts = append(parts, p.parseTableNameSegment())
		if !p.accept(lexer.Dot) {
			break
		}
	}
	out := p.arena.allocIdentParts(len(parts))
	copy(out, parts)
	return out
}

func (p *parser) parseTableNameSegment() ast.IdentPart {
	t := p.peek()
	if t.Kind == lexer.Ident && t.Quoted {
		p.i++
		return ast.IdentPart{Name: p.tokVal(t), Quoted: true}
	}
	if t.Kind != lexer.Ident && t.Kind != lexer.Star {
		p.fail(t, "expected a table name", "table name")
	}
	first := p.next()
	startOff := first.StartOff
	endOff := first.EndOff
	merged := false
	for {
		nt := p.peek()
		if nt.StartOff != endOff {
			break
		}
		switch nt.Kind {
		case lexer.Minus, lexer.Star, lexer.Question, lexer.Ident, lexer.Int:
			if nt.Quoted {
				break
			}
			merged = true
			endOff = nt.EndOff
			p.i++
			continue
		}
		break
	}
	if merged {
		// Contiguous unquoted glob segments slice directly into p.src with zero allocation.
		return ast.IdentPart{Name: p.src[startOff:endOff]}
	}
	return ast.IdentPart{Name: p.tokVal(first)}
}

func (p *parser) parseTableFunc(start lexer.Pos) *ast.TableFunc {
	name := p.tokVal(p.next())
	p.expect(lexer.LParen)
	tf := &ast.TableFunc{
		Name:  name,
		Start: start,
	}
	if !p.at(lexer.RParen) {
		for {
			if p.at(lexer.Ident) && !p.peek().Quoted && (p.peekAt(1).Kind == lexer.Eq || p.peekAt(1).Kind == lexer.FatArrow) {
				argStart := p.peek().StartPos()
				argName := p.tokVal(p.next())
				p.i++ // = or =>
				val := p.parseExpr(0)
				tf.NamedArgs = append(tf.NamedArgs, ast.NamedArg{
					Name:  argName,
					Value: val,
					Start: argStart,
					End:   p.prevEnd(),
				})
			} else {
				tf.Args = append(tf.Args, p.parseExpr(0))
			}
			if !p.accept(lexer.Comma) {
				break
			}
		}
	}
	p.expect(lexer.RParen)
	tf.Alias, tf.Columns = p.parseTableAlias()
	tf.End = p.prevEnd()
	return tf
}

func (p *parser) parseTableAlias() (string, []string) {
	alias := ""
	if p.acceptKW(lexer.KWAs) {
		alias = p.tokVal(p.expect(lexer.Ident))
	} else if p.toks[p.i].Kind == lexer.Ident && p.canBeTableBareAlias() {
		alias = p.tokVal(p.next())
	} else {
		return "", nil
	}
	var cols []string
	if p.accept(lexer.LParen) {
		cols = append(cols, p.tokVal(p.expect(lexer.Ident)))
		for p.accept(lexer.Comma) {
			cols = append(cols, p.tokVal(p.expect(lexer.Ident)))
		}
		p.expect(lexer.RParen)
	}
	return alias, cols
}

func (p *parser) canBeTableBareAlias() bool {
	t := p.peek()
	if kwFlags[t.KW]&kwMaskTableStopper != 0 {
		return false
	}
	next := p.peekAt(1)
	switch next.Kind {
	case lexer.Comma, lexer.RParen, lexer.LParen, lexer.Semicolon, lexer.EOF:
		return true
	case lexer.Ident:
		return kwFlags[next.KW]&kwMaskTableStopper != 0
	}
	return false
}

func (p *parser) parseOrderItems() []ast.OrderItem {
	base := len(p.orderScratch)
	for {
		start := p.peek().StartPos()
		expr := p.parseExpr(0)
		item := ast.OrderItem{Expr: expr}
		if p.acceptKW(lexer.KWDesc) {
			item.Desc = true
		} else {
			p.acceptKW(lexer.KWAsc)
		}
		if p.acceptKW(lexer.KWNulls) {
			if p.acceptKW(lexer.KWFirst) {
				item.NullsFirst = boolPtr(true)
			} else if p.acceptKW(lexer.KWLast) {
				item.NullsFirst = boolPtr(false)
			} else {
				p.fail(p.peek(), "", "FIRST", "LAST")
			}
		}
		item.SetSpan(start, p.prevEnd())
		p.orderScratch = append(p.orderScratch, item)
		if !p.accept(lexer.Comma) {
			break
		}
	}
	n := len(p.orderScratch) - base
	out := p.arena.allocOrderItems(n)
	copy(out, p.orderScratch[base:])
	clear(p.orderScratch[base:])
	p.orderScratch = p.orderScratch[:base]
	return out
}

func (p *parser) parseNamedWindows() []ast.NamedWindow {
	var wins []ast.NamedWindow
	for {
		start := p.peek().StartPos()
		name := p.tokVal(p.expect(lexer.Ident))
		p.expectKW(lexer.KWAs)
		spec := p.parseWindowSpec()
		wins = append(wins, ast.NamedWindow{
			Name:  name,
			Spec:  spec,
			Start: start,
			End:   p.prevEnd(),
		})
		if !p.accept(lexer.Comma) {
			break
		}
	}
	return wins
}

func (p *parser) parseWindowSpec() ast.WindowSpec {
	start := p.expect(lexer.LParen).StartPos()
	spec := ast.WindowSpec{Start: start}

	t := p.peek()
	if t.Kind == lexer.Ident && t.KW != lexer.KWPartition && t.KW != lexer.KWOrder &&
		t.KW != lexer.KWRows && t.KW != lexer.KWRange && t.KW != lexer.KWGroups {
		spec.RefName = p.tokVal(p.next())
	}
	if p.acceptKW(lexer.KWPartition) {
		p.expectKW(lexer.KWBy)
		spec.PartitionBy = p.parseExprList()
	}
	if p.acceptKW(lexer.KWOrder) {
		p.expectKW(lexer.KWBy)
		spec.OrderBy = p.parseOrderItems()
	}
	if p.atKW(lexer.KWRows) || p.atKW(lexer.KWRange) || p.atKW(lexer.KWGroups) {
		spec.Frame = p.parseWindowFrame()
	}
	p.expect(lexer.RParen)
	spec.End = p.prevEnd()
	return spec
}

func (p *parser) parseWindowFrame() *ast.WindowFrame {
	start := p.peek().StartPos()
	var unit ast.FrameUnit
	switch p.next().KW {
	case lexer.KWRows:
		unit = ast.FrameRows
	case lexer.KWRange:
		unit = ast.FrameRange
	case lexer.KWGroups:
		unit = ast.FrameGroups
	}
	frame := &ast.WindowFrame{Unit: unit, Start: start}
	if p.acceptKW(lexer.KWBetween) {
		frame.StartBound = p.parseFrameBound()
		p.expectKW(lexer.KWAnd)
		endBound := p.parseFrameBound()
		frame.EndBound = &endBound
	} else {
		frame.StartBound = p.parseFrameBound()
	}
	frame.End = p.prevEnd()
	return frame
}

func (p *parser) parseFrameBound() ast.FrameBound {
	if p.acceptKW(lexer.KWUnbounded) {
		if p.acceptKW(lexer.KWPreceding) {
			return ast.FrameBound{Kind: ast.BoundUnboundedPreceding}
		}
		if p.acceptKW(lexer.KWFollowing) {
			return ast.FrameBound{Kind: ast.BoundUnboundedFollowing}
		}
		p.fail(p.peek(), "", "PRECEDING", "FOLLOWING")
	}
	if p.acceptKW(lexer.KWCurrent) {
		p.expectKW(lexer.KWRow)
		return ast.FrameBound{Kind: ast.BoundCurrentRow}
	}
	offset := p.parseExpr(precConcat)
	if p.acceptKW(lexer.KWPreceding) {
		return ast.FrameBound{Kind: ast.BoundPreceding, Offset: offset}
	}
	if p.acceptKW(lexer.KWFollowing) {
		return ast.FrameBound{Kind: ast.BoundFollowing, Offset: offset}
	}
	p.fail(p.peek(), "", "PRECEDING", "FOLLOWING")
	return ast.FrameBound{}
}
