// Package parser implements a hand-written recursive-descent and Pratt SQL
// parser producing immutable AST nodes from pkg/sql/ast.
//
// Parser calls are stateless and concurrency-safe: internal token and scratch
// buffers are recycled via sync.Pool and never escape into the returned AST.
package parser

import (
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/lynxbase/lynxdb/pkg/sql/ast"
	"github.com/lynxbase/lynxdb/pkg/sql/lexer"
)

// Hard defensive resource limits matching pkg/ppl/parser.
const (
	MaxQueryBytes = 256 << 10 // 256 KiB
	MaxDepth      = 256
	MaxTokens     = 65536
)

// maxPooledTokens caps the token slice capacity retained in sync.Pool.
const maxPooledTokens = 1 << 12

// maxPooledScratch caps scratch list capacities retained in sync.Pool.
const maxPooledScratch = 1 << 9

// SyntaxError describes the first lexical or syntactic error in a SQL query.
type SyntaxError struct {
	Pos      lexer.Pos
	End      lexer.Pos
	Msg      string
	Hint     string
	Expected []string
	Found    string
}

func (e *SyntaxError) Error() string {
	msg := fmt.Sprintf("syntax error at line %d, column %d: %s", e.Pos.Line, e.Pos.Col, e.Msg)
	if len(e.Expected) > 0 {
		msg += " (expected " + strings.Join(e.Expected, " or ") + ")"
	}
	if e.Hint != "" {
		msg += " (" + e.Hint + ")"
	}
	return msg
}

type bailout struct{ err *SyntaxError }

// querySlab packs the common AST nodes of a single-block SQL query into one
// GC-managed allocation so simple and medium queries stay well below 20 allocs.
// Overflow beyond any inline array falls back to geometrically-sized chunks.
type querySlab struct {
	stmt       ast.QueryStmt
	body       ast.SelectBody
	selItems   [6]ast.SelectItem
	tableRefs  [2]ast.TableRef
	tableNames [2]ast.TableName
	orderItems [2]ast.OrderItem
	idents     [12]ast.IdentRef
	identParts [14]ast.IdentPart
	binaries   [8]ast.BinaryExpr
	calls      [6]ast.CallExpr
	strings    [6]ast.StringLit
	ints       [4]ast.IntLit
	exprs      [12]ast.Expr
}

// arena manages per-parse AST node allocations. Every slice handed out uses a
// 3-index slice expression (cap == len) so callers cannot overwrite adjacent
// slots. References inside arena are cleared on release().
type arena struct {
	selItems   []ast.SelectItem
	tableRefs  []ast.TableRef
	tableNames []ast.TableName
	orderItems []ast.OrderItem
	idents     []ast.IdentRef
	identParts []ast.IdentPart
	binaries   []ast.BinaryExpr
	calls      []ast.CallExpr
	strings    []ast.StringLit
	ints       []ast.IntLit
	exprs      []ast.Expr
	stmtSlot   *ast.QueryStmt
	bodySlot   *ast.SelectBody
	tokHint    int // total token count for right-sizing overflow chunks
}

func (a *arena) initQuerySlab(tokCount int) {
	s := new(querySlab)
	a.stmtSlot = &s.stmt
	a.bodySlot = &s.body
	a.selItems = s.selItems[:0]
	a.tableRefs = s.tableRefs[:0]
	a.tableNames = s.tableNames[:0]
	a.orderItems = s.orderItems[:0]
	a.idents = s.idents[:0]
	a.identParts = s.identParts[:0]
	a.binaries = s.binaries[:0]
	a.calls = s.calls[:0]
	a.strings = s.strings[:0]
	a.ints = s.ints[:0]
	a.exprs = s.exprs[:0]
	a.tokHint = tokCount
}

func (a *arena) reset() {
	*a = arena{}
}

// stmtHeader packs the root statement structs for wide queries (> 128 tokens)
// that skip the inline querySlab so they don't pay 4 tiny allocations for
// QueryStmt, SelectBody, TableRef, and TableName.
type stmtHeader struct {
	stmt       ast.QueryStmt
	body       ast.SelectBody
	tableRefs  [2]ast.TableRef
	tableNames [2]ast.TableName
}

func (a *arena) initWideQuery(tokCount int) {
	h := new(stmtHeader)
	a.stmtSlot = &h.stmt
	a.bodySlot = &h.body
	a.tableRefs = h.tableRefs[:0]
	a.tableNames = h.tableNames[:0]
	a.tokHint = tokCount
}

// chunkCap picks a chunk capacity scaled to the query token count so wide
// queries like ClickBench Q30 allocate one tight chunk per node kind.
func (a *arena) chunkCap(curCap, minCap int) int {
	c := max(curCap*2, minCap)
	if est := a.tokHint/7 + 8; est > c {
		c = est
	}
	if c > 128 {
		c = 128
	}
	return c
}

func (a *arena) newQueryStmt() *ast.QueryStmt {
	if a.stmtSlot != nil {
		s := a.stmtSlot
		a.stmtSlot = nil
		return s
	}
	return new(ast.QueryStmt)
}

func (a *arena) newSelectBody() *ast.SelectBody {
	if a.bodySlot != nil {
		b := a.bodySlot
		a.bodySlot = nil
		return b
	}
	return new(ast.SelectBody)
}

func (a *arena) newIdentRef() *ast.IdentRef {
	if len(a.idents) == cap(a.idents) {
		a.idents = make([]ast.IdentRef, 0, a.chunkCap(cap(a.idents), 16))
	}
	i := len(a.idents)
	a.idents = a.idents[:i+1]
	return &a.idents[i]
}

func (a *arena) newBinaryExpr() *ast.BinaryExpr {
	if len(a.binaries) == cap(a.binaries) {
		a.binaries = make([]ast.BinaryExpr, 0, a.chunkCap(cap(a.binaries), 16))
	}
	i := len(a.binaries)
	a.binaries = a.binaries[:i+1]
	return &a.binaries[i]
}

func (a *arena) newCallExpr() *ast.CallExpr {
	if len(a.calls) == cap(a.calls) {
		a.calls = make([]ast.CallExpr, 0, a.chunkCap(cap(a.calls), 16))
	}
	i := len(a.calls)
	a.calls = a.calls[:i+1]
	return &a.calls[i]
}

func (a *arena) newStringLit() *ast.StringLit {
	if len(a.strings) == cap(a.strings) {
		a.strings = make([]ast.StringLit, 0, a.chunkCap(cap(a.strings), 8))
	}
	i := len(a.strings)
	a.strings = a.strings[:i+1]
	return &a.strings[i]
}

func (a *arena) newIntLit() *ast.IntLit {
	if len(a.ints) == cap(a.ints) {
		a.ints = make([]ast.IntLit, 0, a.chunkCap(cap(a.ints), 8))
	}
	i := len(a.ints)
	a.ints = a.ints[:i+1]
	return &a.ints[i]
}

func (a *arena) newTableName() *ast.TableName {
	if len(a.tableNames) == cap(a.tableNames) {
		a.tableNames = make([]ast.TableName, 0, 4)
	}
	i := len(a.tableNames)
	a.tableNames = a.tableNames[:i+1]
	return &a.tableNames[i]
}

//go:noinline
func (a *arena) growIdentParts(n int) {
	a.identParts = make([]ast.IdentPart, 0, max(n, a.chunkCap(cap(a.identParts), 16)))
}

func (a *arena) allocIdentParts(n int) []ast.IdentPart {
	if n == 0 {
		return nil
	}
	if cap(a.identParts)-len(a.identParts) < n {
		a.growIdentParts(n)
	}
	start := len(a.identParts)
	end := start + n
	a.identParts = a.identParts[:end]
	return a.identParts[start:end:end]
}

//go:noinline
func (a *arena) growExprs(n int) {
	a.exprs = make([]ast.Expr, 0, max(n, a.chunkCap(cap(a.exprs), 16)))
}

func (a *arena) allocExprs(n int) []ast.Expr {
	if n == 0 {
		return nil
	}
	if cap(a.exprs)-len(a.exprs) < n {
		a.growExprs(n)
	}
	start := len(a.exprs)
	end := start + n
	a.exprs = a.exprs[:end]
	return a.exprs[start:end:end]
}

func (a *arena) allocSelectItems(n int) []ast.SelectItem {
	if n == 0 {
		return nil
	}
	if cap(a.selItems)-len(a.selItems) < n {
		a.selItems = make([]ast.SelectItem, 0, max(n, 8))
	}
	start := len(a.selItems)
	end := start + n
	a.selItems = a.selItems[:end]
	return a.selItems[start:end:end]
}

func (a *arena) allocOrderItems(n int) []ast.OrderItem {
	if n == 0 {
		return nil
	}
	if cap(a.orderItems)-len(a.orderItems) < n {
		a.orderItems = make([]ast.OrderItem, 0, max(n, 4))
	}
	start := len(a.orderItems)
	end := start + n
	a.orderItems = a.orderItems[:end]
	return a.orderItems[start:end:end]
}

func (a *arena) allocTableRefs(n int) []ast.TableRef {
	if n == 0 {
		return nil
	}
	if cap(a.tableRefs)-len(a.tableRefs) < n {
		a.tableRefs = make([]ast.TableRef, 0, max(n, 4))
	}
	start := len(a.tableRefs)
	end := start + n
	a.tableRefs = a.tableRefs[:end]
	return a.tableRefs[start:end:end]
}

type parser struct {
	src          string
	toks         []lexer.CompactToken
	unescaped    []string
	selScratch   []ast.SelectItem
	exprScratch  []ast.Expr
	orderScratch []ast.OrderItem
	i            int
	depth        int
	arena        arena
}

var parserPool = sync.Pool{New: func() any { return new(parser) }}

func (p *parser) release() {
	// p.toks is pointer-free ([]lexer.CompactToken), so resetting length to 0
	// requires zero memory clearing and zero GC write barriers.
	if cap(p.toks) > maxPooledTokens {
		p.toks = nil
	} else {
		p.toks = p.toks[:0]
	}

	if len(p.unescaped) > 0 {
		clear(p.unescaped)
		if cap(p.unescaped) > maxPooledScratch {
			p.unescaped = nil
		} else {
			p.unescaped = p.unescaped[:0]
		}
	}

	if len(p.selScratch) > 0 {
		clear(p.selScratch)
	}
	if cap(p.selScratch) > maxPooledScratch {
		p.selScratch = nil
	} else {
		p.selScratch = p.selScratch[:0]
	}

	if len(p.exprScratch) > 0 {
		clear(p.exprScratch)
	}
	if cap(p.exprScratch) > maxPooledScratch {
		p.exprScratch = nil
	} else {
		p.exprScratch = p.exprScratch[:0]
	}

	if len(p.orderScratch) > 0 {
		clear(p.orderScratch)
	}
	if cap(p.orderScratch) > maxPooledScratch {
		p.orderScratch = nil
	} else {
		p.orderScratch = p.orderScratch[:0]
	}

	p.src = ""
	p.i = 0
	p.depth = 0
	p.arena.reset()
	parserPool.Put(p)
}

// Parse parses a single SQL statement (QueryStmt, ExplainStmt, DescribeStmt,
// or ShowTablesStmt). Trailing semicolons are accepted; multiple statements
// are rejected with a SyntaxError.
func Parse(src string) (ast.Statement, error) {
	return runParse(src, true, (*parser).parseStatement)
}

// ParseExpr parses a single SQL expression covering the entire input.
func ParseExpr(src string) (ast.Expr, error) {
	return runParse(src, false, func(p *parser) ast.Expr {
		if p.at(lexer.EOF) {
			p.fail(p.peek(), "empty expression", "expression")
		}
		e := p.parseExpr(0)
		if !p.at(lexer.EOF) {
			p.fail(p.peek(), "", "end of expression")
		}
		return e
	})
}

func runParse[T any](src string, withQuerySlab bool, fn func(*parser) T) (out T, err error) {
	if len(src) > MaxQueryBytes {
		start := lexer.Pos{Line: 1, Col: 1}
		return out, &SyntaxError{
			Pos: start,
			End: start,
			Msg: "query exceeds maximum length of " + strconv.Itoa(MaxQueryBytes) + " bytes",
		}
	}
	p := parserPool.Get().(*parser)
	toks, unesc, lexErrs := lexer.AppendCompactTokensLimit(p.toks[:0], p.unescaped[:0], src, MaxTokens)
	p.src = src
	p.toks = toks
	p.unescaped = unesc
	if len(lexErrs) > 0 {
		e := lexErrs[0]
		p.release()
		return out, &SyntaxError{Pos: e.Pos, End: e.End, Msg: e.Msg}
	}
	if withQuerySlab {
		if len(toks) <= 128 {
			p.arena.initQuerySlab(len(toks))
		} else {
			p.arena.initWideQuery(len(toks))
		}
	} else {
		p.arena.tokHint = len(toks)
	}
	defer func() {
		r := recover()
		p.release()
		if r != nil {
			b, ok := r.(bailout)
			if !ok {
				panic(r)
			}
			err = b.err
		}
	}()
	out = fn(p)
	return out, nil
}

func (p *parser) enter() {
	p.depth++
	if p.depth > MaxDepth {
		p.failDepth()
	}
}

func (p *parser) failDepth() {
	p.fail(p.peek(), "query exceeds maximum nesting depth of "+strconv.Itoa(MaxDepth))
}

func (p *parser) leave() { p.depth-- }

func (p *parser) peek() *lexer.CompactToken { return &p.toks[p.i] }

func (p *parser) peekAt(n int) *lexer.CompactToken {
	idx := p.i + n
	if idx < len(p.toks) {
		return &p.toks[idx]
	}
	return &p.toks[len(p.toks)-1]
}

func (p *parser) next() *lexer.CompactToken {
	t := &p.toks[p.i]
	if t.Kind != lexer.EOF {
		p.i++
	}
	return t
}

func (p *parser) tokVal(t *lexer.CompactToken) string {
	return t.Value(p.src, p.unescaped)
}

func (p *parser) tokRaw(t *lexer.CompactToken) string {
	return t.Raw(p.src)
}

func (p *parser) prevEnd() lexer.Pos {
	if p.i == 0 {
		return p.toks[0].StartPos()
	}
	return p.toks[p.i-1].EndPos()
}

func (p *parser) at(k lexer.Kind) bool { return p.toks[p.i].Kind == k }

func (p *parser) atKW(kw lexer.Keyword) bool { return p.toks[p.i].KW == kw }

func (p *parser) accept(k lexer.Kind) bool {
	if p.toks[p.i].Kind == k {
		if k != lexer.EOF {
			p.i++
		}
		return true
	}
	return false
}

func (p *parser) acceptKW(kw lexer.Keyword) bool {
	if p.toks[p.i].KW == kw {
		p.i++
		return true
	}
	return false
}

func (p *parser) expect(k lexer.Kind) *lexer.CompactToken {
	t := &p.toks[p.i]
	if t.Kind != k {
		p.failExpectedKind(k)
	}
	if k != lexer.EOF {
		p.i++
	}
	return t
}

//go:noinline
func (p *parser) failExpectedKind(k lexer.Kind) {
	p.fail(p.peek(), "", k.String())
}

func (p *parser) expectKW(kw lexer.Keyword) *lexer.CompactToken {
	t := &p.toks[p.i]
	if t.KW != kw {
		p.failExpectedKW(kw)
	}
	p.i++
	return t
}

//go:noinline
func (p *parser) failExpectedKW(kw lexer.Keyword) {
	t := p.peek()
	name := kw.String()
	hint := ""
	if t.Kind == lexer.Ident && !t.Quoted {
		hint = formatHint(p.tokRaw(t), []string{name})
	}
	p.failHint(t, "", hint, name)
}

func (p *parser) fail(t *lexer.CompactToken, msg string, expected ...string) {
	p.failHint(t, msg, "", expected...)
}

func (p *parser) failHint(t *lexer.CompactToken, msg, hint string, expected ...string) {
	found := p.describeToken(t)
	if msg == "" {
		msg = "unexpected " + found
	}
	panic(bailout{&SyntaxError{
		Pos:      t.StartPos(),
		End:      t.EndPos(),
		Msg:      msg,
		Hint:     hint,
		Expected: expected,
		Found:    found,
	}})
}

func (p *parser) describeToken(t *lexer.CompactToken) string {
	switch t.Kind {
	case lexer.EOF:
		return "end of query"
	case lexer.String:
		return "string " + strconv.Quote(p.tokVal(t))
	default:
		return strconv.Quote(p.tokRaw(t))
	}
}

func boolPtr(v bool) *bool {
	return &v
}

// upperASCII returns an uppercase copy of s, allocating only when lowercase
// ASCII letters are present.
func upperASCII(s string) string {
	for i := 0; i < len(s); i++ {
		if s[i] >= 'a' && s[i] <= 'z' {
			b := make([]byte, len(s))
			for j := 0; j < len(s); j++ {
				c := s[j]
				if c >= 'a' && c <= 'z' {
					c -= 'a' - 'A'
				}
				b[j] = c
			}
			return string(b)
		}
	}
	return s
}

func (p *parser) parseStatement() ast.Statement {
	if p.at(lexer.EOF) {
		p.fail(p.peek(), "empty query", "SELECT", "WITH", "EXPLAIN", "DESCRIBE", "SHOW")
	}
	stmt := p.parseTopStatement()
	hadSemi := false
	for p.accept(lexer.Semicolon) {
		hadSemi = true
	}
	if !p.at(lexer.EOF) {
		t := p.peek()
		if hadSemi {
			p.fail(t, "multiple statements are not supported", "end of query")
		}
		hint := ""
		if t.Kind == lexer.Ident && !t.Quoted {
			hint = formatHint(p.tokRaw(t), clauseKeywords)
		}
		p.failHint(t, "", hint, "end of query")
	}
	return stmt
}

func (p *parser) parseTopStatement() ast.Statement {
	t := p.peek()
	if t.Kind == lexer.LParen {
		return p.parseQuery()
	}
	switch t.KW {
	case lexer.KWSelect, lexer.KWWith:
		return p.parseQuery()
	case lexer.KWExplain:
		return p.parseExplain()
	case lexer.KWDescribe, lexer.KWDesc:
		return p.parseDescribe()
	case lexer.KWShow:
		return p.parseShow()
	default:
		if t.Kind == lexer.Ident && !t.Quoted {
			raw := p.tokRaw(t)
			switch {
			case strings.EqualFold(raw, "SYSTEM"):
				return p.parseSystem()
			case strings.EqualFold(raw, "CREATE"):
				return p.parseCreateLakeIndexer()
			case strings.EqualFold(raw, "ALTER"):
				return p.parseAlterLakeIndexer()
			case strings.EqualFold(raw, "DROP"):
				return p.parseDropLakeIndexer()
			}
		}
		hint := ""
		if t.Kind == lexer.Ident && !t.Quoted {
			hint = formatHint(p.tokRaw(t), statementKeywords)
		}
		p.failHint(t, "", hint, "SELECT", "WITH", "EXPLAIN", "DESCRIBE", "SHOW", "SYSTEM", "CREATE", "ALTER", "DROP")
		return nil
	}
}
