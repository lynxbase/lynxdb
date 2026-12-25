// Package parser builds PPL syntax trees from query text.
//
// The parser is a hand-written recursive-descent parser over the OpenSearch
// PPL grammar. Keywords are matched case-insensitively on identifier tokens,
// so keywords stay usable as field names wherever the grammar allows. The
// first syntax error stops parsing and is reported with its position and the
// tokens that would have been accepted.
package parser

import (
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/lynxbase/lynxdb/pkg/ppl/ast"
	"github.com/lynxbase/lynxdb/pkg/ppl/lexer"
)

// SyntaxError describes the first syntax error in a query.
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

type parser struct {
	src   string
	toks  []lexer.Token
	i     int
	depth int
	// defaultSource is the index a query naming none reads.
	defaultSource string
}

// MaxQueryBytes bounds the length of a query, and with it the time and
// memory compiling one can take.
const MaxQueryBytes = 256 << 10

// MaxDepth bounds the nesting of expressions, search terms and subsearches,
// so that parsing and every recursive pass over the result stay within a
// small stack.
const MaxDepth = 256

// MaxCommands bounds the commands of one pipeline; each command adds an
// operator whose schema is derived from a copy of its input's.
const MaxCommands = 1000

// addCommand parses the next command of pl.
func (p *parser) addCommand(pl *ast.Pipeline) {
	if len(pl.Commands) >= MaxCommands {
		p.fail(p.peek(), "a pipeline has more than "+strconv.Itoa(MaxCommands)+" commands")
	}
	pl.Commands = append(pl.Commands, p.command())
}

func (p *parser) enter() {
	p.depth++
	if p.depth > MaxDepth {
		p.fail(p.peek(), "the query nests deeper than "+strconv.Itoa(MaxDepth)+" levels")
	}
}

// parsers recycles parser state, chiefly the token buffer.
var parsers = sync.Pool{New: func() any { return new(parser) }}

// maxPooledTokens bounds the token buffer a pooled parser keeps.
const maxPooledTokens = 1 << 12

func (p *parser) release() {
	clear(p.toks)
	if cap(p.toks) > maxPooledTokens {
		p.toks = nil
	}
	p.toks, p.src, p.i, p.depth, p.defaultSource = p.toks[:0], "", 0, 0, ""
	parsers.Put(p)
}

// Options changes the queries ParseWith accepts.
type Options struct {
	// DefaultSource is the index a query reads when it names none. A query
	// may then start with a command, with a pipe and a command, or with
	// search terms; it reads DefaultSource first.
	DefaultSource string
}

// Parse parses one PPL statement.
func Parse(src string) (*ast.Query, error) { return ParseWith(src, Options{}) }

// ParseWith parses one PPL statement with opts.
func ParseWith(src string, opts Options) (*ast.Query, error) {
	return parse(src, opts, (*parser).query)
}

// ParseCondition parses one expression, requiring the entire input.
func ParseCondition(src string) (ast.Expr, error) {
	return parse(src, Options{}, func(p *parser) ast.Expr {
		e := p.expr()
		p.expect(lexer.EOF)
		return e
	})
}

func parse[T any](src string, opts Options, read func(*parser) T) (q T, err error) {
	if len(src) > MaxQueryBytes {
		start := lexer.Pos{Line: 1, Col: 1}
		return q, &SyntaxError{Pos: start, End: start, Msg: "the query is longer than " + strconv.Itoa(MaxQueryBytes) + " bytes"}
	}
	p := parsers.Get().(*parser)
	toks, lexErrs := lexer.AppendTokens(p.toks[:0], src)
	p.toks, p.src, p.defaultSource = toks, src, opts.DefaultSource
	if len(lexErrs) > 0 {
		e := lexErrs[0]
		p.release()
		return q, &SyntaxError{Pos: e.Pos, End: e.Pos, Msg: e.Msg}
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
	q = read(p)
	return q, nil
}

func (p *parser) peek() *lexer.Token { return &p.toks[p.i] }

func (p *parser) peekAt(n int) *lexer.Token {
	if p.i+n < len(p.toks) {
		return &p.toks[p.i+n]
	}
	return &p.toks[len(p.toks)-1]
}

func (p *parser) next() *lexer.Token {
	t := &p.toks[p.i]
	if t.Kind != lexer.EOF {
		p.i++
	}
	return t
}

func (p *parser) prevEnd() lexer.Pos {
	if p.i == 0 {
		return p.toks[0].Pos
	}
	return p.toks[p.i-1].End
}

func (p *parser) span(start lexer.Pos) ast.Span { return ast.Span{Start: start, End: p.prevEnd()} }

func (p *parser) fail(t *lexer.Token, msg string, expected ...string) {
	found := describe(t)
	if msg == "" {
		msg = "unexpected " + found
	}
	panic(bailout{&SyntaxError{Pos: t.Pos, End: t.End, Msg: msg, Expected: expected, Found: found}})
}

func (p *parser) failWithHint(t *lexer.Token, msg, hint string) {
	found := describe(t)
	if msg == "" {
		msg = "unexpected " + found
	}
	panic(bailout{&SyntaxError{Pos: t.Pos, End: t.End, Msg: msg, Hint: hint, Found: found}})
}

func (p *parser) failAt(pos lexer.Pos, msg string) {
	panic(bailout{&SyntaxError{Pos: pos, End: pos, Msg: msg}})
}

func describe(t *lexer.Token) string {
	switch t.Kind {
	case lexer.EOF:
		return "end of query"
	case lexer.String:
		return "string " + strconv.Quote(t.Value)
	default:
		return strconv.Quote(t.Text)
	}
}

func (p *parser) at(k lexer.Kind) bool { return p.peek().Kind == k }

func (p *parser) atKw(kw string) bool { return p.peek().Is(kw) }

func (p *parser) accept(k lexer.Kind) bool {
	if p.at(k) {
		p.next()
		return true
	}
	return false
}

func (p *parser) acceptKw(kw string) bool {
	if p.atKw(kw) {
		p.next()
		return true
	}
	return false
}

func (p *parser) expect(k lexer.Kind) *lexer.Token {
	if !p.at(k) {
		p.fail(p.peek(), "", k.String())
	}
	return p.next()
}

func (p *parser) expectKw(kw string) *lexer.Token {
	if !p.atKw(kw) {
		p.fail(p.peek(), "", strings.ToUpper(kw))
	}
	return p.next()
}

// atArg reports whether the next tokens are "<name> =" with name matched
// case-insensitively against names.
func (p *parser) atArg(names ...string) (string, bool) {
	t := p.peek()
	if t.Kind != lexer.Ident || p.peekAt(1).Kind != lexer.Eq {
		return "", false
	}
	for _, n := range names {
		if strings.EqualFold(t.Text, n) {
			return n, true
		}
	}
	return "", false
}

func (p *parser) query() *ast.Query {
	start := p.peek().Pos
	q := &ast.Query{}
	if p.atKw("explain") && p.peekAt(1).Kind != lexer.Eq {
		p.next()
		q.Explain = true
		for _, m := range []string{"simple", "standard", "cost", "extended"} {
			if p.acceptKw(m) {
				q.ExplainMode = m
				break
			}
		}
	}
	q.Pipeline = p.pipeline(true)
	p.accept(lexer.Semicolon)
	if !p.at(lexer.EOF) {
		p.fail(p.peek(), "", "'|'", "end of query")
	}
	q.Span = p.span(start)
	return q
}

// pipelineNode holds a pipeline and room for its first commands in one
// allocation.
type pipelineNode struct {
	pl   ast.Pipeline
	cmds [4]ast.Command
}

func newPipeline() *ast.Pipeline {
	n := &pipelineNode{}
	n.pl.Commands = n.cmds[:0]
	return &n.pl
}

// pipeline parses "[|] source-command (| command)*". When top is false the
// pipeline ends at a closing bracket.
func (p *parser) pipeline(top bool) *ast.Pipeline {
	p.enter()
	defer func() { p.depth-- }()
	start := p.peek().Pos
	pl := newPipeline()
	def := ""
	if top {
		def = p.defaultSource
	}
	lead := p.accept(lexer.Pipe)
	switch {
	case p.atSourceCommand():
		pl.Commands = append(pl.Commands, p.sourceCommand(def))
	case lead || def != "" && p.atCommandName() && !p.isSearchFieldStart():
		// A pipe that opens a pipeline is followed by a command, never by
		// search terms.
		if def == "" {
			if p.atCommandName() {
				p.failAt(start, missingSource)
			}
			p.command() // fails: no command has this name
		}
		pl.Commands = append(pl.Commands, defaultSearch(start, def))
		p.addCommand(pl)
	default:
		if def != "" {
			if bad, isSplunk, suggestions := p.leadingBadCommand(); bad {
				if isSplunk {
					p.command()
				}
				p.failWithHint(p.peek(), "unknown command "+strconv.Quote(p.peek().Text), strings.Join(suggestions, ", "))
			}
		}
		pl.Commands = append(pl.Commands, p.sourceCommand(def))
	}
	for p.accept(lexer.Pipe) {
		if p.at(lexer.EOF) || p.at(lexer.RBracket) || p.at(lexer.Pipe) || p.at(lexer.Semicolon) {
			continue
		}
		p.addCommand(pl)
	}
	if !top && !p.at(lexer.RBracket) {
		p.fail(p.peek(), "", "'|'", "']'")
	}
	pl.Span = p.span(start)
	return pl
}

// subPipeline parses the body of appendpipe and appendcol: commands with no
// source command.
func (p *parser) subPipeline() *ast.Pipeline {
	p.enter()
	defer func() { p.depth-- }()
	start := p.peek().Pos
	pl := newPipeline()
	p.accept(lexer.Pipe)
	p.addCommand(pl)
	for p.accept(lexer.Pipe) {
		if p.at(lexer.RBracket) {
			break
		}
		p.addCommand(pl)
	}
	if !p.at(lexer.RBracket) {
		p.fail(p.peek(), "", "'|'", "']'")
	}
	pl.Span = p.span(start)
	return pl
}

func (p *parser) bracketed(f func() *ast.Pipeline) *ast.Pipeline {
	p.expect(lexer.LBracket)
	pl := f()
	p.expect(lexer.RBracket)
	return pl
}

func (p *parser) subSearch() *ast.Pipeline {
	return p.bracketed(func() *ast.Pipeline { return p.pipeline(false) })
}

// sourceCommand parses the command that opens a pipeline; a search that
// names no source reads def, or fails when def is empty.
func (p *parser) sourceCommand(def string) ast.Command {
	t := p.peek()
	switch {
	case t.Is("describe"):
		return p.describe()
	case t.Is("makeresults"):
		return p.makeResults()
	case t.Is("multisearch"):
		return p.multiSearch()
	case t.Is("union") && !p.isArgStart(1):
		return p.union()
	case t.Is("show") && p.peekAt(1).Is("datasources"):
		start := p.next().Pos
		p.next()
		return &ast.UnsupportedCommand{Base: ast.Base{Span: p.span(start)}, Command: "show datasources"}
	case t.Is("rest") && p.peekAt(1).Kind == lexer.String:
		start := p.next().Pos
		p.skipToPipe()
		return &ast.UnsupportedCommand{Base: ast.Base{Span: p.span(start)}, Command: "rest"}
	case t.Is("graphlookup"):
		start := p.next().Pos
		p.skipToPipe()
		return &ast.UnsupportedCommand{Base: ast.Base{Span: p.span(start)}, Command: "graphlookup"}
	}
	return p.search(def)
}

// atSourceCommand reports whether the next tokens start a command that may
// open a pipeline.
func (p *parser) atSourceCommand() bool {
	t := p.peek()
	switch {
	case t.Is("search"), t.Is("describe"), t.Is("makeresults"), t.Is("multisearch"), t.Is("graphlookup"):
		return true
	case t.Is("union"):
		return !p.isArgStart(1)
	case t.Is("show"):
		return p.peekAt(1).Is("datasources")
	case t.Is("rest"):
		return p.peekAt(1).Kind == lexer.String
	case t.Is("source"), t.Is("index"):
		return p.isArgStart(1)
	}
	return false
}

// atCommandName reports whether the next token names a command that
// follows a pipe.
func (p *parser) atCommandName() bool {
	t := p.peek()
	if t.Kind != lexer.Ident {
		return false
	}
	name := strings.ToLower(t.Text)
	return commandNames[name] || unsupportedCommands[name]
}

func (p *parser) isArgStart(n int) bool { return p.peekAt(n).Kind == lexer.Eq }

// skipToPipe consumes tokens up to the next top-level pipe, honoring
// brackets; it is used for commands whose arguments are never compiled.
func (p *parser) skipToPipe() {
	depth := 0
	for {
		t := p.peek()
		switch t.Kind {
		case lexer.EOF:
			return
		case lexer.LParen, lexer.LBracket:
			depth++
		case lexer.RParen:
			depth--
		case lexer.RBracket:
			if depth == 0 {
				return
			}
			depth--
		case lexer.Pipe:
			if depth == 0 {
				return
			}
		}
		p.next()
	}
}

var unsupportedCommands = map[string]bool{
	"kmeans": true, "ad": true, "ml": true, "graphlookup": true, "foreach": true, "timewrap": true,
}

// commandNames lists the names command parses.
var commandNames = map[string]bool{
	"where": true, "fields": true, "table": true, "rename": true, "replace": true, "eval": true,
	"fieldformat": true, "stats": true, "eventstats": true, "streamstats": true, "dedup": true,
	"sort": true, "reverse": true, "head": true, "bin": true, "top": true, "rare": true,
	"parse": true, "grok": true, "rex": true, "regex": true, "spath": true, "patterns": true,
	"lookup": true, "fillnull": true, "convert": true, "trendline": true, "expand": true,
	"mvexpand": true, "flatten": true, "nomv": true, "mvcombine": true, "append": true,
	"appendcol": true, "appendpipe": true, "join": true, "inner": true, "left": true,
	"right": true, "full": true, "cross": true, "outer": true, "semi": true, "anti": true,
	"addtotals": true, "addcoltotals": true, "chart": true, "timechart": true,
	"transpose": true, "xyseries": true, "union": true, "into": true,
}

// missingSource is the error of a query that names no source.
const missingSource = "missing source: a query starts with source=<index> or search source=<index>"

func (p *parser) command() ast.Command {
	t := p.peek()
	if t.Kind != lexer.Ident {
		p.fail(t, "expected a command name", "command")
	}
	name := strings.ToLower(t.Text)
	if unsupportedCommands[name] {
		start := p.next().Pos
		p.skipToPipe()
		return &ast.UnsupportedCommand{Base: ast.Base{Span: p.span(start)}, Command: name}
	}
	switch name {
	case "where":
		return p.where()
	case "fields", "table":
		return p.fields(name)
	case "rename":
		return p.rename()
	case "replace":
		return p.replace()
	case "eval", "fieldformat":
		return p.eval(name)
	case "stats", "eventstats", "streamstats":
		return p.stats(name)
	case "dedup":
		return p.dedup()
	case "sort":
		return p.sort()
	case "reverse":
		start := p.next().Pos
		return &ast.ReverseCommand{Base: ast.Base{Span: p.span(start)}}
	case "head":
		return p.head()
	case "bin":
		return p.bin()
	case "top", "rare":
		return p.top(name)
	case "parse", "grok":
		return p.parseCmd(name)
	case "rex":
		return p.rex()
	case "regex":
		return p.regex()
	case "spath":
		return p.spath()
	case "patterns":
		return p.patterns()
	case "lookup":
		return p.lookup()
	case "fillnull":
		return p.fillnull()
	case "convert":
		return p.convert()
	case "trendline":
		return p.trendline()
	case "expand", "mvexpand", "flatten", "nomv", "mvcombine":
		return p.fieldCommand(name)
	case "append", "appendcol", "appendpipe":
		return p.subPipelineCommand(name)
	case "join", "inner", "left", "right", "full", "cross", "outer", "semi", "anti":
		return p.join()
	case "addtotals", "addcoltotals":
		return p.totals(name)
	case "chart", "timechart":
		return p.chart(name)
	case "transpose":
		return p.transpose()
	case "xyseries":
		return p.xyseries()
	case "union":
		return p.union()
	case "into":
		return p.into()
	case "search":
		p.fail(t, "search can only be the first command of a pipeline; use where to filter")
	case "describe", "makeresults", "multisearch":
		p.fail(t, name+" can only be the first command of a pipeline")
	}
	p.fail(t, "unknown command "+strconv.Quote(t.Text))
	return nil
}
