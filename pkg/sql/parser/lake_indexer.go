package parser

import (
	"strings"

	"github.com/lynxbase/lynxdb/pkg/sql/ast"
	"github.com/lynxbase/lynxdb/pkg/sql/lexer"
)

func (p *parser) atWord(word string) bool {
	t := p.peek()

	return t.Kind == lexer.Ident && !t.Quoted && strings.EqualFold(p.tokRaw(t), word)
}

func (p *parser) acceptWord(word string) bool {
	if p.atWord(word) {
		p.next()

		return true
	}

	return false
}

func (p *parser) expectWord(word string) *lexer.CompactToken {
	t := p.peek()
	if !p.atWord(word) {
		p.fail(t, "", word)
	}

	return p.next()
}

// parseLakeIndexerName parses a single quoted or unquoted indexer name,
// supporting contiguous hyphenated identifiers such as otel-sqs-local.
func (p *parser) parseLakeIndexerName() string {
	t := p.peek()
	if t.Kind != lexer.Ident {
		p.fail(t, "expected lake indexer name", "identifier")
	}
	if t.Quoted {
		return p.tokVal(p.next())
	}
	first := p.next()
	startOff := first.StartOff
	endOff := first.EndOff
	merged := false
	for {
		nt := p.peek()
		if nt.StartOff != endOff || nt.Quoted {
			break
		}
		switch nt.Kind {
		case lexer.Minus, lexer.Ident, lexer.Int:
			merged = true
			endOff = nt.EndOff
			p.i++
			continue
		}
		break
	}
	if merged {
		return p.src[startOff:endOff]
	}

	return p.tokVal(first)
}

func (p *parser) parseSettingKey() (string, lexer.Pos) {
	t := p.peek()
	if t.Kind != lexer.Ident {
		p.fail(t, "expected setting key", "identifier")
	}
	start := t.StartPos()
	name := p.tokVal(p.next())
	for p.accept(lexer.Dot) {
		seg := p.expect(lexer.Ident)
		name += "." + p.tokVal(seg)
	}

	return name, start
}

func (p *parser) parseParenNamedArgs() []ast.NamedArg {
	p.expect(lexer.LParen)
	var args []ast.NamedArg
	if !p.at(lexer.RParen) {
		for {
			key, start := p.parseSettingKey()
			if !p.accept(lexer.Eq) && !p.accept(lexer.FatArrow) {
				p.fail(p.peek(), "", "'='")
			}
			val := p.parseExpr(0)
			_, valEnd := val.Span()
			args = append(args, ast.NamedArg{
				Name:  key,
				Value: val,
				Start: start,
				End:   valEnd,
			})
			if !p.accept(lexer.Comma) {
				break
			}
			if p.at(lexer.RParen) {
				break
			}
		}
	}
	p.expect(lexer.RParen)

	return args
}

func (p *parser) parseCreateLakeIndexer() *ast.CreateLakeIndexerStmt {
	p.enter()
	defer p.leave()

	start := p.next().StartPos() // CREATE
	orReplace := false
	if p.acceptWord("OR") {
		p.expectWord("REPLACE")
		orReplace = true
	}
	p.expectWord("LAKE")
	p.expectWord("INDEXER")

	ifNotExists := false
	if p.acceptWord("IF") {
		p.expectWord("NOT")
		p.expectWord("EXISTS")
		ifNotExists = true
	}

	name := p.parseLakeIndexerName()

	// SOURCE (KAFKA | SQS) ( ... )
	p.expectWord("SOURCE")
	var queueType string
	switch {
	case p.acceptWord("KAFKA"):
		queueType = "kafka"
	case p.acceptWord("SQS"):
		queueType = "sqs"
	default:
		p.fail(p.peek(), "expected KAFKA or SQS after SOURCE", "KAFKA", "SQS")
	}
	queueArgs := p.parseParenNamedArgs()

	// READ FROM S3 ( ... )
	p.expectWord("READ")
	p.expectKW(lexer.KWFrom)
	p.expectWord("S3")
	sourceArgs := p.parseParenNamedArgs()

	// STORE SIDECARS (LOCAL | S3) [ ( ... ) ]
	p.expectWord("STORE")
	p.expectWord("SIDECARS")
	var storeType string
	switch {
	case p.acceptWord("LOCAL"):
		storeType = "local"
	case p.acceptWord("S3"):
		storeType = "s3"
	default:
		p.fail(p.peek(), "expected LOCAL or S3 after STORE SIDECARS", "LOCAL", "S3")
	}
	var storeArgs []ast.NamedArg
	if p.at(lexer.LParen) || storeType == "s3" {
		storeArgs = p.parseParenNamedArgs()
	}

	// Optional SETTINGS ( ... )
	var settingsArgs []ast.NamedArg
	if p.acceptWord("SETTINGS") {
		settingsArgs = p.parseParenNamedArgs()
	}

	return &ast.CreateLakeIndexerStmt{
		Name:             name,
		OrReplace:        orReplace,
		IfNotExists:      ifNotExists,
		QueueType:        queueType,
		QueueArgs:        queueArgs,
		SourceArgs:       sourceArgs,
		SidecarStoreType: storeType,
		SidecarStoreArgs: storeArgs,
		SettingsArgs:     settingsArgs,
		Start:            start,
		End:              p.prevEnd(),
	}
}

func (p *parser) parseAlterLakeIndexer() *ast.AlterLakeIndexerStmt {
	p.enter()
	defer p.leave()

	start := p.next().StartPos() // ALTER
	p.expectWord("LAKE")
	p.expectWord("INDEXER")
	name := p.parseLakeIndexerName()
	p.expectWord("SET")

	var setArgs []ast.NamedArg
	if p.at(lexer.LParen) {
		setArgs = p.parseParenNamedArgs()
		if len(setArgs) == 0 {
			p.fail(p.peek(), "ALTER LAKE INDEXER SET requires at least one assignment", "identifier")
		}
	} else {
		for {
			key, kStart := p.parseSettingKey()
			if !p.accept(lexer.Eq) && !p.accept(lexer.FatArrow) {
				p.fail(p.peek(), "", "'='")
			}
			val := p.parseExpr(0)
			_, valEnd := val.Span()
			setArgs = append(setArgs, ast.NamedArg{
				Name:  key,
				Value: val,
				Start: kStart,
				End:   valEnd,
			})
			if !p.accept(lexer.Comma) {
				break
			}
		}
	}

	return &ast.AlterLakeIndexerStmt{
		Name:    name,
		SetArgs: setArgs,
		Start:   start,
		End:     p.prevEnd(),
	}
}

func (p *parser) parseDropLakeIndexer() *ast.DropLakeIndexerStmt {
	p.enter()
	defer p.leave()

	start := p.next().StartPos() // DROP
	p.expectWord("LAKE")
	p.expectWord("INDEXER")
	ifExists := false
	if p.acceptWord("IF") {
		p.expectWord("EXISTS")
		ifExists = true
	}
	name := p.parseLakeIndexerName()

	return &ast.DropLakeIndexerStmt{
		Name:     name,
		IfExists: ifExists,
		Start:    start,
		End:      p.prevEnd(),
	}
}
