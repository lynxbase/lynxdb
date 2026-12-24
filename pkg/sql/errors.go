package sql

import (
	"errors"
	"fmt"

	"github.com/lynxbase/lynxdb/pkg/sql/ast"
	"github.com/lynxbase/lynxdb/pkg/sql/lexer"
	"github.com/lynxbase/lynxdb/pkg/sql/parser"
)

// ErrorKind classifies SQL compilation errors for API and CLI responses.
type ErrorKind string

const (
	// ErrSyntax is a query that does not match the SQL grammar.
	ErrSyntax ErrorKind = "syntax"
	// ErrSemantic is a well-formed query that refers to unknown or ambiguous
	// columns, or uses a clause inconsistently.
	ErrSemantic ErrorKind = "semantic"
	// ErrType is an expression whose operand or argument types are incompatible.
	ErrType ErrorKind = "type"
	// ErrUnsupportedFunction is a SQL function LynxDB does not implement.
	ErrUnsupportedFunction ErrorKind = "unsupported_function"
	// ErrUnsupportedFeature is a SQL language feature LynxDB does not execute.
	ErrUnsupportedFeature ErrorKind = "unsupported_feature"
)

// Error is a SQL compilation error with its source span and optional hint.
// It implements query.CompileError.
type Error struct {
	Kind     ErrorKind
	Pos      lexer.Pos
	End      lexer.Pos
	Msg      string
	Hint     string
	Expected []string
}

func (e *Error) Error() string {
	s := fmt.Sprintf("%s error at line %d, column %d: %s", e.Kind, e.Pos.Line, e.Pos.Col, e.Msg)
	if e.Hint != "" {
		s += " (" + e.Hint + ")"
	}
	return s
}

// ErrorKind returns the machine-readable error kind string.
func (e *Error) ErrorKind() string { return string(e.Kind) }

// Span returns the half-open byte range [start, end) in the query text.
func (e *Error) Span() (start, end int) { return e.Pos.Offset, e.End.Offset }

// Suggestion returns the optional hint for fixing the query.
func (e *Error) Suggestion() string { return e.Hint }

// AsError returns the *Error inside err, converting parser syntax errors.
func AsError(err error) (*Error, bool) {
	var se *Error
	if errors.As(err, &se) {
		return se, true
	}
	var pe *parser.SyntaxError
	if errors.As(err, &pe) {
		return &Error{
			Kind:     ErrSyntax,
			Pos:      pe.Pos,
			End:      pe.End,
			Msg:      pe.Msg,
			Hint:     pe.Hint,
			Expected: pe.Expected,
		}, true
	}
	return nil, false
}

type spannable interface {
	Span() (lexer.Pos, lexer.Pos)
}

func errAt(kind ErrorKind, n spannable, format string, args ...any) *Error {
	e := &Error{Kind: kind, Msg: fmt.Sprintf(format, args...)}
	if n != nil {
		e.Pos, e.End = n.Span()
	}
	return e
}

func errPos(kind ErrorKind, start, end lexer.Pos, format string, args ...any) *Error {
	return &Error{Kind: kind, Pos: start, End: end, Msg: fmt.Sprintf(format, args...)}
}

func semanticErr(n spannable, format string, args ...any) *Error {
	return errAt(ErrSemantic, n, format, args...)
}

func typeErr(n spannable, format string, args ...any) *Error {
	return errAt(ErrType, n, format, args...)
}

func unsupportedFeature(n spannable, format string, args ...any) *Error {
	return errAt(ErrUnsupportedFeature, n, format, args...)
}

func unsupportedFunction(n spannable, format string, args ...any) *Error {
	return errAt(ErrUnsupportedFunction, n, format, args...)
}

func exprSpan(e ast.Expr) (lexer.Pos, lexer.Pos) {
	if e == nil {
		return lexer.Pos{}, lexer.Pos{}
	}
	return e.Span()
}
