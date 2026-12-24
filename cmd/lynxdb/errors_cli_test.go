package main

import (
	"fmt"
	"net"
	"strings"
	"syscall"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/client"
	"github.com/lynxbase/lynxdb/pkg/ppl"
	"github.com/lynxbase/lynxdb/pkg/ppl/lexer"
)

func TestRenderError_LocalCompileErrorWithSuggestion(t *testing.T) {
	pe := &ppl.Error{
		Kind: ppl.ErrSyntax,
		Pos:  lexer.Pos{Line: 1, Col: 1},
		Msg:  `unknown command "wher"`,
		Hint: "where",
	}
	err := compileError("wher level=ERROR", pe)
	if !isQueryParseError(err) {
		t.Fatal("expected local compile error to be classified as query parse error")
	}

	_, stderr, capErr := captureOutput(t, func() error {
		renderError(err)
		return nil
	})
	if capErr != nil {
		t.Fatalf("capture output: %v", capErr)
	}
	for _, want := range []string{
		`SYNTAX_ERROR: syntax error at line 1, column 1: unknown command "wher"`,
		"wher level=ERROR",
		"^",
		"Did you mean: where",
	} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr missing %q:\n%s", want, stderr)
		}
	}
}

func TestRenderError_NoFilesMatching(t *testing.T) {
	_, stderr, err := captureOutput(t, func() error {
		renderError(noFilesMatchingError{pattern: "app.log"})

		return nil
	})
	if err != nil {
		t.Fatalf("capture output: %v", err)
	}
	for _, want := range []string{"No files matched", "Pattern: app.log", "lynxdb query --file './*.log'", "cat app.log"} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("stderr missing %q:\n%s", want, stderr)
		}
	}
	if strings.Contains(stderr, "ERROR:") {
		t.Fatalf("file miss should not render as hard error:\n%s", stderr)
	}
}

func TestIsConnectionError_NetOpError(t *testing.T) {
	err := &net.OpError{
		Op:  "dial",
		Net: "tcp",
		Err: fmt.Errorf("connect: connection refused"),
	}

	if !isConnectionError(err) {
		t.Error("expected net.OpError to be classified as connection error")
	}
}

func TestIsConnectionError_ECONNREFUSED(t *testing.T) {
	err := fmt.Errorf("dial tcp 127.0.0.1:3100: connect: %w", syscall.ECONNREFUSED)

	if !isConnectionError(err) {
		t.Error("expected ECONNREFUSED to be classified as connection error")
	}
}

func TestIsConnectionError_StringMatch(t *testing.T) {
	tests := []struct {
		msg  string
		want bool
	}{
		{"connection refused", true},
		{"no such host", true},
		{"dial tcp 127.0.0.1:3100", true},
		{"timeout exceeded", false},
		{"invalid query syntax", false},
	}

	for _, tt := range tests {
		t.Run(tt.msg, func(t *testing.T) {
			got := isConnectionError(fmt.Errorf("%s", tt.msg))
			if got != tt.want {
				t.Errorf("isConnectionError(%q) = %v, want %v", tt.msg, got, tt.want)
			}
		})
	}
}

func TestIsConnectionError_Nil(t *testing.T) {
	if isConnectionError(nil) {
		t.Error("expected nil error to return false")
	}
}

func TestIsQueryParseError_APIError(t *testing.T) {
	codes := []client.ErrorCode{
		client.ErrCodeSyntaxError,
		client.ErrCodeSemanticError,
		client.ErrCodeTypeError,
		client.ErrCodeUnsupportedCommand,
		client.ErrCodeUnsupportedFunction,
		client.ErrCodeUnsupportedFeature,
		client.ErrCodePlanningError,
	}
	for _, code := range codes {
		t.Run(string(code), func(t *testing.T) {
			err := &client.APIError{
				HTTPStatus: 422,
				Code:       code,
				Message:    "query rejected",
			}
			if !isQueryParseError(err) {
				t.Errorf("expected %s APIError to be classified as query parse error", code)
			}
		})
	}
}

func TestIsQueryParseError_WrappedInQueryError(t *testing.T) {
	inner := &client.APIError{
		HTTPStatus: 400,
		Code:       client.ErrCodeSyntaxError,
		Message:    "parse error",
	}
	qe := &queryError{inner: inner, query: "bad query"}

	if !isQueryParseError(qe) {
		t.Error("expected queryError wrapping SYNTAX_ERROR to be parse error")
	}
}

func TestTimeRangeTooWideErrorClassification(t *testing.T) {
	inner := &client.APIError{
		HTTPStatus: 400,
		Code:       client.ErrCodeTimeRangeTooWide,
		Message:    "the query covers 30d, more than the 7d allowed by query.max_time_range; narrow it with from and to, or earliest=",
	}
	qe := &queryError{inner: inner, query: "source=logs earliest=-30d"}
	if !client.IsTimeRangeTooWide(qe) {
		t.Error("expected IsTimeRangeTooWide to match wrapped APIError")
	}
	if !isQueryParseError(qe) {
		t.Error("expected 400 TIME_RANGE_TOO_WIDE to exit with query error status")
	}
}

func TestIsQueryParseError_StringMatch(t *testing.T) {
	tests := []struct {
		msg  string
		want bool
	}{
		{"parse error at position 5", true},
		{"unknown command 'xyz'", true},
		{"syntax error near token", true},
		{"connection refused", false},
		{"internal server error", false},
	}

	for _, tt := range tests {
		t.Run(tt.msg, func(t *testing.T) {
			got := isQueryParseError(fmt.Errorf("%s", tt.msg))
			if got != tt.want {
				t.Errorf("isQueryParseError(%q) = %v, want %v", tt.msg, got, tt.want)
			}
		})
	}
}

func TestIsQueryParseError_Nil(t *testing.T) {
	if isQueryParseError(nil) {
		t.Error("expected nil error to return false")
	}
}

func TestIsTimeoutError_StringMatch(t *testing.T) {
	tests := []struct {
		msg  string
		want bool
	}{
		{"context deadline exceeded", true},
		{"timeout exceeded", true},
		{"query timed out", true},
		{"Client.Timeout exceeded while awaiting headers", true},
		{"connection refused", false},
		{"parse error", false},
	}

	for _, tt := range tests {
		t.Run(tt.msg, func(t *testing.T) {
			got := isTimeoutError(fmt.Errorf("%s", tt.msg))
			if got != tt.want {
				t.Errorf("isTimeoutError(%q) = %v, want %v", tt.msg, got, tt.want)
			}
		})
	}
}

func TestIsTimeoutError_Nil(t *testing.T) {
	if isTimeoutError(nil) {
		t.Error("expected nil error to return false")
	}
}

func TestIsAuthError_APIError(t *testing.T) {
	tests := []struct {
		name string
		code client.ErrorCode
		want bool
	}{
		{"AUTH_REQUIRED", client.ErrCodeAuthRequired, true},
		{"INVALID_TOKEN", client.ErrCodeInvalidToken, true},
		{"FORBIDDEN", client.ErrCodeForbidden, true},
		{"NOT_FOUND", client.ErrCodeNotFound, false},
		{"SYNTAX_ERROR", client.ErrCodeSyntaxError, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := &client.APIError{
				HTTPStatus: 401,
				Code:       tt.code,
				Message:    "test",
			}
			got := isAuthError(err)
			if got != tt.want {
				t.Errorf("isAuthError(code=%s) = %v, want %v", tt.code, got, tt.want)
			}
		})
	}
}

func TestIsAuthError_Nil(t *testing.T) {
	if isAuthError(nil) {
		t.Error("expected nil error to return false")
	}
}
