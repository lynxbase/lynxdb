package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/lynxbase/lynxdb/pkg/cli/internal/output"
	"github.com/lynxbase/lynxdb/pkg/client"
	"github.com/lynxbase/lynxdb/pkg/ppl"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/sql"
)

// Codes of errors that come from neither the server nor the query compiler.
const (
	codeError       = "ERROR"
	codeUsage       = "USAGE"
	codeConnection  = "CONNECTION"
	codeInterrupted = "INTERRUPTED"
)

// jsonError is an error as --format json and ndjson print it. It has the
// members of the API's error object.
type jsonError struct {
	Code       string                `json:"code"`
	Message    string                `json:"message"`
	Position   *client.ErrorPosition `json:"position,omitempty"`
	Expected   []string              `json:"expected,omitempty"`
	Suggestion string                `json:"suggestion,omitempty"`
}

// jsonErrors reports whether errors are printed as JSON. It reads --format
// itself: an error may come before checkOutputFormat has normalized it.
func jsonErrors() bool {
	f, err := output.ParseFormat(globalFormat)
	return err == nil && (f == output.FormatJSON || f == output.FormatNDJSON)
}

// writeJSONError writes err to w as one line, {"error": {...}}. exitCode is
// the exit code of err; it gives the code of an error that has none.
func writeJSONError(w io.Writer, err error, exitCode int) {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(map[string]jsonError{"error": newJSONError(err, exitCode)})
}

func newJSONError(err error, exitCode int) jsonError {
	var apiErr *client.APIError
	if errors.As(err, &apiErr) {
		return jsonError{
			Code:       apiErrorCode(apiErr),
			Message:    apiErr.Message,
			Position:   apiErr.Position,
			Expected:   apiErr.Expected,
			Suggestion: apiErr.Suggestion,
		}
	}
	var ce query.CompileError
	if errors.As(err, &ce) {
		je := jsonError{
			Code:       compileErrorCode(ce.ErrorKind()),
			Message:    ce.Error(),
			Suggestion: ce.Suggestion(),
		}
		if pe, ok := ppl.AsError(ce); ok {
			je.Position = &client.ErrorPosition{Line: pe.Pos.Line, Column: pe.Pos.Col}
			je.Expected = pe.Expected
		} else if se, ok := sql.AsError(ce); ok {
			je.Position = &client.ErrorPosition{Line: se.Pos.Line, Column: se.Pos.Col}
			je.Expected = se.Expected
		}
		return je
	}

	je := jsonError{Code: codeError, Message: err.Error()}
	switch exitCode {
	case exitUsage:
		je.Code = codeUsage
	case exitConnection:
		je.Code = codeConnection
	case exitQueryTimeout:
		je.Code = string(client.ErrCodeQueryTimeout)
	case exitInterrupted:
		je.Code = codeInterrupted
	}
	return je
}

// apiErrorCode returns the code of an API error, or HTTP_<status> for a
// reply without one.
func apiErrorCode(ae *client.APIError) string {
	if ae.Code == "" {
		return fmt.Sprintf("HTTP_%d", ae.HTTPStatus)
	}
	return string(ae.Code)
}

// readFormatFlag sets the output format from args after cmd failed to parse
// them: parsing stops at the first bad flag, and --format may follow it. A
// command whose own --format names an input format is left alone.
func readFormatFlag(cmd *cobra.Command, args []string) {
	global := cmd.Root().PersistentFlags().Lookup("format")
	if cmd.Flags().Lookup("format") != global {
		return
	}
	fs := pflag.NewFlagSet("format", pflag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Usage = func() {}
	fs.ParseErrorsAllowlist.UnknownFlags = true
	format := fs.StringP(global.Name, global.Shorthand, globalFormat, "")
	if fs.Parse(args) == nil {
		globalFormat = *format
	}
}
