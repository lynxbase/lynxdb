package cli

import (
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/lynxbase/lynxdb/pkg/query"
)

func newSQLCmd() *cobra.Command {
	return newQueryCommand(query.DialectSQL)
}

func resolveQueryDialect(sqlFlag bool, langFlag string, defaultDialect query.Dialect) (query.Dialect, string, error) {
	lang := strings.ToLower(strings.TrimSpace(langFlag))
	if sqlFlag && lang != "" && lang != "sql" {
		return defaultDialect, "", usageError(fmt.Sprintf("--sql cannot be combined with --lang %s", langFlag))
	}
	if sqlFlag {
		return query.DialectSQL, "sql", nil
	}
	switch lang {
	case "":
		if defaultDialect == query.DialectSQL {
			return query.DialectSQL, "sql", nil
		}
		return defaultDialect, "", nil
	case "ppl":
		return query.DialectPPL, "ppl", nil
	case "sql":
		return query.DialectSQL, "sql", nil
	case "auto":
		return query.DialectAuto, "auto", nil
	default:
		return defaultDialect, "", usageError(fmt.Sprintf("invalid --lang %q: expected ppl, sql, or auto", langFlag))
	}
}
