package columnar

import (
	"slices"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ir/opt"
)

// textIndexes tells the text fields of the tables that the scans of a query
// read.
type textIndexes struct {
	tables        Tables
	defaultSource string
}

func (t textIndexes) Names(sources []ir.Source) []string {
	names, _ := sourceNames(sources, t.defaultSource, t.tables.Names)

	return names
}

func (t textIndexes) IsText(index, field string) bool {
	return slices.Contains(t.tables.TextFields(index), field)
}

// TextFields returns the text fields of an index, none for an index that
// is not there.
func (db *DB) TextFields(index string) []string {
	db.mu.RLock()
	defer db.mu.RUnlock()

	return db.settings[index].TextFields
}

// Indexes tells the optimizer the text fields of the indexes as they are
// now; a scan without sources reads defaultSource.
func (db *DB) Indexes(defaultSource string) opt.Indexes {
	return textIndexes{tables: db, defaultSource: defaultSource}
}
