package database

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/lynxbase/lynxdb/internal/panicerr"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/ingest/parquet"
)

// ParquetOptions says how a Parquet file loads.
type ParquetOptions struct {
	// BinaryAsString reads binary columns without a string annotation as
	// UTF-8 text instead of hex.
	BinaryAsString bool
	// Fields limits the columns read to those that can give these fields;
	// nil reads every column.
	Fields []string
	// Cores bounds the cores that the load keeps busy, so that queries keep
	// the others; zero means every core.
	Cores int
}

// Loaded tells what became of the rows of a Parquet file.
type Loaded struct {
	colstore.Appended
	// Combined lists the fields for which a row had values under a dotted
	// name and a nested path, kept together in an array.
	Combined []string
	// Folded lists the timestamp and date columns whose every value is
	// the event time cut to one unit, which the store keeps at next to no
	// cost.
	Folded []string
}

// spoolDir holds the bodies of requests being loaded, under the directory
// of the indexes; a name that starts with a dot is not an index.
const spoolDir = ".spool"

// LoadParquet adds the rows of the Parquet file of size bytes in r to an
// index as one unit: a query sees all of them or none, and a file that does
// not read stores none, with an error that names the row group where
// reading stopped. A row whose partition the retention would drop at once
// is not stored and counts as expired.
func (db *DB) LoadParquet(ctx context.Context, index string, r io.ReaderAt, size int64, opts ParquetOptions) (Loaded, error) {
	if db.pressure.Load() != nil {
		return Loaded{}, ErrLowSpace
	}
	if index == "" {
		index = DefaultSource
	}
	var sum parquet.Summary
	err := db.core.LoadWithStats(ctx, index, 0, opts.Cores, func(l *colstore.Loader) (colstore.IngestTotals, error) {
		var err error
		sum, err = parquet.Read(ctx, r, size, parquet.Options{
			TimeFields: l.TimeFields(), Since: l.Since, At: l.At,
			BinaryAsString: opts.BinaryAsString, Fields: opts.Fields, Workers: opts.Cores,
		}, l)

		return colstore.IngestTotals{Events: sum.Rows, Bytes: size, Refused: sum.Expired}, err
	})
	if err != nil {
		panicerr.ReportAll(db.log, "Parquet load panicked", err, "index", index)
		return Loaded{}, db.writeError(err)
	}
	if sum.Expired > 0 {
		db.expired.Add(sum.Expired)
	}

	return Loaded{Appended: colstore.Appended{Rows: sum.Rows, Expired: sum.Expired}, Combined: sum.Gathered, Folded: sum.Folded}, nil
}

// LoadParquetFrom is LoadParquet for a file read from body, which it keeps
// beside the indexes until the load ends: a Parquet file is read from its
// end. An error of reading body wraps ErrBody.
func (db *DB) LoadParquetFrom(ctx context.Context, index string, body io.Reader, opts ParquetOptions) (Loaded, error) {
	if db.pressure.Load() != nil {
		return Loaded{}, ErrLowSpace
	}
	dir := filepath.Join(db.core.Dir(), spoolDir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return Loaded{}, db.writeError(err)
	}
	f, err := os.CreateTemp(dir, "*.parquet")
	if err != nil {
		return Loaded{}, db.writeError(err)
	}
	defer func() {
		f.Close()
		os.Remove(f.Name())
	}()
	size, err := io.CopyBuffer(f, body, make([]byte, 1<<20))
	if err != nil {
		var pathErr *os.PathError
		if errors.As(err, &pathErr) {
			return Loaded{}, db.writeError(err)
		}

		return Loaded{}, fmt.Errorf("%w: %w", ErrBody, err)
	}

	return db.LoadParquet(ctx, index, f, size, opts)
}

// ErrBody reports a body that could not be read whole.
var ErrBody = errors.New("database: the body could not be read")
