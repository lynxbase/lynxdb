package output

import (
	"bufio"
	"encoding/csv"
	"fmt"
	"io"
	"strings"
)

// StreamRowWriter incrementally writes decoded row maps as CSV, TSV, or Raw
// without buffering the entire result set in memory. Column headers for CSV
// and TSV are established from the first row in canonical display order.
// Fields first seen in a later row cause an error rather than silent data loss.
type StreamRowWriter struct {
	format Format
	bw     *bufio.Writer
	cw     *csv.Writer
	cols   []string
	known  map[string]struct{}
	record []string
	header bool
}

// NewStreamRowWriter returns an incremental writer for FormatCSV, FormatTSV,
// or FormatRaw backed by a 64 KiB buffered writer.
func NewStreamRowWriter(w io.Writer, format Format) *StreamRowWriter {
	bw := bufio.NewWriterSize(w, 64<<10)
	sw := &StreamRowWriter{
		format: normalizeFormat(format),
		bw:     bw,
	}
	if sw.format == FormatCSV {
		sw.cw = csv.NewWriter(bw)
	}
	return sw
}

func (s *StreamRowWriter) initColumns(row map[string]interface{}) {
	s.cols = collectColumns([]map[string]interface{}{row})
	s.record = make([]string, len(s.cols))
	s.known = make(map[string]struct{}, len(s.cols))
	for _, col := range s.cols {
		s.known[col] = struct{}{}
	}
}

// WriteRow formats and writes a single row map immediately.
func (s *StreamRowWriter) WriteRow(row map[string]interface{}) error {
	if s.header {
		for col := range row {
			if _, ok := s.known[col]; !ok {
				return fmt.Errorf("%s stream schema changed after the first row (new field %q); output is incomplete: use --format ndjson or fill missing fields in the query", s.format, col)
			}
		}
	}
	switch s.format {
	case FormatCSV:
		if !s.header {
			s.initColumns(row)
			if err := s.cw.Write(s.cols); err != nil {
				return err
			}
			s.header = true
		}
		for i, col := range s.cols {
			s.record[i] = formatExactValue(row[col])
		}
		return s.cw.Write(s.record)
	case FormatTSV:
		if !s.header {
			s.initColumns(row)
			for i, col := range s.cols {
				s.record[i] = quoteTSVField(col)
			}
			if _, err := fmt.Fprintln(s.bw, strings.Join(s.record, "\t")); err != nil {
				return err
			}
			s.header = true
		}
		for i, col := range s.cols {
			s.record[i] = quoteTSVField(formatExactValue(row[col]))
		}
		_, err := fmt.Fprintln(s.bw, strings.Join(s.record, "\t"))
		return err
	case FormatRaw:
		if raw, ok := row["_raw"]; ok {
			if str := formatExactValue(raw); str != "" {
				_, err := fmt.Fprintln(s.bw, str)
				return err
			}
		}
		writeFieldValueLine(s.bw, row)
		return nil
	default:
		return fmt.Errorf("unsupported streaming row format %q", s.format)
	}
}

// Flush flushes any buffered output to the underlying writer.
func (s *StreamRowWriter) Flush() error {
	if s.cw != nil {
		s.cw.Flush()
		if err := s.cw.Error(); err != nil {
			return err
		}
	}
	return s.bw.Flush()
}
