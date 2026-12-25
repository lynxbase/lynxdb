package sysdb

import (
	"context"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func tablesSpec(src *DataSources) TableSpec {
	var spec TableSpec
	spec = TableSpec{
		Name:          "tables",
		SchemaVersion: 1,
		DefaultMode:   ModeVirtual,
		MinScope:      auth.ScopeQuery,
		Description:   "User indexes and aggregate columnar storage metadata",
		Columns: []ColumnSpec{
			{Name: "name", Kind: vec.KindString, Description: "Index name"},
			{Name: "storage_mode", Kind: vec.KindString, Description: "Storage mode (local, hybrid, s3_primary)"},
			{Name: "status", Kind: vec.KindString, Description: "Availability status (ready, unavailable)"},
			{Name: "total_rows", Kind: vec.KindInt, Description: "Total committed and buffered rows"},
			{Name: "total_bytes", Kind: vec.KindInt, Description: "Total on-disk and remote part bytes"},
			{Name: "uncompressed_bytes", Kind: vec.KindInt, Description: "Total uncompressed input bytes across active parts"},
			{Name: "filter_bytes", Kind: vec.KindInt, Description: "Token filter bytes across active parts"},
			{Name: "ngram_bytes", Kind: vec.KindInt, Description: "N-gram filter bytes across active parts"},
			{Name: "parts_count", Kind: vec.KindInt, Description: "Active LXPT part count"},
			{Name: "partitions_count", Kind: vec.KindInt, Description: "Distinct time partition count"},
			{Name: "min_time", Kind: vec.KindInt, Timestamp: true, Nullable: true, Description: "Earliest event timestamp"},
			{Name: "max_time", Kind: vec.KindInt, Timestamp: true, Nullable: true, Description: "Latest event timestamp"},
			{Name: "retention", Kind: vec.KindString, Description: "Effective retention duration"},
			{Name: "retention_bytes", Kind: vec.KindInt, Description: "Effective byte retention cap"},
			{Name: "sort_key", Kind: vec.KindString, Description: "Configured sort key columns"},
			{Name: "part_dictionary", Kind: vec.KindBool, Description: "Whether shared part dictionaries are enabled"},
			{Name: "word_index", Kind: vec.KindBool, Description: "Whether word inverted postings are enabled"},
			{Name: "ngram_filter", Kind: vec.KindBool, Description: "Whether n-gram block filters are enabled"},
		},
		Provider: VirtualProviderFunc(func(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
			if src == nil || src.TableSummary == nil {
				return nil
			}
			nameFilter := ExtractStringFilter(req.Prune, "name")
			if nameFilter.Impossible() {
				return nil
			}
			names := collectCandidateUserTables(src, req, nameFilter)
			if len(names) == 0 {
				return nil
			}
			wantExtras := req.Wants("uncompressed_bytes") || req.Wants("partitions_count")

			b := NewBatchBuilder(spec, req, DefaultBatchRows, emit)
			defer b.Close()

			for _, name := range names {
				if err := ctx.Err(); err != nil {
					return err
				}
				sum, ok := src.TableSummary(name, wantExtras)
				if !ok {
					continue
				}
				b.PutString(0, sum.Name)
				b.PutString(1, sum.StorageMode)
				b.PutString(2, sum.Status)
				b.PutInt(3, sum.TotalRows)
				b.PutInt(4, sum.TotalBytes)
				b.PutInt(5, sum.UncompressedBytes)
				b.PutInt(6, sum.FilterBytes)
				b.PutInt(7, sum.NgramBytes)
				b.PutInt(8, sum.PartsCount)
				b.PutInt(9, sum.PartitionsCount)
				b.PutTimestamp(10, sum.MinTime)
				b.PutTimestamp(11, sum.MaxTime)
				b.PutString(12, sum.Retention)
				b.PutInt(13, sum.RetentionBytes)
				b.PutString(14, sum.SortKey)
				b.PutBool(15, sum.PartDictionary)
				b.PutBool(16, sum.WordIndex)
				b.PutBool(17, sum.NgramFilter)
				if err := b.EndRow(ctx); err != nil {
					return err
				}
			}

			return b.Flush()
		}),
	}

	return spec
}

func columnsSpec(src *DataSources) TableSpec {
	var spec TableSpec
	spec = TableSpec{
		Name:          "columns",
		SchemaVersion: 1,
		DefaultMode:   ModeVirtual,
		MinScope:      auth.ScopeQuery,
		Description:   "Per-index column metadata and encoding statistics",
		Columns: []ColumnSpec{
			{Name: "table", Kind: vec.KindString, Description: "Index name"},
			{Name: "name", Kind: vec.KindString, Description: "Column path"},
			{Name: "type", Kind: vec.KindString, Description: "Column type"},
			{Name: "nullable", Kind: vec.KindBool, Description: "Whether the column permits missing or null values"},
			{Name: "compressed_bytes", Kind: vec.KindInt, Description: "Compressed on-disk chunk, directory, dictionary, and filter bytes"},
			{Name: "uncompressed_bytes", Kind: vec.KindInt, Description: "Estimated uncompressed value bytes"},
			{Name: "has_dict", Kind: vec.KindBool, Description: "Whether block or part dictionary encoding is active"},
			{Name: "has_word_index", Kind: vec.KindBool, Description: "Whether word postings or word-row bitmaps are present"},
			{Name: "has_ngram_filter", Kind: vec.KindBool, Description: "Whether per-column n-gram filters are present"},
			{Name: "in_sort_key", Kind: vec.KindBool, Description: "Whether the column belongs to the index sort key"},
		},
		Provider: VirtualProviderFunc(func(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
			if src == nil || src.TableColumns == nil {
				return nil
			}
			tableFilter := ExtractStringFilter(req.Prune, "table")
			colFilter := ExtractStringFilter(req.Prune, "name")
			if tableFilter.Impossible() || colFilter.Impossible() {
				return nil
			}
			names := collectCandidateUserTables(src, req, tableFilter)
			if len(names) == 0 {
				return nil
			}

			b := NewBatchBuilder(spec, req, DefaultBatchRows, emit)
			defer b.Close()

			for _, tableName := range names {
				if err := ctx.Err(); err != nil {
					return err
				}
				cols, ok, err := src.TableColumns(tableName)
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
				for _, c := range cols {
					if !colFilter.Matches(c.Name) {
						continue
					}
					b.PutString(0, c.Table)
					b.PutString(1, c.Name)
					b.PutString(2, c.Type)
					b.PutBool(3, c.Nullable)
					b.PutInt(4, c.CompressedBytes)
					b.PutInt(5, c.UncompressedBytes)
					b.PutBool(6, c.HasDict)
					b.PutBool(7, c.HasWordIndex)
					b.PutBool(8, c.HasNgramFilter)
					b.PutBool(9, c.InSortKey)
					if err := b.EndRow(ctx); err != nil {
						return err
					}
				}
			}

			return b.Flush()
		}),
	}

	return spec
}

func partsSpec(src *DataSources) TableSpec {
	var spec TableSpec
	spec = TableSpec{
		Name:          "parts",
		SchemaVersion: 1,
		DefaultMode:   ModeVirtual,
		MinScope:      auth.ScopeQuery,
		Description:   "Physical LXPT parts across local, cold-local, and S3 storage tiers",
		Columns: []ColumnSpec{
			{Name: "table", Kind: vec.KindString, Description: "Index name"},
			{Name: "partition", Kind: vec.KindString, Description: "Partition start timestamp or default"},
			{Name: "part_id", Kind: vec.KindString, Description: "Part identifier"},
			{Name: "tier", Kind: vec.KindString, Description: "Storage tier (local, cold_local, s3)"},
			{Name: "active", Kind: vec.KindBool, Description: "Whether the part belongs to the current live snapshot"},
			{Name: "rows", Kind: vec.KindInt, Description: "Number of rows in the part"},
			{Name: "bytes_on_disk", Kind: vec.KindInt, Description: "Compressed part file size in bytes"},
			{Name: "uncompressed_bytes", Kind: vec.KindInt, Description: "Uncompressed input bytes"},
			{Name: "filter_bytes", Kind: vec.KindInt, Description: "Token filter bytes"},
			{Name: "ngram_bytes", Kind: vec.KindInt, Description: "N-gram filter bytes"},
			{Name: "min_time", Kind: vec.KindInt, Timestamp: true, Description: "Minimum event timestamp in part"},
			{Name: "max_time", Kind: vec.KindInt, Timestamp: true, Description: "Maximum event timestamp in part"},
			{Name: "level", Kind: vec.KindInt, Description: "Compaction merge tier level"},
			{Name: "created_at", Kind: vec.KindInt, Timestamp: true, Description: "Part creation timestamp"},
		},
		Provider: VirtualProviderFunc(func(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
			if src == nil || src.TableParts == nil {
				return nil
			}
			tableFilter := ExtractStringFilter(req.Prune, "table")
			tierFilter := ExtractStringFilter(req.Prune, "tier")
			wantActive, wantInactive := ExtractBoolFilter(req.Prune, "active")
			if tableFilter.Impossible() || tierFilter.Impossible() || (!wantActive && !wantInactive) {
				return nil
			}
			names := collectCandidateUserTables(src, req, tableFilter)
			if len(names) == 0 {
				return nil
			}
			wantFilters := req.Wants("filter_bytes") || req.Wants("ngram_bytes")
			wantCreatedAt := req.Wants("created_at")

			b := NewBatchBuilder(spec, req, DefaultBatchRows, emit)
			defer b.Close()

			for _, tableName := range names {
				if err := ctx.Err(); err != nil {
					return err
				}
				parts, ok := src.TableParts(tableName, wantActive, wantInactive, wantFilters, wantCreatedAt)
				if !ok {
					continue
				}
				for _, p := range parts {
					if !tierFilter.Matches(p.Tier) {
						continue
					}
					b.PutString(0, tableName)
					b.PutString(1, p.Partition)
					b.PutString(2, p.PartID)
					b.PutString(3, p.Tier)
					b.PutBool(4, p.Active)
					b.PutInt(5, p.Rows)
					b.PutInt(6, p.BytesOnDisk)
					b.PutInt(7, p.UncompressedBytes)
					b.PutInt(8, p.FilterBytes)
					b.PutInt(9, p.NgramBytes)
					b.PutTimestampNs(10, p.MinTime, true)
					b.PutTimestampNs(11, p.MaxTime, true)
					b.PutInt(12, p.Level)
					b.PutTimestampNs(13, p.CreatedAt, true)
					if err := b.EndRow(ctx); err != nil {
						return err
					}
				}
			}

			return b.Flush()
		}),
	}

	return spec
}

func collectCandidateUserTables(src *DataSources, req ScanRequest, nameFilter StringFilter) []string {
	// Fast path: when exact table names (= or IN) were pushed down, probe only those
	// permitted by policy instead of enumerating all server indexes.
	if exact := nameFilter.ExactValues(); exact != nil {
		out := make([]string, 0, len(exact))
		for _, n := range exact {
			if req.CanReadUserIndex(n) && nameFilter.Matches(n) {
				out = append(out, n)
			}
		}

		return out
	}

	seen := make(map[string]struct{})
	var out []string
	if src.ListTableNames != nil {
		for _, n := range src.ListTableNames() {
			if !req.CanReadUserIndex(n) || !nameFilter.Matches(n) {
				continue
			}
			if _, dup := seen[n]; !dup {
				seen[n] = struct{}{}
				out = append(out, n)
			}
		}
	}
	if src.UnavailableTables != nil {
		for _, n := range src.UnavailableTables() {
			if !req.CanReadUserIndex(n) || !nameFilter.Matches(n) {
				continue
			}
			if _, dup := seen[n]; !dup {
				seen[n] = struct{}{}
				out = append(out, n)
			}
		}
	}
	slices.Sort(out)

	return out
}
