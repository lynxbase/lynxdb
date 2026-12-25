package lake

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

var (
	// ErrTableExists reports registering an external table whose name is already taken.
	ErrTableExists = errors.New("lake: external table already exists")

	// ErrTableNotFound reports looking up or deleting an unknown external table.
	ErrTableNotFound = errors.New("lake: external table not found")

	// ErrInvalidTable reports a malformed ExternalTableSpec (bad name, URI, or format).
	ErrInvalidTable = errors.New("lake: invalid external table specification")

	// ErrUnsupportedFormat reports an external table format with no registered provider.
	ErrUnsupportedFormat = errors.New("lake: unsupported external table format")
)

// Format identifies the storage format of an external table.
const (
	FormatParquet = "parquet"
	FormatIceberg = "iceberg"
)

// ExternalTableSpec describes a registered or ad-hoc external table backed by
// local or S3 Parquet files (or downstream catalog formats such as Iceberg).
type ExternalTableSpec struct {
	Name           string            `json:"name"`
	URI            string            `json:"uri"`
	Format         string            `json:"format,omitempty"`
	Endpoint       string            `json:"endpoint,omitempty"`
	Region         string            `json:"region,omitempty"`
	Anonymous      bool              `json:"anonymous,omitempty"`
	BinaryAsString bool              `json:"binary_as_string,omitempty"`
	TimeFields     []string          `json:"time_fields,omitempty"`
	Options        map[string]string `json:"options,omitempty"`
	CreatedAt      time.Time         `json:"created_at,omitempty"`
}

// Validate checks that s has a valid table name, URI, and format.
func (s ExternalTableSpec) Validate() error {
	if !ValidTableName(s.Name) {
		return errors.Join(ErrInvalidTable, errors.New("table name must be 1-128 ASCII letters, digits, '-', '_', or '.'"))
	}
	if strings.TrimSpace(s.URI) == "" {
		return errors.Join(ErrInvalidTable, errors.New("uri is required"))
	}
	format := strings.ToLower(strings.TrimSpace(s.Format))
	if format != "" && format != FormatParquet && format != FormatIceberg {
		return errors.Join(ErrInvalidTable, ErrUnsupportedFormat)
	}
	if _, _, _, err := SplitSnapshotSuffix(s.URI); err != nil {
		return errors.Join(ErrInvalidTable, err)
	}
	if snapStr := strings.TrimSpace(s.Options["snapshot_id"]); snapStr != "" {
		id, err := strconv.ParseInt(snapStr, 10, 64)
		if err != nil || id <= 0 {
			return errors.Join(ErrInvalidTable, errors.New("options.snapshot_id must be a positive integer"))
		}
	}

	return nil
}

// NormalizedFormat returns the canonical lowercase format, inferring iceberg
// for iceberg:// and iceberg:rest:// URIs and defaulting to parquet otherwise.
func (s ExternalTableSpec) NormalizedFormat() string {
	f := strings.ToLower(strings.TrimSpace(s.Format))
	if f != "" {
		return f
	}
	if IsIcebergURI(s.URI) {
		return FormatIceberg
	}

	return FormatParquet
}

// ValidTableName reports whether name is a valid registered external table name.
func ValidTableName(name string) bool {
	if len(name) == 0 || len(name) > 128 || auth.IsSystemIndex(name) {
		return false
	}
	if name == "." || name == ".." || strings.Contains(name, "..") {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.'
		if !ok {
			return false
		}
	}

	return true
}

// IsIcebergURI reports whether raw uses an Apache Iceberg URI scheme
// (`iceberg://...`, `iceberg:rest://...`, `iceberg:rest+http://...`, or
// `iceberg:rest+https://...`).
func IsIcebergURI(raw string) bool {
	lower := strings.ToLower(strings.TrimSpace(raw))

	return strings.HasPrefix(lower, "iceberg://") ||
		strings.HasPrefix(lower, "iceberg:rest://") ||
		strings.HasPrefix(lower, "iceberg:rest+http://") ||
		strings.HasPrefix(lower, "iceberg:rest+https://")
}

// IsExternalURI reports whether raw looks like a direct external table URI
// (`s3://...`, `file://...`, `iceberg://...`, or `iceberg:rest://...`).
func IsExternalURI(raw string) bool {
	lower := strings.ToLower(strings.TrimSpace(raw))

	return strings.HasPrefix(lower, "s3://") || strings.HasPrefix(lower, "file://") || IsIcebergURI(lower)
}

// SplitSnapshotSuffix splits an optional `@snapshot=<id>` time-travel suffix
// from a table name or URI.
func SplitSnapshotSuffix(raw string) (base string, snapshotID int64, hasSnapshot bool, err error) {
	idx := strings.LastIndex(raw, "@snapshot=")
	if idx < 0 {
		return raw, 0, false, nil
	}
	idStr := strings.TrimSpace(raw[idx+len("@snapshot="):])
	id, parseErr := strconv.ParseInt(idStr, 10, 64)
	if parseErr != nil || id <= 0 {
		return "", 0, false, errors.New("invalid @snapshot= identifier")
	}

	return raw[:idx], id, true, nil
}

// RowFilter captures query-level pruning hints passed from an ir.Scan into
// TableProvider.OpenTable for Hive partition pruning, row-group statistics,
// Bloom filters, and page-index pruning.
type RowFilter struct {
	Prune      []ir.Expr
	Columns    []string
	MinTime    int64
	MaxTime    int64
	HasMinTime bool
	HasMaxTime bool
	Limit      int64
	Now        time.Time
	Budget     *mem.Budget
	Deletes    DeleteBitmap
}

// DeleteBitmap supplies per-file, per-row-group row exclusion bitmaps for
// formats with out-of-band deletes (for example, Apache Iceberg positional
// delete files). A set bit at row index r marks row r as deleted.
type DeleteBitmap interface {
	// DeletedRows returns a bitmap of deleted row indices within rowGroup of
	// fileURI (0-based within the row group), or nil if no rows are deleted.
	DeletedRows(fileURI string, rowGroup int, numRows int) vec.Bitmap
}

// TableProvider opens an external table specification as an exec.ExternalSource.
// Open-core extension seam: core registers the Parquet scanner provider;
// downstream editions can register additional providers (Iceberg catalogs,
// KMS-encrypted readers) without modifying core query packages.
type TableProvider interface {
	Format() string
	OpenTable(ctx context.Context, principal auth.KeyInfo, spec ExternalTableSpec, filter RowFilter) (exec.ExternalSource, error)
}

// Catalog manages registered external table metadata and resolves table names
// or ad-hoc external URIs to exec.ExternalSource instances.
// Open-core extension seam: downstream catalogs (Glue, Unity, Nessie, REST
// Iceberg) implement this interface without modifying pkg/engine/columnar.
type Catalog interface {
	Register(ctx context.Context, principal auth.KeyInfo, spec ExternalTableSpec) (ExternalTableSpec, error)
	Get(name string) (ExternalTableSpec, bool)
	List() []ExternalTableSpec
	Delete(name string) error
	Resolve(ctx context.Context, principal auth.KeyInfo, nameOrURI string, filter RowFilter) (exec.ExternalSource, bool, error)
}
