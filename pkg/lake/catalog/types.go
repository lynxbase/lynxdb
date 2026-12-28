package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

var (
	// ErrSnapshotNotFound reports a requested Iceberg snapshot ID that does not exist.
	ErrSnapshotNotFound = errors.New("catalog: iceberg snapshot not found")

	// ErrTableNotFound reports an Iceberg table or metadata file that does not exist.
	ErrTableNotFound = errors.New("catalog: iceberg table not found")

	// ErrUnsupportedFormatVersion reports an Iceberg table format-version outside
	// the supported v1..v3 range.
	ErrUnsupportedFormatVersion = errors.New("catalog: unsupported iceberg format version")
)

// TableIdent identifies a table in a TableCatalog. For REST catalogs, Namespace
// and Name locate the table (e.g. Namespace=["otel"], Name="logs"). For direct
// S3/local catalogs, Location holds the table root URI.
type TableIdent struct {
	Namespace []string
	Name      string
	Location  string
}

// LoadOptions configures TableCatalog.LoadTable and manifest planning.
type LoadOptions struct {
	SnapshotID int64
	Predicate  []ir.Expr
	MinTime    int64
	MaxTime    int64
	HasMinTime bool
	HasMaxTime bool
	Now        time.Time
	Budget     *mem.Budget
	TimeFields []string
}

// TableCatalog loads an Apache Iceberg table snapshot from a direct S3 prefix,
// local directory, or Iceberg REST Catalog.
type TableCatalog interface {
	LoadTable(ctx context.Context, ident TableIdent, opts LoadOptions) (*TableSnapshot, error)
}

// S3Credentials holds optional vended S3 credentials and client overrides
// returned by an Iceberg REST Catalog for accessing a table's data files.
type S3Credentials struct {
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	Endpoint        string
	Region          string
	ForcePathStyle  bool
}

// DefaultValue holds a parsed Iceberg v3 initial-default or write-default value
// normalized into LynxDB's columnar scalar types.
type DefaultValue struct {
	IsNull       bool
	Kind         vec.Kind
	Bool         bool
	Int          int64
	Float        float64
	String       string
	UnixNanos    int64
	HasUnixNanos bool
}

// SchemaField describes one field in an Apache Iceberg v2/v3 schema.
type SchemaField struct {
	ID               int32
	Name             string
	Path             string
	Type             string // primitive type name ("int", "long", "decimal(10, 2)", "fixed[16]", "struct", "list", "map")
	RawType          json.RawMessage
	Required         bool
	InitialDefault   *DefaultValue
	WriteDefault     *DefaultValue
	DecimalPrecision int32
	DecimalScale     int32
	FixedLen         int32
	Fields           []SchemaField
}

// TableSchema is the parsed active Apache Iceberg schema with O(1) lookup by
// logical dotted path and integer FieldID.
type TableSchema struct {
	SchemaID int32
	Fields   []SchemaField
	ByPath   map[string]*SchemaField
	ByID     map[int32]*SchemaField
	Paths    []string // sorted logical leaf/container paths exposed to queries
}

// FieldIDByName returns a map from logical dotted column path to Iceberg FieldID.
func (s *TableSchema) FieldIDByName() map[string]int32 {
	if s == nil || len(s.ByPath) == 0 {
		return nil
	}
	out := make(map[string]int32, len(s.ByPath))
	for p, f := range s.ByPath {
		if f.ID > 0 {
			out[p] = f.ID
		}
	}

	return out
}

// TransformKind identifies an Apache Iceberg partition transform.
type TransformKind uint8

const (
	TransformUnknown TransformKind = iota
	TransformIdentity
	TransformYear
	TransformMonth
	TransformDay
	TransformHour
	TransformBucket
	TransformTruncate
	TransformVoid
)

// PartitionField describes one field in an Apache Iceberg partition spec.
type PartitionField struct {
	SourceID  int32
	FieldID   int32
	Name      string
	Transform string
	Kind      TransformKind
	Arg       int // N for bucket[N], W for truncate[W]
}

// PartitionSpec describes an Apache Iceberg partition specification.
type PartitionSpec struct {
	SpecID int32
	Fields []PartitionField
}

// IsUnpartitioned reports whether the spec has no active (non-void) partition
// fields. Per the Iceberg spec, equality deletes written with an unpartitioned
// spec act as global deletes across all data files.
func (s PartitionSpec) IsUnpartitioned() bool {
	for _, f := range s.Fields {
		if f.Kind != TransformVoid {
			return false
		}
	}

	return true
}

// StatsFile mirrors an Iceberg table metadata statistics entry pointing to a
// Puffin file associated with a snapshot.
type StatsFile struct {
	SnapshotID      int64
	StatisticsPath  string
	FileSizeInBytes int64
	BlobMetadata    []BlobMeta
}

// BlobMeta mirrors one blob-metadata entry inside a StatsFile.
type BlobMeta struct {
	Type           string
	SnapshotID     int64
	SequenceNumber int64
	Fields         []int32
	Properties     map[string]string
}

// TableSnapshot represents a resolved immutable Apache Iceberg v2/v3 snapshot
// ready for two-tier manifest pruning and FileScanTask generation.
type TableSnapshot struct {
	FormatVersion     int
	TableUUID         string
	Location          string
	MetadataLocation  string
	SnapshotID        int64
	SequenceNumber    int64
	Schema            *TableSchema
	AllSchemas        map[int32]*TableSchema
	PartitionSpecs    map[int32]PartitionSpec
	DefaultSpecID     int32
	ManifestListPath  string
	Statistics        []StatsFile
	VendedCredentials *S3Credentials
	TableConfig       map[string]string
}

// DeleteFileRef identifies an Iceberg v2 positional or equality delete file
// associated with a surviving data file.
type DeleteFileRef struct {
	FilePath           string
	FileFormat         string
	FileSizeBytes      int64
	RecordCount        int64
	SequenceNumber     int64
	Content            int32
	EqualityIDs        []int32
	ReferencedDataFile string
	PartitionSpecID    int32
	PartitionValues    map[int]any
	LowerBounds        map[int32][]byte
	UpperBounds        map[int32][]byte
}

// DeletionVectorRef locates a single Apache Iceberg v3 deletion-vector-v1 blob
// inside a Puffin file.
type DeletionVectorRef struct {
	FilePath               string
	FileSizeBytes          int64 // optional Puffin file size from manifest (0 if unknown)
	ContentOffset          int64
	ContentSizeInBytes     int64
	Cardinality            int64
	HasCardinality         bool // set when Cardinality came from metadata on the fallback path
	SequenceNumber         int64
	ReferencedDataFile     string
	DataFileRecordCount    int64 // optional target data file record_count from manifest
	HasDataFileRecordCount bool  // true when DataFileRecordCount is explicitly known (including 0)
}

// FileScanTask describes one surviving Parquet data file after two-tier
// Iceberg manifest-list and manifest pruning, together with its FieldID schema
// mapping and applicable v2/v3 delete references.
type FileScanTask struct {
	DataFilePath    string
	FileSizeBytes   int64
	RecordCount     int64
	SequenceNumber  int64
	PartitionValues map[int]any    // keyed by partition field ID
	PartitionByName map[string]any // keyed by partition field name
	FieldIDToColIdx map[int]int
	PosDeleteFiles  []DeleteFileRef
	EqDeleteFiles   []DeleteFileRef
	DeletionVector  *DeletionVectorRef // Iceberg v3 Puffin blob (path, offset, length, cardinality)
}

// PlanStats records manifest and file pruning counts and metadata cache hits
// for observability, tests, and benchmarks.
type PlanStats struct {
	ManifestListsRead  int64
	ManifestsTotal     int64
	ManifestsPruned    int64
	DataFilesTotal     int64
	DataFilesPruned    int64
	DeleteFilesTotal   int64
	DeleteFilesMatched int64
	MetadataCacheHits  int64
	MetadataCacheMiss  int64
}
