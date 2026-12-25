// Package sysdb implements LynxDB's dialect-agnostic system.* catalog, typed
// columnar virtual providers, bounded ring buffers, and persisted colstore
// operational log tables.
package sysdb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// NamespacePrefix is the reserved table namespace prefix for all system tables.
const NamespacePrefix = auth.SystemNamespacePrefix

// DefaultBatchRows is the target columnar chunk size emitted by virtual and
// ring providers.
const DefaultBatchRows = 4096

// TableMode selects the storage backing mode of a system table.
type TableMode string

const (
	ModeVirtual   TableMode = "virtual"
	ModePersisted TableMode = "persisted"
	ModeRing      TableMode = "ring"
	ModeDisabled  TableMode = "disabled"
)

// FormatForMode returns the canonical system.system_tables format string for mode.
func FormatForMode(mode TableMode) string {
	switch mode {
	case ModeVirtual:
		return "memory_batch"
	case ModePersisted:
		return "lxpt_v1"
	case ModeRing:
		return "ring_buffer"
	default:
		return "none"
	}
}

// ColumnSpec declares a single typed column in a TableSpec.
type ColumnSpec struct {
	Name        string
	Kind        vec.Kind
	Timestamp   bool // true for UTC nanosecond timestamp columns stored in vec.KindInt
	Nullable    bool
	Secret      bool
	Description string
}

// IsTimestamp reports whether c represents a timestamp column.
func (c ColumnSpec) IsTimestamp() bool {
	return c.Timestamp || c.Name == ir.TimeColumn
}

// IRType returns the canonical IR scalar type for c.
func (c ColumnSpec) IRType() ir.Type {
	if c.IsTimestamp() {
		return ir.Timestamp
	}
	switch c.Kind {
	case vec.KindBool:
		return ir.Bool
	case vec.KindInt:
		return ir.Int
	case vec.KindFloat:
		return ir.Float
	case vec.KindString:
		return ir.String
	default:
		return ir.Any
	}
}

// IRColumn converts c into an ir.Column for closed-schema plan binding and DESCRIBE.
func (c ColumnSpec) IRColumn() ir.Column {
	return ir.Column{
		Name:     c.Name,
		Type:     c.IRType(),
		Nullable: c.Nullable,
	}
}

// ScanRequest carries projection, predicate pushdown, time bounds, caller
// authorization scope, and query memory budget into a VirtualProvider.Scan call.
type ScanRequest struct {
	Columns   []string
	Prune     []ir.Expr
	TimeRange *ir.TimeRange
	Scope     auth.KeyInfo
	Budget    *mem.Budget
}

// Wants reports whether col is requested by the scan projection. An empty
// Columns slice projects all columns.
func (r ScanRequest) Wants(col string) bool {
	if len(r.Columns) == 0 {
		return true
	}

	return slices.Contains(r.Columns, col)
}

// HasAuthScope reports whether r carries an authenticated caller identity.
// When server auth is disabled, Scope is the zero KeyInfo.
func (r ScanRequest) HasAuthScope() bool {
	return r.Scope.ID != "" || r.Scope.Scope != "" || r.Scope.IsRoot ||
		len(r.Scope.Indexes.Read) > 0 || len(r.Scope.Indexes.Write) > 0
}

// IsAdmin reports whether the caller has admin privileges (or auth is disabled).
func (r ScanRequest) IsAdmin() bool {
	if !r.HasAuthScope() {
		return true
	}

	return r.Scope.IsRoot || r.Scope.Allows(auth.ScopeAdmin)
}

// CanReadUserIndex reports whether the caller's policy permits reading the
// given user index name.
func (r ScanRequest) CanReadUserIndex(index string) bool {
	if auth.IsSystemIndex(index) {
		return false
	}
	if !r.HasAuthScope() || len(r.Scope.Indexes.Read) == 0 {
		return true
	}

	return auth.MatchIndex(r.Scope.Indexes.Read, index)
}

// CanReadSystemTable reports whether the caller's policy permits reading the
// named system.* table given its minScope.
func (r ScanRequest) CanReadSystemTable(fullName string, minScope auth.Scope) bool {
	if !r.HasAuthScope() {
		return true
	}
	if !r.Scope.IsRoot && !r.Scope.Allows(minScope) {
		return false
	}
	if len(r.Scope.Indexes.Read) > 0 {
		return auth.MatchIndex(r.Scope.Indexes.Read, fullName)
	}

	return true
}

// VirtualProvider materializes a virtual system table as typed vec.Batch chunks.
type VirtualProvider interface {
	Scan(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error
}

// VirtualProviderFunc adapts a function to VirtualProvider.
type VirtualProviderFunc func(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error

// Scan implements VirtualProvider.
func (f VirtualProviderFunc) Scan(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
	return f(ctx, req, emit)
}

// PersistedProfile configures storage layout, text indexing, retention, and
// ring fallback capacity for an operational system log table.
type PersistedProfile struct {
	Partition    time.Duration
	Retention    time.Duration
	MaxBytes     int64
	SortKey      []string
	WordIndex    bool
	NgramFilter  bool
	RingCapacity int
}

// TableSpec declaratively defines a system.* table for registration in Registry.
type TableSpec struct {
	Name          string
	SchemaVersion uint32
	DefaultMode   TableMode
	MinScope      auth.Scope
	Description   string
	Columns       []ColumnSpec
	Provider      VirtualProvider
	Profile       *PersistedProfile
}

// NormalizeName strips any leading "system." prefix from name.
func NormalizeName(name string) string {
	return strings.TrimPrefix(strings.TrimSpace(name), NamespacePrefix)
}

// FullName returns the canonical "system.<name>" identifier for s.
func (s TableSpec) FullName() string {
	return NamespacePrefix + NormalizeName(s.Name)
}

// IRSchema returns the closed ir.Schema declared by s.Columns.
func (s TableSpec) IRSchema() ir.Schema {
	cols := make([]ir.Column, len(s.Columns))
	for i, c := range s.Columns {
		cols[i] = c.IRColumn()
	}

	return ir.ClosedSchema(cols...)
}

// Validate checks s for required fields and consistent mode/provider configuration.
func (s TableSpec) Validate() error {
	short := NormalizeName(s.Name)
	if short == "" {
		return errors.New("sysdb: table name must not be empty")
	}
	if strings.ContainsAny(short, " \t\r\n/*") {
		return fmt.Errorf("sysdb: invalid table name %q", s.Name)
	}
	if s.SchemaVersion == 0 {
		return fmt.Errorf("sysdb: table %q: schema_version must be >= 1", short)
	}
	switch s.DefaultMode {
	case ModeVirtual:
		if s.Provider == nil {
			return fmt.Errorf("sysdb: virtual table %q requires a Provider", short)
		}
	case ModePersisted, ModeRing, ModeDisabled:
		if s.Profile == nil && s.Provider == nil {
			return fmt.Errorf("sysdb: log table %q requires a PersistedProfile", short)
		}
	default:
		return fmt.Errorf("sysdb: table %q: unsupported default mode %q", short, s.DefaultMode)
	}
	switch s.MinScope {
	case auth.ScopeQuery, auth.ScopeAdmin:
	default:
		return fmt.Errorf("sysdb: table %q: min_scope must be query or admin, got %q", short, s.MinScope)
	}
	if len(s.Columns) == 0 {
		return fmt.Errorf("sysdb: table %q must declare at least one column", short)
	}
	seen := make(map[string]struct{}, len(s.Columns))
	for _, c := range s.Columns {
		if c.Name == "" {
			return fmt.Errorf("sysdb: table %q has a column with empty name", short)
		}
		if _, dup := seen[c.Name]; dup {
			return fmt.Errorf("sysdb: table %q declares duplicate column %q", short, c.Name)
		}
		seen[c.Name] = struct{}{}
		switch c.Kind {
		case vec.KindBool, vec.KindInt, vec.KindFloat, vec.KindString, vec.KindVariant:
		default:
			return fmt.Errorf("sysdb: table %q column %q has unsupported kind %v", short, c.Name, c.Kind)
		}
	}

	return nil
}

// StringFilter captures pushdown string constraints extracted from ScanRequest.Prune
// for fast index/column pruning inside VirtualProvider implementations.
type StringFilter struct {
	impossible bool
	exactSet   map[string]struct{}
	prefixes   []string
}

// Matches reports whether val can satisfy the pushed-down string predicates.
// It is conservative: when no pushable predicate was extracted, Matches returns true.
func (f StringFilter) Matches(val string) bool {
	if f.impossible {
		return false
	}
	if f.exactSet != nil {
		if _, ok := f.exactSet[val]; !ok {
			return false
		}
	}
	for _, p := range f.prefixes {
		if !strings.HasPrefix(val, p) {
			return false
		}
	}

	return true
}

// Impossible reports whether pushed-down predicates contradict each other.
func (f StringFilter) Impossible() bool { return f.impossible }

// ExactValues returns the allowed exact string set when constrained by = or IN,
// or nil when unconstrained by exact values.
func (f StringFilter) ExactValues() []string {
	if f.impossible || f.exactSet == nil {
		return nil
	}
	out := make([]string, 0, len(f.exactSet))
	for k := range f.exactSet {
		out = append(out, k)
	}
	slices.Sort(out)

	return out
}

// ExtractStringFilter extracts top-level equality (=), IN list/set, and literal
// prefix LIKE constraints targeting column colName from prune predicates.
func ExtractStringFilter(prune []ir.Expr, colName string) StringFilter {
	var f StringFilter
	var walk func(e ir.Expr)
	intersect := func(vals []string) {
		if f.impossible {
			return
		}
		next := make(map[string]struct{}, len(vals))
		for _, v := range vals {
			if f.exactSet == nil {
				next[v] = struct{}{}
			} else if _, ok := f.exactSet[v]; ok {
				next[v] = struct{}{}
			}
		}
		if len(next) == 0 {
			f.impossible = true
			f.exactSet = nil

			return
		}
		f.exactSet = next
	}

	walk = func(e ir.Expr) {
		if e == nil || f.impossible {
			return
		}
		switch x := e.(type) {
		case *ir.Binary:
			if x.Op == ir.OpAnd {
				walk(x.L)
				walk(x.R)

				return
			}
			if x.Op == ir.OpEq {
				if s, ok := matchFieldEqString(x.L, x.R, colName); ok {
					intersect([]string{s})
				} else if s, ok := matchFieldEqString(x.R, x.L, colName); ok {
					intersect([]string{s})
				}
			}
		case *ir.InList:
			if !x.Not {
				if ref, ok := x.X.(*ir.FieldRef); ok && ref.Name == colName {
					vals := make([]string, 0, len(x.List))
					allStr := true
					for _, item := range x.List {
						lit, ok := item.(*ir.Literal)
						if !ok || lit.T.Kind != ir.KindString {
							allStr = false
							break
						}
						if s, ok := lit.V.(string); ok {
							vals = append(vals, s)
						}
					}
					if allStr {
						intersect(vals)
					}
				}
			}
		case *ir.Call:
			if x.Func != nil && x.Func.Name == "like" && len(x.Args) >= 2 {
				ref, isField := x.Args[0].(*ir.FieldRef)
				pat, isLit := x.Args[1].(*ir.Literal)
				caseSensitive := true
				if len(x.Args) >= 3 {
					if cs, ok := x.Args[2].(*ir.Literal); ok {
						if b, ok := cs.V.(bool); ok {
							caseSensitive = b
						}
					}
				}
				if isField && ref.Name == colName && isLit && caseSensitive {
					if ps, ok := pat.V.(string); ok {
						if pfx, ok := extractLiteralLikePrefix(ps); ok && pfx != "" {
							f.prefixes = append(f.prefixes, pfx)
						}
					}
				}
			}
		}
	}
	for _, p := range prune {
		walk(p)
	}

	return f
}

func matchFieldEqString(a, b ir.Expr, colName string) (string, bool) {
	ref, ok := a.(*ir.FieldRef)
	if !ok || ref.Name != colName {
		return "", false
	}
	lit, ok := b.(*ir.Literal)
	if !ok || lit.T.Kind != ir.KindString {
		return "", false
	}
	s, ok := lit.V.(string)

	return s, ok
}

func extractLiteralLikePrefix(pat string) (string, bool) {
	var b strings.Builder
	for i := 0; i < len(pat); i++ {
		switch pat[i] {
		case '%', '_':
			return b.String(), i > 0
		case '\\':
			return b.String(), i > 0
		default:
			b.WriteByte(pat[i])
		}
	}
	// Exact LIKE without wildcards is also a valid prefix.
	return b.String(), b.Len() > 0
}

// ExtractBoolFilter inspects top-level AND conjuncts in prune for `colName = true`
// or `colName = false`, returning which boolean values may match.
func ExtractBoolFilter(prune []ir.Expr, colName string) (wantTrue, wantFalse bool) {
	wantTrue, wantFalse = true, true
	var walk func(e ir.Expr)
	walk = func(e ir.Expr) {
		if e == nil || (!wantTrue && !wantFalse) {
			return
		}
		bin, ok := e.(*ir.Binary)
		if !ok {
			if ref, ok := e.(*ir.FieldRef); ok && ref.Name == colName {
				wantFalse = false
			}
			if un, ok := e.(*ir.Unary); ok && un.Op == ir.OpNot {
				if ref, ok := un.X.(*ir.FieldRef); ok && ref.Name == colName {
					wantTrue = false
				}
			}

			return
		}
		switch bin.Op {
		case ir.OpAnd:
			walk(bin.L)
			walk(bin.R)
		case ir.OpEq, ir.OpNe:
			if v, ok := matchFieldBool(bin.L, bin.R, colName); ok {
				if bin.Op == ir.OpNe {
					v = !v
				}
				if v {
					wantFalse = false
				} else {
					wantTrue = false
				}
			} else if v, ok := matchFieldBool(bin.R, bin.L, colName); ok {
				if bin.Op == ir.OpNe {
					v = !v
				}
				if v {
					wantFalse = false
				} else {
					wantTrue = false
				}
			}
		}
	}
	for _, p := range prune {
		walk(p)
	}

	return wantTrue, wantFalse
}

func matchFieldBool(a, b ir.Expr, colName string) (bool, bool) {
	ref, ok := a.(*ir.FieldRef)
	if !ok || ref.Name != colName {
		return false, false
	}
	lit, ok := b.(*ir.Literal)
	if !ok || lit.T.Kind != ir.KindBool {
		return false, false
	}
	v, ok := lit.V.(bool)

	return v, ok
}

// BatchBuilder helps VirtualProviders materialize only projected columns into
// reusable vec.Batch chunks while charging memory to ScanRequest.Budget and
// masking Secret columns automatically.
type BatchBuilder struct {
	spec       TableSpec
	batch      *vec.Batch
	colToBatch []int // TableSpec.Columns index -> batch.Cols index (-1 when pruned)
	secretMask uint64
	hasSecret  bool
	chunkRows  int
	acct       mem.Account
	emit       func(*vec.Batch) error
}

// NewBatchBuilder creates a projected, budget-accounted BatchBuilder for spec.
func NewBatchBuilder(spec TableSpec, req ScanRequest, chunkRows int, emit func(*vec.Batch) error) *BatchBuilder {
	if chunkRows <= 0 {
		chunkRows = DefaultBatchRows
	}
	colToBatch := make([]int, len(spec.Columns))
	names := make([]string, 0, len(spec.Columns))
	kinds := make([]vec.Kind, 0, len(spec.Columns))
	var secretMask uint64
	hasSecret := false
	for i, c := range spec.Columns {
		if c.Secret {
			hasSecret = true
			if i < 64 {
				secretMask |= uint64(1) << uint(i)
			}
		}
		if req.Wants(c.Name) {
			colToBatch[i] = len(names)
			names = append(names, c.Name)
			kinds = append(kinds, c.Kind)
		} else {
			colToBatch[i] = -1
		}
	}
	// When no schema column matched req.Columns (e.g. SELECT count(*) with 0 projected
	// columns), keep zero columns in Batch while still counting b.Rows accurately.
	batch := vec.NewBatch(names, kinds, min(chunkRows, 256))

	return &BatchBuilder{
		spec:       spec,
		batch:      batch,
		colToBatch: colToBatch,
		secretMask: secretMask,
		hasSecret:  hasSecret,
		chunkRows:  chunkRows,
		acct:       mem.NewAccount(req.Budget, "sysdb.scan"),
		emit:       emit,
	}
}

// WantsIndex reports whether TableSpec.Columns[colIdx] is projected.
func (b *BatchBuilder) WantsIndex(colIdx int) bool {
	return colIdx >= 0 && colIdx < len(b.colToBatch) && b.colToBatch[colIdx] >= 0
}

// PutString writes s to column colIdx for the current row if projected,
// automatically applying RedactedSecret when ColumnSpec.Secret is set.
func (b *BatchBuilder) PutString(colIdx int, s string) {
	slot := b.colToBatch[colIdx]
	if slot < 0 {
		return
	}
	if b.hasSecret && s != "" {
		if (colIdx < 64 && b.secretMask&(uint64(1)<<uint(colIdx)) != 0) || (colIdx >= 64 && b.spec.Columns[colIdx].Secret) {
			s = config.RedactedSecret
		}
	}
	b.batch.Cols[slot].AppendString(s)
}

// PutInt writes v to column colIdx for the current row if projected.
func (b *BatchBuilder) PutInt(colIdx int, v int64) {
	slot := b.colToBatch[colIdx]
	if slot < 0 {
		return
	}
	b.batch.Cols[slot].AppendInt(v)
}

// PutTimestamp writes t (as UTC Unix nanoseconds, or NULL if t.IsZero() and
// column is Nullable) to column colIdx for the current row if projected.
func (b *BatchBuilder) PutTimestamp(colIdx int, t time.Time) {
	slot := b.colToBatch[colIdx]
	if slot < 0 {
		return
	}
	if t.IsZero() && b.spec.Columns[colIdx].Nullable {
		b.batch.Cols[slot].AppendNull()

		return
	}
	var ns int64
	if !t.IsZero() {
		ns = t.UTC().UnixNano()
	}
	b.batch.Cols[slot].AppendInt(ns)
}

// PutTimestampNs writes raw Unix nanoseconds ns to column colIdx (or NULL when
// valid is false).
func (b *BatchBuilder) PutTimestampNs(colIdx int, ns int64, valid bool) {
	slot := b.colToBatch[colIdx]
	if slot < 0 {
		return
	}
	if !valid {
		b.batch.Cols[slot].AppendNull()

		return
	}
	b.batch.Cols[slot].AppendInt(ns)
}

// PutFloat writes v to column colIdx for the current row if projected.
func (b *BatchBuilder) PutFloat(colIdx int, v float64) {
	slot := b.colToBatch[colIdx]
	if slot < 0 {
		return
	}
	b.batch.Cols[slot].AppendFloat(v)
}

// PutBool writes v to column colIdx for the current row if projected.
func (b *BatchBuilder) PutBool(colIdx int, v bool) {
	slot := b.colToBatch[colIdx]
	if slot < 0 {
		return
	}
	b.batch.Cols[slot].AppendBool(v)
}

// PutNull writes a NULL to column colIdx for the current row if projected.
func (b *BatchBuilder) PutNull(colIdx int) {
	slot := b.colToBatch[colIdx]
	if slot < 0 {
		return
	}
	b.batch.Cols[slot].AppendNull()
}

// EndRow completes the current row, filling NULLs on any projected column not
// written for this row, reserving memory against Budget, and flushing when
// chunkRows is reached.
func (b *BatchBuilder) EndRow(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	nextRow := b.batch.Rows + 1
	for i := range b.batch.Cols {
		for b.batch.Cols[i].Rows < nextRow {
			b.batch.Cols[i].AppendNull()
		}
	}
	b.batch.Rows = nextRow
	// Account batch backing buffers + fixed per-row overhead when 0 columns projected.
	needed := b.batch.RetainedBytes() + int64(b.batch.Rows)*8
	if needed > b.acct.Held() {
		if err := b.acct.Set(needed); err != nil {
			return err
		}
	}
	if b.batch.Rows >= b.chunkRows {
		return b.Flush()
	}

	return nil
}

// Flush emits any buffered rows and resets the internal vec.Batch for reuse.
func (b *BatchBuilder) Flush() error {
	if b.batch.Rows == 0 {
		return nil
	}
	if err := b.emit(b.batch); err != nil {
		return err
	}
	b.batch.Reset()

	return nil
}

// Close releases any query budget bytes held by the builder's reusable buffer.
func (b *BatchBuilder) Close() {
	b.acct.ReleaseAll()
}
