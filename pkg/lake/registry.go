package lake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/load"
)

// Registry is the built-in Catalog implementation storing registered external
// table specs in memory with optional JSON persistence on disk. Every table
// registration and ad-hoc URI resolution is authorized through PolicyGuard.
type Registry struct {
	mu        sync.RWMutex
	tables    map[string]ExternalTableSpec
	providers map[string]TableProvider
	guard     load.PolicyGuard
	persist   string // optional path to external_tables.json
}

// RegistryOptions configures a Registry.
type RegistryOptions struct {
	PolicyGuard load.PolicyGuard
	PersistPath string
	Providers   []TableProvider
}

// NewRegistry constructs a Registry and loads any persisted table specs from
// opts.PersistPath if the file exists.
func NewRegistry(opts RegistryOptions) (*Registry, error) {
	r := &Registry{
		tables:    make(map[string]ExternalTableSpec),
		providers: make(map[string]TableProvider),
		guard:     opts.PolicyGuard,
		persist:   opts.PersistPath,
	}
	for _, p := range opts.Providers {
		if p != nil {
			r.providers[strings.ToLower(p.Format())] = p
		}
	}
	if r.persist != "" {
		if err := r.loadPersisted(); err != nil {
			return nil, err
		}
	}

	return r, nil
}

// RegisterProvider attaches or replaces a TableProvider for p.Format().
func (r *Registry) RegisterProvider(p TableProvider) {
	if r == nil || p == nil {
		return
	}
	r.mu.Lock()
	r.providers[strings.ToLower(p.Format())] = p
	r.mu.Unlock()
}

// SetPolicyGuard updates the PolicyGuard used to authorize table URIs.
func (r *Registry) SetPolicyGuard(g load.PolicyGuard) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.guard = g
	r.mu.Unlock()
}

// Register validates, authorizes, and stores an external table specification.
func (r *Registry) Register(ctx context.Context, principal auth.KeyInfo, spec ExternalTableSpec) (ExternalTableSpec, error) {
	if err := spec.Validate(); err != nil {
		return ExternalTableSpec{}, err
	}
	spec.Format = spec.NormalizedFormat()

	r.mu.RLock()
	guard := r.guard
	_, hasProvider := r.providers[spec.Format]
	r.mu.RUnlock()

	if !hasProvider {
		return ExternalTableSpec{}, fmt.Errorf("%w: %s", ErrUnsupportedFormat, spec.Format)
	}
	if guard == nil {
		return ExternalTableSpec{}, fmt.Errorf("%w: external table access is not configured", load.ErrForbidden)
	}
	if _, err := guard.AuthorizeSource(ctx, principal, spec.URI); err != nil {
		return ExternalTableSpec{}, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.tables[spec.Name]; exists {
		return ExternalTableSpec{}, fmt.Errorf("%w: %q", ErrTableExists, spec.Name)
	}
	if spec.CreatedAt.IsZero() {
		spec.CreatedAt = time.Now().UTC()
	}
	r.tables[spec.Name] = cloneSpec(spec)
	if err := r.saveLocked(); err != nil {
		delete(r.tables, spec.Name)

		return ExternalTableSpec{}, err
	}

	return cloneSpec(spec), nil
}

// Get returns a registered external table spec by name.
func (r *Registry) Get(name string) (ExternalTableSpec, bool) {
	if r == nil {
		return ExternalTableSpec{}, false
	}
	r.mu.RLock()
	spec, ok := r.tables[name]
	r.mu.RUnlock()
	if !ok {
		return ExternalTableSpec{}, false
	}

	return cloneSpec(spec), true
}

// List returns all registered external tables sorted by name.
func (r *Registry) List() []ExternalTableSpec {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	out := make([]ExternalTableSpec, 0, len(r.tables))
	for _, spec := range r.tables {
		out = append(out, cloneSpec(spec))
	}
	r.mu.RUnlock()
	slices.SortFunc(out, func(a, b ExternalTableSpec) int {
		return strings.Compare(a.Name, b.Name)
	})

	return out
}

// Delete removes a registered external table by name.
func (r *Registry) Delete(name string) error {
	if r == nil {
		return ErrTableNotFound
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	prev, ok := r.tables[name]
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	delete(r.tables, name)
	if err := r.saveLocked(); err != nil {
		r.tables[name] = prev

		return err
	}

	return nil
}

// Resolve resolves either a registered table name (with optional @snapshot=<id>
// time-travel suffix) or a direct external URI (s3://, file://, iceberg://,
// iceberg:rest://) into an exec.ExternalSource. Returns (nil, false, nil) when
// nameOrURI is neither a registered external table nor an external URI so
// callers fall back to local colstore indexes.
func (r *Registry) Resolve(ctx context.Context, principal auth.KeyInfo, nameOrURI string, filter RowFilter) (exec.ExternalSource, bool, error) {
	if r == nil || nameOrURI == "" {
		return nil, false, nil
	}
	baseName, snapID, hasSnap, snapErr := SplitSnapshotSuffix(nameOrURI)

	r.mu.RLock()
	spec, registered := r.tables[nameOrURI]
	if !registered && hasSnap && snapErr == nil {
		if s, ok := r.tables[baseName]; ok {
			spec = cloneSpec(s)
			registered = true
		}
	}
	guard := r.guard
	var provider TableProvider
	if registered {
		provider = r.providers[spec.NormalizedFormat()]
	} else if IsIcebergURI(nameOrURI) {
		provider = r.providers[FormatIceberg]
	} else if IsExternalURI(nameOrURI) {
		provider = r.providers[FormatParquet]
	}
	r.mu.RUnlock()

	if !registered && !IsExternalURI(nameOrURI) {
		return nil, false, nil
	}
	if snapErr != nil {
		return nil, true, fmt.Errorf("%w: %v", ErrInvalidTable, snapErr)
	}
	if registered {
		spec = cloneSpec(spec)
		if hasSnap {
			if spec.Options == nil {
				spec.Options = make(map[string]string, 1)
			}
			spec.Options["snapshot_id"] = strconv.FormatInt(snapID, 10)
		}
	} else {
		format := FormatParquet
		if IsIcebergURI(nameOrURI) {
			format = FormatIceberg
		}
		spec = ExternalTableSpec{
			Name:   nameOrURI,
			URI:    nameOrURI,
			Format: format,
		}
	}
	if guard == nil {
		return nil, true, fmt.Errorf("%w: external table access is not configured", load.ErrForbidden)
	}
	if _, err := guard.AuthorizeSource(ctx, principal, spec.URI); err != nil {
		return nil, true, err
	}
	if provider == nil {
		return nil, true, fmt.Errorf("%w: %s", ErrUnsupportedFormat, spec.NormalizedFormat())
	}
	src, err := provider.OpenTable(ctx, principal, spec, filter)
	if err != nil {
		return nil, true, err
	}

	return src, true, nil
}

func (r *Registry) loadPersisted() error {
	data, err := os.ReadFile(r.persist)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}

		return fmt.Errorf("lake: read external tables registry: %w", err)
	}
	if len(data) == 0 {
		return nil
	}
	var specs []ExternalTableSpec
	if err := json.Unmarshal(data, &specs); err != nil {
		return fmt.Errorf("lake: parse external tables registry: %w", err)
	}
	for _, s := range specs {
		if s.Name != "" {
			r.tables[s.Name] = s
		}
	}

	return nil
}

func (r *Registry) saveLocked() error {
	if r.persist == "" {
		return nil
	}
	specs := make([]ExternalTableSpec, 0, len(r.tables))
	for _, s := range r.tables {
		specs = append(specs, s)
	}
	slices.SortFunc(specs, func(a, b ExternalTableSpec) int {
		return strings.Compare(a.Name, b.Name)
	})
	data, err := json.MarshalIndent(specs, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(r.persist), 0o750); err != nil {
		return err
	}
	tmp := r.persist + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}

	return os.Rename(tmp, r.persist)
}

func cloneSpec(s ExternalTableSpec) ExternalTableSpec {
	cp := s
	if len(s.TimeFields) > 0 {
		cp.TimeFields = append([]string(nil), s.TimeFields...)
	}
	if len(s.Options) > 0 {
		cp.Options = make(map[string]string, len(s.Options))
		for k, v := range s.Options {
			cp.Options[k] = v
		}
	}

	return cp
}
