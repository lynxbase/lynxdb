package sysdb

import (
	"fmt"
	"slices"
	"sync"
)

// Registry stores declarative TableSpec definitions keyed by normalized table name.
type Registry struct {
	mu    sync.RWMutex
	specs map[string]TableSpec
	order []string
}

// NewRegistry creates an empty system table Registry.
func NewRegistry() *Registry {
	return &Registry{
		specs: make(map[string]TableSpec),
	}
}

// Register validates and adds spec to r, returning an error if invalid or already registered.
func (r *Registry) Register(spec TableSpec) error {
	if err := spec.Validate(); err != nil {
		return err
	}
	short := NormalizeName(spec.Name)
	spec.Name = short
	spec.Columns = slices.Clone(spec.Columns)
	if spec.Profile != nil {
		prof := *spec.Profile
		prof.SortKey = slices.Clone(prof.SortKey)
		spec.Profile = &prof
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.specs[short]; exists {
		return fmt.Errorf("sysdb: table %q already registered", short)
	}
	r.specs[short] = spec
	r.order = append(r.order, short)

	return nil
}

// MustRegister registers spec and panics if validation fails or the name is already registered.
func (r *Registry) MustRegister(spec TableSpec) {
	if err := r.Register(spec); err != nil {
		panic(err)
	}
}

// Lookup returns the TableSpec for name (accepting either "memory" or "system.memory").
func (r *Registry) Lookup(name string) (TableSpec, bool) {
	if r == nil {
		return TableSpec{}, false
	}
	short := NormalizeName(name)
	r.mu.RLock()
	spec, ok := r.specs[short]
	r.mu.RUnlock()

	return spec, ok
}

// List returns all registered TableSpecs in deterministic registration order.
func (r *Registry) List() []TableSpec {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]TableSpec, len(r.order))
	for i, name := range r.order {
		out[i] = r.specs[name]
	}

	return out
}

// FullNames returns sorted "system.<name>" identifiers for all registered tables.
func (r *Registry) FullNames() []string {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	out := make([]string, len(r.order))
	for i, name := range r.order {
		out[i] = NamespacePrefix + name
	}
	r.mu.RUnlock()
	slices.Sort(out)

	return out
}
