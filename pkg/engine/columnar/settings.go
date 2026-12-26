package columnar

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

// Settings holds the age policy and the fixed design of an index: the
// fields whose values order its rows, the fields its event times are taken
// from, tried in their order, the span of time whose events its partitions
// keep apart, zero for one partition, whether its parts hold a dictionary
// of their own for the string columns whose values repeat across their
// blocks, and whether the parts that merges write keep lists of the frequent
// words of their large text columns. PartDictionary and WordIndex are nil in
// settings that leave them unset and never in those of an index.
type Settings struct {
	// IndexID is an optional immutable ULID identifying this index on
	// secondary volumes (such as storage.cold_local_dir/indexes/<index_id>)
	// so deleting and recreating an index name never collides.
	IndexID string
	// Retention overrides the server's age limit. Nil inherits it and zero disables it.
	Retention *time.Duration
	// RetentionSize limits committed bytes. Nil leaves the setting unspecified.
	RetentionSize *int64
	// MaxTimeRange overrides the server's query.max_time_range limit for scans
	// reading this index. Nil inherits the server setting and zero disables it.
	MaxTimeRange          *time.Duration
	SortKey               []string
	TimeFields            []string
	Partition             time.Duration
	PartDictionary        *bool
	ZstdDict              *bool
	ZstdDictSize          int
	WordIndex             *bool
	NgramFilter           *bool
	MaxColumns            *int
	FoldIndexedAttributes *bool
}

// clone keeps caller changes out of both the running policy and the
// settings file rewritten by SetRetention.
func (s Settings) clone() Settings {
	s.SortKey = slices.Clone(s.SortKey)
	s.TimeFields = slices.Clone(s.TimeFields)
	s.Retention = copySetting(s.Retention)
	s.RetentionSize = copySetting(s.RetentionSize)
	s.MaxTimeRange = copySetting(s.MaxTimeRange)
	s.PartDictionary = copySetting(s.PartDictionary)
	s.ZstdDict = copySetting(s.ZstdDict)
	s.WordIndex = copySetting(s.WordIndex)
	s.NgramFilter = copySetting(s.NgramFilter)
	s.MaxColumns = copySetting(s.MaxColumns)
	s.FoldIndexedAttributes = copySetting(s.FoldIndexedAttributes)
	return s
}

func copySetting[T any](v *T) *T {
	if v == nil {
		return nil
	}
	return new(*v)
}

// ErrSettings reports settings that an index cannot take.
var ErrSettings = errors.New("columnar: invalid index settings")

// ErrSettingsConflict reports a request for settings that an index that
// exists does not have.
var ErrSettingsConflict = errors.New("columnar: the index exists with other settings")

// Named index presets expand into immutable Settings defaults. Explicit user
// fields on Settings always take precedence over preset values.
const (
	PresetDefault = ""
	PresetTraces  = "traces"
)

// ApplyPreset fills unset fields in s from the named preset. Explicit non-zero
// / non-nil fields in s override preset defaults. Unknown presets return an
// error wrapping ErrSettings.
func ApplyPreset(preset string, s Settings) (Settings, error) {
	switch preset {
	case PresetDefault:
		return s, nil
	case PresetTraces:
		on := true
		defaults := Settings{
			SortKey:               []string{"trace_id"},
			Partition:             6 * time.Hour,
			PartDictionary:        &on,
			ZstdDict:              new(true),
			WordIndex:             &on,
			NgramFilter:           &on,
			FoldIndexedAttributes: &on,
		}
		return s.fill(defaults), nil
	default:
		return Settings{}, fmt.Errorf("%w: unknown preset %q", ErrSettings, preset)
	}
}

type autoCreatePresetKey struct{}

// WithAutoCreatePreset returns a context carrying a preset to apply if an
// append auto-creates a missing index.
func WithAutoCreatePreset(ctx context.Context, preset string) context.Context {
	if preset == "" {
		return ctx
	}
	return context.WithValue(ctx, autoCreatePresetKey{}, preset)
}

func autoCreatePresetFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(autoCreatePresetKey{}).(string)
	return v
}

const (
	// settingsName is the file in the directory of an index that holds its
	// settings.
	settingsName = "settings.json"
	// newSuffix ends the name of the directory of an index being created.
	newSuffix = ".new"
	// maxSettingsFields bounds the paths of a sort key and of time fields.
	maxSettingsFields = 32
	// minPartition and maxPartition bound the span of a partition that a
	// request may set: a shorter one scatters the events over many small
	// parts, a longer one keeps retention from dropping anything.
	minPartition = time.Minute
	maxPartition = 366 * 24 * time.Hour
)

// Validate reports an error, wrapping ErrSettings, unless every field path
// is set, holds no empty segment and no control character and is in its
// list once, each list holds at most 32 paths, and the partition span is
// zero, which leaves it unset, or a minute to 366 days.
func (s Settings) Validate() error {
	if s.Retention != nil && *s.Retention < 0 {
		return fmt.Errorf("%w: retention must not be negative", ErrSettings)
	}
	if s.RetentionSize != nil && *s.RetentionSize < 0 {
		return fmt.Errorf("%w: retention_size must not be negative", ErrSettings)
	}
	if s.MaxTimeRange != nil && *s.MaxTimeRange < 0 {
		return fmt.Errorf("%w: max_time_range must not be negative", ErrSettings)
	}
	for _, list := range []struct {
		name  string
		paths []string
	}{{"sort_key", s.SortKey}, {"time_fields", s.TimeFields}} {
		if len(list.paths) > maxSettingsFields {
			return fmt.Errorf("%w: %s holds %d fields, at most %d are allowed", ErrSettings, list.name, len(list.paths), maxSettingsFields)
		}
		for i, path := range list.paths {
			if err := validPath(path); err != nil {
				return fmt.Errorf("%w: %s field %q %v", ErrSettings, list.name, path, err)
			}
			if slices.Contains(list.paths[:i], path) {
				return fmt.Errorf("%w: %s names %q twice", ErrSettings, list.name, path)
			}
		}
	}
	if s.Partition != 0 && (s.Partition < minPartition || s.Partition > maxPartition) {
		return fmt.Errorf("%w: partition %s is not a span from 1m to 366d", ErrSettings, s.Partition)
	}
	if s.ZstdDictSize != 0 && (s.ZstdDictSize < 32<<10 || s.ZstdDictSize > 112<<10) {
		return fmt.Errorf("%w: zstd_dict_size must be 32 to 112 KiB", ErrSettings)
	}
	if s.MaxColumns != nil && (*s.MaxColumns < shred.MinColumns || *s.MaxColumns > shred.MaxAllowedColumns) {
		return fmt.Errorf("%w: max_columns %d must be between %d and %d", ErrSettings, *s.MaxColumns, shred.MinColumns, shred.MaxAllowedColumns)
	}

	return nil
}

// validPath reports why path cannot name a field.
func validPath(path string) error {
	if path == "" {
		return errors.New("is empty")
	}
	if !utf8.ValidString(path) {
		return errors.New("is not UTF-8")
	}
	for _, segment := range strings.Split(path, ".") {
		if segment == "" {
			return errors.New("has an empty segment")
		}
	}
	if strings.ContainsFunc(path, unicode.IsControl) {
		return errors.New("holds a control character")
	}

	return nil
}

// fill returns the settings with the fields that s leaves unset, a nil
// list, a zero partition, a nil part dictionary or word index, taken from
// defaults.
func (s Settings) fill(defaults Settings) Settings {
	if s.SortKey == nil {
		s.SortKey = defaults.SortKey
	}
	if s.TimeFields == nil {
		s.TimeFields = defaults.TimeFields
	}
	if s.Partition == 0 {
		s.Partition = defaults.Partition
	}
	if s.ZstdDict == nil {
		s.ZstdDict = defaults.ZstdDict
	}
	if s.ZstdDictSize == 0 {
		s.ZstdDictSize = defaults.ZstdDictSize
	}
	if s.PartDictionary == nil {
		s.PartDictionary = defaults.PartDictionary
	}
	if s.WordIndex == nil {
		s.WordIndex = defaults.WordIndex
	}
	if s.NgramFilter == nil {
		s.NgramFilter = defaults.NgramFilter
	}
	if s.MaxColumns == nil {
		s.MaxColumns = defaults.MaxColumns
	}
	if s.FoldIndexedAttributes == nil {
		s.FoldIndexedAttributes = defaults.FoldIndexedAttributes
	}

	return s
}

// conflict names the first setting that want sets and has differs in,
// with the value has holds, or returns "" when they agree in every setting
// that want sets.
func (want Settings) conflict(has Settings) string {
	switch {
	case want.SortKey != nil && !slices.Equal(want.SortKey, has.SortKey):
		return fmt.Sprintf("sort_key %v, not %v", has.SortKey, want.SortKey)
	case want.TimeFields != nil && !slices.Equal(want.TimeFields, has.TimeFields):
		return fmt.Sprintf("time_fields %v, not %v", has.TimeFields, want.TimeFields)
	case want.Retention != nil && (has.Retention == nil || *want.Retention != *has.Retention):
		return "a different retention policy"
	case want.RetentionSize != nil && *want.RetentionSize != has.SizeLimit():
		return fmt.Sprintf("retention_size %d, not %d", has.SizeLimit(), *want.RetentionSize)
	case want.MaxTimeRange != nil && (has.MaxTimeRange == nil || *want.MaxTimeRange != *has.MaxTimeRange):
		return "a different max_time_range policy"
	case want.Partition != 0 && want.Partition != has.Partition:
		return fmt.Sprintf("partition %s, not %s", has.Partition, want.Partition)
	case want.ZstdDict != nil && *want.ZstdDict != has.ZstdDictEnabled():
		return "a different zstd_dict setting"
	case want.ZstdDictSize != 0 && want.ZstdDictSize != has.EffectiveZstdDictSize():
		return "a different zstd_dict_size setting"
	case want.PartDictionary != nil && *want.PartDictionary != has.partDictionary():
		return fmt.Sprintf("part_dictionary %t, not %t", has.partDictionary(), *want.PartDictionary)
	case want.WordIndex != nil && *want.WordIndex != has.wordIndex():
		return fmt.Sprintf("word_index %t, not %t", has.wordIndex(), *want.WordIndex)
	case want.NgramFilter != nil && *want.NgramFilter != has.ngramFilter():
		return fmt.Sprintf("ngram_filter %t, not %t", has.ngramFilter(), *want.NgramFilter)
	case want.MaxColumns != nil && *want.MaxColumns != has.EffectiveMaxColumns():
		return fmt.Sprintf("max_columns %d, not %d", has.EffectiveMaxColumns(), *want.MaxColumns)
	case want.FoldIndexedAttributes != nil && *want.FoldIndexedAttributes != has.foldIndexedAttributes():
		return fmt.Sprintf("fold_indexed_attributes %t, not %t", has.foldIndexedAttributes(), *want.FoldIndexedAttributes)
	}

	return ""
}

// EffectiveRetention resolves the age policy independently of both size limits.
func (s Settings) EffectiveRetention(fallback time.Duration) time.Duration {
	if s.Retention != nil {
		return *s.Retention
	}
	return fallback
}

// SizeLimit returns the index retention limit in bytes, or zero if unlimited.
func (s Settings) SizeLimit() int64 {
	if s.RetentionSize == nil {
		return 0
	}
	return *s.RetentionSize
}

// ZstdDictEnabled reports whether compactions may train blob dictionaries.
func (s Settings) ZstdDictEnabled() bool { return s.ZstdDict != nil && *s.ZstdDict }

// EffectiveZstdDictSize returns the target dictionary size in bytes.
func (s Settings) EffectiveZstdDictSize() int {
	if s.ZstdDictSize == 0 {
		return 64 << 10
	}
	return s.ZstdDictSize
}

// partDictionary reports whether the settings ask for part dictionaries.
func (s Settings) partDictionary() bool { return s.PartDictionary != nil && *s.PartDictionary }

// wordIndex reports whether the settings keep lists of words, as settings
// that leave it unset do.
func (s Settings) wordIndex() bool { return s.WordIndex == nil || *s.WordIndex }

// ngramFilter reports whether the settings keep per-block n-gram filters, as
// settings that leave it unset do.
func (s Settings) ngramFilter() bool { return s.NgramFilter == nil || *s.NgramFilter }

// EffectiveMaxColumns returns the per-batch column limit of s, defaulting to
// shred.DefaultMaxColumns when unset.
func (s Settings) EffectiveMaxColumns() int {
	if s.MaxColumns != nil && *s.MaxColumns > 0 {
		return *s.MaxColumns
	}

	return shred.DefaultMaxColumns
}

func (s Settings) foldIndexedAttributes() bool {
	return s.FoldIndexedAttributes != nil && *s.FoldIndexedAttributes
}

// storeSettings returns the settings that store options give an index.
func storeSettings(o colstore.StoreOptions) Settings {
	wordIndex := !o.Part.NoWordIndex
	ngramFilter := !o.Part.NoNgramFilter
	s := Settings{SortKey: slices.Clone(o.SortKey), Partition: max(o.Partition, 0), PartDictionary: &o.Part.Dictionary,
		WordIndex: &wordIndex, NgramFilter: &ngramFilter}
	if o.Part.ZstdDict {
		s.ZstdDict = new(true)
	}
	s.ZstdDictSize = o.Part.ZstdDictSize
	if o.MaxColumns > 0 && o.MaxColumns != shred.DefaultMaxColumns {
		mc := o.MaxColumns
		s.MaxColumns = &mc
	}
	if o.FoldIndexedAttributes {
		on := true
		s.FoldIndexedAttributes = &on
	}
	if o.TimeField != "" {
		s.TimeFields = append(s.TimeFields, o.TimeField)
	}
	s.TimeFields = append(s.TimeFields, o.TimeFields...)
	if s.SortKey == nil {
		s.SortKey = []string{}
	}
	if s.TimeFields == nil {
		s.TimeFields = []string{}
	}

	return s
}

// options returns base with the design of an index set to s.
func (s Settings) options(base colstore.StoreOptions) colstore.StoreOptions {
	base.SortKey, base.TimeField, base.TimeFields, base.Partition = s.SortKey, "", s.TimeFields, s.Partition
	base.Part.ZstdDict, base.Part.ZstdDictSize = s.ZstdDictEnabled(), s.ZstdDictSize
	base.Part.Dictionary, base.Part.NoWordIndex, base.Part.NoNgramFilter = s.partDictionary(), !s.wordIndex(), !s.ngramFilter()
	if s.MaxColumns != nil {
		base.MaxColumns = *s.MaxColumns
	}
	if s.FoldIndexedAttributes != nil {
		base.FoldIndexedAttributes = *s.FoldIndexedAttributes
	}

	return base
}

// settingsFile is the form of the settings file. A file without
// part_dictionary is that of an index without part dictionaries, and one
// without word_index or ngram_filter that of an index with lists of words
// and n-gram filters, as those made before the settings have.
type settingsFile struct {
	IndexID               string   `json:"index_id,omitempty"`
	Retention             *string  `json:"retention,omitempty"`
	RetentionSize         *int64   `json:"retention_size,omitempty"`
	MaxTimeRange          *string  `json:"max_time_range,omitempty"`
	SortKey               []string `json:"sort_key"`
	TimeFields            []string `json:"time_fields"`
	Partition             string   `json:"partition"`
	PartDictionary        bool     `json:"part_dictionary"`
	ZstdDict              *bool    `json:"zstd_dict,omitempty"`
	ZstdDictSize          int      `json:"zstd_dict_size,omitempty"`
	WordIndex             *bool    `json:"word_index,omitempty"`
	NgramFilter           *bool    `json:"ngram_filter,omitempty"`
	MaxColumns            *int     `json:"max_columns,omitempty"`
	FoldIndexedAttributes *bool    `json:"fold_indexed_attributes,omitempty"`
}

func decodeSettingsJSON(data []byte) (Settings, error) {
	var f settingsFile
	if err := json.Unmarshal(data, &f); err != nil {
		return Settings{}, fmt.Errorf("%s: %w", settingsName, err)
	}
	partition, err := time.ParseDuration(f.Partition)
	if err != nil {
		return Settings{}, fmt.Errorf("%s: partition: %w", settingsName, err)
	}
	wordIndex := f.WordIndex == nil || *f.WordIndex
	ngramFilter := f.NgramFilter == nil || *f.NgramFilter
	if f.ZstdDictSize != 0 && (f.ZstdDictSize < 32<<10 || f.ZstdDictSize > 112<<10) {
		return Settings{}, fmt.Errorf("%s: invalid zstd_dict_size", settingsName)
	}
	if f.MaxColumns != nil && (*f.MaxColumns < shred.MinColumns || *f.MaxColumns > shred.MaxAllowedColumns) {
		return Settings{}, fmt.Errorf("%s: invalid max_columns %d", settingsName, *f.MaxColumns)
	}
	if f.RetentionSize != nil && *f.RetentionSize < 0 {
		return Settings{}, fmt.Errorf("%s: negative retention_size", settingsName)
	}
	s := Settings{IndexID: f.IndexID, RetentionSize: f.RetentionSize, SortKey: f.SortKey, TimeFields: f.TimeFields, Partition: partition, PartDictionary: &f.PartDictionary, ZstdDict: f.ZstdDict, ZstdDictSize: f.ZstdDictSize,
		WordIndex: &wordIndex, NgramFilter: &ngramFilter, MaxColumns: f.MaxColumns, FoldIndexedAttributes: f.FoldIndexedAttributes}
	if f.Retention != nil {
		d, err := time.ParseDuration(*f.Retention)
		if err != nil || d < 0 {
			return Settings{}, fmt.Errorf("%s: invalid retention %q", settingsName, *f.Retention)
		}
		s.Retention = &d
	}
	if f.MaxTimeRange != nil {
		d, err := time.ParseDuration(*f.MaxTimeRange)
		if err != nil || d < 0 {
			return Settings{}, fmt.Errorf("%s: invalid max_time_range %q", settingsName, *f.MaxTimeRange)
		}
		s.MaxTimeRange = &d
	}
	if s.SortKey == nil {
		s.SortKey = []string{}
	}
	if s.TimeFields == nil {
		s.TimeFields = []string{}
	}

	return s, nil
}

func encodeSettingsJSON(s Settings) ([]byte, error) {
	wordIndex := s.wordIndex()
	ngramFilter := s.ngramFilter()
	file := settingsFile{
		IndexID:       s.IndexID,
		RetentionSize: s.RetentionSize,
		SortKey:       s.SortKey, TimeFields: s.TimeFields, Partition: s.Partition.String(),
		PartDictionary: s.partDictionary(), ZstdDict: s.ZstdDict, ZstdDictSize: s.ZstdDictSize, WordIndex: &wordIndex, NgramFilter: &ngramFilter,
		MaxColumns: s.MaxColumns, FoldIndexedAttributes: s.FoldIndexedAttributes,
	}
	if s.Retention != nil {
		span := s.Retention.String()
		file.Retention = &span
	}
	if s.MaxTimeRange != nil {
		span := s.MaxTimeRange.String()
		file.MaxTimeRange = &span
	}

	return json.MarshalIndent(file, "", "  ")
}

// readSettings reads the settings of the index in dir.
func readSettings(dir string) (Settings, error) {
	data, err := os.ReadFile(filepath.Join(dir, settingsName))
	if errors.Is(err, os.ErrNotExist) {
		return Settings{}, fmt.Errorf("%s holds no %s and is not an index", dir, settingsName)
	}
	if err != nil {
		return Settings{}, err
	}

	return decodeSettingsJSON(data)
}

// makeIndexDir publishes the settings and an optional first load in one
// rename. A failed or empty load leaves no index to open after a restart.
func makeIndexDir(root *os.Root, index string, s Settings, load func(string) (bool, error)) (bool, error) {
	aside := "." + index + newSuffix
	if err := root.Mkdir(aside, 0o755); err != nil {
		return false, err
	}
	if load != nil {
		if kept, err := load(filepath.Join(root.Name(), aside)); err != nil || !kept {
			return false, errors.Join(err, root.RemoveAll(aside))
		}
	}
	if _, err := writeSettings(root, aside, s); err != nil {
		return false, errors.Join(err, root.RemoveAll(aside))
	}
	if err := root.Rename(aside, index); err != nil {
		return false, errors.Join(err, root.RemoveAll(aside))
	}

	return true, syncDir(root, ".")
}

// writeSettings reports whether the rename published the new settings.
// After publication readers must see the new policy even if directory sync fails.
func writeSettings(root *os.Root, dir string, s Settings) (bool, error) {
	data, err := encodeSettingsJSON(s)
	if err != nil {
		return false, err
	}
	name := filepath.Join(dir, settingsName)
	tmp := name + ".tmp"
	// The name is reserved for this writer. Discard a previous interrupted update.
	if err := root.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return false, err
	}
	_, err = f.Write(append(data, '\n'))
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err == nil {
		err = root.Rename(tmp, name)
	}
	if err != nil {
		return false, errors.Join(err, root.Remove(tmp))
	}
	return true, syncDir(root, dir)
}

func syncDir(root *os.Root, path string) error {
	d, err := root.Open(path)
	if err != nil {
		return err
	}

	return errors.Join(d.Sync(), d.Close())
}
