package catalog

import (
	"bytes"
	"fmt"
	"math"
	"reflect"
)

// A v2/v3 manifest list must identify its partition spec. Do not silently
// interpret absent IDs as the (potentially unpartitioned) spec zero.
func manifestPartitionSpecID(record map[string]any) int32 {
	if id, ok := record["partition_spec_id"].(int32); ok && id >= 0 {
		return id
	}
	return -1
}

// Equality deletes are global only when their declared partition spec is
// unpartitioned (zero fields, or all void transforms). Otherwise both the spec ID and the entire tuple must match. Unknown
// or incomplete metadata cannot establish applicability and must fail closed.
func equalityDeletePartitionMatches(deleteSpecID int32, deleteTuple map[string]any, dataSpecID int32, dataTuple map[string]any, fields []string, known bool, unpartitioned bool) (bool, error) {
	if deleteSpecID < 0 || !known {
		return false, fmt.Errorf("unknown equality delete partition spec %d", deleteSpecID)
	}
	if invalidPartitionTuple(deleteTuple) || len(deleteTuple) != len(fields) {
		return false, fmt.Errorf("incomplete equality delete partition tuple for spec %d", deleteSpecID)
	}
	for _, field := range fields {
		if _, ok := deleteTuple[field]; !ok {
			return false, fmt.Errorf("missing equality delete partition field %q", field)
		}
	}
	if unpartitioned {
		for _, field := range fields {
			if deleteTuple[field] != nil {
				return false, fmt.Errorf("non-null void partition field %q", field)
			}
		}
		return true, nil
	}
	if dataSpecID < 0 {
		return false, fmt.Errorf("missing data file partition spec ID")
	}
	if dataSpecID != deleteSpecID {
		return false, nil
	}
	if invalidPartitionTuple(dataTuple) || len(dataTuple) != len(fields) {
		return false, fmt.Errorf("incomplete data file partition tuple for spec %d", dataSpecID)
	}
	equal := true
	for _, field := range fields {
		v, ok := dataTuple[field]
		if !ok {
			return false, fmt.Errorf("missing data file partition field %q", field)
		}
		dv := deleteTuple[field]
		if dv != nil && v != nil {
			a, isDecimalA := dv.(partitionDecimal)
			b, isDecimalB := v.(partitionDecimal)
			if isDecimalA != isDecimalB || isDecimalA && a.scale != b.scale {
				return false, fmt.Errorf("incompatible decimal partition field %q", field)
			}
		}
		if !partitionValueEqual(dv, v) {
			equal = false
		}
	}
	return equal, nil
}

// Iceberg partition equality uses canonical IEEE floating-point bits (NaNs
// compare equal, but positive and negative zero are distinct), and retains the
// Avro value types rather than comparing their formatted representations.
func partitionValueEqual(a, b any) bool {
	switch av := a.(type) {
	case int32:
		switch bv := b.(type) {
		case int32:
			return av == bv
		case int64:
			return int64(av) == bv
		default:
			return false
		}
	case int64:
		switch bv := b.(type) {
		case int32:
			return av == int64(bv)
		case int64:
			return av == bv
		default:
			return false
		}
	case float32:
		switch bv := b.(type) {
		case float32:
			return math.Float32bits(av) == math.Float32bits(bv) || math.IsNaN(float64(av)) && math.IsNaN(float64(bv))
		case float64:
			return partitionValueEqual(float64(av), bv)
		default:
			return false
		}
	case float64:
		switch bv := b.(type) {
		case float32:
			return partitionValueEqual(av, float64(bv))
		case float64:
			return math.Float64bits(av) == math.Float64bits(bv) || math.IsNaN(av) && math.IsNaN(bv)
		default:
			return false
		}
	case []byte:
		bv, ok := b.([]byte)
		return ok && bytes.Equal(av, bv)
	default:
		return reflect.DeepEqual(a, b)
	}
}

// Modern Iceberg specs remove partition fields; upgraded v1 specs may retain
// void transforms instead. The reference implementation treats all-void specs
// as unpartitioned too. Retain the complete tuple for validation.
type equalityPartitionSpec struct {
	fields        []string
	fieldNameByID map[int32]string
	unpartitioned bool
}

func equalitySpecFromFields(fields []icebergPartitionFieldRaw) equalityPartitionSpec {
	spec := equalityPartitionSpec{fields: make([]string, len(fields)), fieldNameByID: make(map[int32]string, len(fields)), unpartitioned: true}
	for i, f := range fields {
		spec.fields[i] = f.Name
		spec.fieldNameByID[f.FieldID] = f.Name
		if f.Transform != "void" {
			spec.unpartitioned = false
		}
	}
	return spec
}

func equalitySpecFromParsed(spec PartitionSpec) equalityPartitionSpec {
	fields := make([]icebergPartitionFieldRaw, len(spec.Fields))
	for i, f := range spec.Fields {
		fields[i] = icebergPartitionFieldRaw{Name: f.Name, FieldID: f.FieldID, Transform: f.Transform}
	}
	return equalitySpecFromFields(fields)
}

// Avro permits encoded names for Iceberg partition fields. Prefer the actual
// Avro field ID, and never interpret a different ID as the same partition
// field just because the encoded name is the same. Partitioned manifests
// without field IDs cannot establish the partition scope.
func manifestPartitionFields(schema *avroSchema) map[string]avroField {
	fieldSchema := func(record *avroSchema, name string) *avroSchema {
		if record == nil || record.Kind != avroRecord {
			return nil
		}
		for _, f := range record.Fields {
			if f.Name == name {
				return f.Schema
			}
		}
		return nil
	}
	partition := fieldSchema(fieldSchema(schema, "data_file"), "partition")
	if partition == nil || partition.Kind != avroRecord {
		return nil
	}
	fields := make(map[string]avroField, len(partition.Fields))
	for _, field := range partition.Fields {
		fields[field.Name] = field
	}
	return fields
}

// Avro represents a decimal as a big-endian signed two's-complement integer.
// A valid precision promotion can change the width of fixed without changing
// the numeric value. Remove redundant sign extension only for logical decimal;
// preserve binary/fixed bytes exactly. Scale is part of the representation.
type partitionDecimal struct {
	scale  int32
	signed string
}

func normalizePartitionDecimal(value any, scale int32) (partitionDecimal, bool) {
	raw, ok := value.([]byte)
	if !ok || len(raw) == 0 || scale < 0 {
		return partitionDecimal{}, false
	}
	for len(raw) > 1 && ((raw[0] == 0 && raw[1]&0x80 == 0) || (raw[0] == 0xff && raw[1]&0x80 != 0)) {
		raw = raw[1:]
	}
	return partitionDecimal{scale: scale, signed: string(raw)}, true
}

type invalidPartitionMarker struct{}

func invalidPartitionTuple(tuple map[string]any) bool {
	_, invalid := tuple[""].(invalidPartitionMarker)
	return invalid
}

func (s equalityPartitionSpec) resolveTuple(raw map[string]any, avroFields map[string]avroField) map[string]any {
	if len(raw) == 0 {
		return raw
	}
	// Preserve an invalid non-empty tuple as a sentinel. Returning nil could
	// incorrectly turn malformed metadata into a valid unpartitioned tuple.
	invalid := func() map[string]any { return map[string]any{"": invalidPartitionMarker{}} }
	out := make(map[string]any, len(raw))
	for k, v := range raw {
		field, ok := avroFields[k]
		if !ok || !field.HasFieldID {
			return invalid()
		}
		name, found := s.fieldNameByID[field.FieldID]
		if !found {
			return invalid()
		}
		schema := field.Schema
		if schema.Kind == avroUnion {
			for _, branch := range schema.Branches {
				if branch.Kind != avroNull {
					schema = branch
					break
				}
			}
		}
		if schema.Decimal && v != nil {
			decimal, ok := normalizePartitionDecimal(v, schema.DecimalScale)
			if !ok {
				return invalid()
			}
			v = decimal
		}
		if _, duplicate := out[name]; duplicate {
			return invalid()
		}
		out[name] = v
	}
	return out
}
