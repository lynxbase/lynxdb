package catalog

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"strings"
	"sync"

	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
)

// Minimal zero-dependency Apache Avro Object Container File (OCF) reader and
// writer dedicated to Apache Iceberg v2/v3 manifest lists and manifest files.
// Avoiding heavyweight Arrow/Avro SDKs keeps binary growth well below 1.5 MiB.

var (
	avroOCFMagic = [4]byte{'O', 'b', 'j', 0x01}

	avroZstdOnce sync.Once
	avroZstdEnc  *zstd.Encoder
	avroZstdDec  *zstd.Decoder
)

const maxAvroBlockBytes = 64 << 20 // 64 MiB safety ceiling per Avro block

func avroZstd() (*zstd.Encoder, *zstd.Decoder) {
	avroZstdOnce.Do(func() {
		avroZstdEnc, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderCRC(false))
		avroZstdDec, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(maxAvroBlockBytes))
	})

	return avroZstdEnc, avroZstdDec
}

type avroTypeKind uint8

const (
	avroNull avroTypeKind = iota
	avroBoolean
	avroInt
	avroLong
	avroFloat
	avroDouble
	avroBytes
	avroString
	avroRecord
	avroEnum
	avroArray
	avroMap
	avroUnion
	avroFixed
)

type avroField struct {
	Name       string
	Schema     *avroSchema
	FieldID    int32
	HasFieldID bool
}

type avroSchema struct {
	Kind         avroTypeKind
	Name         string
	Fields       []avroField
	Items        *avroSchema
	Values       *avroSchema
	Branches     []*avroSchema
	Symbols      []string
	FixedSize    int
	Decimal      bool
	DecimalScale int32
}

func parseAvroSchema(raw any, named map[string]*avroSchema) (*avroSchema, error) {
	return parseAvroSchemaNS(raw, named, "")
}

func parseAvroSchemaNS(raw any, named map[string]*avroSchema, parentNS string) (*avroSchema, error) {
	switch v := raw.(type) {
	case string:
		return parseAvroPrimitiveOrRef(v, named, parentNS)
	case []any:
		branches := make([]*avroSchema, len(v))
		for i, b := range v {
			bs, err := parseAvroSchemaNS(b, named, parentNS)
			if err != nil {
				return nil, err
			}
			branches[i] = bs
		}

		return &avroSchema{Kind: avroUnion, Branches: branches}, nil
	case map[string]any:
		t, _ := v["type"].(string)
		switch t {
		case "record":
			name, _ := v["name"].(string)
			ns, hasNS := v["namespace"].(string)
			if !hasNS {
				ns = parentNS
			}
			fullName := name
			effectiveNS := ns
			if idx := strings.LastIndexByte(name, '.'); idx >= 0 {
				effectiveNS = name[:idx]
			} else if ns != "" && name != "" {
				fullName = ns + "." + name
			}
			rec := &avroSchema{Kind: avroRecord, Name: fullName}
			if fullName != "" {
				named[fullName] = rec
			}
			if name != "" {
				named[name] = rec
			}
			rawFields, _ := v["fields"].([]any)
			rec.Fields = make([]avroField, len(rawFields))
			for i, rf := range rawFields {
				fm, ok := rf.(map[string]any)
				if !ok {
					return nil, fmt.Errorf("avro: invalid record field")
				}
				fn, _ := fm["name"].(string)
				fs, err := parseAvroSchemaNS(fm["type"], named, effectiveNS)
				if err != nil {
					return nil, fmt.Errorf("avro: field %q: %w", fn, err)
				}
				rec.Fields[i] = avroField{Name: fn, Schema: fs}
				if id, ok := fm["field-id"].(float64); ok && id >= 0 && id <= math.MaxInt32 && math.Trunc(id) == id {
					rec.Fields[i].FieldID = int32(id)
					rec.Fields[i].HasFieldID = true
				}
			}

			return rec, nil
		case "array":
			items, err := parseAvroSchemaNS(v["items"], named, parentNS)
			if err != nil {
				return nil, err
			}

			return &avroSchema{Kind: avroArray, Items: items}, nil
		case "map":
			vals, err := parseAvroSchemaNS(v["values"], named, parentNS)
			if err != nil {
				return nil, err
			}

			return &avroSchema{Kind: avroMap, Values: vals}, nil
		case "enum":
			name, _ := v["name"].(string)
			ns, hasNS := v["namespace"].(string)
			if !hasNS {
				ns = parentNS
			}
			fullName := name
			if ns != "" && name != "" && !strings.ContainsRune(name, '.') {
				fullName = ns + "." + name
			}
			rawSyms, _ := v["symbols"].([]any)
			syms := make([]string, len(rawSyms))
			for i, s := range rawSyms {
				syms[i], _ = s.(string)
			}
			es := &avroSchema{Kind: avroEnum, Name: fullName, Symbols: syms}
			if fullName != "" {
				named[fullName] = es
			}
			if name != "" {
				named[name] = es
			}

			return es, nil
		case "fixed":
			name, _ := v["name"].(string)
			ns, hasNS := v["namespace"].(string)
			if !hasNS {
				ns = parentNS
			}
			fullName := name
			if ns != "" && name != "" && !strings.ContainsRune(name, '.') {
				fullName = ns + "." + name
			}
			szF, _ := v["size"].(float64)
			fs := &avroSchema{Kind: avroFixed, Name: fullName, FixedSize: int(szF)}
			setAvroDecimal(fs, v)
			if fullName != "" {
				named[fullName] = fs
			}
			if name != "" {
				named[name] = fs
			}

			return fs, nil
		default:
			if t != "" {
				schema, err := parseAvroPrimitiveOrRef(t, named, parentNS)
				if err == nil && v["logicalType"] == "decimal" {
					copySchema := *schema
					setAvroDecimal(&copySchema, v)
					schema = &copySchema
				}
				return schema, err
			}
			// Nested schema object with non-string "type" (e.g. union/record).
			return parseAvroSchemaNS(v["type"], named, parentNS)
		}
	default:
		return nil, fmt.Errorf("avro: unsupported schema node %T", raw)
	}
}

// Keep logical decimal annotations while decoding the Avro physical values
// unchanged. Decimal matching needs the scale and the fact that fixed/bytes
// is a signed integer representation, not an arbitrary binary value.
func setAvroDecimal(schema *avroSchema, raw map[string]any) {
	if raw["logicalType"] != "decimal" {
		return
	}
	schema.Decimal = true
	if value, exists := raw["scale"]; exists {
		scale, ok := value.(float64)
		if !ok || scale < 0 || scale > math.MaxInt32 || math.Trunc(scale) != scale {
			schema.DecimalScale = -1
			return
		}
		schema.DecimalScale = int32(scale)
	}
}

func parseAvroPrimitiveOrRef(name string, named map[string]*avroSchema, parentNS string) (*avroSchema, error) {
	switch name {
	case "null":
		return &avroSchema{Kind: avroNull}, nil
	case "boolean":
		return &avroSchema{Kind: avroBoolean}, nil
	case "int":
		return &avroSchema{Kind: avroInt}, nil
	case "long":
		return &avroSchema{Kind: avroLong}, nil
	case "float":
		return &avroSchema{Kind: avroFloat}, nil
	case "double":
		return &avroSchema{Kind: avroDouble}, nil
	case "bytes":
		return &avroSchema{Kind: avroBytes}, nil
	case "string":
		return &avroSchema{Kind: avroString}, nil
	default:
		if ref, ok := named[name]; ok {
			return ref, nil
		}
		if parentNS != "" && !strings.ContainsRune(name, '.') {
			if ref, ok := named[parentNS+"."+name]; ok {
				return ref, nil
			}
		}

		return nil, fmt.Errorf("avro: unknown type %q", name)
	}
}

type avroReader struct {
	buf []byte
	pos int
}

func (r *avroReader) remaining() int { return len(r.buf) - r.pos }

func (r *avroReader) readByte() (byte, error) {
	if r.pos >= len(r.buf) {
		return 0, io.ErrUnexpectedEOF
	}
	b := r.buf[r.pos]
	r.pos++

	return b, nil
}

func (r *avroReader) readBytes(n int) ([]byte, error) {
	if n < 0 || n > r.remaining() {
		return nil, io.ErrUnexpectedEOF
	}
	b := r.buf[r.pos : r.pos+n]
	r.pos += n

	return b, nil
}

// readLong reads a zigzag-encoded Avro int/long.
func (r *avroReader) readLong() (int64, error) {
	v, n := binary.Varint(r.buf[r.pos:])
	if n <= 0 {
		return 0, io.ErrUnexpectedEOF
	}
	r.pos += n

	return v, nil
}

func (r *avroReader) readString() (string, error) {
	n, err := r.readLong()
	if err != nil {
		return "", err
	}
	if n < 0 || n > maxAvroBlockBytes {
		return "", fmt.Errorf("avro: invalid string length %d", n)
	}
	b, err := r.readBytes(int(n))
	if err != nil {
		return "", err
	}

	return string(b), nil
}

func (r *avroReader) readValue(s *avroSchema) (any, error) {
	switch s.Kind {
	case avroNull:
		return nil, nil
	case avroBoolean:
		b, err := r.readByte()
		if err != nil {
			return nil, err
		}

		return b != 0, nil
	case avroInt:
		v, err := r.readLong()
		if err != nil {
			return nil, err
		}

		return int32(v), nil
	case avroLong:
		return r.readLong()
	case avroFloat:
		b, err := r.readBytes(4)
		if err != nil {
			return nil, err
		}

		return math.Float32frombits(binary.LittleEndian.Uint32(b)), nil
	case avroDouble:
		b, err := r.readBytes(8)
		if err != nil {
			return nil, err
		}

		return math.Float64frombits(binary.LittleEndian.Uint64(b)), nil
	case avroBytes:
		n, err := r.readLong()
		if err != nil {
			return nil, err
		}
		if n < 0 || n > maxAvroBlockBytes {
			return nil, fmt.Errorf("avro: invalid bytes length %d", n)
		}
		b, err := r.readBytes(int(n))
		if err != nil {
			return nil, err
		}

		return bytes.Clone(b), nil
	case avroString:
		return r.readString()
	case avroFixed:
		b, err := r.readBytes(s.FixedSize)
		if err != nil {
			return nil, err
		}

		return bytes.Clone(b), nil
	case avroEnum:
		idx, err := r.readLong()
		if err != nil {
			return nil, err
		}
		if idx < 0 || int(idx) >= len(s.Symbols) {
			return nil, fmt.Errorf("avro: enum index %d out of range", idx)
		}

		return s.Symbols[idx], nil
	case avroRecord:
		rec := make(map[string]any, len(s.Fields))
		for _, f := range s.Fields {
			val, err := r.readValue(f.Schema)
			if err != nil {
				return nil, fmt.Errorf("avro: record field %q: %w", f.Name, err)
			}
			rec[f.Name] = val
		}

		return rec, nil
	case avroArray:
		var items []any
		for {
			cnt, err := r.readLong()
			if err != nil {
				return nil, err
			}
			if cnt == 0 {
				break
			}
			if cnt < 0 {
				cnt = -cnt
				if _, err := r.readLong(); err != nil { // optional byte size
					return nil, err
				}
			}
			if cnt > 1<<20 {
				return nil, fmt.Errorf("avro: array block count %d too large", cnt)
			}
			for range cnt {
				val, err := r.readValue(s.Items)
				if err != nil {
					return nil, err
				}
				items = append(items, val)
			}
		}

		return items, nil
	case avroMap:
		m := make(map[string]any)
		for {
			cnt, err := r.readLong()
			if err != nil {
				return nil, err
			}
			if cnt == 0 {
				break
			}
			if cnt < 0 {
				cnt = -cnt
				if _, err := r.readLong(); err != nil {
					return nil, err
				}
			}
			if cnt > 1<<20 {
				return nil, fmt.Errorf("avro: map block count %d too large", cnt)
			}
			for range cnt {
				k, err := r.readString()
				if err != nil {
					return nil, err
				}
				val, err := r.readValue(s.Values)
				if err != nil {
					return nil, err
				}
				m[k] = val
			}
		}

		return m, nil
	case avroUnion:
		idx, err := r.readLong()
		if err != nil {
			return nil, err
		}
		if idx < 0 || int(idx) >= len(s.Branches) {
			return nil, fmt.Errorf("avro: union branch %d out of range", idx)
		}

		return r.readValue(s.Branches[idx])
	default:
		return nil, fmt.Errorf("avro: unknown schema kind %d", s.Kind)
	}
}

// decodeAvroOCF decodes all records from an Avro Object Container File.
func decodeAvroOCF(data []byte) (meta map[string][]byte, records []map[string]any, err error) {
	return decodeAvroOCFWithSchema(data, nil)
}

// Read partition logical-type and field-ID information from the same parsed
// schema used for the Avro records, without parsing the manifest twice.
func decodeAvroOCFWithSchema(data []byte, schemaOut **avroSchema) (meta map[string][]byte, records []map[string]any, err error) {
	if len(data) < 4+16 || !bytes.Equal(data[:4], avroOCFMagic[:]) {
		return nil, nil, errors.New("avro: invalid OCF magic")
	}
	r := &avroReader{buf: data, pos: 4}

	// Read header metadata map<bytes>.
	meta = make(map[string][]byte)
	for {
		cnt, err := r.readLong()
		if err != nil {
			return nil, nil, fmt.Errorf("avro: read header meta count: %w", err)
		}
		if cnt == 0 {
			break
		}
		if cnt < 0 {
			cnt = -cnt
			if _, err := r.readLong(); err != nil {
				return nil, nil, err
			}
		}
		for range cnt {
			k, err := r.readString()
			if err != nil {
				return nil, nil, err
			}
			vLen, err := r.readLong()
			if err != nil || vLen < 0 || vLen > maxAvroBlockBytes {
				return nil, nil, fmt.Errorf("avro: invalid header meta value len %d", vLen)
			}
			vb, err := r.readBytes(int(vLen))
			if err != nil {
				return nil, nil, err
			}
			meta[k] = bytes.Clone(vb)
		}
	}

	syncMarker, err := r.readBytes(16)
	if err != nil {
		return nil, nil, fmt.Errorf("avro: read sync marker: %w", err)
	}

	schemaRaw, ok := meta["avro.schema"]
	if !ok {
		return nil, nil, errors.New("avro: missing avro.schema header")
	}
	var schemaJSON any
	if err := json.Unmarshal(schemaRaw, &schemaJSON); err != nil {
		return nil, nil, fmt.Errorf("avro: parse avro.schema: %w", err)
	}
	schema, err := parseAvroSchema(schemaJSON, make(map[string]*avroSchema))
	if err != nil {
		return nil, nil, err
	}
	if schemaOut != nil {
		*schemaOut = schema
	}

	codec := string(meta["avro.codec"])
	if codec == "" {
		codec = "null"
	}

	for r.remaining() > 0 {
		objCount, err := r.readLong()
		if err != nil {
			return nil, nil, fmt.Errorf("avro: read block count: %w", err)
		}
		blockBytes, err := r.readLong()
		if err != nil {
			return nil, nil, fmt.Errorf("avro: read block size: %w", err)
		}
		if objCount < 0 || blockBytes < 0 || blockBytes > maxAvroBlockBytes {
			return nil, nil, fmt.Errorf("avro: invalid block header count=%d bytes=%d", objCount, blockBytes)
		}
		rawBlock, err := r.readBytes(int(blockBytes))
		if err != nil {
			return nil, nil, fmt.Errorf("avro: read block payload: %w", err)
		}
		marker, err := r.readBytes(16)
		if err != nil || !bytes.Equal(marker, syncMarker) {
			return nil, nil, errors.New("avro: sync marker mismatch")
		}

		decodedBlock, err := decompressAvroBlock(codec, rawBlock)
		if err != nil {
			return nil, nil, err
		}
		br := &avroReader{buf: decodedBlock}
		for range objCount {
			val, err := br.readValue(schema)
			if err != nil {
				return nil, nil, err
			}
			rec, ok := val.(map[string]any)
			if !ok {
				return nil, nil, fmt.Errorf("avro: expected record, got %T", val)
			}
			records = append(records, rec)
		}
	}

	return meta, records, nil
}

func decompressAvroBlock(codec string, payload []byte) ([]byte, error) {
	switch codec {
	case "null", "":
		return payload, nil
	case "deflate":
		fr := flate.NewReader(bytes.NewReader(payload))
		defer fr.Close()
		out, err := io.ReadAll(io.LimitReader(fr, maxAvroBlockBytes+1))
		if err != nil {
			return nil, fmt.Errorf("avro: deflate decode: %w", err)
		}
		if len(out) > maxAvroBlockBytes {
			return nil, errors.New("avro: deflated block exceeds safety ceiling")
		}

		return out, nil
	case "snappy":
		// Per Avro 1.11 spec: snappy block is compressed bytes followed by
		// 4-byte big-endian IEEE CRC-32 of the uncompressed block.
		if len(payload) < 4 {
			return nil, errors.New("avro: truncated snappy block")
		}
		compressed := payload[:len(payload)-4]
		wantCRC := binary.BigEndian.Uint32(payload[len(payload)-4:])
		decLen, err := snappy.DecodedLen(compressed)
		if err != nil {
			return nil, fmt.Errorf("avro: snappy decoded length: %w", err)
		}
		if decLen < 0 || decLen > maxAvroBlockBytes {
			return nil, errors.New("avro: snappy block exceeds safety ceiling")
		}
		out, err := snappy.Decode(make([]byte, decLen), compressed)
		if err != nil {
			return nil, fmt.Errorf("avro: snappy decode: %w", err)
		}
		if gotCRC := crc32.ChecksumIEEE(out); gotCRC != wantCRC {
			return nil, fmt.Errorf("avro: snappy crc32 mismatch got %#x want %#x", gotCRC, wantCRC)
		}

		return out, nil
	case "zstd", "zstandard":
		_, dec := avroZstd()
		out, err := dec.DecodeAll(payload, nil)
		if err != nil {
			return nil, fmt.Errorf("avro: zstd decode: %w", err)
		}

		return out, nil
	default:
		return nil, fmt.Errorf("avro: unsupported codec %q", codec)
	}
}

// encodeAvroOCF encodes records under schemaJSON into an Avro Object Container
// File (using null or deflate codec). Used by Iceberg catalog tests and tooling.
func encodeAvroOCF(schemaJSON string, codec string, records []map[string]any) ([]byte, error) {
	var parsed any
	if err := json.Unmarshal([]byte(schemaJSON), &parsed); err != nil {
		return nil, err
	}
	schema, err := parseAvroSchema(parsed, make(map[string]*avroSchema))
	if err != nil {
		return nil, err
	}
	if codec == "" {
		codec = "null"
	}

	var blockBuf []byte
	for _, rec := range records {
		var err error
		blockBuf, err = appendAvroValue(blockBuf, schema, rec)
		if err != nil {
			return nil, err
		}
	}

	var payload []byte
	switch codec {
	case "null":
		payload = blockBuf
	case "deflate":
		var cb bytes.Buffer
		fw, err := flate.NewWriter(&cb, flate.DefaultCompression)
		if err != nil {
			return nil, err
		}
		if _, err := fw.Write(blockBuf); err != nil {
			return nil, err
		}
		if err := fw.Close(); err != nil {
			return nil, err
		}
		payload = cb.Bytes()
	case "snappy":
		comp := snappy.Encode(nil, blockBuf)
		payload = binary.BigEndian.AppendUint32(comp, crc32.ChecksumIEEE(blockBuf))
	case "zstd":
		enc, _ := avroZstd()
		payload = enc.EncodeAll(blockBuf, nil)
	default:
		return nil, fmt.Errorf("avro: unsupported encode codec %q", codec)
	}

	syncMarker := [16]byte{0x4c, 0x59, 0x4e, 0x58, 0x41, 0x56, 0x52, 0x4f, 1, 2, 3, 4, 5, 6, 7, 8}
	var out []byte
	out = append(out, avroOCFMagic[:]...)
	// Header metadata map: 2 entries ("avro.schema", "avro.codec").
	out = binary.AppendVarint(out, 2)
	out = appendAvroString(out, "avro.schema")
	out = appendAvroBytes(out, []byte(schemaJSON))
	out = appendAvroString(out, "avro.codec")
	out = appendAvroBytes(out, []byte(codec))
	out = binary.AppendVarint(out, 0) // end map
	out = append(out, syncMarker[:]...)

	if len(records) > 0 {
		out = binary.AppendVarint(out, int64(len(records)))
		out = binary.AppendVarint(out, int64(len(payload)))
		out = append(out, payload...)
		out = append(out, syncMarker[:]...)
	}

	return out, nil
}

func appendAvroString(dst []byte, s string) []byte {
	dst = binary.AppendVarint(dst, int64(len(s)))

	return append(dst, s...)
}

func appendAvroBytes(dst []byte, b []byte) []byte {
	dst = binary.AppendVarint(dst, int64(len(b)))

	return append(dst, b...)
}

func appendAvroValue(dst []byte, s *avroSchema, val any) ([]byte, error) {
	switch s.Kind {
	case avroNull:
		return dst, nil
	case avroBoolean:
		b, _ := val.(bool)
		if b {
			return append(dst, 1), nil
		}

		return append(dst, 0), nil
	case avroInt:
		return binary.AppendVarint(dst, toInt64(val)), nil
	case avroLong:
		return binary.AppendVarint(dst, toInt64(val)), nil
	case avroFloat:
		var f float32
		switch x := val.(type) {
		case float32:
			f = x
		case float64:
			f = float32(x)
		}
		var b [4]byte
		binary.LittleEndian.PutUint32(b[:], math.Float32bits(f))

		return append(dst, b[:]...), nil
	case avroDouble:
		var f float64
		switch x := val.(type) {
		case float64:
			f = x
		case float32:
			f = float64(x)
		}
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], math.Float64bits(f))

		return append(dst, b[:]...), nil
	case avroBytes:
		b, _ := val.([]byte)

		return appendAvroBytes(dst, b), nil
	case avroString:
		str, _ := val.(string)

		return appendAvroString(dst, str), nil
	case avroFixed:
		b, _ := val.([]byte)
		if len(b) != s.FixedSize {
			return nil, fmt.Errorf("avro: fixed len %d != %d", len(b), s.FixedSize)
		}

		return append(dst, b...), nil
	case avroRecord:
		rec, _ := val.(map[string]any)
		var err error
		for _, f := range s.Fields {
			dst, err = appendAvroValue(dst, f.Schema, rec[f.Name])
			if err != nil {
				return nil, err
			}
		}

		return dst, nil
	case avroArray:
		var items []any
		switch x := val.(type) {
		case []any:
			items = x
		case []int32:
			items = make([]any, len(x))
			for i, v := range x {
				items[i] = v
			}
		case []int64:
			items = make([]any, len(x))
			for i, v := range x {
				items[i] = v
			}
		}
		if len(items) > 0 {
			dst = binary.AppendVarint(dst, int64(len(items)))
			var err error
			for _, it := range items {
				dst, err = appendAvroValue(dst, s.Items, it)
				if err != nil {
					return nil, err
				}
			}
		}

		return binary.AppendVarint(dst, 0), nil
	case avroMap:
		m, _ := val.(map[string]any)
		if len(m) > 0 {
			dst = binary.AppendVarint(dst, int64(len(m)))
			var err error
			for k, v := range m {
				dst = appendAvroString(dst, k)
				dst, err = appendAvroValue(dst, s.Values, v)
				if err != nil {
					return nil, err
				}
			}
		}

		return binary.AppendVarint(dst, 0), nil
	case avroUnion:
		if val == nil {
			for i, b := range s.Branches {
				if b.Kind == avroNull {
					return binary.AppendVarint(dst, int64(i)), nil
				}
			}

			return nil, errors.New("avro: nil value for non-nullable union")
		}
		for i, b := range s.Branches {
			if b.Kind != avroNull {
				dst = binary.AppendVarint(dst, int64(i))

				return appendAvroValue(dst, b, val)
			}
		}

		return nil, errors.New("avro: no non-null branch in union")
	default:
		return nil, fmt.Errorf("avro: unsupported encode kind %d", s.Kind)
	}
}

func toInt64(v any) int64 {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int32:
		return int64(x)
	case int64:
		return x
	case uint32:
		return int64(x)
	case uint64:
		return int64(x)
	case float64:
		return int64(x)
	default:
		return 0
	}
}
