package kafkaproto

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"sync"
	"time"
	"unsafe"

	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

const (
	recordBatchBodyPrefix = 49 // leaderEpoch(4)+magic(1)+crc(4)+attr(2)+lastDelta(4)+baseTS(8)+maxTS(8)+pid(8)+pepoch(2)+baseSeq(4)+count(4)
	maxDecompressedBatch  = 64 << 20

	codecNone   = 0
	codecGzip   = 1
	codecSnappy = 2
	codecLZ4    = 3
	codecZstd   = 4
)

var (
	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)
	xerialSnappyHdr = []byte{0x82, 'S', 'N', 'A', 'P', 'P', 'Y', 0x00}

	zstdDecOnce sync.Once
	zstdDec     *zstd.Decoder
)

func sharedZstdDecoder() *zstd.Decoder {
	zstdDecOnce.Do(func() {
		zstdDec, _ = zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(0),
			zstd.WithDecoderMaxMemory(maxDecompressedBatch),
		)
	})

	return zstdDec
}

// Header is a Kafka Record v2 key/value header.
type Header struct {
	Key   string
	Value []byte
}

// Record is one decoded or outgoing Kafka message.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Timestamp time.Time
	Key       []byte
	Value     []byte
	Headers   []Header
}

// EncodeRecordBatch encodes records into a Kafka RecordBatch v2 (magic == 2)
// frame with Castagnoli CRC32C protection.
func EncodeRecordBatch(records []Record, now time.Time) []byte {
	if now.IsZero() {
		now = time.Now()
	}
	baseTS := now.UnixMilli()
	maxTS := baseTS
	if len(records) > 0 && !records[0].Timestamp.IsZero() {
		baseTS = records[0].Timestamp.UnixMilli()
		maxTS = baseTS
	}

	var recBuf WireEncoder
	var body WireEncoder
	for i := range records {
		rec := &records[i]
		ts := baseTS
		if !rec.Timestamp.IsZero() {
			ts = rec.Timestamp.UnixMilli()
		}
		if ts > maxTS {
			maxTS = ts
		}

		body.Reset()
		body.Int8(0) // record attributes
		body.Varint(ts - baseTS)
		body.Varint(int64(i))
		if rec.Key == nil {
			body.Varint(-1)
		} else {
			body.Varint(int64(len(rec.Key)))
			body.Buf = append(body.Buf, rec.Key...)
		}
		if rec.Value == nil {
			body.Varint(-1)
		} else {
			body.Varint(int64(len(rec.Value)))
			body.Buf = append(body.Buf, rec.Value...)
		}
		body.Varint(int64(len(rec.Headers)))
		for _, h := range rec.Headers {
			body.Varint(int64(len(h.Key)))
			body.Buf = append(body.Buf, h.Key...)
			if h.Value == nil {
				body.Varint(-1)
			} else {
				body.Varint(int64(len(h.Value)))
				body.Buf = append(body.Buf, h.Value...)
			}
		}

		recBuf.Varint(int64(len(body.Buf)))
		recBuf.Buf = append(recBuf.Buf, body.Buf...)
	}

	lastDelta := int32(max(len(records)-1, 0))
	batchLen := recordBatchBodyPrefix + len(recBuf.Buf)

	var out WireEncoder
	out.Buf = make([]byte, 0, 12+batchLen)
	out.Int64(0) // baseOffset
	out.Int32(int32(batchLen))
	out.Int32(0) // partitionLeaderEpoch
	out.Int8(2)  // magic = 2
	crcPos := len(out.Buf)
	out.Uint32(0) // placeholder for CRC32C
	attrPos := len(out.Buf)
	out.Int16(0) // attributes: uncompressed, timestamp CreateTime
	out.Int32(lastDelta)
	out.Int64(baseTS)
	out.Int64(maxTS)
	out.Int64(-1) // producerId
	out.Int16(-1) // producerEpoch
	out.Int32(-1) // baseSequence
	out.Int32(int32(len(records)))
	out.Buf = append(out.Buf, recBuf.Buf...)

	crc := crc32.Checksum(out.Buf[attrPos:], castagnoliTable)
	binary.BigEndian.PutUint32(out.Buf[crcPos:crcPos+4], crc)

	return out.Buf
}

// DecodeRecordStream decodes zero or more RecordBatch v2 (or legacy v0/v1
// MessageSet) frames from a Fetch partition payload, filtering out records
// below minOffset and control batches. Trailing partial frames (caused by
// Fetch MaxBytes truncation) are ignored once at least one batch has been read.
func DecodeRecordStream(data []byte, topic string, partition int32, minOffset int64) ([]Record, error) {
	var out []Record
	pos := 0
	batchesRead := 0

	for pos < len(data) {
		// Minimum header for magic inspection: baseOffset(8) + size(4) + 5 bytes = 17 bytes.
		if len(data)-pos < 17 {
			if batchesRead > 0 {
				break
			}

			return nil, fmt.Errorf("%w: truncated record header (%d bytes)", ErrProtocolFrame, len(data)-pos)
		}

		baseOffset := int64(binary.BigEndian.Uint64(data[pos : pos+8]))
		frameLen := int(int32(binary.BigEndian.Uint32(data[pos+8 : pos+12])))
		if frameLen <= 0 {
			if batchesRead > 0 {
				break
			}

			return nil, fmt.Errorf("%w: non-positive record batch length %d", ErrProtocolFrame, frameLen)
		}
		if pos+12+frameLen > len(data) {
			if batchesRead > 0 {
				// Normal Kafka Fetch MaxBytes mid-batch truncation.
				break
			}

			return nil, fmt.Errorf("%w: record batch length %d exceeds fetch buffer %d", ErrProtocolFrame, frameLen, len(data)-pos-12)
		}

		magic := data[pos+16]
		frame := data[pos+12 : pos+12+frameLen]
		pos += 12 + frameLen
		batchesRead++

		if magic == 2 {
			var err error
			out, err = decodeRecordBatchV2(out, baseOffset, frame, topic, partition, minOffset)
			if err != nil {
				return nil, err
			}
		} else if magic == 0 || magic == 1 {
			rec, ok, err := decodeLegacyMessage(baseOffset, magic, frame, topic, partition, minOffset)
			if err != nil {
				return nil, err
			}
			if ok {
				out = append(out, rec)
			}
		} else {
			return nil, fmt.Errorf("%w: unsupported record magic %d", ErrProtocolFrame, magic)
		}
	}

	return out, nil
}

func decodeRecordBatchV2(dst []Record, baseOffset int64, frame []byte, topic string, partition int32, minOffset int64) ([]Record, error) {
	if len(frame) < recordBatchBodyPrefix {
		return nil, fmt.Errorf("%w: v2 batch frame too short (%d bytes)", ErrProtocolFrame, len(frame))
	}
	wantCRC := binary.BigEndian.Uint32(frame[5:9])
	gotCRC := crc32.Checksum(frame[9:], castagnoliTable)
	if gotCRC != wantCRC {
		return nil, fmt.Errorf("%w: record batch crc32c mismatch (got %08x, want %08x)", ErrProtocolFrame, gotCRC, wantCRC)
	}

	attrs := int16(binary.BigEndian.Uint16(frame[9:11]))
	isControl := (attrs & 0x20) != 0
	if isControl {
		// Transaction commit/abort control marker; contains no user records.
		return dst, nil
	}

	baseTS := int64(binary.BigEndian.Uint64(frame[15:23]))
	count := int(int32(binary.BigEndian.Uint32(frame[45:49])))
	if count <= 0 {
		return dst, nil
	}

	codec := int(attrs & 0x07)
	recordsPayload, err := decompressBatchRecords(codec, frame[49:])
	if err != nil {
		return nil, err
	}

	lastOffsetDelta := int64(int32(binary.BigEndian.Uint32(frame[11:15])))
	allBelowMin := minOffset > baseOffset && lastOffsetDelta >= 0 && baseOffset+lastOffsetDelta < minOffset

	// Ensure record slices own an immutable backing buffer independent of the
	// caller's reusable network read buffer with at most 1 batch-level allocation
	// (0 extra allocations when decompressBatchRecords already allocated a fresh buffer).
	ownedPayload := recordsPayload
	if codec == codecNone && !allBelowMin {
		ownedPayload = bytes.Clone(recordsPayload)
	}

	if !allBelowMin && cap(dst)-len(dst) < count {
		grown := make([]Record, len(dst), len(dst)+count)
		copy(grown, dst)
		dst = grown
	}

	var hdrSlab []Header
	dec := NewWireDecoder(ownedPayload)
	for range count {
		recLen := int(dec.Varint())
		if dec.Err() != nil || recLen < 0 {
			return nil, fmt.Errorf("%w: invalid record length", ErrProtocolFrame)
		}
		recBytes, ok := dec.take(recLen)
		if !ok {
			return nil, ErrProtocolFrame
		}

		rd := NewWireDecoder(recBytes)
		_ = rd.Int8() // record attributes
		tsDelta := rd.Varint()
		offDelta := rd.Varint()
		absOffset := baseOffset + offDelta
		keep := absOffset >= minOffset

		keyLen := int(rd.Varint())
		var key []byte
		if keyLen >= 0 {
			kb, ok := rd.take(keyLen)
			if !ok {
				return nil, ErrProtocolFrame
			}
			if keep {
				key = kb[:len(kb):len(kb)]
			}
		}

		valLen := int(rd.Varint())
		var val []byte
		if valLen >= 0 {
			vb, ok := rd.take(valLen)
			if !ok {
				return nil, ErrProtocolFrame
			}
			if keep {
				val = vb[:len(vb):len(vb)]
			}
		}

		hdrCount := int(rd.Varint())
		if rd.Err() != nil || hdrCount < 0 || hdrCount > 4096 {
			return nil, ErrProtocolFrame
		}
		var hdrs []Header
		if hdrCount > 0 {
			if keep {
				if cap(hdrSlab)-len(hdrSlab) < hdrCount {
					hdrSlab = make([]Header, 0, max(count, hdrCount))
				}
				hdrStart := len(hdrSlab)
				for range hdrCount {
					hkLen := int(rd.Varint())
					if hkLen < 0 {
						return nil, ErrProtocolFrame
					}
					hkb, ok := rd.take(hkLen)
					if !ok {
						return nil, ErrProtocolFrame
					}
					hvLen := int(rd.Varint())
					var hvb []byte
					if hvLen >= 0 {
						rawV, ok := rd.take(hvLen)
						if !ok {
							return nil, ErrProtocolFrame
						}
						hvb = rawV[:len(rawV):len(rawV)]
					}
					var hKey string
					if len(hkb) > 0 {
						hKey = unsafe.String(unsafe.SliceData(hkb), len(hkb))
					}
					hdrSlab = append(hdrSlab, Header{Key: hKey, Value: hvb})
				}
				hdrs = hdrSlab[hdrStart:len(hdrSlab):len(hdrSlab)]
			} else {
				for range hdrCount {
					hkLen := int(rd.Varint())
					if hkLen < 0 {
						return nil, ErrProtocolFrame
					}
					if _, ok := rd.take(hkLen); !ok {
						return nil, ErrProtocolFrame
					}
					hvLen := int(rd.Varint())
					if hvLen >= 0 {
						if _, ok := rd.take(hvLen); !ok {
							return nil, ErrProtocolFrame
						}
					}
				}
			}
		}
		if rd.Err() != nil {
			return nil, rd.Err()
		}
		if !keep {
			continue
		}

		dst = append(dst, Record{
			Topic:     topic,
			Partition: partition,
			Offset:    absOffset,
			Timestamp: time.UnixMilli(baseTS + tsDelta).UTC(),
			Key:       key,
			Value:     val,
			Headers:   hdrs,
		})
	}

	return dst, nil
}

func decodeLegacyMessage(offset int64, magic byte, frame []byte, topic string, partition int32, minOffset int64) (Record, bool, error) {
	if offset < minOffset {
		return Record{}, false, nil
	}
	// Legacy MessageSet frame: crc(4) + magic(1) + attributes(1) + [timestamp(8) if magic==1] + key(bytes) + value(bytes).
	minLen := 14
	if magic == 1 {
		minLen = 22
	}
	if len(frame) < minLen {
		return Record{}, false, ErrProtocolFrame
	}
	if crc32.ChecksumIEEE(frame[4:]) != binary.BigEndian.Uint32(frame[:4]) {
		return Record{}, false, fmt.Errorf("%w: legacy message crc32 mismatch", ErrProtocolFrame)
	}
	d := NewWireDecoder(frame[6:])
	var ts time.Time
	if magic == 1 {
		ts = time.UnixMilli(d.Int64()).UTC()
	}
	key := bytes.Clone(d.Bytes())
	val := bytes.Clone(d.Bytes())
	if d.Err() != nil {
		return Record{}, false, d.Err()
	}

	return Record{
		Topic:     topic,
		Partition: partition,
		Offset:    offset,
		Timestamp: ts,
		Key:       key,
		Value:     val,
	}, true, nil
}

func decompressBatchRecords(codec int, payload []byte) ([]byte, error) {
	switch codec {
	case codecNone:
		return payload, nil
	case codecGzip:
		gr, err := gzip.NewReader(bytes.NewReader(payload))
		if err != nil {
			return nil, fmt.Errorf("kafkaproto gzip init: %w", err)
		}
		defer func() { _ = gr.Close() }()

		return io.ReadAll(io.LimitReader(gr, maxDecompressedBatch))
	case codecSnappy:
		return decodeKafkaSnappy(payload)
	case codecLZ4:
		lr := lz4.NewReader(bytes.NewReader(payload))

		return io.ReadAll(io.LimitReader(lr, maxDecompressedBatch))
	case codecZstd:
		return sharedZstdDecoder().DecodeAll(payload, nil)
	default:
		return nil, fmt.Errorf("kafkaproto: unsupported compression codec %d", codec)
	}
}

func decodeKafkaSnappy(src []byte) ([]byte, error) {
	// Java Xerial Snappy framing: 8-byte magic + version(4) + compat(4) + [chunkLen(4) + chunk]...
	if len(src) >= 16 && bytes.Equal(src[:8], xerialSnappyHdr) {
		var out []byte
		pos := 16
		for pos < len(src) {
			if pos+4 > len(src) {
				return nil, fmt.Errorf("%w: truncated xerial snappy chunk header", ErrProtocolFrame)
			}
			cLen := int(binary.BigEndian.Uint32(src[pos : pos+4]))
			pos += 4
			if cLen < 0 || pos+cLen > len(src) {
				return nil, fmt.Errorf("%w: invalid xerial snappy chunk length %d", ErrProtocolFrame, cLen)
			}
			chunk, err := snappy.Decode(nil, src[pos:pos+cLen])
			if err != nil {
				return nil, fmt.Errorf("kafkaproto xerial snappy decode: %w", err)
			}
			if len(out)+len(chunk) > maxDecompressedBatch {
				return nil, fmt.Errorf("kafkaproto snappy batch exceeds %d bytes", maxDecompressedBatch)
			}
			out = append(out, chunk...)
			pos += cLen
		}

		return out, nil
	}

	return snappy.Decode(nil, src)
}
