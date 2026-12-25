// Package kafkaproto implements a zero-external-dependency Apache Kafka binary
// wire-protocol consumer group and DLQ producer client supporting TLS, SASL
// (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512), RecordBatch v2 compression codecs
// (Gzip, Snappy, LZ4, Zstd), manual offset commits, and cooperative partition
// pause/resume.
package kafkaproto

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Kafka API keys used by the Lake Indexer consumer group and DLQ producer.
const (
	APIProduce          int16 = 0
	APIFetch            int16 = 1
	APIListOffsets      int16 = 2
	APIMetadata         int16 = 3
	APIOffsetCommit     int16 = 8
	APIOffsetFetch      int16 = 9
	APIFindCoordinator  int16 = 10
	APIJoinGroup        int16 = 11
	APIHeartbeat        int16 = 12
	APILeaveGroup       int16 = 13
	APISyncGroup        int16 = 14
	APISaslHandshake    int16 = 17
	APIApiVersions      int16 = 18
	APISaslAuthenticate int16 = 36
)

// Kafka protocol error codes.
const (
	ErrCodeNone                     int16 = 0
	ErrCodeOffsetOutOfRange         int16 = 1
	ErrCodeUnknownTopicOrPart       int16 = 3
	ErrCodeLeaderNotAvailable       int16 = 5
	ErrCodeNotLeaderOrFollower      int16 = 6
	ErrCodeRequestTimedOut          int16 = 7
	ErrCodeCoordinatorLoadInProg    int16 = 14
	ErrCodeCoordinatorNotAvailable  int16 = 15
	ErrCodeNotCoordinator           int16 = 16
	ErrCodeIllegalGeneration        int16 = 22
	ErrCodeInconsistentGroupProto   int16 = 23
	ErrCodeUnknownMemberID          int16 = 25
	ErrCodeInvalidSessionTimeout    int16 = 26
	ErrCodeRebalanceInProgress      int16 = 27
	ErrCodeTopicAuthorizationFailed int16 = 29
	ErrCodeGroupAuthorizationFailed int16 = 30
	ErrCodeSaslAuthenticationFailed int16 = 58
)

// ErrProtocolFrame reports a malformed or truncated Kafka wire frame.
var ErrProtocolFrame = errors.New("kafkaproto: invalid wire frame")

// BrokerError wraps a non-zero Kafka protocol error code.
type BrokerError struct {
	Op   string
	Code int16
	Msg  string
}

func (e *BrokerError) Error() string {
	name := errorCodeName(e.Code)
	if e.Msg != "" {
		return fmt.Sprintf("kafka %s error %d (%s): %s", e.Op, e.Code, name, e.Msg)
	}

	return fmt.Sprintf("kafka %s error %d (%s)", e.Op, e.Code, name)
}

// IsRebalanceCode reports whether code requires re-joining the consumer group.
func IsRebalanceCode(code int16) bool {
	return code == ErrCodeRebalanceInProgress ||
		code == ErrCodeIllegalGeneration ||
		code == ErrCodeUnknownMemberID
}

// IsCoordinatorMoveCode reports whether code requires re-discovering the group coordinator.
func IsCoordinatorMoveCode(code int16) bool {
	return code == ErrCodeCoordinatorNotAvailable ||
		code == ErrCodeCoordinatorLoadInProg ||
		code == ErrCodeNotCoordinator
}

// IsAuthError reports whether err is a terminal Kafka authorization or authentication failure.
func IsAuthError(err error) bool {
	var be *BrokerError
	if errors.As(err, &be) {
		return be.Code == ErrCodeSaslAuthenticationFailed ||
			be.Code == ErrCodeTopicAuthorizationFailed ||
			be.Code == ErrCodeGroupAuthorizationFailed
	}

	return false
}

func errorCodeName(code int16) string {
	switch code {
	case ErrCodeNone:
		return "NONE"
	case ErrCodeOffsetOutOfRange:
		return "OFFSET_OUT_OF_RANGE"
	case ErrCodeUnknownTopicOrPart:
		return "UNKNOWN_TOPIC_OR_PARTITION"
	case ErrCodeLeaderNotAvailable:
		return "LEADER_NOT_AVAILABLE"
	case ErrCodeNotLeaderOrFollower:
		return "NOT_LEADER_OR_FOLLOWER"
	case ErrCodeRequestTimedOut:
		return "REQUEST_TIMED_OUT"
	case ErrCodeCoordinatorLoadInProg:
		return "COORDINATOR_LOAD_IN_PROGRESS"
	case ErrCodeCoordinatorNotAvailable:
		return "COORDINATOR_NOT_AVAILABLE"
	case ErrCodeNotCoordinator:
		return "NOT_COORDINATOR"
	case ErrCodeIllegalGeneration:
		return "ILLEGAL_GENERATION"
	case ErrCodeInconsistentGroupProto:
		return "INCONSISTENT_GROUP_PROTOCOL"
	case ErrCodeUnknownMemberID:
		return "UNKNOWN_MEMBER_ID"
	case ErrCodeInvalidSessionTimeout:
		return "INVALID_SESSION_TIMEOUT"
	case ErrCodeRebalanceInProgress:
		return "REBALANCE_IN_PROGRESS"
	case ErrCodeTopicAuthorizationFailed:
		return "TOPIC_AUTHORIZATION_FAILED"
	case ErrCodeGroupAuthorizationFailed:
		return "GROUP_AUTHORIZATION_FAILED"
	case ErrCodeSaslAuthenticationFailed:
		return "SASL_AUTHENTICATION_FAILED"
	default:
		return "BROKER_ERROR"
	}
}

// WireEncoder encodes big-endian Kafka protocol frames and zigzag varints.
type WireEncoder struct {
	Buf []byte
}

func (e *WireEncoder) Reset() { e.Buf = e.Buf[:0] }

func (e *WireEncoder) Int8(v int8) {
	e.Buf = append(e.Buf, byte(v))
}

func (e *WireEncoder) Int16(v int16) {
	e.Buf = binary.BigEndian.AppendUint16(e.Buf, uint16(v))
}

func (e *WireEncoder) Int32(v int32) {
	e.Buf = binary.BigEndian.AppendUint32(e.Buf, uint32(v))
}

func (e *WireEncoder) Uint32(v uint32) {
	e.Buf = binary.BigEndian.AppendUint32(e.Buf, v)
}

func (e *WireEncoder) Int64(v int64) {
	e.Buf = binary.BigEndian.AppendUint64(e.Buf, uint64(v))
}

func (e *WireEncoder) String(s string) {
	e.Int16(int16(len(s)))
	e.Buf = append(e.Buf, s...)
}

func (e *WireEncoder) NullableString(s *string) {
	if s == nil {
		e.Int16(-1)

		return
	}
	e.String(*s)
}

func (e *WireEncoder) Bytes(b []byte) {
	e.Int32(int32(len(b)))
	e.Buf = append(e.Buf, b...)
}

func (e *WireEncoder) NullableBytes(b []byte) {
	if b == nil {
		e.Int32(-1)

		return
	}
	e.Bytes(b)
}

func (e *WireEncoder) Varint(v int64) {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutVarint(tmp[:], v)
	e.Buf = append(e.Buf, tmp[:n]...)
}

// WireDecoder decodes big-endian Kafka protocol frames and zigzag varints.
type WireDecoder struct {
	buf []byte
	off int
	err error
}

func NewWireDecoder(b []byte) WireDecoder {
	return WireDecoder{buf: b}
}

func (d *WireDecoder) Remaining() int { return len(d.buf) - d.off }
func (d *WireDecoder) Err() error     { return d.err }

func (d *WireDecoder) take(n int) ([]byte, bool) {
	if d.err != nil {
		return nil, false
	}
	if n < 0 || d.off+n > len(d.buf) {
		d.err = ErrProtocolFrame
		d.off = len(d.buf)

		return nil, false
	}
	out := d.buf[d.off : d.off+n]
	d.off += n

	return out, true
}

func (d *WireDecoder) Int8() int8 {
	b, ok := d.take(1)
	if !ok {
		return 0
	}

	return int8(b[0])
}

func (d *WireDecoder) Int16() int16 {
	b, ok := d.take(2)
	if !ok {
		return 0
	}

	return int16(binary.BigEndian.Uint16(b))
}

func (d *WireDecoder) Int32() int32 {
	b, ok := d.take(4)
	if !ok {
		return 0
	}

	return int32(binary.BigEndian.Uint32(b))
}

func (d *WireDecoder) Uint32() uint32 {
	b, ok := d.take(4)
	if !ok {
		return 0
	}

	return binary.BigEndian.Uint32(b)
}

func (d *WireDecoder) Int64() int64 {
	b, ok := d.take(8)
	if !ok {
		return 0
	}

	return int64(binary.BigEndian.Uint64(b))
}

func (d *WireDecoder) String() string {
	ln := int(d.Int16())
	if d.err != nil {
		return ""
	}
	if ln < 0 {
		d.err = ErrProtocolFrame
		d.off = len(d.buf)

		return ""
	}
	b, ok := d.take(ln)
	if !ok {
		return ""
	}

	return string(b)
}

func (d *WireDecoder) NullableString() string {
	ln := int(d.Int16())
	if d.err != nil || ln <= 0 {
		if ln < -1 {
			d.err = ErrProtocolFrame
			d.off = len(d.buf)
		}

		return ""
	}
	b, ok := d.take(ln)
	if !ok {
		return ""
	}

	return string(b)
}

func (d *WireDecoder) Bytes() []byte {
	ln := int(d.Int32())
	if d.err != nil {
		return nil
	}
	if ln < 0 {
		if ln == -1 {
			return nil
		}
		d.err = ErrProtocolFrame
		d.off = len(d.buf)

		return nil
	}
	b, ok := d.take(ln)
	if !ok {
		return nil
	}

	return b
}

func (d *WireDecoder) Varint() int64 {
	var ux uint64
	for s := uint(0); s < 70 && d.off < len(d.buf); s += 7 {
		b := d.buf[d.off]
		d.off++
		ux |= uint64(b&0x7f) << s
		if b < 0x80 {
			if s == 63 && b > 1 {
				break
			}

			return int64(ux>>1) ^ -int64(ux&1)
		}
	}
	d.err = ErrProtocolFrame
	d.off = len(d.buf)

	return 0
}
