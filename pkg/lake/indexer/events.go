package indexer

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// Supported canonical object event formats for SQS and Kafka consumers.
const (
	EventFormatAuto              = "auto"
	EventFormatAWSEventBridge    = "aws_eventbridge"
	EventFormatAWSS3Notification = "aws_s3_notification"
	EventFormatLynxDBV1          = "lynxdb_v1"

	LynxDBEventSchemaV1 = "lynxdb.lake.object.v1"
)

// ErrMalformedEvent indicates that a queue message payload could not be parsed
// according to the configured event format and should be treated as a poison pill.
var ErrMalformedEvent = errors.New("indexer: malformed lake object event")

// DecodedObjectEvent represents one normalized object notification extracted
// from an EventBridge, S3 Notification, or lynxdb_v1 envelope.
type DecodedObjectEvent struct {
	SourceURI   string
	Bucket      string
	Key         string
	Size        int64
	HasSize     bool
	ETag        string
	IcebergMeta *IcebergFileMeta
	Ignored     bool
}

// DecodeEventPayload decodes raw JSON according to format ("auto",
// "aws_eventbridge", "aws_s3_notification", or "lynxdb_v1").
func DecodeEventPayload(raw []byte, format string) ([]DecodedObjectEvent, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("%w: empty payload", ErrMalformedEvent)
	}

	switch format {
	case "", EventFormatAuto:
		return decodeAutoPayload(trimmed)
	case EventFormatAWSEventBridge:
		return decodeEventBridgePayload(trimmed)
	case EventFormatAWSS3Notification:
		return decodeS3NotificationPayload(trimmed)
	case EventFormatLynxDBV1:
		return decodeLynxDBV1Payload(trimmed)
	default:
		switch strings.ToLower(strings.TrimSpace(format)) {
		case "", EventFormatAuto:
			return decodeAutoPayload(trimmed)
		case EventFormatAWSEventBridge:
			return decodeEventBridgePayload(trimmed)
		case EventFormatAWSS3Notification:
			return decodeS3NotificationPayload(trimmed)
		case EventFormatLynxDBV1:
			return decodeLynxDBV1Payload(trimmed)
		default:
			return nil, fmt.Errorf("%w: unsupported event format %q", ErrMalformedEvent, format)
		}
	}
}

// autoEventEnvelope unifies lynxdb_v1, AWS EventBridge, AWS S3 Notification,
// and SNS wrapper fields so format="auto" unmarshals each JSON message in a
// single pass without allocating intermediate json.RawMessage buffers.
type autoEventEnvelope struct {
	// lynxdb_v1
	Schema    string               `json:"schema"`
	Event     string               `json:"event"`
	SourceURI string               `json:"source_uri"`
	Size      *int64               `json:"size,omitempty"`
	ETag      string               `json:"etag,omitempty"`
	Iceberg   *lynxDBV1IcebergMeta `json:"iceberg,omitempty"`

	// S3 Event Notification & SNS wrapper
	S3TestEvent string                    `json:"Event"`
	Type        string                    `json:"Type"`
	Message     string                    `json:"Message"`
	Records     []awsS3NotificationRecord `json:"Records"`

	// AWS EventBridge
	Source     string                `json:"source"`
	DetailType string                `json:"detail-type"`
	Detail     *awsEventBridgeDetail `json:"detail"`
}

func decodeAutoPayload(raw []byte) ([]DecodedObjectEvent, error) {
	var env autoEventEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("%w: invalid JSON: %w", ErrMalformedEvent, err)
	}

	// Unwrap SNS Notification envelope if S3/EventBridge routed via SNS -> SQS.
	if env.Type == "Notification" && env.Message != "" &&
		env.Schema == "" && env.SourceURI == "" && len(env.Records) == 0 && env.DetailType == "" {
		return decodeAutoPayload([]byte(env.Message))
	}
	if env.Type == "SubscriptionConfirmation" || env.Type == "UnsubscribeConfirmation" {
		return []DecodedObjectEvent{{Ignored: true}}, nil
	}

	switch {
	case env.Schema != "" || env.SourceURI != "":
		return finishLynxDBV1Envelope(lynxDBV1Envelope{
			Schema:    env.Schema,
			Event:     env.Event,
			SourceURI: env.SourceURI,
			Size:      env.Size,
			ETag:      env.ETag,
			Iceberg:   env.Iceberg,
		})
	case len(env.Records) > 0 || env.S3TestEvent == "s3:TestEvent" || env.Event == "s3:TestEvent":
		evField := env.S3TestEvent
		if evField == "" {
			evField = env.Event
		}
		return finishS3NotificationEnvelope(awsS3NotificationEnvelope{
			Event:   evField,
			Type:    env.Type,
			Message: env.Message,
			Records: env.Records,
		})
	case env.DetailType != "" || env.Source != "" || env.Detail != nil:
		var detail awsEventBridgeDetail
		if env.Detail != nil {
			detail = *env.Detail
		}
		return finishEventBridgeEnvelope(awsEventBridgeEnvelope{
			Source:     env.Source,
			DetailType: env.DetailType,
			Detail:     detail,
		})
	default:
		return nil, fmt.Errorf("%w: unable to auto-detect event envelope", ErrMalformedEvent)
	}
}

type lynxDBV1Envelope struct {
	Schema    string               `json:"schema"`
	Event     string               `json:"event"`
	SourceURI string               `json:"source_uri"`
	Size      *int64               `json:"size,omitempty"`
	ETag      string               `json:"etag,omitempty"`
	Iceberg   *lynxDBV1IcebergMeta `json:"iceberg,omitempty"`
}

type lynxDBV1IcebergMeta struct {
	SnapshotID     int64            `json:"snapshot_id,omitempty"`
	SequenceNumber int64            `json:"sequence_number,omitempty"`
	SchemaID       int32            `json:"schema_id,omitempty"`
	FieldIDs       map[string]int32 `json:"field_ids,omitempty"`
}

func decodeLynxDBV1Payload(raw []byte) ([]DecodedObjectEvent, error) {
	var env lynxDBV1Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("%w: decode lynxdb_v1 JSON: %w", ErrMalformedEvent, err)
	}

	return finishLynxDBV1Envelope(env)
}

func finishLynxDBV1Envelope(env lynxDBV1Envelope) ([]DecodedObjectEvent, error) {
	if env.Schema != "" && env.Schema != LynxDBEventSchemaV1 {
		return nil, fmt.Errorf("%w: unsupported lynxdb_v1 schema %q", ErrMalformedEvent, env.Schema)
	}

	switch env.Event {
	case "", "object_created":
	case "object_removed", "object_deleted":
		return []DecodedObjectEvent{{Ignored: true}}, nil
	default:
		switch strings.ToLower(strings.TrimSpace(env.Event)) {
		case "", "object_created":
		case "object_removed", "object_deleted":
			return []DecodedObjectEvent{{Ignored: true}}, nil
		default:
			return nil, fmt.Errorf("%w: unknown lynxdb_v1 event %q", ErrMalformedEvent, env.Event)
		}
	}

	canonURI, bucket, key, err := parseCanonicalS3ObjectURI(env.SourceURI)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid source_uri %q: %w", ErrMalformedEvent, env.SourceURI, err)
	}

	out := DecodedObjectEvent{
		SourceURI: canonURI,
		Bucket:    bucket,
		Key:       key,
		ETag:      objstore.NormalizeETag(env.ETag),
	}
	if env.Size != nil {
		out.Size = *env.Size
		out.HasSize = true
	}
	if env.Iceberg != nil {
		// Transfer ownership of the freshly unmarshaled FieldIDs map directly.
		out.IcebergMeta = &IcebergFileMeta{
			SnapshotID:     env.Iceberg.SnapshotID,
			SequenceNumber: env.Iceberg.SequenceNumber,
			SchemaID:       env.Iceberg.SchemaID,
			FieldIDs:       env.Iceberg.FieldIDs,
		}
	}

	return []DecodedObjectEvent{out}, nil
}

type awsEventBridgeEnvelope struct {
	Source     string               `json:"source"`
	DetailType string               `json:"detail-type"`
	Detail     awsEventBridgeDetail `json:"detail"`
}

type awsEventBridgeDetail struct {
	Bucket struct {
		Name string `json:"name"`
	} `json:"bucket"`
	Object struct {
		Key  string `json:"key"`
		Size *int64 `json:"size"`
		ETag string `json:"etag"`
	} `json:"object"`
}

func decodeEventBridgePayload(raw []byte) ([]DecodedObjectEvent, error) {
	var env awsEventBridgeEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("%w: decode aws_eventbridge JSON: %w", ErrMalformedEvent, err)
	}

	return finishEventBridgeEnvelope(env)
}

func finishEventBridgeEnvelope(env awsEventBridgeEnvelope) ([]DecodedObjectEvent, error) {
	if env.Source != "aws.s3" {
		return []DecodedObjectEvent{{Ignored: true}}, nil
	}
	dt := strings.TrimSpace(env.DetailType)
	if dt != "Object Created" && !strings.EqualFold(dt, "Object Created") {
		return []DecodedObjectEvent{{Ignored: true}}, nil
	}
	bucket := strings.TrimSpace(env.Detail.Bucket.Name)
	cleanKey := collapseSlashes(strings.TrimPrefix(env.Detail.Object.Key, "/"))
	if bucket == "" || cleanKey == "" {
		return nil, fmt.Errorf("%w: aws_eventbridge missing bucket or object key", ErrMalformedEvent)
	}

	ev := DecodedObjectEvent{
		SourceURI: CanonicalS3URI(bucket, cleanKey),
		Bucket:    bucket,
		Key:       cleanKey,
		ETag:      objstore.NormalizeETag(env.Detail.Object.ETag),
	}
	if env.Detail.Object.Size != nil {
		ev.Size = *env.Detail.Object.Size
		ev.HasSize = true
	}

	return []DecodedObjectEvent{ev}, nil
}

type awsS3NotificationEnvelope struct {
	Event   string                    `json:"Event"`
	Type    string                    `json:"Type"`
	Message string                    `json:"Message"`
	Records []awsS3NotificationRecord `json:"Records"`
}

type awsS3NotificationRecord struct {
	EventSource string `json:"eventSource"`
	EventName   string `json:"eventName"`
	S3          struct {
		Bucket struct {
			Name string `json:"name"`
		} `json:"bucket"`
		Object struct {
			Key  string `json:"key"`
			Size *int64 `json:"size"`
			ETag string `json:"eTag"`
		} `json:"object"`
	} `json:"s3"`
}

func decodeS3NotificationPayload(raw []byte) ([]DecodedObjectEvent, error) {
	var env awsS3NotificationEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("%w: decode aws_s3_notification JSON: %w", ErrMalformedEvent, err)
	}

	return finishS3NotificationEnvelope(env)
}

func finishS3NotificationEnvelope(env awsS3NotificationEnvelope) ([]DecodedObjectEvent, error) {
	if env.Type == "Notification" && env.Message != "" && len(env.Records) == 0 {
		return decodeS3NotificationPayload([]byte(env.Message))
	}
	if env.Event == "s3:TestEvent" {
		return []DecodedObjectEvent{{Ignored: true}}, nil
	}
	if len(env.Records) == 0 {
		return nil, fmt.Errorf("%w: aws_s3_notification missing Records", ErrMalformedEvent)
	}

	out := make([]DecodedObjectEvent, 0, len(env.Records))
	for i := range env.Records {
		rec := &env.Records[i]
		if rec.EventSource != "" && rec.EventSource != "aws:s3" {
			out = append(out, DecodedObjectEvent{Ignored: true})

			continue
		}
		evName := strings.TrimPrefix(strings.TrimSpace(rec.EventName), "s3:")
		if strings.HasPrefix(evName, "ObjectRemoved:") || !strings.HasPrefix(evName, "ObjectCreated:") {
			out = append(out, DecodedObjectEvent{Ignored: true})

			continue
		}
		bucket := strings.TrimSpace(rec.S3.Bucket.Name)
		unescapedKey := rec.S3.Object.Key
		if strings.IndexByte(unescapedKey, '%') >= 0 || strings.IndexByte(unescapedKey, '+') >= 0 {
			var err error
			unescapedKey, err = url.QueryUnescape(unescapedKey)
			if err != nil {
				return nil, fmt.Errorf("%w: url decode s3 object key %q: %w", ErrMalformedEvent, rec.S3.Object.Key, err)
			}
		}
		cleanKey := collapseSlashes(strings.TrimPrefix(unescapedKey, "/"))
		if bucket == "" || cleanKey == "" {
			return nil, fmt.Errorf("%w: aws_s3_notification record missing bucket or key", ErrMalformedEvent)
		}
		ev := DecodedObjectEvent{
			SourceURI: CanonicalS3URI(bucket, cleanKey),
			Bucket:    bucket,
			Key:       cleanKey,
			ETag:      objstore.NormalizeETag(rec.S3.Object.ETag),
		}
		if rec.S3.Object.Size != nil {
			ev.Size = *rec.S3.Object.Size
			ev.HasSize = true
		}
		out = append(out, ev)
	}

	return out, nil
}

// parseCanonicalS3ObjectURI parses raw into (canonicalURI, bucket, key) using a
// zero-allocation fast path when raw is already a canonical "s3://bucket/key" URI.
func parseCanonicalS3ObjectURI(raw string) (canonURI, bucket, key string, err error) {
	s := strings.TrimSpace(raw)
	if len(s) > 5 && strings.EqualFold(s[:5], "s3://") &&
		strings.IndexByte(s, '?') < 0 && strings.IndexByte(s, '#') < 0 {
		rest := s[5:]
		slash := strings.IndexByte(rest, '/')
		if slash <= 0 {
			return "", "", "", errors.New("expected s3://<bucket>/<key>")
		}
		b := rest[:slash]
		k := rest[slash+1:]
		if k == "" || k[len(k)-1] == '/' {
			return "", "", "", errors.New("object key must not be empty or end with '/'")
		}
		if s[:5] == "s3://" && isLowerHostNoPort(b) && k[0] != '/' && !strings.Contains(k, "//") {
			return s, b, k, nil
		}
		cleanB := strings.ToLower(b)
		cleanK := collapseSlashes(strings.TrimPrefix(k, "/"))
		if cleanB == "" || cleanK == "" || strings.HasSuffix(cleanK, "/") {
			return "", "", "", errors.New("object key must not be empty or end with '/'")
		}

		return "s3://" + cleanB + "/" + cleanK, cleanB, cleanK, nil
	}

	canon := CanonicalURI(s)
	u, err := url.Parse(canon)
	if err != nil {
		return "", "", "", err
	}
	if !strings.EqualFold(u.Scheme, "s3") || u.Host == "" {
		return "", "", "", errors.New("expected s3://<bucket>/<key>")
	}
	cleanKey := collapseSlashes(strings.TrimPrefix(u.Path, "/"))
	if cleanKey == "" || strings.HasSuffix(cleanKey, "/") {
		return "", "", "", errors.New("object key must not be empty or end with '/'")
	}

	return CanonicalS3URI(u.Host, cleanKey), u.Host, cleanKey, nil
}

func isLowerHostNoPort(host string) bool {
	for i := range len(host) {
		c := host[i]
		if (c >= 'A' && c <= 'Z') || c == '@' || c == ' ' || c == '\t' {
			return false
		}
	}

	return true
}

// FilterEventsToTasks filters decoded object events against targetBucket,
// targetPrefix, Parquet filename conventions, and zero-byte checks, returning
// indexable Tasks and the count of filtered/ignored events.
func FilterEventsToTasks(events []DecodedObjectEvent, targetBucket, targetPrefix string) (tasks []Task, ignored int) {
	wantBucket := strings.TrimSpace(targetBucket)
	wantPrefix := normalizeKeyPrefix(targetPrefix)

	for i := range events {
		ev := &events[i]
		if ev.Ignored {
			ignored++

			continue
		}
		if wantBucket != "" && ev.Bucket != wantBucket {
			ignored++

			continue
		}
		if wantPrefix != "" && !strings.HasPrefix(ev.Key, wantPrefix) {
			ignored++

			continue
		}
		if ev.HasSize && ev.Size <= 0 {
			ignored++

			continue
		}
		if !isIndexableParquetPath(ev.Key) {
			ignored++

			continue
		}
		if tasks == nil {
			tasks = make([]Task, 0, len(events)-i)
		}
		tasks = append(tasks, Task{
			SourceURI:   ev.SourceURI,
			SourceSize:  ev.Size,
			SourceETag:  ev.ETag,
			IcebergMeta: ev.IcebergMeta,
		})
	}

	return tasks, ignored
}

func isIndexableParquetPath(key string) bool {
	base := key
	if idx := strings.LastIndexByte(key, '/'); idx >= 0 {
		base = key[idx+1:]
	}
	const ext = ".parquet"
	if len(base) <= len(ext) || base[0] == '_' || base[0] == '.' {
		return false
	}

	return strings.EqualFold(base[len(base)-len(ext):], ext)
}
