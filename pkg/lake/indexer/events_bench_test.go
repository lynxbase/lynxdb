package indexer

import (
	"testing"
)

var (
	benchEventBridgeJSON = []byte(`{
  "version": "0",
  "id": "17793124-05d4-b198-2fde-7ededc63b103",
  "detail-type": "Object Created",
  "source": "aws.s3",
  "time": "2026-12-24T19:00:00Z",
  "region": "eu-north-1",
  "detail": {
    "version": "0",
    "bucket": { "name": "my-lake" },
    "object": {
      "key": "otel/dt=2026-12-24/part-0001.parquet",
      "size": 134217728,
      "etag": "\"d41d8cd98f00b204e9800998ecf8427e-16\""
    },
    "reason": "PutObject"
  }
}`)

	benchS3NotificationJSON = []byte(`{
  "Records": [
    {
      "eventVersion": "2.1",
      "eventSource": "aws:s3",
      "awsRegion": "eu-north-1",
      "eventName": "ObjectCreated:CompleteMultipartUpload",
      "s3": {
        "bucket": { "name": "my-lake" },
        "object": {
          "key": "otel/dt%3D2026-12-24/part-0002.parquet",
          "size": 67108864,
          "eTag": "a1b2c3d4e5f60718293a4b5c6d7e8f90-8"
        }
      }
    }
  ]
}`)

	benchLynxDBV1JSON = []byte(`{
  "schema": "lynxdb.lake.object.v1",
  "event": "object_created",
  "source_uri": "s3://my-lake/otel/dt=2026-12-24/part-0003.parquet",
  "size": 134217728,
  "etag": "d41d8cd98f00b204e9800998ecf8427e-16",
  "iceberg": {
    "snapshot_id": 74129384712,
    "sequence_number": 42,
    "schema_id": 1,
    "field_ids": {
      "timestamp": 1,
      "service": 2,
      "body": 3
    }
  }
}`)
)

func BenchmarkDecodeAndFilterEvents(b *testing.B) {
	cases := []struct {
		name    string
		format  string
		payload []byte
	}{
		{name: "Auto_EventBridge", format: EventFormatAuto, payload: benchEventBridgeJSON},
		{name: "Auto_S3Notification", format: EventFormatAuto, payload: benchS3NotificationJSON},
		{name: "LynxDBV1_Iceberg", format: EventFormatLynxDBV1, payload: benchLynxDBV1JSON},
	}

	var sink int
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(tc.payload)))
			for b.Loop() {
				evs, err := DecodeEventPayload(tc.payload, tc.format)
				if err != nil {
					b.Fatal(err)
				}
				tasks, ignored := FilterEventsToTasks(evs, "my-lake", "otel/")
				sink += len(tasks) + ignored
			}
		})
	}
	_ = sink
}
