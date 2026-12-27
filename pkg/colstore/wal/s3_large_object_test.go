package wal_test

import (
	"bytes"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/wal"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

func TestS3WALReplayAcrossBufferedResponseLimit(t *testing.T) {
	// A segment may contain multiple complete frames. If the first one ends
	// exactly at 32 MiB, truncating the object there leaves valid CRCs and
	// DecodeFrames cannot tell that the final committed record is missing.
	const boundary = 32 << 20
	rec := wal.Record{Index: "logs", Lines: bytes.Repeat([]byte("x"), 1<<21)}
	probe, err := wal.EncodeFrame(nil, wal.CodecNone, []uint64{1}, []wal.Record{rec}, 0)
	if err != nil {
		t.Fatal(err)
	}
	overhead := len(probe) - len(rec.Lines)
	// Use a single WAL record containing many small NDJSON events, rather
	// than a giant individual log line.
	line := append([]byte(`{"message":"`), bytes.Repeat([]byte("x"), 1000)...)
	line = append(line, []byte("\"}\n")...)
	target := boundary - overhead
	rec.Lines = bytes.Repeat(line, (target-len(line))/len(line))
	remaining := target - len(rec.Lines)
	rec.Lines = append(rec.Lines, []byte(`{"message":"`)...)
	rec.Lines = append(rec.Lines, bytes.Repeat([]byte("y"), remaining-len(`{"message":""}`)-1)...)
	rec.Lines = append(rec.Lines, []byte("\"}\n")...)
	segment, err := wal.EncodeFrame(nil, wal.CodecNone, []uint64{1}, []wal.Record{rec}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(segment) != boundary {
		t.Fatalf("first frame size=%d, want %d", len(segment), boundary)
	}
	last := wal.Record{Index: "logs", Lines: []byte("{\"last\":true}\n")}
	segment, err = wal.EncodeFrame(segment, wal.CodecNone, []uint64{2}, []wal.Record{last}, 0)
	if err != nil {
		t.Fatal(err)
	}

	mock := newMockS3Server()
	mock.objs["_wal/0000000000000001-00000000000000000002.lwal"] = segment
	server := httptest.NewServer(mock)
	defer server.Close()
	client, err := s3.New(t.Context(), s3.Config{
		Bucket: "wal-bucket", Endpoint: server.URL, Region: "us-east-1",
		ForcePathStyle: true, Anonymous: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	w, err := wal.OpenS3(t.Context(), wal.S3Config{Store: client})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	var sequences []uint64
	err = w.Replay(t.Context(), 0, func(seq uint64, got wal.Record) error {
		sequences = append(sequences, seq)
		want := rec
		if seq == 2 {
			want = last
		}
		if got.Index != want.Index || !bytes.Equal(got.Lines, want.Lines) {
			t.Errorf("seq %d: index=%q bytes=%d; want index=%q bytes=%d", seq, got.Index, len(got.Lines), want.Index, len(want.Lines))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(sequences, []uint64{1, 2}) {
		t.Fatalf("replayed sequences %v, want [1 2]", sequences)
	}
}
