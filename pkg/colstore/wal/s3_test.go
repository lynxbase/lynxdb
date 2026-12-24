package wal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestS3WALCoalescingReplayAndTruncate(t *testing.T) {
	memStore := objstore.NewMemStore()
	defer memStore.Close()

	var puts atomic.Int64
	obs := &testObserver{puts: &puts}

	w, err := OpenS3(context.Background(), S3Config{
		Store:          memStore,
		Prefix:         "cluster1",
		BatchBytes:     256 << 10,
		CommitInterval: 15 * time.Millisecond,
		Observer:       obs,
	})
	if err != nil {
		t.Fatal(err)
	}
	if w.Epoch() != 1 {
		t.Fatalf("epoch=%d want 1", w.Epoch())
	}

	const clients = 32
	var wg sync.WaitGroup
	errs := make(chan error, clients)
	for c := range clients {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			_, err := w.Append(context.Background(), Record{
				Index: fmt.Sprintf("idx-%d", id%4),
				AtNS:  int64(id + 1),
				Lines: fmt.Appendf(nil, `{"client":%d,"msg":"shared s3 wal"}`+"\n", id),
			})
			if err != nil {
				errs <- err
			}
		}(c)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	if puts.Load() == 0 || puts.Load() > 4 {
		t.Fatalf("expected heavy coalescing (<= 4 PUTs for 32 concurrent clients), got %d PUTs", puts.Load())
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen on same store: epoch increments to 2 and Replay sees all 32 records.
	w2, err := OpenS3(context.Background(), S3Config{
		Store:          memStore,
		Prefix:         "cluster1",
		CommitInterval: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	if w2.Epoch() != 2 {
		t.Fatalf("reopened epoch=%d want 2", w2.Epoch())
	}

	var count int
	if err := w2.Replay(context.Background(), 0, func(_ uint64, rec Record) error {
		if !bytes.Contains(rec.Lines, []byte("shared s3 wal")) {
			return fmt.Errorf("unexpected payload %q", rec.Lines)
		}
		count++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != clients {
		t.Fatalf("replayed %d want %d", count, clients)
	}

	if err := w2.TruncateBefore(context.Background(), w2.DurableSeq()); err != nil {
		t.Fatal(err)
	}
	if w2.SegmentCount() != 0 {
		t.Fatalf("SegmentCount=%d want 0 after TruncateBefore", w2.SegmentCount())
	}
}

func TestS3WALOutageAndFencingFailClosed(t *testing.T) {
	memStore := objstore.NewMemStore()
	defer memStore.Close()
	fs := objstore.NewFaultStore(memStore)

	w, err := OpenS3(context.Background(), S3Config{
		Store:          fs,
		Epoch:          1,
		CommitInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	// Simulate S3 outage.
	fs.SetHook(func(op objstore.Op, _ string, _ int64) objstore.FaultAction {
		if op == objstore.OpPut {
			return objstore.FaultAction{Err: objstore.ErrUnavailable}
		}
		return objstore.FaultAction{}
	})
	_, err = w.Append(context.Background(), Record{Index: "main", Lines: []byte(`{"a":1}` + "\n")})
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("outage err=%v want ErrUnavailable", err)
	}

	// Simulate 412 precondition failed (fenced by another writer).
	fs.SetHook(func(op objstore.Op, _ string, _ int64) objstore.FaultAction {
		if op == objstore.OpPut {
			return objstore.FaultAction{Err: objstore.ErrPreconditionFailed}
		}
		return objstore.FaultAction{}
	})
	_, err = w.Append(context.Background(), Record{Index: "main", Lines: []byte(`{"a":2}` + "\n")})
	if !errors.Is(err, ErrFenced) {
		t.Fatalf("412 err=%v want ErrFenced", err)
	}
	if !w.Fenced() {
		t.Fatal("expected S3WAL.Fenced() == true after 412")
	}
}

func TestS3ExpressOneZoneDetection(t *testing.T) {
	if !IsS3ExpressOneZone("lynxdb-wal--eun1-az1--x-s3", "") {
		t.Fatal("expected --x-s3 bucket to be detected as S3EOZ")
	}
	if !IsS3ExpressOneZone("bucket", "https://s3express-eun1-az1.eu-north-1.amazonaws.com") {
		t.Fatal("expected s3express endpoint to be detected as S3EOZ")
	}
	if IsS3ExpressOneZone("lynxdb-standard", "https://s3.eu-north-1.amazonaws.com") {
		t.Fatal("standard S3 falsely detected as S3EOZ")
	}
}

type testObserver struct {
	puts *atomic.Int64
}

func (o *testObserver) ObserveWALCommit(_ string, _ time.Duration, _ int, _, _ int64, s3Puts int) {
	if o.puts != nil {
		o.puts.Add(int64(s3Puts))
	}
}

func (o *testObserver) ObserveWALError(_ string)           {}
func (o *testObserver) ObserveWALTruncate(_ string, _ int) {}
