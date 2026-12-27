package colstore

import (
	"bytes"
	"errors"
	"os"
	"testing"
)

func TestAsyncPartWriterMatchesDirectWritesAndPropagatesErrors(t *testing.T) {
	t.Parallel()
	dir, err := OpenDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()

	pf, err := dir.Create()
	if err != nil {
		t.Fatal(err)
	}
	defer pf.Abort()

	var want bytes.Buffer
	aw := newAsyncPartWriter(pf)
	defer aw.Abort()

	// Exercise tiny header writes, multi-MiB flushes, and odd tail sizes.
	chunks := []int{8, 512 << 10, 900 << 10, (3 << 20) + 137, 64 << 10, 4099}
	for i, size := range chunks {
		buf := bytes.Repeat([]byte{byte(i + 1)}, size)
		want.Write(buf)
		n, err := aw.Write(buf)
		if err != nil || n != len(buf) {
			t.Fatalf("write %d: n=%d err=%v", i, n, err)
		}
	}
	if err := aw.Close(); err != nil {
		t.Fatal(err)
	}
	if pf.size != int64(want.Len()) {
		t.Fatalf("pf.size=%d, want %d", pf.size, want.Len())
	}
	got, err := os.ReadFile(pf.tmp)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want.Bytes()) {
		t.Fatalf("written bytes mismatch: got %d bytes, want %d", len(got), want.Len())
	}

	// BeforeWrite failure stops synchronously on the caller's goroutine.
	pfBefore, err := dir.Create()
	if err != nil {
		t.Fatal(err)
	}
	defer pfBefore.Abort()
	sentinel := errors.New("stop merge write")
	calls := 0
	pfBefore.BeforeWrite(func() error {
		calls++
		if calls == 2 {
			return sentinel
		}

		return nil
	})
	awBefore := newAsyncPartWriter(pfBefore)
	defer awBefore.Abort()
	if _, err := awBefore.Write(make([]byte, 128<<10)); err != nil {
		t.Fatal(err)
	}
	if _, err := awBefore.Write(make([]byte, 128<<10)); !errors.Is(err, sentinel) {
		t.Fatalf("got err %v, want %v", err, sentinel)
	}

	// Underlying file descriptor write failure propagates through Close.
	pfDiskErr, err := dir.Create()
	if err != nil {
		t.Fatal(err)
	}
	defer pfDiskErr.Abort()
	awDiskErr := newAsyncPartWriter(pfDiskErr)
	defer awDiskErr.Abort()
	_ = pfDiskErr.f.Close()
	_, writeErr := awDiskErr.Write(make([]byte, asyncWriteFlush+1024))
	closeErr := awDiskErr.Close()
	if writeErr == nil && closeErr == nil {
		t.Fatal("expected error from writing to closed descriptor")
	}
}

func TestAsyncWriterPressureDuringMerge(t *testing.T) {
	t.Parallel()
	dir, err := OpenDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	for _, n := range []int{8, 512} {
		pf, err := dir.Create()
		if err != nil {
			t.Fatal(err)
		}
		defer pf.Abort()
		aw := newAsyncPartWriter(pf)
		defer aw.Abort()
		a := NewIngestAdmission(BackpressureConfig{MaxParts: 1}, nil, nil)
		aw.admission = a
		prefix := bytes.Repeat([]byte{1}, n)
		if _, err := aw.Write(prefix); err != nil {
			t.Fatal(err)
		}
		if !aw.inline {
			t.Fatal("buffered before pressure")
		}
		a.change(1, 0)
		if _, err := aw.Write([]byte("next")); err != nil {
			t.Fatal(err)
		}
		if aw.inline {
			t.Fatal("still issuing small writes under pressure")
		}
		a.change(-1, 0)
		if _, err := aw.Write([]byte("end")); err != nil {
			t.Fatal(err)
		}
		if err := aw.Close(); err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(pf.tmp)
		if err != nil || !bytes.Equal(got, append(prefix, "nextend"...)) {
			t.Fatalf("prefix %d: size=%d err=%v", n, len(got), err)
		}
	}
}
