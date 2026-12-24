package colstore

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
)

type countingHandler struct {
	slog.Handler
	errors atomic.Int64
	buf    bytes.Buffer
}

func (h *countingHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level >= slog.LevelError {
		h.errors.Add(1)
	}
	return h.Handler.Handle(ctx, r)
}

func TestPartReadError_RuntimeTruncateLogsOnce(t *testing.T) {
	dir := t.TempDir()
	ch := &countingHandler{}
	ch.Handler = slog.NewTextHandler(&ch.buf, &slog.HandlerOptions{Level: slog.LevelError})
	logger := slog.New(ch)

	s, err := OpenStore(dir, StoreOptions{
		StoreID:       "orders",
		FlushInterval: -1,
		MergeFanIn:    -1,
		Logger:        logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Write enough rows so the part file spans multiple OS pages (ensuring truncation triggers SIGBUS).
	var payload bytes.Buffer
	for i := range 2000 {
		payload.WriteString(`{"msg":"order-payload-padding-to-exceed-multiple-pages-0123456789abcdefghijklmnopqrstuvwxyz","seq":`)
		payload.WriteString(strings.Repeat("1", (i%5)+1))
		payload.WriteString("}\n")
	}
	if _, err := s.Append(payload.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	parts, err := filepath.Glob(filepath.Join(dir, "*.part"))
	if err != nil || len(parts) != 1 {
		t.Fatalf("expected 1 part file, got %v (err=%v)", parts, err)
	}
	partName := filepath.Base(parts[0])

	// Truncate the live mmap'd part file to 0 bytes while the store is open.
	if err := os.Truncate(parts[0], 0); err != nil {
		t.Fatal(err)
	}

	// Run two scans; both must fail with PartReadError naming index + part file,
	// and the error must be logged at ERROR exactly once.
	for attempt := range 2 {
		snap := s.Table().Snapshot()
		_, scanErr := snap.Scan(t.Context(), ScanOptions{}, func(_ int, _ *part.Part, b *part.Block) error {
			// Force reading block payload bytes from mmap.
			_ = b.Rows
			return nil
		})
		snap.Release()

		if scanErr == nil {
			t.Fatalf("attempt %d: expected PartReadError after truncating %s, got nil", attempt, partName)
		}
		if !errors.Is(scanErr, ErrPartUnreadable) {
			t.Fatalf("attempt %d: expected ErrPartUnreadable, got %T: %v", attempt, scanErr, scanErr)
		}
		var pre *PartReadError
		if !errors.As(scanErr, &pre) {
			t.Fatalf("attempt %d: expected *PartReadError, got %T", attempt, scanErr)
		}
		if pre.Index != "orders" || pre.Part != partName {
			t.Fatalf("attempt %d: got index=%q part=%q, want orders / %s", attempt, pre.Index, pre.Part, partName)
		}
		var pe *panicerr.Error
		if errors.As(scanErr, &pe) {
			t.Fatalf("attempt %d: mmap fault was misclassified as panicerr.Error: %v", attempt, scanErr)
		}
	}

	if got := ch.errors.Load(); got != 1 {
		t.Fatalf("expected exactly 1 ERROR log across 2 failing scans, got %d (log=%s)", got, ch.buf.String())
	}
	if !s.HasDamagedParts() || s.DamagedPartCount() != 1 {
		t.Fatalf("expected HasDamagedParts=true count=1, got %v / %d", s.HasDamagedParts(), s.DamagedPartCount())
	}
}

func TestPartReadError_NonPartPanicRemainsPanicErr(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenStore(dir, StoreOptions{
		StoreID:       "orders",
		FlushInterval: -1,
		MergeFanIn:    -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if _, err := s.Append([]byte(`{"msg":"hello"}` + "\n")); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	snap := s.Table().Snapshot()
	defer snap.Release()
	_, scanErr := snap.Scan(t.Context(), ScanOptions{}, func(_ int, _ *part.Part, _ *part.Block) error {
		var nilPtr *int
		_ = *nilPtr
		return nil
	})
	if scanErr == nil {
		t.Fatal("expected panic error")
	}
	if errors.Is(scanErr, ErrPartUnreadable) {
		t.Fatalf("nil pointer bug misclassified as PartReadError: %v", scanErr)
	}
	var pe *panicerr.Error
	if !errors.As(scanErr, &pe) {
		t.Fatalf("expected *panicerr.Error, got %T: %v", scanErr, scanErr)
	}
	if s.HasDamagedParts() {
		t.Fatal("nil pointer bug should not mark store damaged")
	}
}
