package colstore

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"syscall"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// ErrPartUnreadable reports that a committed part file turned unreadable or
// corrupt while the server was running.
var ErrPartUnreadable = errors.New("colstore: part unreadable")

// PartReadError identifies the index and part file that failed while reading.
type PartReadError struct {
	Index string
	Part  string
	Cause error
}

func (e *PartReadError) Error() string {
	switch {
	case e.Index != "" && e.Part != "":
		return fmt.Sprintf("colstore: index %s: part %s is unreadable: %v", e.Index, e.Part, e.Cause)
	case e.Part != "":
		return fmt.Sprintf("colstore: part %s is unreadable: %v", e.Part, e.Cause)
	case e.Index != "":
		return fmt.Sprintf("colstore: index %s: part is unreadable: %v", e.Index, e.Cause)
	default:
		return fmt.Sprintf("colstore: part is unreadable: %v", e.Cause)
	}
}

func (e *PartReadError) Unwrap() error { return e.Cause }

func (e *PartReadError) Is(target error) bool { return target == ErrPartUnreadable }

// isPartReadFault reports whether err indicates on-disk or object corruption
// or missing/unreadable part data rather than query cancellation or memory limits.
func isPartReadFault(err error) bool {
	return errors.Is(err, part.ErrCorrupt) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, os.ErrNotExist) ||
		errors.Is(err, syscall.EIO) ||
		errors.Is(err, objstore.ErrChecksumMismatch) ||
		errors.Is(err, objstore.ErrShortRead)
}

// recoverPartFault converts a recovered SIGBUS/mmap fault inside one of parts
// into a PartReadError naming the index and part file. Non-part panics return
// (nil, false) so genuine runtime bugs remain reported via panicerr.
func recoverPartFault(v any, parts []*Handle) (*PartReadError, bool) {
	if v == nil || len(parts) == 0 {
		return nil, false
	}
	a, ok := v.(interface{ Addr() uintptr })
	if !ok {
		return nil, false
	}
	addr := a.Addr()
	if addr == 0 {
		return nil, false
	}
	for _, h := range parts {
		if h != nil && h.OwnsMappedAddr(addr) {
			cause := fmt.Errorf("mmap fault at 0x%x: %v", addr, v)
			return h.MarkDamaged(cause), true
		}
	}
	return nil, false
}

func partBaseName(key string) string {
	if key == "" {
		return ""
	}
	return path.Base(key)
}
