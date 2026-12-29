package s3

import (
	"fmt"
	"io"
	"net/http"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const bufferedRequestLimit = 32 << 20

// readSuffixResponse distinguishes an object returned whole from an HTTP range.
// A valid partial response must end at the last byte of the object.
func readSuffixResponse(resp *http.Response, window int64) ([]byte, int64, int64, error) {
	if resp.StatusCode == http.StatusPartialContent {
		start, end, total, ok := objstore.ParseContentRange(resp.Header.Get("Content-Range"))
		if !ok || end != total-1 || total-start > window {
			return nil, 0, 0, fmt.Errorf("%w: inconsistent suffix Content-Range %q", objstore.ErrInvalidRange, resp.Header.Get("Content-Range"))
		}
		expected := total - start
		if resp.ContentLength >= 0 && resp.ContentLength != expected {
			return nil, 0, 0, fmt.Errorf("%w: suffix Content-Length %d, want %d", objstore.ErrInvalidRange, resp.ContentLength, expected)
		}
		if expected > bufferedRequestLimit {
			return nil, 0, 0, fmt.Errorf("%w: requested suffix exceeds %d-byte buffer limit", objstore.ErrObjectTooLarge, bufferedRequestLimit)
		}
		out := make([]byte, expected)
		if _, err := io.ReadFull(resp.Body, out); err != nil {
			return nil, 0, 0, err
		}
		if resp.ContentLength < 0 {
			var extra [1]byte
			if _, err := io.ReadFull(resp.Body, extra[:]); err != io.EOF {
				if err == nil {
					err = fmt.Errorf("%w: bytes beyond suffix Content-Range", objstore.ErrInvalidRange)
				}
				return nil, 0, 0, err
			}
		}
		return out, expected, total, nil
	}
	// Retain existing success semantics for empty responses such as 204.
	out, n, err := readResponseTail(resp, window, bufferedRequestLimit)
	return out, n, n, err
}

// A gateway may ignore Range and send the full object. Preserve the existing
// transfer limit but retain only the last window bytes in either case.
func readResponseTail(resp *http.Response, window, limit int64) ([]byte, int64, error) {
	window = min(window, limit)
	if n := resp.ContentLength; n >= 0 {
		if n > limit {
			return nil, 0, fmt.Errorf("%w: %d bytes exceeds %d-byte buffer limit", objstore.ErrObjectTooLarge, n, limit)
		}
		keep := min(n, window)
		if n > keep {
			if _, err := io.CopyN(io.Discard, resp.Body, n-keep); err != nil {
				return nil, 0, err
			}
		}
		out := make([]byte, keep)
		if _, err := io.ReadFull(resp.Body, out); err != nil {
			return nil, 0, err
		}
		return out, n, nil
	}
	// Unknown response length: use fixed transfer scratch and at most one
	// retained window. Short objects need not allocate the requested window.
	var buf [8192]byte
	r := io.LimitReader(resp.Body, limit+1)
	// Fill the scratch before committing to a full window: HTTP readers need
	// not return EOF on the same Read as their final bytes.
	used := 0
	for used < len(buf) {
		n, err := r.Read(buf[used:])
		used += n
		if int64(used) > limit {
			return nil, 0, fmt.Errorf("%w: response exceeds %d-byte buffer limit", objstore.ErrObjectTooLarge, limit)
		}
		if err == io.EOF {
			out := make([]byte, min(int64(used), window))
			copy(out, buf[used-len(out):used])
			return out, int64(used), nil
		}
		if err != nil {
			return nil, 0, err
		}
	}
	ring := make([]byte, window)
	pos := 0
	var total int64
	n := used
	var err error
	for {
		total += int64(n)
		if total > limit {
			return nil, 0, fmt.Errorf("%w: response exceeds %d-byte buffer limit", objstore.ErrObjectTooLarge, limit)
		}
		if n > 0 {
			if int64(n) >= window {
				copy(ring, buf[n-len(ring):n])
				pos = 0
			} else {
				first := copy(ring[pos:], buf[:n])
				copy(ring, buf[first:n])
				pos = (pos + n) % len(ring)
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, 0, err
		}
		n, err = r.Read(buf[:])
	}
	if total < window {
		return ring[:total], total, nil
	}
	if pos > 0 {
		slices.Reverse(ring[:pos])
		slices.Reverse(ring[pos:])
		slices.Reverse(ring)
	}
	return ring, total, nil
}
