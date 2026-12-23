//go:build windows

package cache

import (
	"errors"
	"fmt"
	"io"

	"golang.org/x/sys/windows"
)

type rawFileHandle windows.Handle

const invalidRawFileHandle = rawFileHandle(windows.InvalidHandle)

func encodeRawHandle(h rawFileHandle) uint64 { return uint64(h) }
func decodeRawHandle(v uint64) rawFileHandle { return rawFileHandle(uintptr(v)) }

type cacheDirLock struct {
	h windows.Handle
}

func acquireCacheDirLock(lockPath string) (*cacheDirLock, error) {
	p, err := windows.UTF16PtrFromString(lockPath)
	if err != nil {
		return nil, err
	}
	h, err := windows.CreateFile(
		p,
		windows.GENERIC_READ|windows.GENERIC_WRITE,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE,
		nil,
		windows.OPEN_ALWAYS,
		windows.FILE_ATTRIBUTE_NORMAL,
		0,
	)
	if err != nil {
		return nil, fmt.Errorf("open cache lock %s: %w", lockPath, err)
	}
	var ol windows.Overlapped
	if err := windows.LockFileEx(
		h,
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0,
		1,
		0,
		&ol,
	); err != nil {
		_ = windows.CloseHandle(h)
		if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
			return nil, fmt.Errorf("%w: %s", ErrCacheLocked, lockPath)
		}
		return nil, fmt.Errorf("lock %s: %w", lockPath, err)
	}
	return &cacheDirLock{h: h}, nil
}

func (l *cacheDirLock) release() error {
	if l == nil || l.h == windows.InvalidHandle {
		return nil
	}
	h := l.h
	l.h = windows.InvalidHandle
	var ol windows.Overlapped
	_ = windows.UnlockFileEx(h, 0, 1, 0, &ol)
	return windows.CloseHandle(h)
}

func openRawSegmentFile(path string, size int64, _ bool, prealloc bool) (rawFileHandle, bool, error) {
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return invalidRawFileHandle, false, err
	}
	h, err := windows.CreateFile(
		p,
		windows.GENERIC_READ|windows.GENERIC_WRITE,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_ALWAYS,
		windows.FILE_ATTRIBUTE_NORMAL,
		0,
	)
	if err != nil {
		return invalidRawFileHandle, false, err
	}
	if prealloc && size > 0 {
		var fi windows.ByHandleFileInformation
		if err := windows.GetFileInformationByHandle(h, &fi); err != nil {
			_ = windows.CloseHandle(h)
			return invalidRawFileHandle, false, err
		}
		curSize := int64(uint64(fi.FileSizeHigh)<<32 | uint64(fi.FileSizeLow))
		if curSize != size {
			low := int32(uint64(size) & 0xFFFFFFFF)
			high := int32(uint64(size) >> 32)
			if _, err := windows.SetFilePointer(h, low, &high, windows.FILE_BEGIN); err != nil {
				_ = windows.CloseHandle(h)
				return invalidRawFileHandle, false, err
			}
			if err := windows.SetEndOfFile(h); err != nil {
				_ = windows.CloseHandle(h)
				return invalidRawFileHandle, false, err
			}
		}
	}
	return rawFileHandle(h), false, nil
}

func closeRawSegmentFile(h rawFileHandle) error {
	if h == invalidRawFileHandle {
		return nil
	}
	return windows.CloseHandle(windows.Handle(h))
}

func preadRawFull(h rawFileHandle, buf []byte, off int64) error {
	wh := windows.Handle(h)
	read := 0
	for read < len(buf) {
		curOff := uint64(off + int64(read))
		ol := windows.Overlapped{
			Offset:     uint32(curOff),
			OffsetHigh: uint32(curOff >> 32),
		}
		var done uint32
		err := windows.ReadFile(wh, buf[read:], &done, &ol)
		if done > 0 {
			read += int(done)
		}
		if err != nil {
			if errors.Is(err, windows.ERROR_HANDLE_EOF) {
				return io.ErrUnexpectedEOF
			}
			return err
		}
		if done == 0 {
			return io.ErrUnexpectedEOF
		}
	}
	return nil
}

func pwriteRawFull(h rawFileHandle, buf []byte, off int64) error {
	wh := windows.Handle(h)
	written := 0
	for written < len(buf) {
		curOff := uint64(off + int64(written))
		ol := windows.Overlapped{
			Offset:     uint32(curOff),
			OffsetHigh: uint32(curOff >> 32),
		}
		var done uint32
		err := windows.WriteFile(wh, buf[written:], &done, &ol)
		if done > 0 {
			written += int(done)
		}
		if err != nil {
			return err
		}
		if done == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func fsyncDir(_ string) error { return nil }
