//go:build linux

package cache

import (
	"errors"
	"fmt"
	"io"

	"golang.org/x/sys/unix"
)

type rawFileHandle int

const invalidRawFileHandle rawFileHandle = -1

func encodeRawHandle(h rawFileHandle) uint64 { return uint64(int64(h)) }
func decodeRawHandle(v uint64) rawFileHandle { return rawFileHandle(int64(v)) }

type cacheDirLock struct {
	fd int
}

func acquireCacheDirLock(lockPath string) (*cacheDirLock, error) {
	fd, err := unix.Open(lockPath, unix.O_RDWR|unix.O_CREAT|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open cache lock %s: %w", lockPath, err)
	}
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = unix.Close(fd)
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return nil, fmt.Errorf("%w: %s", ErrCacheLocked, lockPath)
		}
		return nil, fmt.Errorf("flock %s: %w", lockPath, err)
	}
	return &cacheDirLock{fd: fd}, nil
}

func (l *cacheDirLock) release() error {
	if l == nil || l.fd < 0 {
		return nil
	}
	fd := l.fd
	l.fd = -1
	_ = unix.Flock(fd, unix.LOCK_UN)
	return unix.Close(fd)
}

func openRawSegmentFile(path string, size int64, wantDirect bool, prealloc bool) (rawFileHandle, bool, error) {
	baseFlags := unix.O_RDWR | unix.O_CREAT | unix.O_CLOEXEC
	isDirect := false
	var (
		fd  int
		err error
	)
	if wantDirect {
		fd, err = openRetryEINTR(path, baseFlags|unix.O_DIRECT, 0o600)
		if err == nil {
			isDirect = true
		} else if !isDirectUnsupportedErr(err) {
			return invalidRawFileHandle, false, err
		}
	}
	if !isDirect {
		fd, err = openRetryEINTR(path, baseFlags, 0o600)
		if err != nil {
			return invalidRawFileHandle, false, err
		}
	}

	if prealloc && size > 0 {
		var st unix.Stat_t
		if err := unix.Fstat(fd, &st); err != nil {
			_ = unix.Close(fd)
			return invalidRawFileHandle, false, err
		}
		if st.Size < size {
			if err := fallocateRetryEINTR(fd, size); err != nil {
				if errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EINVAL) {
					if terr := ftruncateRetryEINTR(fd, size); terr != nil {
						_ = unix.Close(fd)
						return invalidRawFileHandle, false, terr
					}
				} else {
					_ = unix.Close(fd)
					return invalidRawFileHandle, false, err
				}
			}
		} else if st.Size > size {
			if err := ftruncateRetryEINTR(fd, size); err != nil {
				_ = unix.Close(fd)
				return invalidRawFileHandle, false, err
			}
		}
	}

	return rawFileHandle(fd), isDirect, nil
}

func closeRawSegmentFile(h rawFileHandle) error {
	if h < 0 {
		return nil
	}
	return unix.Close(int(h))
}

func preadRawFull(h rawFileHandle, buf []byte, off int64) error {
	fd := int(h)
	read := 0
	triedFallback := false
	for read < len(buf) {
		n, err := unix.Pread(fd, buf[read:], off+int64(read))
		if n > 0 {
			read += n
		}
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			if !triedFallback && errors.Is(err, unix.EINVAL) && clearDirectFlag(fd) {
				triedFallback = true
				continue
			}
			return err
		}
		if n == 0 {
			return io.ErrUnexpectedEOF
		}
	}
	return nil
}

func pwriteRawFull(h rawFileHandle, buf []byte, off int64) error {
	fd := int(h)
	written := 0
	triedFallback := false
	for written < len(buf) {
		n, err := unix.Pwrite(fd, buf[written:], off+int64(written))
		if n > 0 {
			written += n
		}
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			if !triedFallback && errors.Is(err, unix.EINVAL) && clearDirectFlag(fd) {
				triedFallback = true
				continue
			}
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func clearDirectFlag(fd int) bool {
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	if err != nil || flags&unix.O_DIRECT == 0 {
		return false
	}
	_, err = unix.FcntlInt(uintptr(fd), unix.F_SETFL, flags&^unix.O_DIRECT)
	return err == nil
}

func isDirectUnsupportedErr(err error) bool {
	return errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EOPNOTSUPP)
}

func openRetryEINTR(path string, mode int, perm uint32) (int, error) {
	for {
		fd, err := unix.Open(path, mode, perm)
		if !errors.Is(err, unix.EINTR) {
			return fd, err
		}
	}
}

func fallocateRetryEINTR(fd int, size int64) error {
	for {
		err := unix.Fallocate(fd, 0, 0, size)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

func ftruncateRetryEINTR(fd int, size int64) error {
	for {
		err := unix.Ftruncate(fd, size)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

func fsyncDir(dir string) error {
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	ferr := unix.Fsync(fd)
	_ = unix.Close(fd)
	return ferr
}
