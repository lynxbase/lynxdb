//go:build unix

package colstore

import "os"

// keepFileOpenAfterMmap reports whether an *os.File must stay open for the
// lifetime of its mmap mapping. On POSIX systems, the kernel mapping holds its
// own reference to the underlying open file description, so closing *os.File
// immediately after mmap.Map frees the process file descriptor without
// invalidating the mapping.
const keepFileOpenAfterMmap = false

func closeFileAfterMmap(f *os.File) *os.File {
	if f != nil {
		_ = f.Close()
	}
	return nil
}
