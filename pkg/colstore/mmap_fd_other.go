//go:build !unix

package colstore

import "os"

// keepFileOpenAfterMmap reports whether an *os.File must stay open for the
// lifetime of its mmap mapping. Non-POSIX platforms (such as Windows) retain
// the file handle until the mapping is unmapped.
const keepFileOpenAfterMmap = true

func closeFileAfterMmap(f *os.File) *os.File {
	return f
}
