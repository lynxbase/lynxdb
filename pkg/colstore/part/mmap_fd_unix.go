//go:build unix

package part

import "os"

// KeepFileOpenAfterMmap reports whether a mapped local file must keep its
// *os.File descriptor open until unmapped. POSIX mappings retain a kernel
// reference to the underlying file description independently of the FD.
const KeepFileOpenAfterMmap = false

func closeFileAfterMmap(f *os.File) *os.File {
	if f != nil {
		_ = f.Close()
	}
	return nil
}
