//go:build !unix

package part

import "os"

// KeepFileOpenAfterMmap reports whether a mapped local file must keep its
// *os.File descriptor open until unmapped.
const KeepFileOpenAfterMmap = true

func closeFileAfterMmap(f *os.File) *os.File {
	return f
}
