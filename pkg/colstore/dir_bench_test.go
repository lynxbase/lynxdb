package colstore

import (
	"fmt"
	"testing"
)

func BenchmarkDirOpenLocal(b *testing.B) {
	for _, nParts := range []int{16, 128} {
		b.Run(fmt.Sprintf("parts=%d", nParts), func(b *testing.B) {
			path := b.TempDir()
			d, err := OpenDir(path)
			if err != nil {
				b.Fatal(err)
			}
			for i := range nParts {
				pf := writePartFile(b, d, i*10, 10, "bench")
				if _, err := d.Commit([]*PartFile{pf}, nil); err != nil {
					b.Fatal(err)
				}
			}
			if err := d.Close(); err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			for b.Loop() {
				reopened, err := OpenDir(path)
				if err != nil {
					b.Fatal(err)
				}
				if err := reopened.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
