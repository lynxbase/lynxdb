package exec

import (
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func BenchmarkLookupProbeAndDictEval(b *testing.B) {
	for _, dimSize := range []int{20, 10_000} {
		builder := NewLookupBuilder(nil, 1, 2, true, dimSize)
		keys := make([][]byte, dimSize)
		for i := 0; i < dimSize; i++ {
			k := []byte(fmt.Sprintf("service-%05d", i))
			keys[i] = k
			if err := builder.AddRow(
				[]Value{{Kind: vec.KindString, Bytes: k}},
				[]Value{
					{Kind: vec.KindString, Bytes: []byte(fmt.Sprintf("tier-%d", i%4))},
					{Kind: vec.KindInt, Int: int64(i)},
				},
			); err != nil {
				b.Fatal(err)
			}
		}
		lt, err := builder.Freeze()
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(lt.Close)

		b.Run(fmt.Sprintf("probeString/dim=%d", dimSize), func(b *testing.B) {
			b.ReportAllocs()
			sink := 0
			for b.Loop() {
				for i := 0; i < len(keys); i++ {
					sink += lt.probeString(keys[i])
				}
			}
			if sink == -1 {
				b.Fatal(sink)
			}
		})
	}
}
