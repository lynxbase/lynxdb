package exec

import (
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func BenchmarkBranchMerger(b *testing.B) {
	const n = 16384

	b.Run("ConstOnly", func(b *testing.B) {
		pos0 := make([]uint32, 0, n/2)
		pos1 := make([]uint32, 0, n/2)
		for i := 0; i < n; i++ {
			if i%2 == 0 {
				pos0 = append(pos0, uint32(i))
			} else {
				pos1 = append(pos1, uint32(i))
			}
		}
		op0 := operand{dense: true}
		op0.cols[vec.KindString] = makeConstStringCol(len(pos0), "same", nil)
		op1 := operand{dense: true}
		op1.cols[vec.KindString] = makeConstStringCol(len(pos1), "same", nil)

		var m branchMerger
		var bld builder
		var col vec.Column
		// Warm buffers.
		m.begin(n)
		m.add(&bld, pos0, nil, op0)
		m.add(&bld, pos1, nil, op1)
		if _, err := m.finish(&bld, &col); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			m.begin(n)
			m.add(&bld, pos0, nil, op0)
			m.add(&bld, pos1, nil, op1)
			if _, err := m.finish(&bld, &col); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("ConstAndDict", func(b *testing.B) {
		var pos0, pos1, pos2 []uint32
		for i := 0; i < n; i++ {
			switch i % 10 {
			case 0, 1:
				pos0 = append(pos0, uint32(i))
			case 2:
				pos1 = append(pos1, uint32(i))
			default:
				pos2 = append(pos2, uint32(i))
			}
		}
		op0 := operand{dense: true}
		op0.cols[vec.KindString] = makeConstStringCol(len(pos0), "err", nil)
		op1 := operand{dense: true}
		op1.cols[vec.KindString] = makeConstStringCol(len(pos1), "warn", nil)

		dict := make([]string, 10)
		for i := range dict {
			dict[i] = fmt.Sprintf("svc-%02d", i)
		}
		codes := make([]int, len(pos2))
		for i := range codes {
			codes[i] = i % len(dict)
		}
		op2 := operand{dense: true}
		op2.cols[vec.KindString] = makeDictStringCol(len(pos2), dict, codes, nil, false)

		var m branchMerger
		var bld builder
		var col vec.Column
		m.begin(n)
		m.add(&bld, pos0, nil, op0)
		m.add(&bld, pos1, nil, op1)
		m.add(&bld, pos2, nil, op2)
		if _, err := m.finish(&bld, &col); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			m.begin(n)
			m.add(&bld, pos0, nil, op0)
			m.add(&bld, pos1, nil, op1)
			m.add(&bld, pos2, nil, op2)
			if _, err := m.finish(&bld, &col); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("ConstAndSparseFlat", func(b *testing.B) {
		posFlat := make([]uint32, 64)
		valsFlat := make([]string, 64)
		for i := range posFlat {
			posFlat[i] = uint32(i * (n / 64))
			valsFlat[i] = fmt.Sprintf("rare_%02d", i%16)
		}
		posConst := make([]uint32, 0, n-64)
		for i := 0; i < n; i++ {
			if i%(n/64) != 0 {
				posConst = append(posConst, uint32(i))
			}
		}
		opConst := operand{dense: true}
		opConst.cols[vec.KindString] = makeConstStringCol(len(posConst), "normal", nil)
		opFlat := operand{dense: true}
		opFlat.cols[vec.KindString] = makeFlatStringCol(len(posFlat), valsFlat, nil)

		var m branchMerger
		var bld builder
		var col vec.Column
		m.begin(n)
		m.add(&bld, posConst, nil, opConst)
		m.add(&bld, posFlat, nil, opFlat)
		if _, err := m.finish(&bld, &col); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			m.begin(n)
			m.add(&bld, posConst, nil, opConst)
			m.add(&bld, posFlat, nil, opFlat)
			if _, err := m.finish(&bld, &col); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Overflow256ToFlat", func(b *testing.B) {
		var pos0, pos1 []uint32
		for i := 0; i < n; i++ {
			if i%2 == 0 {
				pos0 = append(pos0, uint32(i))
			} else {
				pos1 = append(pos1, uint32(i))
			}
		}
		d0, d1 := make([]string, 150), make([]string, 150)
		for i := 0; i < 150; i++ {
			d0[i] = fmt.Sprintf("a_%03d", i)
			d1[i] = fmt.Sprintf("b_%03d", i)
		}
		c0, c1 := make([]int, len(pos0)), make([]int, len(pos1))
		for i := range c0 {
			c0[i] = i % 150
		}
		for i := range c1 {
			c1[i] = i % 150
		}
		op0 := operand{dense: true}
		op0.cols[vec.KindString] = makeDictStringCol(len(pos0), d0, c0, nil, false)
		op1 := operand{dense: true}
		op1.cols[vec.KindString] = makeDictStringCol(len(pos1), d1, c1, nil, false)

		var m branchMerger
		var bld builder
		var col vec.Column
		m.begin(n)
		m.add(&bld, pos0, nil, op0)
		m.add(&bld, pos1, nil, op1)
		if _, err := m.finish(&bld, &col); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			m.begin(n)
			m.add(&bld, pos0, nil, op0)
			m.add(&bld, pos1, nil, op1)
			if _, err := m.finish(&bld, &col); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("LargeFlatOutOfOrder", func(b *testing.B) {
		var pos0, pos1 []uint32
		var v0, v1 []string
		for i := 0; i < n; i++ {
			if i%2 == 0 {
				pos0 = append(pos0, uint32(i))
				v0 = append(v0, fmt.Sprintf("even_%05d", i))
			} else {
				pos1 = append(pos1, uint32(i))
				v1 = append(v1, fmt.Sprintf("odd_%05d", i))
			}
		}
		op0 := operand{dense: true}
		op0.cols[vec.KindString] = makeFlatStringCol(len(pos0), v0, nil)
		op1 := operand{dense: true}
		op1.cols[vec.KindString] = makeFlatStringCol(len(pos1), v1, nil)

		var m branchMerger
		var bld builder
		var col vec.Column
		m.begin(n)
		m.add(&bld, pos0, nil, op0)
		m.add(&bld, pos1, nil, op1)
		if _, err := m.finish(&bld, &col); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			m.begin(n)
			m.add(&bld, pos0, nil, op0)
			m.add(&bld, pos1, nil, op1)
			if _, err := m.finish(&bld, &col); err != nil {
				b.Fatal(err)
			}
		}
	})
}
