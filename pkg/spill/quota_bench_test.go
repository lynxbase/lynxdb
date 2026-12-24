package spill

import "testing"

func BenchmarkDiskQuotaReserveReleaseMockFS(b *testing.B) {
	q := NewDiskQuota(QuotaConfig{
		SpillDir:      b.TempDir(),
		MaxSpillBytes: 64 << 30,
		MinFreeSpace:  1 << 30,
		StatFS: func(string) (uint64, uint64, error) {
			return 500 << 30, 1000 << 30, nil
		},
		SameVolume: func(string, string) (bool, error) { return true, nil },
	})
	b.ReportAllocs()
	for b.Loop() {
		if err := q.Reserve(4 << 20); err != nil {
			b.Fatal(err)
		}
		q.Release(4 << 20)
	}
}

func BenchmarkDiskQuotaReserveReleaseRealFS(b *testing.B) {
	dir := b.TempDir()
	q := NewDiskQuota(QuotaConfig{
		SpillDir:      dir,
		DataDir:       dir,
		MaxSpillBytes: 64 << 30,
		MinFreeSpace:  1 << 20,
	})
	b.ReportAllocs()
	for b.Loop() {
		if err := q.Reserve(4096); err != nil {
			b.Fatal(err)
		}
		q.Release(4096)
	}
}
