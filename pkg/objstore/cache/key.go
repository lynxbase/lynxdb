// Package cache implements the pointer-free L1 RAM slab cache, generic priority
// S3-FIFO eviction state machine, and sharded context-aware singleflight group
// for immutable object-store blocks.
package cache

import (
	"crypto/sha256"
	"encoding/binary"
	"math"
	"math/bits"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	// NumShards is the fixed shard count across L1Cache and FlightGroup.
	NumShards = 64
	shardMask = NumShards - 1

	// SlabBytes is the 4 MiB pointer-free Go heap slab allocation granularity.
	SlabBytes = 4 << 20

	// MetaSlotBytes is the 64 KiB fixed slot size for ClassMetadata and ClassIndex.
	MetaSlotBytes = objstore.MetaBlockSize

	// DataSlotBytes is the 256 KiB fixed slot size for ClassColumnar and ClassTextBlob.
	DataSlotBytes = objstore.DataBlockSize

	// MetaSlotsPerSlab is the fixed count of 64 KiB slots inside a 4 MiB Hot/Control slab.
	MetaSlotsPerSlab = SlabBytes / MetaSlotBytes

	// DataSlotsPerSlab is the fixed count of 256 KiB slots inside a 4 MiB Data slab.
	DataSlotsPerSlab = SlabBytes / DataSlotBytes

	numPriorityClasses = 4
)

// BlockKey uniquely identifies an immutable byte range inside a versioned object.
// It occupies exactly 32 bytes with zero pointers and scalar-only padding so
// flat slices remain in GC noscan spans and Go's register ABI passes BlockKey
// entirely in integer registers without stack spilling.
type BlockKey struct {
	ObjIDLo uint64
	ObjIDHi uint64
	Offset  uint64
	Length  uint32
	Class   objstore.PriorityClass
	_       uint8
	_       uint16
}

// Compile-time assertion that BlockKey is exactly 32 bytes.
var (
	_ [32 - unsafe.Sizeof(BlockKey{})]byte
	_ [unsafe.Sizeof(BlockKey{}) - 32]byte
)

// NewBlockKey constructs a 32-byte BlockKey for [offset, offset+length) of an object.
func NewBlockKey(objIDLo, objIDHi uint64, offset uint64, length uint32, class objstore.PriorityClass) BlockKey {
	return BlockKey{
		ObjIDLo: objIDLo,
		ObjIDHi: objIDHi,
		Offset:  offset,
		Length:  length,
		Class:   class,
	}
}

// ComputeObjID derives the 128-bit immutable object identifier (lo, hi) from
// SHA-256(bucket + "\x00" + key + "\x00" + NormalizeETag(etag)).
// Computed once when an object or part is opened (collision probability < 2^-128).
func ComputeObjID(bucket, key, etag string) (lo, hi uint64) {
	etag = objstore.NormalizeETag(etag)
	need := len(bucket) + 1 + len(key) + 1 + len(etag)

	var sum [sha256.Size]byte
	if need <= 512 {
		var buf [512]byte
		n := copy(buf[:], bucket)
		buf[n] = 0
		n++
		n += copy(buf[n:], key)
		buf[n] = 0
		n++
		n += copy(buf[n:], etag)
		sum = sha256.Sum256(buf[:n])
	} else {
		buf := make([]byte, need)
		n := copy(buf, bucket)
		buf[n] = 0
		n++
		n += copy(buf[n:], key)
		buf[n] = 0
		n++
		copy(buf[n:], etag)
		sum = sha256.Sum256(buf)
	}

	return binary.LittleEndian.Uint64(sum[0:8]), binary.LittleEndian.Uint64(sum[8:16])
}

// SlotSizeForClass returns the fixed L1 slab slot byte capacity for c
// (64 KiB for ClassMetadata and ClassIndex; 256 KiB for ClassColumnar and ClassTextBlob).
func SlotSizeForClass(c objstore.PriorityClass) int {
	if c >= objstore.ClassIndex {
		return MetaSlotBytes
	}
	return DataSlotBytes
}

// IsHotControlClass reports whether c belongs to the reserved Hot/Control pool
// (ClassMetadata and ClassIndex).
func IsHotControlClass(c objstore.PriorityClass) bool {
	return c >= objstore.ClassIndex
}

// AlignBlockRange snaps offset down to class's cache block boundary and returns
// the aligned block offset and clamped byte length within objectSize.
func AlignBlockRange(offset, objectSize int64, class objstore.PriorityClass) (alignedOff uint64, alignedLen uint32, ok bool) {
	if offset < 0 || objectSize <= 0 || offset >= objectSize {
		return 0, 0, false
	}
	blockSize := int64(SlotSizeForClass(class))
	start := offset &^ (blockSize - 1)
	rem := min(blockSize, objectSize-start)
	if rem <= 0 || rem > math.MaxUint32 {
		return 0, 0, false
	}
	return uint64(start), uint32(rem), true
}

// Shard maps k to one of the 64 cache shards [0, 63].
// Folds upper ObjIDLo bits (preserving ObjIDLo in [0, 63] unchanged at Offset == 0)
// and adds the aligned block index so 64 consecutive blocks of a single object
// visit all 64 shards once without linear mod-64 stride collisions.
func (k BlockKey) Shard() int {
	shift := uint(18) - (uint(k.Class) & 2)
	blk := k.Offset >> shift
	folded := k.ObjIDLo ^ (k.ObjIDLo >> 17) ^ (k.ObjIDLo >> 35)
	return int((folded + blk) & shardMask)
}

// Hash computes a 64-bit full-avalanche hash over all value fields of k.
// Guaranteed non-zero so 0 serves as the empty sentinel in flat hash tables.
func (k BlockKey) Hash() uint64 {
	const (
		prime1 = 0x9e3779b185ebca87
		prime2 = 0xc2b2ae3d27d4eb4f
		prime3 = 0x165667b19e3779f9
	)
	meta := uint64(k.Length) | (uint64(k.Class) << 32)
	hi, lo := bits.Mul64(k.ObjIDLo^k.Offset*prime1, k.ObjIDHi^meta*prime2^prime3)
	h := hi ^ lo
	h ^= h >> 33
	h *= prime2
	h ^= h >> 29
	if h == 0 {
		return 1
	}
	return h
}

func nonZeroFingerprint(fp uint64) uint64 {
	if fp == 0 {
		return 1
	}
	return fp
}

func nextPow2(n int) int {
	if n <= 1 {
		return 1
	}
	return 1 << bits.Len(uint(n-1))
}
