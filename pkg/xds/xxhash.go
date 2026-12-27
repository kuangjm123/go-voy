package xds

import (
	"encoding/binary"
	"math/bits"
	"strconv"
)

// Standard xxHash64 primes (seed = 0).
const (
	xxhPrime1 uint64 = 11400714785074694791
	xxhPrime2 uint64 = 14029467366897019727
	xxhPrime3 uint64 = 1609587929392839161
	xxhPrime4 uint64 = 9650029242287828579
	xxhPrime5 uint64 = 2870177450012600261
)

// XXHash64 computes the standard 64-bit xxHash (seed 0) of b.
func XXHash64(b []byte) uint64 {
	n := len(b)
	var h uint64
	i := 0

	if n >= 32 {
		v1 := xxhPrime1
		v1 += xxhPrime2
		v2 := xxhPrime2
		v3 := uint64(0)
		v4 := ^xxhPrime1 + 1

		for i <= n-32 {
			v1 = xxhRound(v1, binary.LittleEndian.Uint64(b[i:i+8]))
			v2 = xxhRound(v2, binary.LittleEndian.Uint64(b[i+8:i+16]))
			v3 = xxhRound(v3, binary.LittleEndian.Uint64(b[i+16:i+24]))
			v4 = xxhRound(v4, binary.LittleEndian.Uint64(b[i+24:i+32]))
			i += 32
		}

		h = bits.RotateLeft64(v1, 1) + bits.RotateLeft64(v2, 7) + bits.RotateLeft64(v3, 12) + bits.RotateLeft64(v4, 18)
		h = xxhMergeRound(h, v1)
		h = xxhMergeRound(h, v2)
		h = xxhMergeRound(h, v3)
		h = xxhMergeRound(h, v4)
	} else {
		h = xxhPrime5
	}

	h += uint64(n)

	for i+8 <= n {
		k1 := xxhRound(0, binary.LittleEndian.Uint64(b[i:i+8]))
		h ^= k1
		h = bits.RotateLeft64(h, 27)*xxhPrime1 + xxhPrime4
		i += 8
	}

	if i+4 <= n {
		h ^= uint64(binary.LittleEndian.Uint32(b[i:i+4])) * xxhPrime1
		h = bits.RotateLeft64(h, 23)*xxhPrime2 + xxhPrime3
		i += 4
	}

	for i < n {
		h ^= uint64(b[i]) * xxhPrime5
		h = bits.RotateLeft64(h, 11) * xxhPrime1
		i++
	}

	h ^= h >> 33
	h *= xxhPrime2
	h ^= h >> 29
	h *= xxhPrime3
	h ^= h >> 32
	return h
}

func xxhRound(acc, input uint64) uint64 {
	acc += input * xxhPrime2
	acc = bits.RotateLeft64(acc, 31)
	acc *= xxhPrime1
	return acc
}

func xxhMergeRound(acc, val uint64) uint64 {
	val = xxhRound(0, val)
	acc ^= val
	acc = acc*xxhPrime1 + xxhPrime4
	return acc
}

// VersionHash returns the deterministic stateless resource version string
// (hex-encoded xxHash64) for deterministic protobuf bytes.
func VersionHash(raw []byte) string {
	return strconv.FormatUint(XXHash64(raw), 16)
}
