package storage

import (
	"hash/fnv"
)

type BloomFilter struct {
	bits []bool
	size uint64
}

func NewBloomFilter(size uint64) *BloomFilter {
	return &BloomFilter{
		bits: make([]bool, size),
		size: size,
	}
}

func (b *BloomFilter) Add(key string) {
	for _, h := range bloomHashes(key) {
		b.bits[h%b.size] = true
	}
}

func (b *BloomFilter) MightContain(key string) bool {
	for _, h := range bloomHashes(key) {
		if !b.bits[h%b.size] {
			return false
		}
	}
	return true
}

func bloomHashes(key string) []uint64 {
	h1 := fnv.New64a()
	h1.Write([]byte(key))
	sum1 := h1.Sum64()

	h2 := fnv.New64()
	h2.Write([]byte(key))
	sum2 := h2.Sum64()

	return []uint64{sum1, sum2}
}
