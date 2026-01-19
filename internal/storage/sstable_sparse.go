package storage

import (
	"fmt"
	"sort"
)

const IndexInterval = 3

type SSSparseIndex struct {
	Offsets    map[string]int64
	Keys       []string // sorted
	entryCount uint64
}

func (s *SSSparseIndex) Add(key string, offset int64) {

	if s.entryCount%IndexInterval == 0 {
		s.Offsets[key] = offset
		s.Keys = append(s.Keys, key)
	}
	s.entryCount++

}

func (s *SSSparseIndex) Seek(key string) (int64, bool) {
	if len(s.Keys) == 0 {
		return 0, false
	}

	i := sort.Search(len(s.Keys), func(i int) bool {
		return s.Keys[i] > key
	})

	if i > 0 {
		return s.Offsets[s.Keys[i-1]], true
	}
	return 0, false
}

func FlushMemTableSparse(
	data map[string]*Record,
	id int,
	bloomFilterSize uint64,
) (string, *SSSparseIndex, *BloomFilter, error) {

	filename := fmt.Sprintf("sstable-%d.db", id)

	index := &SSSparseIndex{
		Offsets: make(map[string]int64),
	}
	filter := NewBloomFilter(bloomFilterSize)

	builder, err := NewSSTableBuilder(filename, index, filter)
	if err != nil {
		return "", nil, nil, err
	}
	defer builder.Close()

	keys := make([]string, 0, len(data))
	for k := range data {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		rec := data[k]
		if rec.Deleted {
			continue
		}
		if err := builder.Add(k, rec.Value); err != nil {
			return "", nil, nil, err
		}
	}

	return filename, index, filter, nil
}
