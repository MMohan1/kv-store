package storage

import "sort"

type MemTableIterator struct {
	keys []string
	data map[string]*Record
	pos  int
}

func NewMemTableIterator(
	data map[string]*Record,
	start, end string,
) *MemTableIterator {

	keys := make([]string, 0)
	for k := range data {
		if (start == "" || k >= start) && (end == "" || k <= end) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)

	return &MemTableIterator{
		keys: keys,
		data: data,
		pos:  0,
	}
}

func (it *MemTableIterator) Valid() bool {
	return it.pos < len(it.keys)
}

func (it *MemTableIterator) Key() string {
	return it.keys[it.pos]
}

func (it *MemTableIterator) Value() *Record {
	return it.data[it.keys[it.pos]]
}

func (it *MemTableIterator) Next() {
	it.pos++
}

func (it *MemTableIterator) Close() {}
