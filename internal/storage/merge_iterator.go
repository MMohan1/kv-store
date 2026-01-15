package storage

type mergeItem struct {
	it       Iterator
	priority int // lower = newer
}

type MergeIterator struct {
	items []mergeItem
	curK  string
	curV  *Record
	valid bool
}

func NewMergeIterator(iters []Iterator) *MergeIterator {
	items := make([]mergeItem, 0)
	for i, it := range iters {
		if it.Valid() {
			items = append(items, mergeItem{
				it:       it,
				priority: i,
			})
		}
	}
	m := &MergeIterator{items: items}
	m.advance()
	return m
}

func (m *MergeIterator) advance() {
	m.valid = false

	// 1️⃣ Remove exhausted iterators
	active := m.items[:0]
	for _, item := range m.items {
		if item.it.Valid() {
			active = append(active, item)
		}
	}
	m.items = active

	if len(m.items) == 0 {
		return
	}

	// 2️⃣ Pick best (smallest key, highest priority)
	best := m.items[0]
	for i := 1; i < len(m.items); i++ {
		it := m.items[i]
		if it.it.Key() < best.it.Key() ||
			(it.it.Key() == best.it.Key() &&
				it.priority < best.priority) {
			best = it
		}
	}

	key := best.it.Key()
	val := best.it.Value()

	// 3️⃣ Advance all iterators with this key
	for i := range m.items {
		if m.items[i].it.Valid() &&
			m.items[i].it.Key() == key {
			m.items[i].it.Next()
		}
	}

	// 4️⃣ Tombstone → skip and continue
	if val.Deleted {
		m.advance()
		return
	}

	m.curK = key
	m.curV = val
	m.valid = true
}

func (m *MergeIterator) Valid() bool {
	return m.valid
}

func (m *MergeIterator) Key() string {
	return m.curK
}

func (m *MergeIterator) Value() *Record {
	return m.curV
}

func (m *MergeIterator) Next() {
	m.advance()
}

func (m *MergeIterator) Close() {
	for _, it := range m.items {
		it.it.Close()
	}
}
