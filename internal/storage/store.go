package storage

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
)

// Config holds storage configuration (can be embedded or passed)
type StorageConfig struct {
	MemTableMaxSize          int
	MaxSSTablesBeforeCompact int
	SSTablesToCompact        int
	BloomFilterBaseSize      int
	DataDir                  string
	WALSyncOnEveryWrite      bool
}

type SSTable struct {
	File  string
	Index Index
	Bloom Filter
}

type MemTable struct {
	data       map[string]*Record
	mu         sync.RWMutex
	wal        *WAL
	entryCount int
}

type Store struct {
	mu           sync.Mutex
	active       *MemTable
	immutables   []*MemTable
	flushCh      chan *MemTable
	compactionCh chan struct{} // trigger compaction
	compacting   sync.Mutex    // prevent concurrent compactions
	sstableID    int
	walID        int
	sstables     atomic.Value // holds []SSTable
	config       StorageConfig
}

func findLatestWAL() (string, int) {
	files, _ := filepath.Glob("wal-*.log")

	maxID := -1
	var latest string

	for _, f := range files {
		var id int
		_, err := fmt.Sscanf(f, "wal-%d.log", &id)
		if err != nil {
			continue
		}
		if id > maxID {
			maxID = id
			latest = f
		}
	}

	return latest, maxID
}

func findSSTables() []string {
	files, _ := filepath.Glob("sstable-*.db")
	sort.Strings(files)
	return files
}

func findMaxSSTableID() int {
	files, _ := filepath.Glob("sstable-*.db")

	maxID := -1
	for _, f := range files {
		var id int
		_, err := fmt.Sscanf(f, "sstable-%d.db", &id)
		if err != nil {
			continue
		}
		if id > maxID {
			maxID = id
		}
	}
	return maxID
}

// NewStore creates a new Store with default configuration
func NewStore() *Store {
	return NewStoreWithConfig(StorageConfig{
		MemTableMaxSize:          1000,
		MaxSSTablesBeforeCompact: 5,
		SSTablesToCompact:        3,
		BloomFilterBaseSize:      1024,
		DataDir:                  ".",
		WALSyncOnEveryWrite:      true,
	})
}

// NewStoreWithConfig creates a new Store with the given configuration
func NewStoreWithConfig(config StorageConfig) *Store {
	store := &Store{
		flushCh:      make(chan *MemTable, 16),
		compactionCh: make(chan struct{}, 1), // buffered to avoid blocking
		config:       config,
	}
	store.sstables.Store([]SSTable{})

	if err := store.recoverWAL(); err != nil {
		log.Printf("[STARTUP] WAL recovery error: %v, continuing anyway", err)
		// Continue startup even if WAL recovery fails
	}
	store.recoverSSTables()

	go store.flushWorker()
	go store.compactionWorker()
	return store
}

func (s *Store) Put(key, value string) error {
	// 1️⃣ Stabilize active memtable pointer
	s.mu.Lock()
	mem := s.active
	s.mu.Unlock()

	// 2️⃣ WAL write (no store lock)
	entry := encodeWALEntry("PUT", key, value)
	if err := mem.wal.Write(entry); err != nil {
		return fmt.Errorf("failed to write to WAL: %w", err)
	}

	// 3️⃣ MemTable write
	mem.mu.Lock()
	mem.data[key] = &Record{Value: value}
	mem.entryCount++
	needRotate := mem.entryCount >= s.config.MemTableMaxSize
	mem.mu.Unlock()

	// 4️⃣ Rotate if needed (short store lock)
	if needRotate {
		s.mu.Lock()
		if s.active == mem { // double-check
			if err := s.rotateMemTable(); err != nil {
				s.mu.Unlock()
				return err
			}
		}
		s.mu.Unlock()
	}

	return nil
}
func (s *Store) Delete(key string) error {
	// 1️⃣ Stabilize active memtable pointer
	s.mu.Lock()
	mem := s.active
	s.mu.Unlock()

	// 2️⃣ WAL write (no store lock)
	entry := encodeWALEntry("DEL", key, "")
	if err := mem.wal.Write(entry); err != nil {
		return fmt.Errorf("failed to write to WAL: %w", err)
	}

	// 3️⃣ MemTable write
	mem.mu.Lock()
	mem.data[key] = &Record{Deleted: true}
	mem.entryCount++
	needRotate := mem.entryCount >= s.config.MemTableMaxSize
	mem.mu.Unlock()

	// 4️⃣ Rotate if needed (short store lock)
	if needRotate {
		s.mu.Lock()
		if s.active == mem { // double-check
			if err := s.rotateMemTable(); err != nil {
				s.mu.Unlock()
				return err
			}
		}
		s.mu.Unlock()
	}

	return nil
}

func (s *Store) Get(key string) (*Record, bool) {

	// 1️⃣ Stabilize active memtable pointer
	s.mu.Lock()
	active := s.active
	imms := s.immutables
	s.mu.Unlock()

	// 2️⃣ Active MemTable
	active.mu.RLock()
	if rec, ok := active.data[key]; ok {
		active.mu.RUnlock()
		if rec.Deleted {
			log.Printf("[GET] key=%s found in active memtable but deleted", key)
			return nil, false
		}
		log.Printf("[GET] key=%s hit in active memtable", key)
		return rec, true
	}
	active.mu.RUnlock()

	// 3️⃣ Immutable MemTables (newest → oldest)
	for i := len(imms) - 1; i >= 0; i-- {
		mem := imms[i]

		mem.mu.RLock()
		if rec, ok := mem.data[key]; ok {
			mem.mu.RUnlock()
			if rec.Deleted {
				log.Printf("[GET] key=%s found in immutable memtable index=%d but deleted", key, i)
				return nil, false
			}
			log.Printf("[GET] key=%s hit in immutable memtable index=%d", key, i)
			return rec, true
		}
		mem.mu.RUnlock()
	}

	// 4️⃣ SSTables (snapshot, newest → oldest)
	sstables := s.sstables.Load().([]SSTable)

	for i := len(sstables) - 1; i >= 0; i-- {
		sst := sstables[i]

		if !sst.Bloom.MightContain(key) {
			log.Println("[BLOOM] skip sstable", sst.File)
			continue
		}

		reader := NewSSTableReader(sst.File, sst.Index)
		if rec, ok := reader.Get(key); ok {
			log.Printf("[GET] key=%s hit in sstable file=%s index=%d", key, sst.File, i)
			return rec, true
		}
	}

	log.Printf("[GET] key=%s not found", key)
	return nil, false
}

func (s *Store) BatchPut(keys []string, values []string) error {
	if len(keys) != len(values) {
		return fmt.Errorf("keys and values length mismatch")
	}

	// 1️⃣ Stabilize active memtable pointer
	s.mu.Lock()
	mem := s.active
	s.mu.Unlock()

	// 2️⃣ Append all entries to WAL without syncing each
	for i := 0; i < len(keys); i++ {
		entry := encodeWALEntry("PUT", keys[i], values[i])
		if err := mem.wal.WriteWithoutSync(entry); err != nil {
			return fmt.Errorf("WAL write failed: %w", err)
		}
	}

	// 3️⃣ Sync once at the end
	if err := mem.wal.Sync(); err != nil {
		return fmt.Errorf("WAL sync failed: %w", err)
	}

	// 4️⃣ Apply all entries to MemTable
	mem.mu.Lock()
	for i := 0; i < len(keys); i++ {
		mem.data[keys[i]] = &Record{Value: values[i]}
		mem.entryCount++
	}
	needRotate := mem.entryCount >= s.config.MemTableMaxSize
	mem.mu.Unlock()

	// 5️⃣ Rotate if needed (short store lock)
	if needRotate {
		s.mu.Lock()
		if s.active == mem { // double-check
			if err := s.rotateMemTable(); err != nil {
				s.mu.Unlock()
				return err
			}
		}
		s.mu.Unlock()
	}

	return nil
}

func (s *Store) Range(start, end string) map[string]string {

	// 1️⃣ Snapshot pointers (short store lock)
	s.mu.Lock()
	active := s.active
	imms := s.immutables
	s.mu.Unlock()

	var iters []Iterator

	// 2️⃣ Active MemTable (copy map)
	active.mu.RLock()
	activeCopy := make(map[string]*Record, len(active.data))
	for k, v := range active.data {
		activeCopy[k] = v
	}
	active.mu.RUnlock()

	iters = append(iters,
		NewMemTableIterator(activeCopy, start, end),
	)

	// 3️⃣ Immutable MemTables (new → old, copy each)
	for i := len(imms) - 1; i >= 0; i-- {
		mem := imms[i]

		mem.mu.RLock()
		memCopy := make(map[string]*Record, len(mem.data))
		for k, v := range mem.data {
			memCopy[k] = v
		}
		mem.mu.RUnlock()

		iters = append(iters,
			NewMemTableIterator(memCopy, start, end),
		)
	}

	// 4️⃣ SSTables snapshot (lock-free)
	sstables := s.sstables.Load().([]SSTable)

	for i := len(sstables) - 1; i >= 0; i-- {
		it, err := NewSSTableIterator(sstables[i].File, start, end)
		if err == nil {
			iters = append(iters, it)
		}
	}

	// 5️⃣ Merge & materialize result
	merge := NewMergeIterator(iters)
	defer merge.Close()

	result := make(map[string]string)
	for merge.Valid() {
		rec := merge.Value()
		if !rec.Deleted {
			result[merge.Key()] = rec.Value
		}
		merge.Next()
	}

	return result
}

func (s *Store) rotateMemTable() error {
	log.Println("[MEMTABLE] rotating")

	// Ensure WAL is synced before rotating (critical for durability)
	if err := s.active.wal.Sync(); err != nil {
		log.Printf("[MEMTABLE] warning: failed to sync WAL before rotation: %v", err)
		// Continue anyway - data is already in WAL
	}

	immutable := s.active
	newImms := append([]*MemTable{}, s.immutables...)
	newImms = append(newImms, immutable)
	s.immutables = newImms
	s.flushCh <- immutable

	newWAL, err := s.newWAL()
	if err != nil {
		return fmt.Errorf("failed to create new WAL: %w", err)
	}

	s.active = &MemTable{
		data: make(map[string]*Record),
		wal:  newWAL,
	}
	return nil
}

func (s *Store) newWAL() (*WAL, error) {
	path := fmt.Sprintf("wal-%d.log", s.walID)
	s.walID++
	wal, err := OpenWAL(path)
	if err != nil {
		return nil, err
	}
	wal.SetSyncMode(s.config.WALSyncOnEveryWrite)
	return wal, nil
}

func (s *Store) flushWorker() {
	for mem := range s.flushCh {
		log.Println("[FLUSH] started")

		// 1️⃣ Snapshot memtable data safely
		mem.mu.RLock()
		dataCopy := make(map[string]*Record, len(mem.data))
		for k, v := range mem.data {
			dataCopy[k] = v
		}
		mem.mu.RUnlock()

		file, index, bloom, err := FlushMemTable(
			dataCopy,
			s.sstableID,
			uint64(s.config.BloomFilterBaseSize),
		)
		if err != nil {
			log.Printf("[FLUSH] failed: %v, will retry on next rotation", err)
			continue
		}

		// 2️⃣ Publish new SSTable + remove immutable (short store lock)
		s.mu.Lock()

		// publish SSTable snapshot
		old := s.sstables.Load().([]SSTable)
		newSlice := append([]SSTable{}, old...)
		newSlice = append(newSlice, SSTable{
			File:  file,
			Index: index,
			Bloom: bloom,
		})
		s.sstables.Store(newSlice)
		s.sstableID++
		sstableCount := len(newSlice)

		// remove immutable memtable (copy-on-write)
		newImms := make([]*MemTable, 0, len(s.immutables))
		for _, m := range s.immutables {
			if m != mem {
				newImms = append(newImms, m)
			}
		}
		s.immutables = newImms

		s.mu.Unlock()

		// 3️⃣ Cleanup WAL after successful flush
		mem.wal.CloseAndDelete()

		log.Printf("[FLUSH] completed, SSTable count: %d", sstableCount)

		// 4️⃣ Trigger compaction if threshold reached
		if sstableCount >= s.config.MaxSSTablesBeforeCompact {
			select {
			case s.compactionCh <- struct{}{}:
				log.Println("[COMPACTION] triggered")
			default:
			}
		}
	}
}

func (s *Store) recoverWAL() error {
	latestWAL, maxID := findLatestWAL()
	s.walID = maxID + 1

	s.active = &MemTable{
		data: make(map[string]*Record),
	}

	if latestWAL == "" {
		wal, err := s.newWAL()
		if err != nil {
			return fmt.Errorf("failed to create new WAL: %w", err)
		}
		s.active.wal = wal
		log.Println("[RECOVERY] no WAL found, fresh start")
		return nil
	}

	wal, err := OpenWAL(latestWAL)
	if err != nil {
		log.Printf("[RECOVERY] failed to open WAL %s: %v, starting fresh", latestWAL, err)
		// Start fresh if WAL can't be opened
		newWAL, err := s.newWAL()
		if err != nil {
			return fmt.Errorf("failed to create new WAL after recovery failure: %w", err)
		}
		s.active.wal = newWAL
		return nil
	}
	s.active.wal = wal

	if err := wal.Replay(func(op, key, value string) {
		switch op {
		case "PUT":
			s.active.data[key] = &Record{Value: value}
			s.active.entryCount++
		case "DEL":
			s.active.data[key] = &Record{Deleted: true}
			s.active.entryCount++
		}
	}); err != nil {
		log.Printf("[RECOVERY] WAL replay error: %v, continuing with partial recovery", err)
		// Continue with whatever we recovered
	}

	log.Printf("[RECOVERY] WAL replayed file=%s entries=%d",
		latestWAL, s.active.entryCount)
	return nil
}

func (s *Store) recoverSSTables() {
	files := findSSTables()
	maxID := -1
	var recovered []SSTable

	for _, file := range files {
		var id int
		if _, err := fmt.Sscanf(file, "sstable-%d.db", &id); err == nil {
			if id > maxID {
				maxID = id
			}
		}
		index, bloom, err := s.rebuildSSTableMetadata(file)
		if err != nil {
			log.Printf("[RECOVERY] failed to recover sstable %s: %v, skipping", file, err)
			// Skip corrupted SSTables - continue with others
			continue
		}

		recovered = append(recovered, SSTable{
			File:  file,
			Index: index,
			Bloom: bloom,
		})
		s.sstables.Store(recovered)
		s.sstableID = maxID + 1
		log.Printf("[RECOVERY] SSTable loaded file=%s", file)
	}
}

func (s *Store) rebuildSSTableMetadata(file string) (Index, Filter, error) {
	index := &SSTableIndex{
		Offsets: make(map[string]int64),
	}
	filter := NewBloomFilter(uint64(s.config.BloomFilterBaseSize))

	f, err := os.Open(file)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()

	buf := make([]byte, 4096)
	var offset int64

	for {
		// Save current offset (start of entry)
		entryOffset := offset

		// Read at least 4 bytes for key length
		n, err := f.Read(buf)
		if err != nil && n == 0 {
			break
		}
		if n < 4 {
			break
		}

		// Decode entry to get key
		key, _, bytesRead, decodeErr := decodeSSTableEntry(buf[:n])
		if decodeErr != nil {
			// If we can't decode, skip this entry
			// This shouldn't happen in a valid SSTable, but handle gracefully
			break
		}

		// Add to index and filter
		filter.Add(key)
		index.Add(key, entryOffset)

		// Move offset forward
		offset += int64(bytesRead)

		// If we read more than needed, seek back
		if bytesRead < n {
			f.Seek(offset, 0)
		}
	}

	// ✅ return only metadata
	return index, filter, nil
}

// compactionWorker runs in background and compacts SSTables when triggered
func (s *Store) compactionWorker() {
	for range s.compactionCh {
		s.compactSSTables()
	}
}

// compactSSTables merges the oldest N SSTables into a single new SSTable
func (s *Store) compactSSTables() {
	// Prevent concurrent compactions
	if !s.compacting.TryLock() {
		log.Println("[COMPACTION] already in progress, skipping")
		return
	}
	defer s.compacting.Unlock()

	// 1️⃣ Snapshot current SSTables
	sstables := s.sstables.Load().([]SSTable)
	sstableCount := len(sstables)

	if sstableCount < s.config.MaxSSTablesBeforeCompact {
		log.Println("[COMPACTION] not needed, SSTable count below threshold")
		return
	}

	// 2️⃣ Determine how many SSTables to merge
	toMerge := s.config.SSTablesToCompact
	if sstableCount < toMerge {
		toMerge = sstableCount
	}

	log.Printf("[COMPACTION] starting, merging %d oldest SSTables", toMerge)

	// 3️⃣ Select SSTables to merge (oldest first)
	sstablesToMerge := make([]SSTable, toMerge)
	copy(sstablesToMerge, sstables[:toMerge])

	remainingSSTables := make([]SSTable, len(sstables)-toMerge)
	copy(remainingSSTables, sstables[toMerge:])

	// 4️⃣ Create iterators (newest → oldest)
	var iters []Iterator
	for i := len(sstablesToMerge) - 1; i >= 0; i-- {
		sst := sstablesToMerge[i]
		it, err := NewSSTableIterator(sst.File, "", "")
		if err != nil {
			log.Printf("[COMPACTION] failed to create iterator for %s: %v", sst.File, err)
			for _, openedIt := range iters {
				openedIt.Close()
			}
			return
		}
		iters = append(iters, it)
	}

	merge := NewMergeIterator(iters)
	defer merge.Close()

	// 5️⃣ Allocate new SSTable ID (short store lock)
	s.mu.Lock()
	newID := s.sstableID
	s.sstableID++
	s.mu.Unlock()

	filename := fmt.Sprintf("sstable-%d.db", newID)
	index := &SSTableIndex{
		Offsets: make(map[string]int64),
	}

	// 6️⃣ Bloom filter sizing (unchanged)
	estimatedKeys := 0
	for _, sst := range sstablesToMerge {
		if idx, ok := sst.Index.(*SSTableIndex); ok {
			estimatedKeys += len(idx.Keys)
		}
	}

	bloomSize := int(float64(estimatedKeys) * 0.5 * 10)
	if bloomSize < s.config.BloomFilterBaseSize {
		bloomSize = s.config.BloomFilterBaseSize
	}
	filter := NewBloomFilter(uint64(bloomSize))

	builder, err := NewSSTableBuilder(filename, index, filter)
	if err != nil {
		log.Printf("[COMPACTION] failed to create builder: %v", err)
		return
	}

	// 7️⃣ Write merged data
	entryCount := 0
	for merge.Valid() {
		rec := merge.Value()
		if !rec.Deleted {
			if err := builder.Add(merge.Key(), rec.Value); err != nil {
				builder.Close()
				os.Remove(filename)
				log.Printf("[COMPACTION] failed to write entry: %v", err)
				return
			}
			entryCount++
		}
		merge.Next()
	}

	if err := builder.Close(); err != nil {
		os.Remove(filename)
		log.Printf("[COMPACTION] failed to close builder: %v", err)
		return
	}

	// 8️⃣ Publish new SSTable snapshot atomically
	newSnapshot := make([]SSTable, 0, len(remainingSSTables)+1)
	newSnapshot = append(newSnapshot, SSTable{
		File:  filename,
		Index: index,
		Bloom: filter,
	})
	newSnapshot = append(newSnapshot, remainingSSTables...)

	s.sstables.Store(newSnapshot)

	// 9️⃣ Delete old SSTables
	for _, sst := range sstablesToMerge {
		if err := os.Remove(sst.File); err != nil {
			log.Printf("[COMPACTION] warning: failed to delete %s: %v", sst.File, err)
		} else {
			log.Printf("[COMPACTION] deleted old SSTable: %s", sst.File)
		}
	}

	log.Printf("[COMPACTION] completed, merged %d SSTables into %s (%d entries)",
		toMerge, filename, entryCount)

	// 🔁 Trigger another compaction if needed
	if len(newSnapshot) >= s.config.MaxSSTablesBeforeCompact {
		select {
		case s.compactionCh <- struct{}{}:
		default:
		}
	}
}
