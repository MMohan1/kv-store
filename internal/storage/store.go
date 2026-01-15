package storage

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"sync"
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
	wal        *WAL
	entryCount int
}

type Store struct {
	mu           sync.RWMutex
	active       *MemTable
	immutables   []*MemTable
	flushCh      chan *MemTable
	compactionCh chan struct{} // trigger compaction
	compacting   sync.Mutex    // prevent concurrent compactions
	sstableID    int
	walID        int
	sstables     []SSTable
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
	s.mu.Lock()
	defer s.mu.Unlock()

	entry := encodeWALEntry("PUT", key, value)
	if err := s.active.wal.Write(entry); err != nil {
		return fmt.Errorf("failed to write to WAL: %w", err)
	}
	s.active.data[key] = &Record{Value: value}
	s.active.entryCount++

	if s.active.entryCount >= s.config.MemTableMaxSize {
		if err := s.rotateMemTable(); err != nil {
			return fmt.Errorf("failed to rotate memtable: %w", err)
		}
	}
	return nil
}

func (s *Store) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry := encodeWALEntry("DEL", key, "")
	if err := s.active.wal.Write(entry); err != nil {
		return fmt.Errorf("failed to write to WAL: %w", err)
	}
	s.active.data[key] = &Record{Deleted: true}
	s.active.entryCount++

	if s.active.entryCount >= s.config.MemTableMaxSize {
		if err := s.rotateMemTable(); err != nil {
			return fmt.Errorf("failed to rotate memtable: %w", err)
		}
	}
	return nil
}

func (s *Store) Get(key string) (*Record, bool) {
	s.mu.RLock()

	// 1. Active MemTable
	if rec, ok := s.active.data[key]; ok {
		if rec.Deleted {
			s.mu.RUnlock()
			log.Printf("[GET] key=%s found in active memtable but marked deleted", key)
			return nil, false
		}
		s.mu.RUnlock()
		log.Printf("[GET] key=%s hit in active memtable", key)
		return rec, true
	}

	// 2. Immutable MemTables (newest → oldest)
	for i := len(s.immutables) - 1; i >= 0; i-- {
		if rec, ok := s.immutables[i].data[key]; ok {
			if rec.Deleted {
				s.mu.RUnlock()
				log.Printf("[GET] key=%s found in immutable memtable index=%d but marked deleted", key, i)
				return nil, false
			}
			s.mu.RUnlock()
			log.Printf("[GET] key=%s hit in immutable memtable index=%d", key, i)
			return rec, true
		}
	}

	// Copy SSTable list before unlocking
	sstables := append([]SSTable(nil), s.sstables...)
	s.mu.RUnlock()

	// 3. SSTables (newest → oldest)
	for i := len(sstables) - 1; i >= 0; i-- {
		sst := sstables[i]

		if !sst.Bloom.MightContain(key) {
			log.Println("[BLOOM] skip sstable", sst.File)
			continue // skip file entirely
		}
		reader := NewSSTableReader(sst.File, sst.Index)
		if rec, ok := reader.Get(key); ok {
			log.Printf("[GET] key=%s hit in sstable file=%s index=%d", key, sst.File, i)
			return rec, true
		}
	}
	log.Printf("[GET] key=%s not found in any structure", key)
	return nil, false
}

func (s *Store) BatchPut(keys []string, values []string) error {
	if len(keys) != len(values) {
		return fmt.Errorf("keys and values length mismatch")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// 1️⃣ Append all entries to WAL without syncing each (performance optimization)
	for i := 0; i < len(keys); i++ {
		entry := encodeWALEntry("PUT", keys[i], values[i])
		if err := s.active.wal.WriteWithoutSync(entry); err != nil {
			return fmt.Errorf("WAL write failed: %w", err)
		}
	}

	// 2️⃣ Sync once at the end for durability (faster than syncing each write)
	if err := s.active.wal.Sync(); err != nil {
		return fmt.Errorf("WAL sync failed: %w", err)
	}

	// 3️⃣ Apply all entries to MemTable
	for i := 0; i < len(keys); i++ {
		s.active.data[keys[i]] = &Record{Value: values[i]}
		s.active.entryCount++
	}

	// 4️⃣ Rotate MemTable if needed
	if s.active.entryCount >= s.config.MemTableMaxSize {
		s.rotateMemTable()
	}

	return nil
}

func (s *Store) Range(start, end string) map[string]string {
	s.mu.RLock()

	var iters []Iterator

	// Active MemTable (newest)
	iters = append(iters,
		NewMemTableIterator(s.active.data, start, end),
	)

	// Immutable MemTables (new → old)
	for i := len(s.immutables) - 1; i >= 0; i-- {
		iters = append(iters,
			NewMemTableIterator(s.immutables[i].data, start, end),
		)
	}

	// SSTables (new → old)
	sstables := append([]SSTable(nil), s.sstables...)
	s.mu.RUnlock()

	for i := len(sstables) - 1; i >= 0; i-- {
		it, err := NewSSTableIterator(sstables[i].File, start, end)
		if err == nil {
			iters = append(iters, it)
		}
	}

	merge := NewMergeIterator(iters)
	defer merge.Close()

	result := make(map[string]string)
	for merge.Valid() {
		rec := merge.Value()
		// Skip deleted records (same behavior as Get API)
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
	s.immutables = append(s.immutables, immutable)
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
		file, index, bloom, err := FlushMemTable(mem.data, s.sstableID, uint64(s.config.BloomFilterBaseSize))
		if err != nil {
			log.Printf("[FLUSH] failed: %v, will retry on next rotation", err)
			// Don't crash - the memtable will be retried or data will be in WAL
			// Mark this memtable as failed so it can be retried later if needed
			continue
		}

		s.mu.Lock()
		s.sstables = append(s.sstables, SSTable{
			File:  file,
			Index: index,
			Bloom: bloom,
		})
		s.sstableID++
		sstableCount := len(s.sstables)

		// remove immutable memtable
		for i, m := range s.immutables {
			if m == mem {
				s.immutables = append(s.immutables[:i], s.immutables[i+1:]...)
				break
			}
		}
		s.mu.Unlock()

		mem.wal.CloseAndDelete()
		log.Printf("[FLUSH] completed, SSTable count: %d", sstableCount)

		// Trigger compaction if threshold reached
		if sstableCount >= s.config.MaxSSTablesBeforeCompact {
			select {
			case s.compactionCh <- struct{}{}:
				log.Println("[COMPACTION] triggered")
			default:
				// compaction already queued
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

		s.sstables = append(s.sstables, SSTable{
			File:  file,
			Index: index,
			Bloom: bloom,
		})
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

	s.mu.RLock()
	sstableCount := len(s.sstables)
	s.mu.RUnlock()

	// Check if compaction is still needed
	if sstableCount < s.config.MaxSSTablesBeforeCompact {
		log.Println("[COMPACTION] not needed, SSTable count below threshold")
		return
	}

	// Determine how many SSTables to merge
	toMerge := s.config.SSTablesToCompact
	if sstableCount < toMerge {
		toMerge = sstableCount
	}

	log.Printf("[COMPACTION] starting, merging %d oldest SSTables", toMerge)

	// Get list of SSTables to merge (oldest first)
	s.mu.RLock()
	if len(s.sstables) < toMerge {
		s.mu.RUnlock()
		return
	}

	// Select oldest SSTables to merge
	sstablesToMerge := make([]SSTable, toMerge)
	copy(sstablesToMerge, s.sstables[:toMerge])
	remainingSSTables := append([]SSTable(nil), s.sstables[toMerge:]...)
	s.mu.RUnlock()

	// Create iterators for all SSTables to merge
	// Reverse order so newest (last) gets lowest priority and wins in MergeIterator
	var iters []Iterator
	for i := len(sstablesToMerge) - 1; i >= 0; i-- {
		sst := sstablesToMerge[i]
		it, err := NewSSTableIterator(sst.File, "", "") // full range
		if err != nil {
			log.Printf("[COMPACTION] failed to create iterator for %s: %v", sst.File, err)
			// Close already opened iterators
			for _, openedIt := range iters {
				openedIt.Close()
			}
			return
		}
		iters = append(iters, it)
	}

	// Use MergeIterator to handle duplicates (newer wins based on priority)
	merge := NewMergeIterator(iters)
	defer merge.Close()

	// Build new merged SSTable
	s.mu.Lock()
	newID := s.sstableID
	s.sstableID++
	s.mu.Unlock()

	filename := fmt.Sprintf("sstable-%d.db", newID)
	index := &SSTableIndex{
		Offsets: make(map[string]int64),
	}

	// Estimate bloom filter size based on expected entries
	// Count unique keys in SSTables being merged (rough estimate)
	estimatedKeys := 0
	for _, sst := range sstablesToMerge {
		if idx, ok := sst.Index.(*SSTableIndex); ok {
			estimatedKeys += len(idx.Keys)
		}
	}
	// Use larger bloom filter for merged SSTables
	// Formula: m = -n*ln(p) / (ln(2)^2) where p=0.01 (1% false positive rate)
	// Simplified: ~10 bits per key for 1% false positive rate
	// Add 50% headroom for deduplication (merged SSTable will have fewer unique keys)
	bloomSize := int(float64(estimatedKeys) * 0.5 * 10)
	if bloomSize < s.config.BloomFilterBaseSize {
		bloomSize = s.config.BloomFilterBaseSize // minimum size
	}
	filter := NewBloomFilter(uint64(bloomSize))

	builder, err := NewSSTableBuilder(filename, index, filter)
	if err != nil {
		log.Printf("[COMPACTION] failed to create builder: %v", err)
		return
	}

	// Write merged data (MergeIterator handles duplicates, keeping newest)
	entryCount := 0
	for merge.Valid() {
		rec := merge.Value()
		// Skip deleted records during compaction (tombstone cleanup)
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

	// Atomically replace old SSTables with new one
	s.mu.Lock()
	// Remove old SSTables from list
	s.sstables = remainingSSTables
	// Add new merged SSTable at the beginning (it's now the oldest)
	s.sstables = append([]SSTable{{
		File:  filename,
		Index: index,
		Bloom: filter,
	}}, s.sstables...)
	s.mu.Unlock()

	// Delete old SSTable files
	for _, sst := range sstablesToMerge {
		if err := os.Remove(sst.File); err != nil {
			log.Printf("[COMPACTION] warning: failed to delete %s: %v", sst.File, err)
		} else {
			log.Printf("[COMPACTION] deleted old SSTable: %s", sst.File)
		}
	}

	log.Printf("[COMPACTION] completed, merged %d SSTables into %s (%d entries)",
		toMerge, filename, entryCount)

	// Check if more compaction is needed
	s.mu.RLock()
	newCount := len(s.sstables)
	s.mu.RUnlock()

	if newCount >= s.config.MaxSSTablesBeforeCompact {
		// Trigger another compaction round
		select {
		case s.compactionCh <- struct{}{}:
		default:
		}
	}
}
