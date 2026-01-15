package storage

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"sync"
)

type WAL struct {
	file     *os.File
	path     string
	syncMode bool       // if true, sync on every write
	mu       sync.Mutex // protect concurrent writes
}

func OpenWAL(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open WAL: %w", err)
	}
	return &WAL{
		file:     f,
		path:     path,
		syncMode: true, // default: sync on every write for durability
	}, nil
}

// Write writes an entry to WAL and optionally syncs to disk
func (w *WAL) Write(entry string) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if _, err := w.file.WriteString(entry + "\n"); err != nil {
		return fmt.Errorf("WAL write failed: %w", err)
	}

	// Sync to disk for durability (ensures data is persisted)
	if w.syncMode {
		if err := w.file.Sync(); err != nil {
			return fmt.Errorf("WAL sync failed: %w", err)
		}
	}
	return nil
}

// WriteWithoutSync writes an entry without syncing (for batch operations)
func (w *WAL) WriteWithoutSync(entry string) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	_, err := w.file.WriteString(entry + "\n")
	return err
}

// Sync flushes all buffered writes to disk
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Sync()
}

// SetSyncMode configures whether to sync on every write
func (w *WAL) SetSyncMode(sync bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.syncMode = sync
}

func (w *WAL) CloseAndDelete() {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Sync before closing to ensure all data is persisted
	if err := w.file.Sync(); err != nil {
		log.Printf("WAL sync before close failed: %v", err)
	}

	if err := w.file.Close(); err != nil {
		log.Printf("WAL close failed: %v", err)
	}

	if err := os.Remove(w.path); err != nil {
		log.Printf("WAL delete failed: %v", err)
	}
}

// Replay WAL and rebuild state
func (w *WAL) Replay(apply func(op, key, value string)) error {
	// Important: start from beginning
	if _, err := w.file.Seek(0, 0); err != nil {
		return fmt.Errorf("WAL seek failed: %w", err)
	}

	scanner := bufio.NewScanner(w.file)
	for scanner.Scan() {
		line := scanner.Text()
		op, key, value, err := decodeWALEntry(line)
		if err != nil {
			log.Printf("WAL replay: failed to decode entry: %v, skipping", err)
			continue
		}
		apply(op, key, value)
	}

	if err := scanner.Err(); err != nil {
		return fmt.Errorf("WAL replay failed: %w", err)
	}
	return nil
}
