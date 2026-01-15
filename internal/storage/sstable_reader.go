package storage

import (
	"io"
	"os"
)

type SSTableReader struct {
	file  string
	index Index
}

func NewSSTableReader(file string, index Index) *SSTableReader {
	return &SSTableReader{file: file, index: index}
}

func (r *SSTableReader) Get(key string) (*Record, bool) {
	f, err := os.Open(r.file)
	if err != nil {
		return nil, false
	}
	defer f.Close()

	offset, ok := r.index.Seek(key)
	if !ok {
		// No offset found, start from beginning
		offset = 0
	}
	f.Seek(offset, 0)

	// Read entries sequentially until we find the key or pass it
	buf := make([]byte, 8192) // larger buffer for reading
	for {
		// Read enough to get at least key length (4 bytes)
		n, err := f.Read(buf)
		if err == io.EOF && n == 0 {
			return nil, false
		}
		if n < 4 {
			return nil, false
		}

		// Try to decode entry
		entryKey, entryValue, bytesRead, decodeErr := decodeSSTableEntry(buf[:n])
		if decodeErr != nil {
			// If we can't decode, we might need more data or hit invalid format
			return nil, false
		}

		if entryKey == key {
			return &Record{Value: entryValue}, true
		}
		if entryKey > key {
			// Keys are sorted, so we've passed it
			return nil, false
		}

		// Move to next entry - seek forward by bytesRead from current position
		currentPos, _ := f.Seek(0, io.SeekCurrent)
		f.Seek(currentPos-int64(n)+int64(bytesRead), 0)
	}
}
