package storage

import (
	"io"
	"os"
)

type SSTableIterator struct {
	file  *os.File
	key   string
	value *Record
	start string
	end   string
	valid bool
	buf   []byte
}

func NewSSTableIterator(
	path string,
	start, end string,
) (*SSTableIterator, error) {

	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}

	it := &SSTableIterator{
		file:  f,
		start: start,
		end:   end,
		buf:   make([]byte, 8192),
	}

	it.advance()
	return it, nil
}

func (it *SSTableIterator) advance() {
	it.valid = false

	for {
		// Read enough bytes to decode an entry (at least 8 bytes for two lengths)
		n, err := it.file.Read(it.buf)
		if err == io.EOF && n == 0 {
			return
		}
		if n < 8 {
			return
		}

		// Try to decode entry
		k, v, bytesRead, decodeErr := decodeSSTableEntry(it.buf[:n])
		if decodeErr != nil {
			// If decode fails, we might need more data or hit EOF
			return
		}

		// Check range filters
		if it.start != "" && k < it.start {
			// Seek forward to next entry
			currentPos, _ := it.file.Seek(0, io.SeekCurrent)
			it.file.Seek(currentPos-int64(n)+int64(bytesRead), 0)
			continue
		}
		if it.end != "" && k > it.end {
			return
		}

		it.key = k
		it.value = &Record{Value: v}
		it.valid = true

		// Seek back if we read more than needed
		if bytesRead < n {
			currentPos, _ := it.file.Seek(0, io.SeekCurrent)
			it.file.Seek(currentPos-int64(n)+int64(bytesRead), 0)
		}
		return
	}
}

func (it *SSTableIterator) Valid() bool {
	return it.valid
}

func (it *SSTableIterator) Key() string {
	return it.key
}

func (it *SSTableIterator) Value() *Record {
	return it.value
}

func (it *SSTableIterator) Next() {
	it.advance()
}

func (it *SSTableIterator) Close() {
	it.file.Close()
}
