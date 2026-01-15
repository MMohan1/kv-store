package storage

import (
	"io"
	"os"
)

type SSTableBuilder struct {
	file   *os.File
	index  Index
	filter Filter
}

func NewSSTableBuilder(
	filename string,
	index Index,
	filter Filter,
) (*SSTableBuilder, error) {

	f, err := os.Create(filename)
	if err != nil {
		return nil, err
	}

	return &SSTableBuilder{
		file:   f,
		index:  index,
		filter: filter,
	}, nil
}

func (b *SSTableBuilder) Add(key, value string) error {
	offset, _ := b.file.Seek(0, io.SeekCurrent)

	b.index.Add(key, offset)
	b.filter.Add(key)

	// Write binary-encoded entry (no newline, binary format)
	entry := encodeSSTableEntry(key, value)
	_, err := b.file.Write(entry)
	return err
}

func (b *SSTableBuilder) Close() error {
	return b.file.Close()
}
