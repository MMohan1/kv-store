package storage

type Iterator interface {
	Valid() bool
	Key() string
	Value() *Record
	Next()
	Close()
}
