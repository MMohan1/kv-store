package storage

type Filter interface {
	Add(key string)
	MightContain(key string) bool
}
