package storage

type Index interface {
	Add(key string, offset int64)
	Seek(key string) (offset int64, ok bool)
}
