//go:build ignore

// Archived pre-B-link implementation; retained during the format migration.
package sokv

import "unsafe"

func bytesIsZero(data []byte) bool {
	if len(data)%32 != 0 {
		panic("data is not a multiple of 32")
	}
	var v uint64
	for len(data) > 0 {
		v2 := *(*uint64)(unsafe.Pointer(&data[0]))
		v3 := *(*uint64)(unsafe.Pointer(&data[8]))
		v4 := *(*uint64)(unsafe.Pointer(&data[16]))
		v5 := *(*uint64)(unsafe.Pointer(&data[24]))
		v |= v2
		v |= v3
		v |= v4
		v |= v5
		data = data[32:]
	}
	return v == 0
}

func errPrint[K any, V any](bt *BTreeDisk[K, V], prefix string, err error) {
	bt.logger.Error(prefix, "dir", bt.c.RootDir, "name", bt.c.Name, "err", err)
}

func popBytes[Ret any](b *[]byte, size int, fn func(a0 []byte) Ret) Ret {
	b1 := (*b)[:size]
	ret := fn(b1)
	*b = (*b)[:size]
	return ret
}
