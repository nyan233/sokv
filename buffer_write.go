package sokv

import (
	"cmp"
	"errors"
	"io"
	"slices"

	"github.com/nyan233/sokv/internal/directio"
)

type flushImage struct {
	f      *frame
	data   []byte
	lsn    uint64
	file   *directio.File
	offset int64
}

// Contiguous pages may share one request; never write across a gap or file.
// All requests are reaped, including after a short write/error. Each snapshot
// remains immutable until its asynchronous request has completed.
func writePageImages(images []flushImage, batchPages int) (uint64, error) {
	if batchPages > 1 {
		slices.SortFunc(images, func(a, b flushImage) int { return cmp.Compare(a.f.id, b.f.id) })
	}
	type request struct {
		future directio.Future
		length int
	}
	requests := make([]request, 0, len(images))
	for start := 0; start < len(images); {
		end := start + 1
		for end < len(images) && end-start < batchPages && images[end].file == images[start].file && images[end].offset == images[end-1].offset+PageSize {
			end++
		}
		data := images[start].data
		if end-start > 1 {
			length := (end - start) * PageSize
			shared := cap(data) >= length
			if shared {
				span := data[:length]
				for i := start + 1; i < end; i++ {
					if &images[i].data[0] != &span[(i-start)*PageSize] {
						shared = false
						break
					}
				}
			}
			if shared {
				data = data[:length]
			} else {
				data = directio.Aligned(length)
				for i := start; i < end; i++ {
					copy(data[(i-start)*PageSize:], images[i].data)
				}
			}
		}
		requests = append(requests, request{images[start].file.BulkWriteAt(data, images[start].offset), len(data)})
		start = end
	}
	var err error
	for _, request := range requests {
		n, e := request.future.Wait()
		if e != nil {
			err = errors.Join(err, e)
		} else if n != request.length {
			err = errors.Join(err, io.ErrShortWrite)
		}
	}
	return uint64(len(requests)), err
}
