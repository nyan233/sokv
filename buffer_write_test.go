package sokv

import (
	"bytes"
	"cmp"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/nyan233/sokv/internal/directio"
)

func TestCombinedWritesRespectFilesAndGaps(t *testing.T) {
	for _, batch := range []int{1, 2, 16, 32} {
		t.Run(strconv.Itoa(batch), func(t *testing.T) {
			engine := fixtureIOEngine(t)
			dir := artifactDir(t)
			a, err := engine.Open(filepath.Join(dir, "a.data"))
			must(t, err)
			defer a.Close()
			b, err := engine.Open(filepath.Join(dir, "b.data"))
			must(t, err)
			defer b.Close()
			initial := directio.Aligned(5 * PageSize)
			for i := range initial {
				initial[i] = 0xaa
			}
			for _, file := range []*directio.File{a, b} {
				_, err := file.WriteAt(initial, 0).Wait()
				must(t, err)
			}
			var images []flushImage
			for _, item := range []struct {
				file         *directio.File
				group, local uint64
				value        byte
			}{{a, 1, 2, 2}, {b, 2, 0, 9}, {a, 1, 0, 0}, {a, 1, 1, 1}, {a, 1, 4, 4}} {
				data := directio.Aligned(PageSize)
				for i := range data {
					data[i] = item.value
				}
				images = append(images, flushImage{f: &frame{id: item.group*5 + item.local}, file: item.file, offset: int64(item.local) * PageSize, data: data})
			}
			if batch == 32 {
				slices.SortFunc(images, func(a, b flushImage) int { return cmp.Compare(a.f.id, b.f.id) })
				arena := directio.Aligned(len(images) * PageSize)
				for i := range images {
					copy(arena[i*PageSize:], images[i].data)
					images[i].data = arena[i*PageSize : (i+1)*PageSize]
				}
				slices.Reverse(images)
			}
			requests, err := writePageImages(images, batch)
			must(t, err)
			want := map[int]uint64{1: 5, 2: 4, 16: 3, 32: 3}[batch]
			if requests != want {
				t.Fatalf("requests %d, want %d", requests, want)
			}
			must(t, a.Sync())
			must(t, b.Sync())
			for _, file := range []*directio.File{a, b} {
				actual := directio.Aligned(5 * PageSize)
				_, err := file.ReadAt(actual, 0).Wait()
				must(t, err)
				for page := range 5 {
					value := byte(0xaa)
					if file == a && page != 3 {
						value = byte(page)
					}
					if file == b && page == 0 {
						value = 9
					}
					if !bytes.Equal(actual[page*PageSize:(page+1)*PageSize], bytes.Repeat([]byte{value}, PageSize)) {
						t.Fatalf("wrong page %d", page)
					}
				}
			}
		})
	}
}
