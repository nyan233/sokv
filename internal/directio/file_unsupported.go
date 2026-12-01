//go:build (!linux && !windows && !darwin) || (darwin && !cgo) || (linux && !amd64 && !arm64)

package directio

import "fmt"

func openBackend(path string, depth, workers int) (backend, error) {
	return nil, fmt.Errorf("%w: supported: linux/amd64, linux/arm64, windows, darwin with cgo", ErrUnavailable)
}
