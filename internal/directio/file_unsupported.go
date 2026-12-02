//go:build (!linux && !windows && !darwin) || ((linux || darwin) && !amd64 && !arm64)

package directio

import "fmt"

func openBackend(path string, depth, workers int) (backend, error) {
	return nil, fmt.Errorf("%w: supported: linux/amd64, linux/arm64, windows, darwin/amd64, darwin/arm64", ErrUnavailable)
}
