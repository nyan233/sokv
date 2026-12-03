//go:build !darwin && !linux

package main

import (
	"errors"
	"os"
)

func allocatedBytes(info os.FileInfo) int64 { return info.Size() }

func filesystemFree(string) (int64, error) {
	return 0, errors.New("the benchmark disk guard supports macOS and Linux")
}

func peakRSS() int64 { return 0 }
