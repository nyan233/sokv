//go:build darwin || linux

package main

import (
	"os"
	"runtime"
	"syscall"

	"golang.org/x/sys/unix"
)

func allocatedBytes(info os.FileInfo) int64 {
	if stat, ok := info.Sys().(*syscall.Stat_t); ok {
		return stat.Blocks * 512
	}
	return info.Size()
}

func filesystemFree(path string) (int64, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(path, &stat); err != nil {
		return 0, err
	}
	return int64(stat.Bavail) * int64(stat.Bsize), nil
}

func peakRSS() int64 {
	var usage unix.Rusage
	if err := unix.Getrusage(unix.RUSAGE_SELF, &usage); err != nil {
		return 0
	}
	rss := usage.Maxrss
	if runtime.GOOS == "linux" {
		rss *= KiB
	}
	return rss
}
