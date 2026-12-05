package main

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"sync"
	"time"
)

const (
	KiB = 1 << 10
	MiB = 1 << 20
	GiB = 1 << 30

	hardCapBytes = 200_000_000_000
	minFreeBytes = 32 * GiB
)

var errBudget = errors.New("disk budget would be exceeded")

type diskUsage struct {
	TotalBytes      int64 `json:"artifact_accounted_bytes"` // Sum of max(logical, allocated) per file.
	LogicalBytes    int64 `json:"artifact_logical_bytes"`
	AllocatedBytes  int64 `json:"artifact_allocated_bytes"`
	FreeBytes       int64 `json:"filesystem_free_bytes"`
	DataBytes       int64 `json:"data_logical_bytes"`
	DataAllocated   int64 `json:"data_allocated_bytes"`
	WALBytes        int64 `json:"wal_file_bytes"`
	WALAllocated    int64 `json:"wal_allocated_bytes"`
	ReservedBytes   int64 `json:"reserved_bytes"`
	RotationReserve int64 `json:"rotation_reserved_bytes"`
	MaxRSSBytes     int64 `json:"process_peak_rss_bytes"`
}

type budgetGuard struct {
	mu              sync.Mutex
	root, dir, name string
	cap, minFree    int64
	shutdownReserve int64
	autoBaseReserve int64
	maintenanceDebt int64
	inFlight        int64
	last            time.Time
	cached          diskUsage
	spent           int64
}

func (g *budgetGuard) disk() (diskUsage, error) {
	var usage diskUsage
	err := filepath.WalkDir(g.root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		size, allocated := info.Size(), allocatedBytes(info)
		usage.TotalBytes += max(size, allocated)
		usage.LogicalBytes += size
		usage.AllocatedBytes += allocated
		if filepath.Dir(path) == g.dir {
			switch filepath.Base(path) {
			case g.name + ".data":
				usage.DataBytes, usage.DataAllocated = size, allocated
			case g.name + ".wal", g.name + ".wal.alt":
				usage.WALBytes += size
				usage.WALAllocated += allocated
			}
		}
		return nil
	})
	if err != nil {
		return usage, err
	}
	usage.FreeBytes, err = filesystemFree(g.dir)
	return usage, err
}

func (g *budgetGuard) snapshot() (diskUsage, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	usage, err := g.refresh()
	usage.RotationReserve = g.rotationReserve(usage, 0)
	usage.ReservedBytes = g.inFlight + g.shutdownReserve + usage.RotationReserve
	usage.MaxRSSBytes = peakRSS()
	return usage, err
}

// A reservation holds headroom for an admitted operation and its pending
// writes. The caller releases it after the transaction or maintenance returns.
// The fixed reserve also covers flushing dirty cache pages during shutdown.
func (g *budgetGuard) reserve(bytes int64) (diskUsage, func(), error) {
	return g.reserveMode(bytes, true)
}

func (g *budgetGuard) reserveCached(bytes int64) (diskUsage, func(), error) {
	return g.reserveMode(bytes, false)
}

func (g *budgetGuard) refresh() (diskUsage, error) {
	usage, err := g.disk()
	if err == nil {
		g.cached, g.last, g.spent = usage, time.Now(), 0
	}
	return usage, err
}

func (g *budgetGuard) reserveMode(bytes int64, fresh bool) (diskUsage, func(), error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	usage := g.cached
	needed := g.inFlight + g.shutdownReserve + bytes
	if fresh || time.Since(g.last) >= time.Second || !g.fits(usage, needed+g.spent+g.rotationReserve(usage, bytes+g.spent)) {
		var err error
		usage, err = g.refresh()
		if err != nil {
			return usage, nil, err
		}
	}
	usage.RotationReserve = g.rotationReserve(usage, bytes+g.spent)
	usage.ReservedBytes = needed + g.spent + usage.RotationReserve
	if !g.fits(usage, usage.ReservedBytes) {
		return usage, nil, fmt.Errorf("%w: artifacts=%d free=%d reserved=%d cap=%d minimum-free=%d", errBudget,
			usage.TotalBytes, usage.FreeBytes, usage.ReservedBytes, g.cap, g.minFree)
	}
	g.inFlight += bytes
	return usage, func() {
		g.mu.Lock()
		g.inFlight -= bytes
		g.spent += bytes
		g.mu.Unlock()
	}, nil
}

func (g *budgetGuard) fits(usage diskUsage, bytes int64) bool {
	return usage.TotalBytes <= g.cap-bytes && usage.FreeBytes >= g.minFree+bytes
}

func (g *budgetGuard) rotationReserve(usage diskUsage, unobserved int64) int64 {
	if g.autoBaseReserve == 0 {
		return 0
	}
	return g.autoBaseReserve + 2*(usage.WALBytes+g.maintenanceDebt+g.inFlight+unobserved)
}

// A send creates at most five versions: two catalog entries, the message,
// its index entry and the conversation. Bodies are capped at 4 KiB, so each
// version fits one page. Keep over three times their five full-page freeze
// images per attempt; rotationReserve additionally reserves a second WAL bank.
const writeMaintenanceBytes = 128 * KiB

func (g *budgetGuard) performedWrites(n int) {
	g.mu.Lock()
	g.maintenanceDebt += int64(n) * writeMaintenanceBytes
	g.mu.Unlock()
}

func (g *budgetGuard) currentDebt() int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.maintenanceDebt
}
