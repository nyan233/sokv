//go:build ignore

// Archived pre-B-link implementation; retained during the format migration.
package sokv

import "errors"

var (
	errPageIdOverflow  = errors.New("page id overflow")
	errNoAvailablePage = errors.New("no available page")
	ErrorKeyNotFound   = errors.New("key not found")
)
