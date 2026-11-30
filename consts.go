//go:build ignore

// Archived pre-B-link implementation; retained during the format migration.
package sokv

const (
	bpTreeM = 256
	bTreeM  = 256
)

const (
	bpNodeTypeLeaf int8 = iota + 1
	bpNodeTypeInternal
)
