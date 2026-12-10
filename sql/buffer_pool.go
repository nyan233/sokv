package sql

import "github.com/nyan233/sokv"

// NewInstance creates a KV instance for SQL workloads. An unspecified policy
// selects CLOCK; an explicit policy is respected. All files and Buckets in the
// instance share its buffer pool. The caller owns the returned instance.
// NewConnector only borrows a DB and never changes its instance's policy.
func NewInstance(config sokv.InstanceConfig) (*sokv.Instance, error) {
	if config.BufferPoolPolicy == "" {
		config.BufferPoolPolicy = sokv.BufferCLOCK
	}
	return sokv.NewInstance(config)
}
