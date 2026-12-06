package sql

import (
	"context"

	"github.com/nyan233/sokv"
)

// Walk schema migrations a page of rows at a time. The callback may rewrite
// values, but must not change primary keys (the scan continuation).
func walkTable(ctx context.Context, table *sokv.Bucket, s *schema, visit func(storedRow) error) error {
	var start []byte
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		pairs, next, err := table.ScanPage(start, nil, 128)
		if err != nil {
			return err
		}
		for _, pair := range pairs {
			if err = ctx.Err(); err != nil {
				return err
			}
			row, err := decodeStoredRow(s, pair.Key, pair.Value)
			if err != nil {
				return err
			}
			if err = visit(row); err != nil {
				return err
			}
		}
		if next == nil {
			return nil
		}
		start = next
	}
}
