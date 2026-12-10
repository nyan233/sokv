package sokv

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
)

func TestByteFacadeBinaryOwnershipAndReopen(t *testing.T) {
	for _, mode := range []ConcurrencyMode{Pessimistic, Optimistic} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			config := testConfig(artifactDir(t))
			tree := NewBTreeDisk(config)
			must(t, tree.Init())
			defer tree.Close()
			keys := [][]byte{{0}, {0, 0xff}, {0x80}, {0xff, 0}}
			values := [][]byte{{0xff, 0x80, 0}, {0, 1}, {0xff}, {}}
			must(t, tree.BeginTx(func(tx *Tx) error {
				for i := len(keys) - 1; i >= 0; i-- {
					key, value := bytes.Clone(keys[i]), bytes.Clone(values[i])
					if _, err := tx.Put(key, value); err != nil {
						return err
					}
					key[0] ^= 0x7f
					if len(value) > 0 {
						value[0] ^= 0xff
					}
					got, found, err := tx.GetForUpdate(keys[i])
					if err != nil {
						return err
					}
					if !found || !bytes.Equal(got, values[i]) {
						return fmt.Errorf("Put retained caller buffers or changed binary value %d", i)
					}
				}
				return nil
			}, &TxOption{IsWriteTx: true, Concurrency: mode}))
			check := func(tx *Tx) error {
				for i, key := range keys {
					got, found, err := tx.Get(key)
					if err != nil {
						return err
					}
					if !found || !bytes.Equal(got, values[i]) {
						return fmt.Errorf("key %x: found=%t value=%x", key, found, got)
					}
					if len(got) > 0 {
						got[0] ^= 0xff
					}
				}
				n := 0
				var scanErr error
				if err := tx.Range(nil, func(key, value []byte) bool {
					if n >= len(keys) || !bytes.Equal(key, keys[n]) || !bytes.Equal(value, values[n]) {
						scanErr = fmt.Errorf("binary ordering / returned-value ownership failed at %d", n)
						return false
					}
					key[0] ^= 0xff
					n++
					return true
				}); err != nil {
					return err
				}
				if scanErr != nil {
					return scanErr
				}
				if n != len(keys) {
					return errors.New("Range omitted keys")
				}
				minKey, err := tx.MinKey()
				if err != nil {
					return err
				}
				maxKey, err := tx.MaxKey()
				if err != nil {
					return err
				}
				if !bytes.Equal(minKey, keys[0]) || !bytes.Equal(maxKey, keys[len(keys)-1]) {
					return errors.New("wrong byte extrema or Range exposed stored keys")
				}
				return nil
			}
			must(t, tree.BeginOnlyReadTx(check))
			abort := errors.New("application failure")
			err := tree.BeginWriteTx(func(tx *Tx) error {
				value, found, err := tx.Del(keys[0])
				if err != nil {
					return err
				}
				if !found || !bytes.Equal(value, values[0]) {
					return errors.New("Del did not return original bytes")
				}
				return abort
			})
			if !errors.Is(err, abort) {
				t.Fatalf("callback error lost: %v", err)
			}
			must(t, tree.Close())
			reopened := NewBTreeDisk(config)
			must(t, reopened.Init())
			defer reopened.Close()
			must(t, reopened.BeginOnlyReadTx(check))
		})
	}
}
