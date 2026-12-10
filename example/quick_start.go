package main

import (
	"fmt"

	"github.com/nyan233/sokv"
)

func main() {
	t := sokv.NewBTreeDisk(sokv.Config{
		RootDir: "dbset",
		Name:    "quick_start",
	})
	err := t.Init()
	if err != nil {
		panic(err)
	}
	defer t.Close()
	// A successful callback commits; an error or panic rolls back.
	err = t.BeginWriteTx(func(tx *sokv.Tx) error {
		_, err := tx.Put([]byte("hello"), []byte("world"))
		return err
	})
	if err != nil {
		panic(fmt.Errorf("write tx err:%v", err))
	}
	err = t.BeginOnlyReadTx(func(tx *sokv.Tx) error {
		value, found, err := tx.Get([]byte("hello"))
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("hello not found")
		}
		fmt.Printf("hello = %s\n", value)
		return nil
	})
	if err != nil {
		panic(fmt.Errorf("read tx err:%v", err))
	}
	// close, wait all tx complete
	err = t.Close()
	if err != nil {
		panic(fmt.Errorf("close err:%v", err))
	}
}
