package main

import (
	"context"
	"fmt"

	"github.com/nyan233/sokv"
)

func main() {
	db, err := sokv.Open(sokv.Config{RootDir: "data", Name: "example"})
	if err != nil {
		panic(err)
	}
	defer db.Close()

	tx, err := db.Begin(context.Background(), false) // 可写事务
	if err != nil {
		panic(err)
	}
	defer tx.Close() // 未提交时回滚

	if _, err := tx.Put([]byte("hello"), []byte("world")); err != nil {
		panic(err)
	}
	value, found, err := tx.Get([]byte("hello")) // 提交前就能读到自己的写入
	if err != nil {
		panic(err)
	}
	if err := tx.Commit(); err != nil {
		panic(err)
	}
	fmt.Printf("hello = %s (found: %t)\n", value, found)
}
