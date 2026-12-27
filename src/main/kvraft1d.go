package main

import (
	"fmt"
	"os"

	kvraft "GoRaft/kvraft1"
	tester "GoRaft/tester1"
)

func main() {
	if err := tester.InitDaemon(os.Args[1:], kvraft.NewServer); err != nil {
		fmt.Printf("%v: InitDaemon err %v", os.Args[0], err)
		os.Exit(1)
	}
}
