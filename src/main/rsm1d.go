package main

import (
	"fmt"
	"os"

	"GoRaft/kvraft1/rsm"
	tester "GoRaft/tester1"
)

func main() {
	if err := tester.InitDaemon(os.Args[1:], rsm.NewRSMSrv); err != nil {
		fmt.Printf("%v: InitDaemon err %v", os.Args[0], err)
		os.Exit(1)
	}
}
