package main

import (
	"fmt"
	"time"

	raft "GoRaft"
	"GoRaft/labrpc"
	"GoRaft/raftapi"
	tester "GoRaft/tester1"
)

func main() {
	net := labrpc.MakeNetwork()
	defer net.Cleanup()

	const n = 3
	peers := make([]raftapi.Raft, n)
	ends := make([][]*labrpc.ClientEnd, n)
	endnames := make([][]string, n)

	// Create client ends for every server to talk to every other server
	for i := 0; i < n; i++ {
		ends[i] = make([]*labrpc.ClientEnd, n)
		endnames[i] = make([]string, n)
		for j := 0; j < n; j++ {
			name := fmt.Sprintf("end-%d-%d", i, j)
			endnames[i][j] = name
			ends[i][j] = net.MakeEnd(name)
			net.Connect(name, j)
			net.Enable(name, true)
		}
	}

	// Start the 3 Raft servers in-process
	for i := 0; i < n; i++ {
		persister := tester.MakePersister()
		applyCh := make(chan raftapi.ApplyMsg, 100)
		rf := raft.Make(ends[i], i, persister, applyCh)
		peers[i] = rf

		srv := labrpc.MakeServer()
		srv.AddService(labrpc.MakeService(rf))
		net.AddServer(i, srv)
	}

	// Let them elect a leader and exchange heartbeats
	time.Sleep(2 * time.Second)

	for i, rf := range peers {
		term, isLeader := rf.GetState()
		fmt.Printf("Server %d: term=%d isLeader=%v\n", i, term, isLeader)
	}
}
