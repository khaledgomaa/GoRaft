package raft

import (
	"encoding/json"
	"os"
	"sync"
	"time"
)

// Set to false to disable tracing when running full test suites.
const enableTrace = true
const tracePath = "/tmp/raft_events.jsonl"

type TraceEvent struct {
	Time   int64  `json:"t"`      // unix milliseconds
	Server int    `json:"s"`      // rf.me
	Term   int    `json:"term"`   // rf.currentTerm
	State  int    `json:"state"`  // 0=Follower, 1=Candidate, 2=Leader
	Event  string `json:"ev"`     // start_election, send_rv, grant_vote, deny_vote, become_leader, send_ae, recv_ae, step_down
	Target int    `json:"target"` // peer id, or -1 if N/A
	Detail string `json:"detail"` // short context
	LogLen int    `json:"loglen"` // len(rf.log) at this moment
	Commit int    `json:"commit"` // rf.commitIndex at this moment
}

var (
	traceMu   sync.Mutex
	traceFile *os.File
)

func init() {
	if !enableTrace {
		return
	}
	f, err := os.OpenFile(tracePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err == nil {
		traceFile = f
	}
}

// trace assumes rf.mu is HELD by the caller (so currentTerm and state are consistent).
func (rf *Raft) trace(ev string, target int, detail string) {
	if !enableTrace || traceFile == nil {
		return
	}
	e := TraceEvent{
		Time:   time.Now().UnixMilli(),
		Server: rf.me,
		Term:   rf.currentTerm,
		State:  int(rf.state),
		Event:  ev,
		Target: target,
		Detail: detail,
		LogLen: len(rf.log),
		Commit: rf.commitIndex,
	}
	b, err := json.Marshal(e)
	if err != nil {
		return
	}
	b = append(b, '\n')

	traceMu.Lock()
	defer traceMu.Unlock()
	_, _ = traceFile.Write(b)
}
