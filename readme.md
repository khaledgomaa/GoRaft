# Raft in Go (MIT 6.5840) — Part 3A Reference Guide: Leader Election & Heartbeats

This guide documents a working, race-free implementation of **Raft Part 3A** (leader election, heartbeats, and term rules) in Go, along with the core concurrency invariants, real Q&A scenarios encountered while building it, and a lightweight JSONL trace visualizer for debugging.

---

## 1. Core Architecture & Golden Rules

A Raft peer is always in one of three states:
* **Follower** (`0`): passive; responds to RPCs from candidates and leaders.
* **Candidate** (`1`): actively soliciting votes to become leader.
* **Leader** (`2`): sends periodic heartbeats (`AppendEntries`) to maintain authority.

### Concurrency Rules (Go)
1. **Never hold `rf.mu` during a network RPC `Call()`:** `Call()` can block or time out on a lossy network; holding the lock deadlocks the peer.
2. **Always re-verify state and term after acquiring `rf.mu` on an RPC reply:** While the RPC was in flight, the peer may have stepped down, changed state, or moved to a higher term.
3. **Rule of Terms:** Whenever any peer sees a term greater than `rf.currentTerm` (in an RPC request or reply), it immediately updates `rf.currentTerm`, converts to `Follower`, and resets `rf.votedFor = -1`.
4. **Capitalize RPC struct fields:** `labgob` ignores unexported (lowercase) fields when encoding/decoding RPCs.
5. **Prevent goroutine loop-variable bugs:** Pass `i` explicitly into `go func(peer int) { ... }(i)`.

---

## 2. Clarifying Q&A (With Concrete Examples)

### Q1: Does `AppendEntries` exist in the starter `raft.go`? Should I add it?
**Answer:** Yes, you must add it. The MIT skeleton intentionally omits `AppendEntriesArgs`, `AppendEntriesReply`, the `AppendEntries` handler, and the `sendAppendEntries` helper so you design them yourself.

For **3A** (heartbeats only), the structs only need:
* `AppendEntriesArgs`: `Term int`, `LeaderId int`
* `AppendEntriesReply`: `Term int`, `Success bool`

---

### Q2: In `RequestVote`, why do we step down and reset `votedFor = -1` when `args.Term > rf.currentTerm`?
**Answer:** A higher term means a new election era has begun. Any vote cast or role held in an older term is obsolete.

**Example:**
* Server 0 is Leader in **Term 1**. Server 1 is a Follower in **Term 1** with `votedFor = 0`.
* A partition isolates Server 2. Server 2 times out, increments to **Term 2**, becomes Candidate, and sends `RequestVote(Term: 2, CandidateId: 2)` to Server 1.
* Server 1 sees `2 > 1`:
  * `rf.currentTerm = 2` (catches up to the new term)
  * `rf.state = Follower` (even if it were Leader/Candidate in Term 1, it must step down)
  * `rf.votedFor = -1` (clears its Term 1 vote so it is eligible to vote in Term 2)

---

### Q3: In `RequestVote`, why does `rf.votedFor == args.CandidateId` exist?
**Answer:** It makes vote-granting **idempotent** on unreliable networks. If a Follower grants a vote to Candidate S2, writes `rf.votedFor = 2`, and the **reply packet is lost**, S2 may retry the same `RequestVote` for the same term. Checking `rf.votedFor == -1 || rf.votedFor == args.CandidateId` lets the Follower safely re-grant the vote to the *same* candidate without violating "at most one vote per term."

---

### Q4: In `AppendEntries`, why do we set `rf.state = Follower` for both `>` and `==` terms?
**Answer:** If this peer was a **Candidate** in Term 2 and receives a heartbeat from the winning **Leader** in Term 2 (`args.Term == rf.currentTerm`), it must recognize the legitimate leader, step back down to `Follower`, and reset its election timer.

---

### Q5: In `startElection`, why do we check `if votes == majority` instead of `>=`?
**Answer:** Each `sendRequestVote` reply runs in its own goroutine. With `==`, only the exact goroutine whose vote crosses the threshold (`len(rf.peers)/2 + 1`) transitions `rf.state = Leader` and calls the immediate `rf.sendHeartbeats()`. That prevents duplicate leader transitions and duplicate immediate heartbeat bursts.

---

### Q6: In `sendHeartbeats`, why step down if `reply.Term > rf.currentTerm`?
**Answer:** Suppose Server 0 was Leader in Term 1, got partitioned, and the rest of the cluster elected Server 2 in Term 2. When Server 0 reconnects and sends a Term 1 heartbeat, Server 2 rejects it and replies with `Term: 2`. Server 0 sees `2 > 1`, steps down to `Follower`, updates `rf.currentTerm = 2`, and clears `rf.votedFor = -1`.

---

### Q7: Where are `RequestVote` and `AppendEntries` actually called?
**Answer:** You never call them manually from `main.go` during normal execution—they are driven by the background `ticker()` goroutine over `labrpc`:
* **`RequestVote` chain:** `Make()` → `go rf.ticker()` → timeout → `startElection()` → `sendRequestVote()` → `peers[i].Call("Raft.RequestVote", ...)` → `labrpc` invokes `RequestVote()` on target peer.
* **`AppendEntries` chain:** `ticker()` (every `~100ms` as Leader) or winning `startElection()` → `sendHeartbeats()` → `sendAppendEntries()` → `peers[i].Call("Raft.AppendEntries", ...)` → `labrpc` invokes `AppendEntries()` on target peer.

---

### Q8: How do I run the MIT 6.5840 daemon-based tests (`raft1d`)?
**Answer:** In the newer MIT 6.5840 repo, `go test` executes a pre-built daemon binary at `src/main/raft1d` over Unix sockets. Always rebuild `raft1d` after modifying `raft.go`:

```bash
cd src
go build -o main/raft1d main/raft1d.go
go test -race -run 3A ./raft1
```

If you see:
* `no such file or directory` for `raft1d`: you haven't built `src/main/raft1d` yet.
* `exec format error`: `src/main/raft1d` is corrupted or built for the wrong OS/arch; delete and rebuild it.
* `dial unix /tmp/GoRaft-...` vs `/tmp/6.5840-...`: the module name in `go.mod` and the compiled `raft1d` binary are out of sync. Keeping the clean MIT module name (`6.5840`) avoids these mismatches entirely.

---

### Q9: Why didn't `log.Printf` show up on the console when running `go test`?
**Answer:** Because `raft1d` runs as separate child processes whose stdout/stderr are captured/hidden by the test harness. Writing to a shared file with `os.O_CREATE|os.O_WRONLY|os.O_APPEND` (e.g. `/tmp/raft.log`) guarantees logs are always captured.

*(On macOS `zsh`, never run a bare `> /tmp/raft.log && ...` — it hangs waiting for stdin. Use `rm -f /tmp/raft.log && ...` or `: > /tmp/raft.log && ...`.)*

---

## 3. Complete `raft.go` Implementation (Part 3A)

```go
package raft

import (
	"fmt"
	"io"
	"log"
	"math/rand"
	"os"
	"sync"
	"time"

	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

// String makes State readable in log output.
func (s State) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	}
	return fmt.Sprintf("State(%d)", int(s))
}

type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]

	// Part 3A state
	currentTerm     int
	votedFor        int
	state           State
	lastHeartbeat   time.Time
	electionTimeout time.Duration
}

var debugLogWriter = openDebugLog()
var debugLogger = log.New(debugLogWriter, "", log.Ltime|log.Lmicroseconds)

func openDebugLog() io.Writer {
	f, err := os.OpenFile("/tmp/raft.log", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return io.Discard
	}
	return f
}

func (rf *Raft) logf(method, format string, args ...interface{}) {
	debugLogger.Printf("[%s] S%d term=%d state=%v votedFor=%d peers=%d sinceHeartbeat=%v electionTimeout=%v | %s",
		method, rf.me, rf.currentTerm, rf.state, rf.votedFor, len(rf.peers),
		time.Since(rf.lastHeartbeat).Round(time.Millisecond), rf.electionTimeout,
		fmt.Sprintf(format, args...))
}

func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	rf.logf("GetState", "returning term=%d isLeader=%v", rf.currentTerm, rf.state == Leader)
	return rf.currentTerm, rf.state == Leader
}

func (rf *Raft) persist() {
	rf.logf("persist", "called (persistence not implemented yet, 3C)")
}

func (rf *Raft) readPersist(data []byte) {
	rf.logf("readPersist", "entered, len(data)=%d", len(data))
	if data == nil || len(data) < 1 {
		rf.logf("readPersist", "branch: no persisted state -> bootstrapping fresh")
		return
	}
}

func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	size := rf.persister.RaftStateSize()
	rf.logf("PersistBytes", "raftStateSize=%d", size)
	return size
}

func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	rf.logf("Snapshot", "index=%d snapshotBytes=%d (not implemented, 3D)", index, len(snapshot))
	rf.mu.Unlock()
}

type RequestVoteArgs struct {
	Term        int
	CandidateId int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.logf("RequestVote", "RECV from candidate S%d candidateTerm=%d", args.CandidateId, args.Term)

	if args.Term < rf.currentTerm {
		rf.logf("RequestVote", "branch: REJECT stale candidate term %d < currentTerm %d", args.Term, rf.currentTerm)
		rf.trace("deny_vote", args.CandidateId, "stale term")
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.logf("RequestVote", "branch: higher term %d > currentTerm %d -> updating term, stepping down, clearing votedFor", args.Term, rf.currentTerm)
		rf.currentTerm = args.Term
		rf.state = Follower
		rf.votedFor = -1
	}

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if rf.votedFor == -1 || rf.votedFor == args.CandidateId {
		rf.logf("RequestVote", "branch: vote available (votedFor=%d) -> GRANTING vote to S%d", rf.votedFor, args.CandidateId)
		rf.votedFor = args.CandidateId
		rf.lastHeartbeat = time.Now()
		reply.VoteGranted = true
		rf.trace("grant_vote", args.CandidateId, "")
	} else {
		rf.logf("RequestVote", "branch: already voted for S%d in this term -> DENYING S%d", rf.votedFor, args.CandidateId)
		rf.trace("deny_vote", args.CandidateId, "")
	}
	rf.logf("RequestVote", "reply to S%d: replyTerm=%d voteGranted=%v", args.CandidateId, reply.Term, reply.VoteGranted)
}

func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	if ok {
		log.Printf("[sendRequestVote] S%d -> S%d candidateTerm=%d RPC ok replyTerm=%d voteGranted=%v",
			rf.me, server, args.Term, reply.Term, reply.VoteGranted)
	} else {
		log.Printf("[sendRequestVote] S%d -> S%d candidateTerm=%d RPC failed (no reply)", rf.me, server, args.Term)
	}
	return ok
}

type AppendEntriesArgs struct {
	Term     int
	LeaderId int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.logf("AppendEntries", "RECV from leader S%d leaderTerm=%d", args.LeaderId, args.Term)

	if args.Term < rf.currentTerm {
		rf.logf("AppendEntries", "branch: REJECT stale leader term %d < currentTerm %d", args.Term, rf.currentTerm)
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.logf("AppendEntries", "branch: higher term %d > currentTerm %d -> updating term, clearing votedFor", args.Term, rf.currentTerm)
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}

	rf.logf("AppendEntries", "branch: ACCEPT -> recognizing S%d as leader, becoming Follower, resetting heartbeat timer", args.LeaderId)
	rf.state = Follower
	rf.trace("recv_ae", args.LeaderId, "ok")
	rf.lastHeartbeat = time.Now()
	reply.Term = rf.currentTerm
	reply.Success = true
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	if ok {
		log.Printf("[sendAppendEntries] S%d -> S%d leaderTerm=%d RPC ok replyTerm=%d success=%v",
			rf.me, server, args.Term, reply.Term, reply.Success)
	} else {
		log.Printf("[sendAppendEntries] S%d -> S%d leaderTerm=%d RPC failed (no reply)", rf.me, server, args.Term)
	}
	return ok
}

func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// Your code here (3B).
	rf.mu.Lock()
	rf.logf("Start", "command=%v (stub: returns index=-1 term=-1 isLeader=true)", command)
	rf.mu.Unlock()

	return index, term, isLeader
}

func (rf *Raft) ticker() {
	for true {
		rf.mu.Lock()
		state := rf.state
		if state == Leader {
			rf.logf("ticker", "branch: I am Leader -> sending heartbeats")
			rf.sendHeartbeats()
			rf.mu.Unlock()
			time.Sleep(100 * time.Millisecond)
			continue
		}

		if time.Since(rf.lastHeartbeat) >= rf.electionTimeout {
			rf.logf("ticker", "branch: election timeout elapsed (state=%s) -> startElection", state)
			rf.startElection()
		} else {
			rf.logf("ticker", "branch: election timeout not elapsed yet, waiting")
		}
		rf.mu.Unlock()

		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

// sendHeartbeats assumes rf.mu is already HELD by the caller.
func (rf *Raft) sendHeartbeats() {
	term := rf.currentTerm
	leaderId := rf.me
	rf.logf("sendHeartbeats", "broadcasting AppendEntries(term=%d) to %d peers", term, len(rf.peers)-1)

	for i := range rf.peers {
		if i == rf.me {
			continue
		}

		rf.trace("send_ae", i, "heartbeat")
		go func(peer int) {
			args := &AppendEntriesArgs{
				Term:     term,
				LeaderId: leaderId,
			}
			reply := &AppendEntriesReply{}

			if ok := rf.sendAppendEntries(peer, args, reply); !ok {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()
			rf.logf("sendHeartbeats", "reply from S%d: replyTerm=%d success=%v", peer, reply.Term, reply.Success)

			if reply.Term > rf.currentTerm {
				rf.logf("sendHeartbeats", "branch: reply term %d > currentTerm -> stepping down to Follower", reply.Term)
				rf.currentTerm = reply.Term
				rf.state = Follower
				rf.votedFor = -1
			}
		}(i)
	}
}

// startElection assumes rf.mu is already HELD by the caller.
func (rf *Raft) startElection() {
	rf.currentTerm++
	rf.state = Candidate
	rf.trace("start_election", -1, "timeout")
	rf.votedFor = rf.me
	rf.lastHeartbeat = time.Now()
	rf.electionTimeout = randomElectionTimeout()

	term := rf.currentTerm
	candidateId := rf.me
	votes := 1
	majority := len(rf.peers)/2 + 1
	rf.logf("startElection", "became Candidate for term=%d, voted for self, votes=1 majority=%d newElectionTimeout=%v",
		term, majority, rf.electionTimeout)

	for i := range rf.peers {
		if i == rf.me {
			continue
		}

		rf.trace("send_rv", i, "")
		go func(peer int) {
			args := &RequestVoteArgs{
				Term:        term,
				CandidateId: candidateId,
			}
			reply := &RequestVoteReply{}

			if ok := rf.sendRequestVote(peer, args, reply); !ok {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()
			rf.logf("startElection", "vote reply from S%d: replyTerm=%d voteGranted=%v (electionTerm=%d votes=%d)",
				peer, reply.Term, reply.VoteGranted, term, votes)

			if reply.Term > rf.currentTerm {
				rf.logf("startElection", "branch: reply term %d > currentTerm -> stepping down to Follower", reply.Term)
				rf.currentTerm = reply.Term
				rf.state = Follower
				rf.votedFor = -1
				rf.trace("step_down", peer, "higher term in RV reply")
				return
			}

			if rf.state != Candidate || rf.currentTerm != term {
				rf.logf("startElection", "branch: IGNORE stale reply (electionTerm=%d, state/term changed)", term)
				return
			}

			if reply.VoteGranted {
				votes++
				rf.logf("startElection", "branch: vote granted by S%d -> votes=%d/%d needed", peer, votes, majority)
				if votes == majority {
					rf.logf("startElection", "branch: MAJORITY reached (%d votes) -> becoming Leader", votes)
					rf.state = Leader
					rf.trace("become_leader", -1, "majority")
					rf.sendHeartbeats()
				}
			}
		}(i)
	}
}

func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.lastHeartbeat = time.Now()
	rf.state = Follower
	rf.electionTimeout = randomElectionTimeout()

	rf.logf("Make", "created peer: me=S%d of %d peers, initial electionTimeout=%v", me, len(peers), rf.electionTimeout)

	rf.readPersist(persister.ReadRaftState())

	go rf.ticker()

	return rf
}

func randomElectionTimeout() time.Duration {
	return time.Duration(300+rand.Intn(200)) * time.Millisecond
}
```

---

## 4. Visual Trace & Debugging Setup

Because `raft1d` runs each server as an OS process, we added a structured event tracer:
1. **`src/raft1/trace.go`**: Appends JSON Lines (`TraceEvent`) to `/tmp/raft_events.jsonl` safely using `O_APPEND` and a mutex.
2. **`src/viewer.html`**: Standalone browser visualizer that draws the cluster as an SVG graph, color-codes node roles (`Follower`, `Candidate`, `Leader`), animates `RequestVote` and `AppendEntries` arrows, and supports Play / Pause / Step / Scrubber controls.
3. **`src/run_trace.sh`**: Automates clearing the old trace, rebuilding `main/raft1d`, running `go test -race -run <test> ./raft1`, wrapping the JSONL into `raft_events.js` (to avoid `file://` CORS restrictions), and opening `viewer.html` in the browser.

### Usage
```bash
cd src
./run_trace.sh TestInitialElection3A
```

### Verification Status
* `go test -race -run 3A ./raft1` — **PASS** (no data races).
* Trace animation verified: Followers start in `T0`, one times out into Candidate (`T1`), gathers majority via `RequestVote`, becomes Leader, and maintains authority via periodic `AppendEntries` heartbeats.

![Raft 3A Leader Election Demo](./raft_3a.gif)