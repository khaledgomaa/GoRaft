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
go build -o main/raft1d main/raft1d.go
go test -race -run 3A ./raft1
./run_trace.sh TestInitialElection3A to run the live demo
```

### Verification Status
* `go test -race -run 3A ./raft1` — **PASS** (no data races).
* Trace animation verified: Followers start in `T0`, one times out into Candidate (`T1`), gathers majority via `RequestVote`, becomes Leader, and maintains authority via periodic `AppendEntries` heartbeats.

![Raft 3A Leader Election Demo](./raft_3a.gif)

# Raft in Go (MIT 6.5840) — Part 3B Reference Guide: Log Replication & Consensus

This section builds on **Part 3A** to implement log replication, the election log restriction, majority commitment, and safe state-machine application—including the subtle `lastNewIndex` bug we caught and fixed.

---

## 1. New State & Core Data Structures

In **Part 3B**, every Raft server maintains a replicated log and two progress indices, while the leader tracks replication progress across peers:

```go
type LogEntry struct {
	Command interface{}
	Term    int
}
```

Added to `Raft`:
* **`log []LogEntry`**: Replicated command history. Initialized in `Make()` with a **dummy sentinel entry at index `0`** (`[]LogEntry{{Term: 0}}`) so real commands start at index `1` and `prevLogIndex` never goes negative.
* **`commitIndex int`**: Highest log index known to be safely replicated on a majority of servers.
* **`lastApplied int`**: Highest log index already sent over `applyCh` to the service/state machine.
* **`nextIndex []int`** *(Leader only)*: Optimistic guess for the next log index to send to each peer. Reinitialized to `lastLogIndex + 1` whenever a peer becomes Leader.
* **`matchIndex []int`** *(Leader only)*: Highest log index confirmed replicated on each peer. Reinitialized to `0` whenever a peer becomes Leader.
* **`applyCh chan raftapi.ApplyMsg`**: Channel used by `applier()` to deliver committed entries upward.

### Key Invariant
Always true on every server:
```text
lastApplied <= commitIndex <= len(rf.log) - 1
```

---

## 2. Critical Clarifying Q&A (With Examples)

### Q1: Why put a dummy entry `{Term: 0}` at `rf.log[0]`?
**Answer:** Raft's paper (Figure 2) uses **1-based log indices** (`1, 2, 3, ...`), with `0` meaning "no entries yet." Storing a dummy entry at `rf.log[0]` lets Go slice indices match Raft log indices 1-to-1, eliminating `index - 1` off-by-one bugs and out-of-bounds panics when reading `rf.log[prevLogIndex]`.

**Example:** On a fresh cluster:
```text
index:   0
log:   [T0: nil]
```
When `"x=1"` arrives in Term 1, it is appended at `rf.log[1]`, and its `prevLogIndex` is `0` — which safely exists at `rf.log[0]`.

---

### Q2: What is the difference between `nextIndex[i]` and `matchIndex[i]`?
**Answer:**
* **`nextIndex[i]`** is an **optimistic guess**: *"What index should I send next to follower `i`?"* Starts at `lastLogIndex + 1` and decrements on mismatch.
* **`matchIndex[i]`** is **confirmed truth**: *"What highest index do I know for sure follower `i` has stored?"* Starts at `0` and only advances when follower `i` replies `Success: true`.

---

### Q3: What does `Start(command)` actually do?
**Answer:** `Start(command)` is the front door for clients (or the tester) to submit a new command to Raft:
1. If this server is **not** the leader, return `(-1, rf.currentTerm, false)` immediately.
2. Append `LogEntry{Command: command, Term: rf.currentTerm}` to `rf.log`.
3. Update the leader's own `matchIndex[rf.me] = index` and `nextIndex[rf.me] = index + 1`.
4. Call `rf.sendHeartbeats()` immediately to begin replicating without waiting for the 100ms tick.
5. Return `(index, term, true)` immediately — Raft commits asynchronously and notifies the service via `applyCh`.

---

### Q4: Why decrement `nextIndex[peer]--` when `AppendEntries` fails? Why not just resend the same message?
**Answer:** If a follower replies `Success: false` (with no higher term), it means its log disagreed with `PrevLogIndex` / `PrevLogTerm`. Resending the exact same `PrevLogIndex` and `PrevLogTerm` would be rejected forever in an infinite loop. Decrementing `nextIndex[peer]` walks backward through history until the leader finds the last index where both logs match, then replicates forward from there.

**Example:**
* Leader `S0`: `[T0] [T1: A] [T1: B] [T2: C]` (`nextIndex[1] = 4`)
* Follower `S1`: `[T0] [T1: A]`
1. `S0` sends `PrevLogIndex = 3` → rejected → `nextIndex[1]` becomes `3`.
2. `S0` sends `PrevLogIndex = 2` → rejected → `nextIndex[1]` becomes `2`.
3. `S0` sends `PrevLogIndex = 1`, `Entries = [B, C]` → matches `T1` → `S1` appends `B, C` and replies `Success: true`.

---

### Q5: In `AppendEntries`, why must `rf.state = Follower` and `rf.lastHeartbeat = time.Now()` happen *before* the log consistency check?
**Answer:** If a valid leader sends `AppendEntries` to a follower that is behind on logs, the follower will reject the log check—but it **must still recognize the sender as the active leader** and reset its election timer. Returning early before resetting `lastHeartbeat` causes behind followers to falsely time out and start disruptive elections.

---

### Q6: Bug Fix — Why use `args.PrevLogIndex + len(args.Entries)` instead of `len(rf.log) - 1` when updating `commitIndex`?
**Answer:** This is one of the trickiest bugs in Raft 3B. A follower might have a **stale tail** of extra entries beyond what the current leader's RPC just verified.

**Example:**
* Leader `S0` sends an empty heartbeat (`Entries: []`) with `PrevLogIndex = 2`, `LeaderCommit = 4`.
* Follower `S1` still has unverified stale entries at indices `3, 4, 5` (`len(rf.log) - 1 = 5`).
* Using `len(rf.log) - 1` would wrongly advance `commitIndex` to `4` and apply unverified/conflicting entries!
* Using `args.PrevLogIndex + len(args.Entries)` (`2 + 0 = 2`) guarantees the follower **only commits up to the last entry actually verified by this RPC**.

```go
// 3. Advance follower's commitIndex if leader is ahead.
if args.LeaderCommit > rf.commitIndex {
	// Only entries up to the last one this RPC verified (PrevLogIndex + len(Entries))
	// may be committed; anything beyond it is unverified stale tail.
	lastNewIndex := args.PrevLogIndex + len(args.Entries)
	if args.LeaderCommit < lastNewIndex {
		rf.commitIndex = args.LeaderCommit
	} else {
		rf.commitIndex = lastNewIndex
	}
}
```

---

### Q7: Why must `applier()` release `rf.mu` before sending on `rf.applyCh`?
**Answer:** Sending on a Go channel can block. If the service/tester reading `applyCh` calls back into `rf.GetState()` or `rf.Start()` on the same goroutine, holding `rf.mu` during `rf.applyCh <- msg` causes a **deadlock**. Always copy newly committed `ApplyMsg` items into a local slice under the lock, unlock, and then send them in order.

---

### Q8: Why does `advanceCommitIndex()` only commit entries from `rf.currentTerm`?
**Answer:** Per Raft's Figure 8 safety rule, a leader must **not** directly commit entries from an older term just by counting replicas, because a future leader could overwrite them. It only advances `commitIndex` for an index `n` where `rf.log[n].Term == rf.currentTerm` and a majority have `matchIndex[i] >= n`. Once a current-term entry is committed, all preceding older-term entries are committed indirectly.

---

## 3. Core Part 3B Code Additions

### `RequestVote` (Election Restriction)
```go
type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}
```
Inside `RequestVote()`:
```go
myLastIndex := len(rf.log) - 1
myLastTerm := rf.log[myLastIndex].Term

upToDate := args.LastLogTerm > myLastTerm ||
	(args.LastLogTerm == myLastTerm && args.LastLogIndex >= myLastIndex)

if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
	rf.votedFor = args.CandidateId
	rf.lastHeartbeat = time.Now()
	reply.VoteGranted = true
	rf.trace("grant_vote", args.CandidateId, "")
} else {
	rf.trace("deny_vote", args.CandidateId, "")
}
```

### `AppendEntries` (Log Replication + Fixed `commitIndex` Update)
```go
type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}

	// Always recognize valid leader and reset timer BEFORE checking log consistency
	rf.state = Follower
	rf.trace("recv_ae", args.LeaderId, "ok")
	rf.lastHeartbeat = time.Now()
	reply.Term = rf.currentTerm

	// 1. Consistency check
	if args.PrevLogIndex >= len(rf.log) || rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		reply.Success = false
		return
	}

	// 2. Append new entries (truncate only on conflict)
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx < len(rf.log) {
			if rf.log[idx].Term != entry.Term {
				rf.log = rf.log[:idx]
				rf.log = append(rf.log, args.Entries[i:]...)
				break
			}
		} else {
			rf.log = append(rf.log, args.Entries[i:]...)
			break
		}
	}

	// 3. Advance follower's commitIndex safely (never past PrevLogIndex + len(Entries))
	if args.LeaderCommit > rf.commitIndex {
		lastNewIndex := args.PrevLogIndex + len(args.Entries)
		if args.LeaderCommit < lastNewIndex {
			rf.commitIndex = args.LeaderCommit
		} else {
			rf.commitIndex = lastNewIndex
		}
	}

	reply.Success = true
}
```

### `Start()`
```go
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.state != Leader {
		return -1, rf.currentTerm, false
	}

	entry := LogEntry{
		Command: command,
		Term:    rf.currentTerm,
	}
	rf.log = append(rf.log, entry)
	index := len(rf.log) - 1
	term := rf.currentTerm

	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1

	rf.sendHeartbeats()
	return index, term, true
}
```

### `advanceCommitIndex()` & `applier()`
```go
func (rf *Raft) advanceCommitIndex() {
	majority := len(rf.peers)/2 + 1
	for n := len(rf.log) - 1; n > rf.commitIndex; n-- {
		if rf.log[n].Term != rf.currentTerm {
			continue
		}
		count := 1
		for i := range rf.peers {
			if i != rf.me && rf.matchIndex[i] >= n {
				count++
			}
		}
		if count >= majority {
			rf.commitIndex = n
			break
		}
	}
}

func (rf *Raft) applier() {
	for {
		rf.mu.Lock()
		var msgs []raftapi.ApplyMsg
		for rf.lastApplied < rf.commitIndex {
			rf.lastApplied++
			msgs = append(msgs, raftapi.ApplyMsg{
				CommandValid: true,
				Command:      rf.log[rf.lastApplied].Command,
				CommandIndex: rf.lastApplied,
			})
		}
		rf.mu.Unlock()

		for _, msg := range msgs {
			rf.applyCh <- msg
		}

		time.Sleep(10 * time.Millisecond)
	}
}
```

---

## 4. Build & Verify Part 3B
```bash
cd src
go build -o main/raft1d main/raft1d.go
go test -race -run 3B ./raft1
./run_trace.sh TestBasicAgree3B --> to run the live demo
```

![Raft 3B Log Replication Demo](./raft_3b.gif)