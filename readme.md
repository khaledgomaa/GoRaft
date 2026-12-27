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