package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	//	"bytes"
	"fmt"
	"io"
	"log"
	"math/rand"
	"os"
	"sync"
	"time"

	//	"6.5840/labgob"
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

type LogEntry struct {
	Command interface{}
	Term    int
}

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

// A Go object implementing a single Raft peer (which means single server/node).
// If Server 0 wants to send a RequestVote to server 2 then rf.peers[2].Call("Raft.RequestVote", &args, &reply)
// len(rf.peers) also tells you the cluster size N, so a majority is len(rf.peers)/2 + 1
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	currentTerm     int
	votedFor        int
	state           State
	lastHeartbeat   time.Time
	electionTimeout time.Duration

	// Persistent state on all servers (3B/3C)
	log []LogEntry

	// Volatile state on all servers (3B)
	commitIndex int // the highest log index known to be safely replicated on a majority of servers (so it will never be lost or overwritten).
	lastApplied int // the highest log index that this server has actually sent over applyCh to the state machine/service (e.g., the key-value store).

	// Volatile state on leaders (reinitialized after election) (3B)
	nextIndex []int // (optimistic guess): "The next log index I will send to follower i
	// (confirmed truth): "The highest log index I know for sure is replicated on follower i.
	// Only increases when follower i replies Success: true.
	// The leader uses matchIndex[] to figure out when a majority have an entry so it can advance commitIndex.
	matchIndex []int

	// Channel to send committed entries to the service/tester
	applyCh chan raftapi.ApplyMsg
}

// logf prints a debug line tagged with the method name and a snapshot of
// this peer's Raft state. The caller must hold rf.mu (or be the only
// goroutine touching rf, e.g. inside Make before the ticker starts).
//
//	func (rf *Raft) logf(method, format string, args ...interface{}) {
//		log.Printf("[%s] S%d term=%d state=%s votedFor=%d peers=%d sinceHeartbeat=%v electionTimeout=%v | %s",
//			method, rf.me, rf.currentTerm, rf.state, rf.votedFor, len(rf.peers),
//			time.Since(rf.lastHeartbeat).Round(time.Millisecond), rf.electionTimeout,
//			fmt.Sprintf(format, args...))
//	}
var debugLogWriter = openDebugLog()

var debugLogger = log.New(debugLogWriter, "", log.Ltime|log.Lmicroseconds)

// openDebugLog opens the debug log file, or discards debug output when the
// file cannot be opened, so a missing /tmp never crashes a Raft peer.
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

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	// Your code here (3A).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	rf.logf("GetState", "returning term=%d isLeader=%v", rf.currentTerm, rf.state == Leader)
	return rf.currentTerm, rf.state == Leader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	rf.logf("persist", "called (persistence not implemented yet, 3C)")
	// Your code here (3C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// raftstate := w.Bytes()
	// rf.persister.Save(raftstate, nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	rf.logf("readPersist", "entered, len(data)=%d", len(data))
	if data == nil || len(data) < 1 { // bootstrap without any state?
		rf.logf("readPersist", "branch: no persisted state -> bootstrapping fresh")
		return
	}
	// Your code here (3C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	size := rf.persister.RaftStateSize()
	rf.logf("PersistBytes", "raftStateSize=%d", size)
	return size
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	rf.logf("Snapshot", "index=%d snapshotBytes=%d (not implemented, 3D)", index, len(snapshot))
	rf.mu.Unlock()
	// Your code here (3D).

}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int
	VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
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
	//Server 0 is the Leader in Term 1, and Server 1 is a Follower in Term 1 who already has votedFor = 0.
	//A network partition briefly cuts Server 2 off from Server 0. Server 2 times out, increments its term to Term 2, becomes a Candidate, and sends RequestVote(Term: 2, CandidateId: 2) to Server 1.
	//Server 1 compares 2 > 1 (args.Term > rf.currentTerm):
	//rf.currentTerm = 2: Server 1 catches up to the new term.
	//rf.state = Follower: Even if Server 1 had been a Leader or Candidate in Term 1, it must immediately step down to Follower because its old term is over.
	//rf.votedFor = -1: The vote it cast for Server 0 was for Term 1. In Term 2, Server 1 hasn't voted for anyone yet, so clearing votedFor makes it eligible to vote in this new term.
	if args.Term > rf.currentTerm {
		rf.logf("RequestVote", "branch: higher term %d > currentTerm %d -> updating term, stepping down, clearing votedFor", args.Term, rf.currentTerm)
		rf.currentTerm = args.Term
		rf.state = Follower
		rf.votedFor = -1
	}

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	myLastIndex := len(rf.log) - 1
	myLastTerm := rf.log[myLastIndex].Term
	// Candidate's log is at least as up-to-date if:
	// 1. Its last entry has a higher term, OR
	// 2. Same last term, and its log is at least as long.
	upToDate := args.LastLogTerm > myLastTerm ||
		(args.LastLogTerm == myLastTerm && args.LastLogIndex >= myLastIndex)

	// So after one node requestVote from other nodes
	// It's gonna be a new term therefore each follower will update the term first
	// Then we check if they haven't voted before for that term then they're elibilbe to vote for this candidate
	// But why rf.votedFor == args.CandidateId exist ?
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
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

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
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
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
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

	rf.state = Follower
	rf.trace("recv_ae", args.LeaderId, fmt.Sprintf("prev=%d n=%d", args.PrevLogIndex, len(args.Entries)))
	// updating here is very important as if we haven't updated that means a new election will start
	// but we don't need to start new election because of follower doesn't have up to date logs with the leader
	// instead we have to reply logs to the follower
	// for sure this is because we already have this condition passed args.Term > rf.currentTerm
	rf.lastHeartbeat = time.Now()
	reply.Term = rf.currentTerm

	// 1. Consistency check: do we have PrevLogIndex, and does its term match?
	if args.PrevLogIndex >= len(rf.log) || rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		rf.logf("AppendEntries", "branch: REJECT log mismatch at prevLogIndex=%d (len=%d)",
			args.PrevLogIndex, len(rf.log))
		rf.trace("reject_ae", args.LeaderId, fmt.Sprintf("prev=%d len=%d", args.PrevLogIndex, len(rf.log)))
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	// 2. Append any new entries (truncating only if an existing entry conflicts).
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx < len(rf.log) {
			if rf.log[idx].Term != entry.Term {
				// Conflict! Delete this entry and everything after it, then append.
				// In Raft, a follower only ever has conflicting entries if they came from an old, deposed leader that never managed to commit them. Because they were never committed to a majority, it is completely safe (and required) to overwrite them with the new leader's log.
				// So previous leader which is now a follower might have uncommited log entries
				// Which is safe to ignore because it's not commited to the majority due to a network parition
				rf.log = rf.log[:idx]
				rf.log = append(rf.log, args.Entries[i:]...)
				break
			}
		} else {
			rf.log = append(rf.log, args.Entries[i:]...)
			break
		}
	}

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
		rf.trace("commit", args.LeaderId, fmt.Sprintf("idx=%d", rf.commitIndex))
	}

	rf.logf("AppendEntries", "branch: ACCEPT -> recognizing S%d as leader, becoming Follower, resetting heartbeat timer", args.LeaderId)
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

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// Your code here (3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.state != Leader {
		return -1, rf.currentTerm, false
	}
	rf.log = append(rf.log, LogEntry{Command: command, Term: rf.currentTerm})
	index = len(rf.log) - 1
	term = rf.currentTerm
	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1
	rf.logf("Start", "command=%v (stub: returns index=-1 term=-1 isLeader=true)", command)
	rf.trace("start_cmd", -1, fmt.Sprintf("cmd=%v idx=%d", command, index))
	// Immediately to begin replicating without waiting for the 100ms tick.
	rf.sendHeartbeats()

	return index, term, isLeader
}

func (rf *Raft) ticker() {
	for true {

		// Your code here (3A)
		// Check if a leader election should be started.
		rf.mu.Lock()
		state := rf.state
		if state == Leader {
			// Leader sends heartbeats every ~100ms
			rf.logf("ticker", "branch: I am Leader -> sending heartbeats")
			rf.sendHeartbeats()
			rf.mu.Unlock()
			time.Sleep(100 * time.Millisecond)
			continue
		}

		// Follower or Candidate: check if election timeout elapsed
		if time.Since(rf.lastHeartbeat) >= rf.electionTimeout {
			rf.logf("ticker", "branch: election timeout elapsed (state=%s) -> startElection", state)
			rf.startElection()
		} else {
			rf.logf("ticker", "branch: election timeout not elapsed yet, waiting")
		}
		rf.mu.Unlock()

		// pause for a random amount of time between 50 and 350
		// milliseconds.
		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

func (rf *Raft) applier() {
	for {
		rf.mu.Lock()
		var msgs []raftapi.ApplyMsg
		for rf.lastApplied < rf.commitIndex {
			rf.lastApplied++
			rf.trace("apply", -1, fmt.Sprintf("idx=%d cmd=%v", rf.lastApplied, rf.log[rf.lastApplied].Command))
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

// sendHeartbeats assumes rf.mu is already HELD by the caller.
func (rf *Raft) sendHeartbeats() {
	term := rf.currentTerm
	leaderId := rf.me
	rf.logf("sendHeartbeats", "broadcasting AppendEntries(term=%d) to %d peers", term, len(rf.peers)-1)

	for i := range rf.peers {
		if i == rf.me {
			continue
		}

		prevLogIndex := rf.nextIndex[i] - 1
		prevLogTerm := rf.log[prevLogIndex].Term
		// Copy entries so the goroutine never races with later appends to rf.log
		entries := make([]LogEntry, len(rf.log[rf.nextIndex[i]:]))
		copy(entries, rf.log[rf.nextIndex[i]:])
		leaderCommit := rf.commitIndex

		rf.trace("send_ae", i, fmt.Sprintf("prev=%d n=%d", prevLogIndex, len(entries)))
		go func(peer, prevIdx, prevTerm, lCommit int, ents []LogEntry) {
			args := &AppendEntriesArgs{
				Term:         term,
				LeaderId:     leaderId,
				PrevLogIndex: prevIdx,
				PrevLogTerm:  prevTerm,
				Entries:      ents,
				LeaderCommit: lCommit,
			}
			reply := &AppendEntriesReply{}

			if ok := rf.sendAppendEntries(peer, args, reply); !ok {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()
			rf.logf("sendHeartbeats", "reply from S%d: replyTerm=%d success=%v", peer, reply.Term, reply.Success)

			// If reply returns a larger term then this peer is no longer the leader
			// It was a leader but later due to partition network
			// Another leader has been elected and once this node back again
			// It has to be a follower
			if reply.Term > rf.currentTerm {
				rf.logf("sendHeartbeats", "branch: reply term %d > currentTerm -> stepping down to Follower", reply.Term)
				rf.currentTerm = reply.Term
				rf.state = Follower
				rf.votedFor = -1
				return
			}
			if rf.state != Leader || rf.currentTerm != term {
				return
			}
			if reply.Success {
				newMatch := prevIdx + len(ents)
				if newMatch > rf.matchIndex[peer] {
					rf.matchIndex[peer] = newMatch
					rf.nextIndex[peer] = newMatch + 1
					rf.advanceCommitIndex()
				}
				// (In Step 3 we'll call rf.advanceCommitIndex() right here!)
			} else {
				// Log mismatch: back up nextIndex and retry on next heartbeat
				// If you kept nextIndex[peer] the same and resent the exact same message, the follower would check the exact same PrevLogIndex and PrevLogTerm and reject it forever—an infinite loop. Decrementing nextIndex[peer] moves the leader's pointer one step earlier into history until it finds the last index where both logs agree, and then it sends all the missing/replacement entries forward from there.
				if rf.nextIndex[peer] > 1 {
					rf.nextIndex[peer]--
				}
			}
		}(i, prevLogIndex, prevLogTerm, leaderCommit, entries)
	}
}

// advanceCommitIndex assumes rf.mu is already HELD by the caller.
// In distributed systems that use the Raft consensus algorithm (like databases or key-value stores), advanceCommitIndex is the mechanism the leader uses to safely figure out when a log entry has been copied to enough machines so that it can be permanently saved (committed) and applied to the database
// Count acknowledgments: Track which followers have successfully received the latest log entries.
// Verify majority: Check if an entry has reached a majority quorum.
// Move the pointer forward: Safely increase the commitIndex so the leader knows it can officially commit the data and tell followers to apply it to their state machines.
func (rf *Raft) advanceCommitIndex() {
	majority := len(rf.peers)/2 + 1
	for n := len(rf.log) - 1; n > rf.commitIndex; n-- {
		if rf.log[n].Term != rf.currentTerm {
			continue
		}
		count := 1 // count self (the leader)
		for i := range rf.peers {
			if i != rf.me && rf.matchIndex[i] >= n {
				count++
			}
		}
		if count >= majority {
			rf.commitIndex = n
			rf.trace("commit", -1, fmt.Sprintf("idx=%d", n))
			rf.logf("advanceCommitIndex", "advanced commitIndex to %d (count=%d/%d)", n, count, majority)
			break
		}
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

	// Snapshot values into local variables before spawning goroutines
	term := rf.currentTerm
	candidateId := rf.me
	votes := 1 // Vote for self
	majority := len(rf.peers)/2 + 1
	lastLogIndex := len(rf.log) - 1
	lastLogTerm := rf.log[lastLogIndex].Term
	rf.logf("startElection", "became Candidate for term=%d, voted for self, votes=1 majority=%d newElectionTimeout=%v",
		term, majority, rf.electionTimeout)

	for i := range rf.peers {
		if i == rf.me {
			continue
		}

		rf.trace("send_rv", i, "")
		go func(peer int) {
			args := &RequestVoteArgs{
				Term:         term,
				CandidateId:  candidateId,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}
			reply := &RequestVoteReply{}

			// Do NOT hold rf.mu while calling Call()!
			if ok := rf.sendRequestVote(peer, args, reply); !ok {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()
			rf.logf("startElection", "vote reply from S%d: replyTerm=%d voteGranted=%v (electionTerm=%d votes=%d)",
				peer, reply.Term, reply.VoteGranted, term, votes)

			// Rule of Terms: step down if we hear about a higher term
			if reply.Term > rf.currentTerm {
				rf.logf("startElection", "branch: reply term %d > currentTerm -> stepping down to Follower", reply.Term)
				rf.currentTerm = reply.Term
				rf.state = Follower
				rf.votedFor = -1
				rf.trace("step_down", peer, "higher term in RV reply")
				return
			}

			// Ignore stale replies if we are no longer a Candidate in this same term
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
					// When S0 transitions to Leader, it initializes:
					//nextIndex  = [3, 3, 3] (optimistically assume S1 and S2 are both ready for index 3)
					//matchIndex = [0, 0, 0] (nothing confirmed replicated by this leader yet)
					//Now S0 sends AppendEntries with prevLogIndex = nextIndex[i] - 1 = 2:
					//S1 has index 2 with Term 1 → matches! S1 replies Success: true. S0 updates matchIndex[1] = 2.
					//S2 does not have index 2 → rejects! S2 replies Success: false. S0 decrements nextIndex[2] (3 -> 2 -> 1), eventually finding index 0 where they match, and sends entries 1 and 2 to bring S2 up to date.
					lastLogIndex := len(rf.log) - 1
					for i := range rf.peers {
						rf.nextIndex[i] = lastLogIndex + 1
						rf.matchIndex[i] = 0
					}
					// Send an immediate heartbeat to assert authority
					rf.sendHeartbeats()
				}
			}
		}(i)
	}
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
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

	rf.applyCh = applyCh
	rf.log = []LogEntry{{Term: 0}}
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))

	// Your initialization code here (3A, 3B, 3C).

	rf.logf("Make", "created peer: me=S%d of %d peers, initial electionTimeout=%v", me, len(peers), rf.electionTimeout)

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()
	go rf.applier()

	return rf
}

func randomElectionTimeout() time.Duration {
	return time.Duration(300+rand.Intn(200)) * time.Millisecond
}
