package main

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type Role int

const (
	Follower  Role = iota // 0 -> this auto incrementally filles the rest of the variables
	Candidate             // 1
	Leader                // 2
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return fmt.Sprintf("Unknown(%d)", int(r))
	}
}

type Transport interface {
	SendRequestVote(peer int, args *RequestVoteArgs, reply *RequestVoteReply) bool
	SendAppendEntries(peer int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool
}

type Raft struct {
	mu        sync.Mutex
	peers     []int
	id        int
	transport Transport

	currentTerm int
	role        Role
	votedFor    int
	log         []LogEntries
	commitIndex int

	nextIndex     map[int]int
	matchIndex    map[int]int
	lastHeartbeat time.Time
	dead          int32 // read/ witten via sync/atomic
}

func NewRaft(id int, peers []int, transport Transport) *Raft {
	return &Raft{
		id:          id,
		currentTerm: 0,
		role:        Follower,
		peers:       peers,
		transport:   transport,
		votedFor:    -1, // using -1 to indicate no one is voted yet
		log:         []LogEntries{{Term: 0}},

		// extra init
		nextIndex:     make(map[int]int),
		matchIndex:    make(map[int]int),
		lastHeartbeat: time.Now(),
		dead:          0,
	}
}

type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm { // reject if term is smaller than current term
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	if args.Term > rf.currentTerm { // if term is greater than current term, update the term and become follower
		rf.currentTerm = args.Term
		rf.role = Follower
		rf.votedFor = -1
	}

	lastLogIndex := len(rf.log) - 1
	lastLogTerm := rf.log[lastLogIndex].Term
	// check if candidate's log is at least as up-to-date as receiver's log
	uptoDate := args.LastLogTerm > lastLogTerm || (args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)

	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && uptoDate { // if no one has voted yet or the candidate has already voted for this candidate, grant the vote
		reply.Term = rf.currentTerm
		reply.VoteGranted = true
		rf.lastHeartbeat = time.Now()
		rf.votedFor = args.CandidateId
		return
	}

	// no need to do anything if not voted yet
	reply.Term = rf.currentTerm
	reply.VoteGranted = false
}

type LogEntries struct {
	Command any
	Term    int
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntries
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// term sheck
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}
	rf.role = Follower
	rf.lastHeartbeat = time.Now()

	// prev log nd index check
	if args.PrevLogIndex >= len(rf.log) || rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		rf.lastHeartbeat = time.Now()
		return
	}

	// truncating conflicts and appendign entried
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

	// update commit index
	if args.LeaderCommit > rf.commitIndex {
		lastNewIndex := len(rf.log) - 1
		if args.LeaderCommit < lastNewIndex {
			rf.commitIndex = args.LeaderCommit
		} else {
			rf.commitIndex = lastNewIndex
		}
	}

	// send success reply
	reply.Term = rf.currentTerm
	reply.Success = true
}

func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
}

func (rf *Raft) killed() bool {
	return atomic.LoadInt32(&rf.dead) == 1
}

// Start proposes a new command to the Raft log.
func (rf *Raft) Start(command any) (index int, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.role != Leader {
		return -1, rf.currentTerm, false
	}

	entry := LogEntries{Term: rf.currentTerm, Command: command}
	rf.log = append(rf.log, entry)
	index = len(rf.log) - 1
	rf.matchIndex[rf.id] = index
	rf.nextIndex[rf.id] = index + 1
	return index, rf.currentTerm, true
}

func (rf *Raft) ticker() {
	// election time slightly random for each node
	electionTimeout := time.Duration(150+rand.Intn(150)) * time.Millisecond
	for !rf.killed() {
		time.Sleep(20 * time.Millisecond) // every 20ms

		// locks to read node data and unlocks immediately after reading
		rf.mu.Lock()
		role := rf.role
		elapsed := time.Since(rf.lastHeartbeat)
		rf.mu.Unlock()

		// the leader sends heartbeats, the followers wait for election timeout to start an election
		if role == Leader {
			rf.sendHeartbeats()
			time.Sleep(30 * time.Millisecond)
		} else if elapsed >= electionTimeout {
			electionTimeout = time.Duration(150+rand.Intn(150)) * time.Millisecond
			rf.startElection()
		}
	}
}

func (rf *Raft) startElection() {
	// lock and update term, role, voted, lasy haeartbest, logs 
	rf.mu.Lock()
	rf.currentTerm++
	rf.role = Candidate
	rf.votedFor = rf.id
	rf.lastHeartbeat = time.Now()

	term := rf.currentTerm
	lastLogIndex := len(rf.log) - 1
	lastLogTerm := rf.log[lastLogIndex].Term
	peers := append([]int(nil), rf.peers...)
	rf.mu.Unlock()

	votes := 1
	majority := len(peers)/2 + 1

	// don't lock the mutex while sending requests
	for _, peer := range peers {
		if peer == rf.id {
			continue
		}
		go func(p int) {
			args := RequestVoteArgs{
				Term:         term,
				CandidateId:  rf.id,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}
			var reply RequestVoteReply
			if rf.transport == nil || !rf.transport.SendRequestVote(p, &args, &reply) {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()
			
			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.role = Follower
				rf.votedFor = -1
				return
			}

			if rf.role != Candidate || rf.currentTerm != term {
				return
			}

			if reply.VoteGranted {
				votes++
				if votes >= majority {
					rf.role = Leader
					lastIdx := len(rf.log) - 1
					for _, id := range rf.peers {
						rf.nextIndex[id] = lastIdx + 1
						rf.matchIndex[id] = 0
					}
					rf.matchIndex[rf.id] = lastIdx
					go rf.sendHeartbeats()
				}
			}
		}(peer)
	}
}

func (rf *Raft) sendHeartbeats() {
	rf.mu.Lock()
	if rf.role != Leader {
		rf.mu.Unlock()
		return
	}
	term := rf.currentTerm
	leaderCommit := rf.commitIndex
	peers := append([]int(nil), rf.peers...)
	rf.mu.Unlock()

	for _, peer := range peers {
		if peer == rf.id {
			continue
		}
		go func(p int) {
			rf.mu.Lock()
			if rf.role != Leader || rf.currentTerm != term {
				rf.mu.Unlock()
				return
			}
			nextIdx := rf.nextIndex[p]
			if nextIdx < 1 {
				nextIdx = 1
			}
			prevLogIndex := nextIdx - 1
			prevLogTerm := rf.log[prevLogIndex].Term
			entries := append([]LogEntries(nil), rf.log[nextIdx:]...)
			rf.mu.Unlock()

			args := AppendEntriesArgs{
				Term:         term,
				LeaderId:     rf.id,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  prevLogTerm,
				Entries:      entries,
				LeaderCommit: leaderCommit,
			}
			var reply AppendEntriesReply
			if rf.transport == nil || !rf.transport.SendAppendEntries(p, &args, &reply) {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.role = Follower
				rf.votedFor = -1
				return
			}

			// reconfirm current leader status
			if rf.role != Leader || rf.currentTerm != term {
				return
			}

			if reply.Success {
				newMatch := prevLogIndex + len(entries)
				if newMatch > rf.matchIndex[p] {
					rf.matchIndex[p] = newMatch
				}
				rf.nextIndex[p] = rf.matchIndex[p] + 1
				rf.advanceCommitIndex()
			} else if rf.nextIndex[p] > 1 {
				rf.nextIndex[p]--
			}
		}(peer)
	}
}

func (rf *Raft) advanceCommitIndex() {
	majority := len(rf.peers)/2 + 1
	for n := len(rf.log) - 1; n > rf.commitIndex; n-- {
		if rf.log[n].Term != rf.currentTerm {
			continue
		}
		count := 1 // leader itself
		for _, p := range rf.peers {
			if p != rf.id && rf.matchIndex[p] >= n {
				count++
			}
		}

		// If majority has replicated the log its enough
		if count >= majority {
			rf.commitIndex = n
			break
		}
	}
}

func main() {
	fmt.Println("Raft Consensus Protocol")
}
