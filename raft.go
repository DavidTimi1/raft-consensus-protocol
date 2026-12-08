package main

import (
	"fmt"
	"sync"
)

type Role int

const (
	Follower Role = iota // 0 -> this auto incrementally filles the rest of the variables
	Candidate            // 1
	Leader               // 2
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

type Raft struct {
	mu          sync.Mutex
	peers       []int
	id          int
	currentTerm int
	role        Role
	votedFor    int
}

func NewRaft(id int, peers []int) *Raft {
	return &Raft{
		id:          id,
		currentTerm: 0,
		role:        Follower,
		peers:       peers,
		votedFor:    -1, // using -1 to indicate no one is voted yet
	}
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

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.role = Follower
		rf.votedFor = -1
	}

	if rf.votedFor == -1 || rf.votedFor == args.CandidateId {
		reply.Term = rf.currentTerm
		reply.VoteGranted = true
		rf.votedFor = args.CandidateId
		return
	}

	reply.Term = rf.currentTerm
	reply.VoteGranted = false
}

func main() {
	fmt.Println("Raft Consensus Protocol")
}
