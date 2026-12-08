package main
import (
	"fmt"
	"sync"
	"time"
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

type Transport interface {
	SendRequestVote(peer int, args *RequestVoteArgs, reply *RequestVoteReply) bool
	SendAppendEntries(peer int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool
}

type Raft struct {
	mu          sync.Mutex
	peers       []int
	id          int
	transport   Transport

	currentTerm int
	role        Role
	votedFor    int
	log         []LogEntries
	commitIndex int

	nextIndex map[int]int
	matchIndex map[int]int
	lastHeartbeat time.Time
	dead        int32 // read/ witten via sync/atomic
}



func NewRaft(id int, peers []int, transport Transport) *Raft {
	return &Raft{
		id:          id,
		currentTerm: 0,
		role:        Follower,
		peers:       peers,
		transport:   transport,
		votedFor:    -1, // using -1 to indicate no one is voted yet

		// extra init
		nextIndex:   make(map[int]int),
		matchIndex:  make(map[int]int),
		lastHeartbeat: time.Now(),
		dead:        0,
	}
}

type RequestVoteArgs struct {
	Term int
	CandidateId int
	LastLogIndex int
	LastLogTerm int
}

type RequestVoteReply struct {
	Term int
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
		rf.votedFor = args.CandidateId
		return
	}

	// no need to do anything if not voted yet
	reply.Term = rf.currentTerm
	reply.VoteGranted = false
}

type LogEntries struct {
	Command any
	Term int
}

type AppendEntriesArgs struct {
	Term int
	LeaderId int
	PrevLogIndex int
	PrevLogTerm int
	Entries []LogEntries
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term int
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

	// prev log nd index check
	if args.PrevLogIndex >= len(rf.log) || rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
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




func main(){
	fmt.Println("Raft Consensus Protocol")
}