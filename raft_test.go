package main

import (
	"sync"
	"testing"
	"time"
)

// a mocked transport layer
type mockTransport struct {
	mu           sync.Mutex
	nodes        map[int]*Raft
	disconnected map[int]bool
}

func newMockTransport() *mockTransport {
	return &mockTransport{
		nodes:        make(map[int]*Raft),
		disconnected: make(map[int]bool),
	}
}

func (m *mockTransport) setDisconnected(id int, down bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.disconnected[id] = down
}

func (m *mockTransport) SendRequestVote(peer int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	m.mu.Lock()
	if m.disconnected[args.CandidateId] || m.disconnected[peer] {
		m.mu.Unlock()
		return false
	}
	target := m.nodes[peer]
	m.mu.Unlock()

	if target == nil {
		return false
	}
	target.RequestVote(args, reply)
	return true
}

func (m *mockTransport) SendAppendEntries(peer int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	m.mu.Lock()
	if m.disconnected[args.LeaderId] || m.disconnected[peer] {
		m.mu.Unlock()
		return false
	}
	target := m.nodes[peer]
	m.mu.Unlock()

	if target == nil {
		return false
	}
	target.AppendEntries(args, reply)
	return true
}

func setupCluster(n int) ([]*Raft, *mockTransport) {
	tr := newMockTransport()
	peers := make([]int, n)
	for i := 0; i < n; i++ {
		peers[i] = i + 1
	}
	nodes := make([]*Raft, n)
	for i := 0; i < n; i++ {
		rf := NewRaft(i+1, peers, tr)
		nodes[i] = rf
		tr.nodes[rf.id] = rf
	}
	for _, rf := range nodes {
		go rf.ticker()
	}
	return nodes, tr
}

func findLeader(nodes []*Raft) *Raft {
	for _, rf := range nodes {
		rf.mu.Lock()
		isLeader := rf.role == Leader
		rf.mu.Unlock()
		if isLeader {
			return rf
		}
	}
	return nil
}

func TestRequestVote(t *testing.T) {
	rf := NewRaft(1, []int{1, 2, 3}, nil)

	// First vote in term 1 should be granted.
	var reply1 RequestVoteReply
	rf.RequestVote(&RequestVoteArgs{Term: 1, CandidateId: 2}, &reply1)
	if !reply1.VoteGranted {
		t.Fatalf("expected vote to be granted to candidate 2 in term 1, got false")
	}

	// Second vote in the same term for a different candidate should be rejected.
	var reply2 RequestVoteReply
	rf.RequestVote(&RequestVoteArgs{Term: 1, CandidateId: 3}, &reply2)
	if reply2.VoteGranted {
		t.Fatalf("expected vote to be rejected for candidate 3 in term 1, got true")
	}
}

func TestLeaderElectionAndPartition(t *testing.T) {
	nodes, tr := setupCluster(3)
	defer func() {
		for _, rf := range nodes {
			rf.Kill()
		}
	}()

	// Wait for initial leader election.
	var leader *Raft
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		leader = findLeader(nodes)
		if leader != nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if leader == nil {
		t.Fatalf("expected a leader to be elected within 2s")
	}

	// Propose a command on the leader and wait for commit.
	idx, _, ok := leader.Start("set x=42")
	if !ok {
		t.Fatalf("expected leader.Start to succeed")
	}

	time.Sleep(200 * time.Millisecond)
	leader.mu.Lock()
	ci := leader.commitIndex
	leader.mu.Unlock()
	if ci < idx {
		t.Fatalf("expected commitIndex >= %d, got %d", idx, ci)
	}

	// Partition the current leader; remaining 2 nodes should elect a new leader.
	oldLeaderID := leader.id
	tr.setDisconnected(oldLeaderID, true)

	var newLeader *Raft
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, rf := range nodes {
			if rf.id == oldLeaderID {
				continue
			}
			rf.mu.Lock()
			isLeader := rf.role == Leader
			rf.mu.Unlock()
			if isLeader {
				newLeader = rf
				break
			}
		}
		if newLeader != nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if newLeader == nil {
		t.Fatalf("expected remaining majority to elect a new leader after partition")
	}
}
