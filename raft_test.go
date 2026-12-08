package main

import "testing"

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
