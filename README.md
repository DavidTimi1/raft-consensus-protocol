# Raft Consensus Protocol in Go

![Status](https://img.shields.io/badge/Status-Completed-brightgreen)
![Go Version](https://img.shields.io/badge/Go-1.27.3-00ADD8?style=flat&logo=go)
![Topic](https://img.shields.io/badge/Distributed%20Systems-Raft%20Consensus-blue)
![Concurrency](https://img.shields.io/badge/Concurrency-Race%20Tested-brightgreen)
![Learning Method](https://img.shields.io/badge/Method-Socratic%20Tutor-purple)

A from-scratch implementation of the **Raft Consensus Protocol** in Go, built to master both **Go concurrency** (goroutines, channels, `sync.Mutex`, `sync/atomic`, interfaces, and race-detector testing) and **distributed systems design** (quorums, leader election, log replication, and safety invariants).

> **Learning Methodology:** Guided by the [socratic-tutor](https://github.com/janestreet/agent_skills/blob/master/socratic-tutor/SKILL.md) skill — progressing through diagnostic placement, Socratic questioning, edge-case defense, and hands-on Go implementation.

---

## Current Mastery Scoresheet

```text
Topic: Raft Consensus in Go             overall: ██████████ 100%
-----------------------------------------------------------------
Go Basics & Concurrency        [██████████]  5/5  * mastery
Consensus & Quorums            [██████████]  5/5  * mastery
Leader Election & Terms        [██████████]  5/5  * mastery
Log Replication & Consistency  [██████████]  5/5  * mastery
Safety & Commit Rules          [██████████]  5/5  * mastery
RPC, Persistence & Testing     [██████████]  5/5  * mastery
-----------------------------------------------------------------
```

---

## Implemented Architecture (`raft.go` & `raft_test.go`)

- **Node State & Roles (`Role`)**: Custom `int`-backed enum (`Follower`, `Candidate`, `Leader`) using `iota` with `Follower` as the zero value and a `String()` method.
- **Network Abstraction (`Transport`)**: Go `interface` decoupling `Raft` from the underlying transport (`SendRequestVote`, `SendAppendEntries`) so nodes can be tested in-memory or over `net/rpc`/TCP.
- **Leader Election (`RequestVote`)**:
  - Term validation (`args.Term < rf.currentTerm` rejection; stepping down to `Follower` and resetting `votedFor = -1` on higher terms).
  - Idempotent `votedFor` checks (`-1` sentinel for "no vote yet").
  - **Election Restriction**: Compares `LastLogTerm` first, then `LastLogIndex` (`>=`) so stale nodes cannot win elections.
- **Log Replication (`AppendEntries`)**:
  - `PrevLogIndex` / `PrevLogTerm` log-matching check.
  - Conflict-only truncation (preserving valid entries on delayed/shorter RPCs).
  - Safe `commitIndex` advancement clamped to `min(args.LeaderCommit, len(rf.log)-1)`.
  - `lastHeartbeat` reset on valid leader contact (even when `PrevLogIndex` mismatches, allowing log repair without spurious elections).
- **Testing (`raft_test.go`)**: Unit tests verified with `go test -race -v ./...`.

---

## Fundamental Understanding: Study Questions

1. Suppose you have a cluster of 5 independent servers storing the same data. Why do protocols like Raft require a **strict majority** (at least 3 out of 5) to agree on a change, rather than requiring all 5 servers, or just any 2 servers?
2. In Go, if multiple **goroutines** are running concurrently and need to coordinate or share state, what is the difference between using a **channel** versus a **`sync.Mutex`**, and what happens if two goroutines read and write the same variable without either?
3. Imagine a 3-node Raft cluster where **Node A** is currently the Leader, and **Node B** and **Node C** are Followers. Suddenly, a network cable is cut so Node A can no longer talk to B or C, while B and C can still talk to each other. What should happen on **both sides** of that split if a client sends a new write request to Node A, and what should happen between B and C?
4. Given a Go snippet with a `Node` struct (`mu sync.Mutex`, `term int`), `BumpTerm()`, and a goroutine sending `n.term` over an unbuffered channel `ch`: what will happen when `main()` runs (does it compile, print something specific, deadlock, or panic), and **why**?
5. Suppose in a 5-node Raft cluster, 1 node is compromised and starts **lying**—telling Node B it voted for B, while telling Node C it voted for C, or sending corrupted data. Does Raft's majority rule protect the cluster against that kind of "bad actor," or does Raft assume a narrower kind of failure? Why?
6. Suppose you deploy a **4-node** cluster instead of a 5-node cluster: what is the minimum majority (quorum) size for 4 nodes, how many node failures can it survive, and why do production Raft clusters (like `etcd`) almost always use **odd** numbers like 3 or 5 instead of 4?
7. In a 5-node cluster, suppose **Quorum A** (any 3 nodes) commits `x = 1`, and a minute later **Quorum B** (any 3 nodes) elects a new leader. Why is it **mathematically guaranteed** that at least one node in Quorum B knows about `x = 1`—and if 3 out of 5 nodes crash at the same time, does Raft sacrifice **safety** (returning wrong/stale data) or **liveness** (availability)? Why?
8. In Go, there is no `enum` keyword. If we want to track whether a Raft node is a `Follower`, `Candidate`, or `Leader` inside a struct, how does idiomatic Go represent that, and what bug does that prevent compared to just using raw strings like `"follower"`?
9. Suppose our `Raft` struct uses a `sync.Mutex` (`r.mu`) to protect its state (`currentTerm`, `role`, `log`, etc.), and a background goroutine wakes up to send `AppendEntries` heartbeats to all peers. What goes wrong if that goroutine calls `r.mu.Lock()`, and then **while still holding the lock**, sends the RPC over the network to a peer whose connection hangs for 5 seconds?
10. Why must `NewRaft` explicitly set `votedFor: -1` instead of leaving it at Go's zero value (`0`)?
11. In a real distributed system, why should `Raft` store `peers []int` (IDs/addresses) rather than `peers []*Raft` (direct memory pointers to other `Raft` structs)?
12. If heartbeats keep arriving every `50ms` for an hour, what problem does `time.After(150 * time.Millisecond)` inside a `for { select { ... } }` loop cause, and how would you fix it in Go?
13. In Go, how should we decouple `Raft` from the network so that we can test a 3-node cluster **in-memory** (and even simulate dropped packets/partitions) without changing `Raft`'s core logic when we later swap in real `net/rpc`?
14. Suppose `startElection()` spawns a goroutine per peer to call `rf.transport.SendRequestVote(...)` in parallel, starting from `votes := 1` (self-vote). If Peer 2 and Peer 3 in a 5-node cluster both reply `VoteGranted == true` at the **exact same microsecond**, how do you prevent both a data race on `votes` AND accidentally transitioning `rf` to `Leader` twice (when `votes` hits `3` and then `4`)?
15. Suppose all 3 nodes in a cluster boot at the exact same millisecond and all use the same fixed `150ms` election timeout. What happens at `t = 150ms`, and how does Raft solve it?
16. Focusing just on **terms** and **`votedFor`**: under what conditions should Node B **grant** its vote to Candidate A (`RequestVote(term=1, candidateId=A)`), and what should B do if B's `currentTerm` is already `2`?
17. What if Node B is **already** at `currentTerm = 1` (the *same* term as A, not lower) when `RequestVote(term=1, candidateId=A)` arrives? Should B reject it, or when can B grant it—and what if B already has `votedFor = C` in `term = 1`?
18. Suppose Node B is a `Follower` with its election timer counting down: if B **rejects** a `RequestVote` (e.g., stale term), should B reset its election timer? If B **grants** a `RequestVote` (`VoteGranted = true`), should B reset its election timer then? Why?
19. When a `Follower`'s randomized election timer fires, **what exact 4 state updates must it make (under `rf.mu.Lock()`) before unlocking and sending `RequestVote` RPCs to its peers?**
20. Suppose Candidate A (at `term = 2`) sends `RequestVote` to peers B and C in parallel goroutines. Before B's reply arrives, A receives an `AppendEntries` heartbeat from a new Leader D and steps down to `Follower`. 10ms later, B's delayed `RequestVoteReply{Term: 2, VoteGranted: true}` finally arrives at A's goroutine. If A's reply handler doesn't re-check `rf.role == Candidate && rf.currentTerm == args.Term` after re-acquiring `rf.mu.Lock()`, what bug happens?
21. When a Leader sends `AppendEntries` to replicate new entries to a Follower, it also sends `PrevLogIndex` and `PrevLogTerm` (the index and term of the entry *immediately before* the new ones). **Why does Raft include `PrevLogIndex` and `PrevLogTerm` instead of just sending the new entries?**
22. Suppose Leader A has `nextIndex[B] = 5` for Follower B, so A sends `AppendEntries(PrevLogIndex=4, PrevLogTerm=2, Entries=[...])`. Follower B checks its log and sees that at index `4`, B's entry has `Term = 1` (or B doesn't have index `4` yet). What does B reply (`Success = ?`), what does Leader A do to `nextIndex[B]` next, and what should B do to its own conflicting entries once they finally find a matching `(PrevLogIndex, PrevLogTerm)`?
23. Suppose Follower B already has matching entries `[1, 2, 3, 4]` in its log, and a **delayed/reordered** `AppendEntries` arrives with `PrevLogIndex = 1` and `Entries = [2]`. What does `rf.log = append(rf.log[:args.PrevLogIndex+1], args.Entries...)` do to entries `3` and `4`, and why is that dangerous?
24. What goes wrong if `rf.commitIndex = args.LeaderCommit` is run unconditionally when `args.LeaderCommit` is `10` while this follower only has `5` entries in `rf.log`, or if a delayed RPC arrives with `args.LeaderCommit < rf.commitIndex`?
25. In `AppendEntries`, when `args.Term >= rf.currentTerm` (a valid leader contacted us), should `rf.lastHeartbeat = time.Now()` be updated *even if* the `PrevLogIndex` check fails (`reply.Success = false`), or *only* when `reply.Success == true`? Why?
26. Suppose Node A was partitioned, missed 5 committed writes, then reconnects and starts an election with a higher `Term`. Node B has those 5 committed writes. If Node B votes for Node A just because A's `Term` is higher, **what happens to those 5 committed writes once A becomes Leader?**
27. Suppose Voter B's last log entry is `(Term: 3, Index: 4)`, and Candidate A's last log entry is `(Term: 2, Index: 10)` (A has *more* entries, `10` vs `4`, but a *lower* last term, `2` vs `3`). **Which log is more up-to-date in Raft—A's or B's—and why?**
28. When `args.LastLogTerm == lastLogTerm`, why is the index check `>=` (at least as long) instead of strictly `>`?
29. If `rf` is currently a **Leader** in `term = 2`, and receives `RequestVote` from a candidate with `args.Term = 3` whose log is **less up-to-date** than `rf`'s, does `rf` still step down to `Follower` and update `currentTerm = 3` even though it rejects the vote? Why?
30. Suppose Leader A in `term = 4` sees an uncommitted entry at index `2` from **`term = 2`** (an old crashed leader's term) that is now replicated on a **majority** of servers (3 out of 5). Raft **forbids** Leader A from marking that `term = 2` entry as committed just by counting replicas. **Why? What could go wrong if Leader A directly committed an old-term (`term = 2`) entry by counting replicas?**
31. What does Go's `-race` flag actually detect at runtime, and why is it essential for testing Raft?
32. Suppose a Follower votes for Candidate A in `term = 2`, replies `VoteGranted = true`, and **1 millisecond later** loses power and reboots. If `votedFor` and `currentTerm` were only in RAM, **what safety violation could happen when that Follower comes back up?**
33. Why did `len(rf.log) - 1` evaluate to `-1` right after `NewRaft`, and how do we fix it?
34. Suppose Node A is the `Leader` in a 3-node cluster, and a network partition isolates Node A from B and C (which elect Node B and commit `x = 10`, while A still has `x = 5`). If a client sends a **read** request (`Get("x")`) to Node A and A returns `x = 5` from its local state without contacting any peers, what goes wrong—and how does Raft prevent stale reads from an isolated leader?
35. In `TestLeaderElectionAndPartition`, we disconnected `oldLeaderID` and the remaining 2 nodes elected `newLeader`. **What happens when we *heal* that partition (`tr.setDisconnected(oldLeaderID, false)`), and why is `oldLeaderID` guaranteed to step down and converge to `newLeader`'s log—even if `oldLeaderID` accepted a client write via `Start()` while it was isolated?**

---

## Running Tests

```bash
go test -race -v ./...
```
