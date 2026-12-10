# Raft Consensus Protocol in Go

![Status](https://img.shields.io/badge/Status-In%20Progress-yellow)
![Go Version](https://img.shields.io/badge/Go-1.27.3-00ADD8?style=flat&logo=go)
![Topic](https://img.shields.io/badge/Distributed%20Systems-Raft%20Consensus-blue)
![Concurrency](https://img.shields.io/badge/Concurrency-Race%20Tested-brightgreen)
![Learning Method](https://img.shields.io/badge/Method-Socratic%20Tutor-purple)

A from-scratch implementation of the **Raft Consensus Protocol** in Go, built to master both **Go concurrency** (goroutines, channels, `sync.Mutex`, `sync/atomic`, interfaces, and race-detector testing) and **distributed systems design** (quorums, leader election, log replication, and safety invariants).

> **Learning Methodology:** Guided by the `socratic-tutor` skill — progressing through diagnostic placement, Socratic questioning, edge-case defense, and hands-on Go implementation.

---

## Current Mastery Scoresheet

```text
Topic: Raft Consensus in Go             overall: ████████░░ 77%
-----------------------------------------------------------------
Go Basics & Concurrency        [██████████]  5/5  * mastery
Consensus & Quorums            [██████░░░░]  3/5
Leader Election & Terms        [██████████]  5/5  * mastery
Log Replication & Consistency  [████████░░]  4/5
Safety & Commit Rules          [██████░░░░]  3/5
RPC, Persistence & Testing     [██████░░░░]  3/5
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

## Fundamental Understanding: Socratic Q&A Log

### 1. Consensus & Quorums
- **Why does Raft require a strict majority (e.g. 3/5) rather than all nodes or any minority?**
  Waiting for all nodes sacrifices liveness when any server crashes or is partitioned; allowing a minority breaks safety because two disjoint minorities could commit conflicting data.
- **Does Raft's majority rule protect against a malicious ("bad actor") node that lies?**
  No. Raft is **crash-fault tolerant (CFT)**, not Byzantine-fault tolerant (BFT). It assumes nodes may crash, lag, or lose packets, but never lie or forge messages.
- **In a 4-node cluster, what is the minimum quorum, how many failures can it survive, and why are odd numbers (3, 5, 7) preferred?**
  A 4-node cluster requires a quorum of 3 and only tolerates 1 failure—the exact same fault tolerance as 3 nodes, while adding network overhead and risking a 2–2 split where neither side has a majority.
- **Why is it mathematically guaranteed that a new election quorum knows about a previously committed write, and what happens if 3/5 nodes crash?**
  By quorum intersection (Pigeonhole Principle), any two majorities of 3 out of 5 overlap by at least $3 + 3 - 5 = 1$ node. If 3/5 nodes crash, Raft prioritizes **safety over liveness** and refuses to commit new writes until a majority is restored.

### 2. Go Basics & Concurrency
- **Channel vs. `sync.Mutex`, and what happens without either?**
  Channels pass ownership/messages between goroutines; `sync.Mutex` enforces mutual exclusion on shared state. Without synchronization, concurrent reads/writes cause data races.
- **Why use a custom `type Role int` with `iota` instead of raw strings?**
  Prevents compile-time typos, enforces type safety on function signatures, and ensures the zero value (`Follower`) is valid out of the box.
- **What goes wrong if a goroutine holds `rf.mu.Lock()` across a blocking network RPC?**
  It stalls all other goroutines on that node (incoming RPCs, timers, shutdown) and risks distributed deadlocks if two nodes call each other while holding locks. State must be snapshotted/updated under lock, unlocked *before* I/O, and re-locked to process replies.
- **Why is `time.After(...)` inside a `for { select { ... } }` loop problematic, and what is the fix?**
  It allocates a new timer on every iteration before the previous one expires. Using a single `time.NewTimer` with `defer timer.Stop()` and `timer.Reset(...)` avoids timer churn.
- **Why must `NewRaft` initialize `votedFor: -1` and `log: []LogEntries{{Term: 0}}`?**
  `0` is a valid node ID, so `votedFor` cannot default to `0`. A dummy entry at index `0` avoids `len(rf.log) - 1 == -1` panics and aligns 1-based Raft log indexing.
- **How do we decouple `Raft` from the network for both in-memory tests and real TCP/RPC?**
  Using a Go `interface` (`Transport`) exposing `SendRequestVote` and `SendAppendEntries`.
- **In parallel `startElection()` vote goroutines, how do we prevent a data race on `votes` and a double transition to `Leader`?**
  Acquire `rf.mu.Lock()`, verify `rf.role == Candidate && rf.currentTerm == args.Term`, increment `votes`, and transition `rf.role = Leader` once `votes > len(rf.peers)/2` so subsequent goroutines see `rf.role != Candidate` and exit.

### 3. Leader Election & Terms
- **What happens if all nodes boot with a fixed `150ms` election timeout?**
  They all become Candidates simultaneously, vote for themselves, and enter a **split-vote livelock**. Randomizing election timeouts (e.g., `150ms–300ms`) breaks the symmetry.
- **Under what conditions does a node grant a vote in `RequestVote`?**
  Only if `args.Term >= rf.currentTerm`, `(rf.votedFor == -1 || rf.votedFor == args.CandidateId)` (idempotent for retries), and the candidate's log is at least as up-to-date.
- **When should a Follower reset its election timer on `RequestVote`?**
  Only when it **grants** the vote (`VoteGranted == true`), not when it rejects, so a stale candidate cannot starve a real election.
- **What happens if a Candidate steps down to `Follower` and then receives a delayed `VoteGranted` reply?**
  Without re-checking `rf.role == Candidate && rf.currentTerm == args.Term` under lock, it would count a stale vote and promote itself to `Leader`, causing split brain.

### 4. Log Replication & Consistency
- **Why does `AppendEntries` include `PrevLogIndex` and `PrevLogTerm`?**
  To enforce Raft's **Log Matching** property—verifying the follower's log agrees with the leader's up to `PrevLogIndex` before appending.
- **What happens when `PrevLogIndex`/`PrevLogTerm` fails?**
  The follower replies `Success = false`. The leader decrements `nextIndex[peer]` until it finds the convergence point, and the follower drops conflicting entries from that point forward.
- **Why must `AppendEntries` only truncate on a term conflict and clamp `commitIndex`?**
  Unconditionally slicing `rf.log[:PrevLogIndex+1]` would erase valid entries on delayed/shorter RPCs. Setting `commitIndex = args.LeaderCommit` directly could move `commitIndex` backward or past `len(rf.log)-1`.
- **Should `lastHeartbeat` be reset on `AppendEntries` even if `PrevLogIndex` mismatches?**
  Yes—a mismatch means the follower is lagging, not that the leader is dead. Resetting `lastHeartbeat` prevents the follower's election timer from firing mid-backtrack and interrupting log repair.

### 5. Safety & Commit Rules
- **How does Raft compare two logs to decide which is more up-to-date?**
  Compare `LastLogTerm` first (higher term wins); if equal, compare `LastLogIndex` (`>=` wins so identical logs can still elect a leader).
- **Why can't a Leader commit an old-term entry directly by counting replicas (Figure 8)?**
  A node with a higher-term entry at that index could still win a future election and overwrite it. Replicating a current-term entry to a majority first prevents that.

### 6. RPC, Persistence & Testing
- **What does `go test -race ./...` detect?**
  Runtime data races (concurrent accesses to the same memory location with at least one write and no synchronization).
- **What happens if `currentTerm`, `votedFor`, and `log` aren't persisted before replying to RPCs?**
  A node that crashes and reboots could forget `votedFor` and vote for a second candidate in the same term, enabling two leaders in one term.

---

## Running Tests

```bash
go test -race -v ./...
```
