package raft

import (
	"math/rand"
	"time"
)

// OWNER: Shakespeare

// Pick a new random electionDeadline. Caller holds rf.mu.
func (rf *Raft) resetElectionTimer() {
	// TODO Shakespeare (2A)
}

// Step down to follower, adopting term if it is newer (which also clears
// votedFor and needs a persist()). Every RPC handler and every reply handler
// calls this when it sees a higher term. Caller holds rf.mu.
func (rf *Raft) becomeFollower(term int) {
	// TODO Shakespeare (2A)
}

// Become candidate, vote for self, and send RequestVote to all peers in
// parallel. On a majority, call rf.becomeLeader() (replication.go).
func (rf *Raft) startElection() {
	// TODO Shakespeare (2A)
}

// RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// TODO Shakespeare (2A; the log up-to-date check of section 5.4.1 is 2B)
}

func (rf *Raft) ticker() {
	for rf.killed() == false {

		// TODO Shakespeare (2A)
		// Check if a leader election should be started.

		// pause for a random amount of time between 50 and 350
		// milliseconds.
		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}
