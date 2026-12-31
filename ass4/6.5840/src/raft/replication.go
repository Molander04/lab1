package raft

// OWNER: MR Ghost

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. even if the Raft instance has been killed,
// this function should return gracefully.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := false

	// TODO MR Ghost (2B)

	return index, term, isLeader
}

// Set up leader state after winning an election and start heartbeating at
// once. Called by startElection() in election.go. Caller holds rf.mu.
func (rf *Raft) becomeLeader() {
	// TODO MR Ghost (2A; nextIndex/matchIndex are 2B)
}

// Send heartbeats while still leader of term. At most 10 per second per peer.
func (rf *Raft) heartbeatLoop(term int) {
	// TODO MR Ghost (2A)
}

// Send one peer what it is missing: AppendEntries, or a snapshot if
// nextIndex[server] <= baseIndex. Then handle the reply.
func (rf *Raft) replicateTo(server int) {
	// TODO MR Ghost (2A empty heartbeat, 2B entries, 2C fast backup, 2D snapshot)
}

// Move commitIndex to the highest majority-replicated index whose entry is
// from currentTerm (section 5.4.2), then signal applyCond. Caller holds rf.mu.
func (rf *Raft) advanceCommitIndex() {
	// TODO MR Ghost (2B)
}
