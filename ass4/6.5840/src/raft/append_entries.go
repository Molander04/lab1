package raft

// OWNER: Shakespeare

// AppendEntries RPC handler (follower side).
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	// TODO Shakespeare
	// 2A: term check, step down if needed, reset the election timer
	// 2B: PrevLog check, delete conflicting entries, append, move commitIndex
	// 2C: fill in XTerm/XIndex/XLen when the PrevLog check fails
	// 2D: cope with PrevLogIndex < baseIndex
}
