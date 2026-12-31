package raft

// SHARED FILE. Always go through these helpers instead of indexing rf.log
// directly: once 2D trims the log, slice positions and Raft indices differ.
// The caller must hold rf.mu for all of them.
//
// rf.log[0] is a placeholder for the entry just before the log starts. Its
// index is rf.baseIndex and its Term is that entry's term. With no snapshot
// both are 0; after a snapshot they are lastIncludedIndex/lastIncludedTerm.

type LogEntry struct {
	Term    int
	Command interface{}
}

// index of the last entry (baseIndex if there are no entries)
func (rf *Raft) lastLogIndex() int {
	return rf.baseIndex + len(rf.log) - 1
}

func (rf *Raft) lastLogTerm() int {
	return rf.log[len(rf.log)-1].Term
}

// term of the entry at index; needs baseIndex <= index <= lastLogIndex()
func (rf *Raft) termAt(index int) int {
	return rf.log[index-rf.baseIndex].Term
}

// entry at index; needs baseIndex < index <= lastLogIndex()
func (rf *Raft) entryAt(index int) LogEntry {
	return rf.log[index-rf.baseIndex]
}

// copy of the entries from index onwards; needs index > baseIndex.
// It is a copy so that RPC arguments never share memory with rf.log.
func (rf *Raft) entriesFrom(index int) []LogEntry {
	return append([]LogEntry(nil), rf.log[index-rf.baseIndex:]...)
}
