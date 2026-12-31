package raft

// OWNER: Lucy

// Long-running goroutine, the only place that sends on applyCh. Waits on
// applyCond, then delivers new entries (2B) or a pending snapshot (2D) in order.
//
// Never send on applyCh while holding rf.mu: the tester calls Snapshot() from
// the goroutine that reads applyCh, so that deadlocks.
func (rf *Raft) applier() {
	// TODO Lucy (2B, 2D)
}
