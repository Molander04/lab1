package raft

// OWNER: Lucy

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// TODO Lucy (2D)
}

// InstallSnapshot RPC handler (follower side). MR Ghost sends these from
// replicateTo().
func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	// TODO Lucy (2D)
}
