// Package mradvanced defines the distributed MapReduce scaffold. The basic mr
// package remains independent; both use mr.KeyValue and the existing plugins.
package mradvanced

import "time"

type TaskKind string

const (
	Map    TaskKind = "map"
	Reduce TaskKind = "reduce"
	Wait   TaskKind = "wait"
	Exit   TaskKind = "exit"
)

// AttemptID must be unique across retries, speculation, and coordinator restarts.
type AttemptID string

type MapOutput struct {
	MapID    int
	Attempt  AttemptID
	WorkerID string
	Address  string // worker RPC address reachable by other workers
}

type RequestTaskArgs struct{ WorkerID, Address string }
type TaskReply struct {
	Kind    TaskKind
	ID      int
	Attempt AttemptID
	Input   string
	NReduce int
	// Immutable snapshot of winning map attempts for this reduce generation.
	MapOutputs []MapOutput
	Generation uint64
}
type ProgressArgs struct {
	WorkerID string
	Kind     TaskKind
	ID       int
	Attempt  AttemptID
	// Fraction is in [0,1]; progress should be monotonic within an attempt.
	Fraction float64
}
type ReportArgs struct {
	WorkerID, Address string
	Kind              TaskKind
	ID                int
	Attempt           AttemptID
	Generation        uint64
	// Reduce output bytes must be committed on the coordinator before success.
	Output []byte
}
type ReportReply struct{ Accepted bool }
type FetchArgs struct {
	MapID, ReduceID int
	Attempt         AttemptID
}
type FetchReply struct{ Data []byte }
type FetchFailureArgs struct {
	MapID    int
	Attempt  AttemptID
	WorkerID string
}
type Empty struct{}

const TaskTimeout = 10 * time.Second
