package mradvanced

//
// RPC definitions.
//
// remember to capitalize all names.
//

import (
	"os"
)

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// TaskType tells a worker what to do with a reply.
type TaskType int

const (
	MapTask    TaskType = iota // run map on File
	ReduceTask                 // run reduce on bucket ID
	WaitTask                   // nothing available yet; ask again later
	ExitTask                   // job finished; worker should exit
)

type GetTaskArgs struct {
	WorkerID  string
	RequestID string
	Address   string
}

type GetTaskReply struct {
	Type       TaskType
	AttemptID  uint64
	ID         int    // map task number or reduce bucket number
	File       string // input file (map only)
	Input      []byte // input contents for workers without a shared filesystem
	NMap       int    // number of map tasks
	NReduce    int    // number of reduce tasks
	MapOutputs []MapOutput
}

type MapOutput struct {
	MapID     int
	AttemptID uint64
	Address   string
}

type ReportTaskArgs struct {
	WorkerID  string
	AttemptID uint64
	Type      TaskType
	ID        int
}

type ReportTaskReply struct{}

func coordinatorAddress() string {
	if address := os.Getenv("MR_COORDINATOR_ADDR"); address != "" {
		return address
	}
	return "127.0.0.1:1234"
}

func coordinatorListenAddress() string {
	if address := os.Getenv("MR_COORDINATOR_LISTEN"); address != "" {
		return address
	}
	return ":1234"
}
