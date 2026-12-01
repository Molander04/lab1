package mradvanced

//
// RPC definitions.
//
// remember to capitalize all names.
//

import (
	"os"
	"strconv"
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
}

type GetTaskReply struct {
	Type      TaskType
	AttemptID uint64
	ID        int    // map task number or reduce bucket number
	File      string // input file (map only)
	NMap      int    // number of map tasks
	NReduce   int    // number of reduce tasks
}

type ReportTaskArgs struct {
	WorkerID  string
	AttemptID uint64
	Type      TaskType
	ID        int
}

type ReportTaskReply struct{}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
