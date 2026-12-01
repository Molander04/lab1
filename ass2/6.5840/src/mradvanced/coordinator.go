package mradvanced

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

const taskTimeout = 10 * time.Second

type taskState int

const (
	idle taskState = iota
	inProgress
	completed
)

type task struct {
	state    taskState
	started  time.Time
	progress float64 // 2.3: latest reported progress (0.0-1.0)
	copied   bool    // 2.3: a speculative copy handed out
}

type Coordinator struct {
	mu          sync.Mutex
	files       []string
	nReduce     int
	mapTasks    []task
	reduceTasks []task
	mapsDone    int
	reducesDone int
}

// available reports whether t can be handed to a worker.
func (t *task) available() bool {
	return t.state == idle ||
		(t.state == inProgress && time.Since(t.started) >= taskTimeout)
}

// pick claims an available task and returns its index, or -1.
func pick(tasks []task) int {
	for i := range tasks {
		if tasks[i].available() {
			tasks[i].state = inProgress
			tasks[i].started = time.Now()
			return i
		}
	}
	return -1
}

// GetTask hands the worker a map, reduce, wait or exit task.
func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	reply.Type = WaitTask
	reply.NMap = len(c.files)
	reply.NReduce = c.nReduce

	if c.mapsDone < len(c.mapTasks) {
		if id := pick(c.mapTasks); id >= 0 {
			reply.Type = MapTask
			reply.ID = id
			reply.File = c.files[id]
		}
		// 2.3: nothing new to hand out, so maybe copy a slow map task
		if reply.Type == WaitTask {
			if id := pickSpeculative(c.mapTasks, time.Now()); id >= 0 {
				reply.Type = MapTask
				reply.ID = id
				reply.File = c.files[id]
			}
		}
		return nil
	}

	if c.reducesDone < len(c.reduceTasks) {
		if id := pick(c.reduceTasks); id >= 0 {
			reply.Type = ReduceTask
			reply.ID = id
		}
		// 2.3: nothing new to hand out, so maybe copy a slow reduce task
		if reply.Type == WaitTask {
			if id := pickSpeculative(c.reduceTasks, time.Now()); id >= 0 {
				reply.Type = ReduceTask
				reply.ID = id
			}
		}
		return nil
	}

	reply.Type = ExitTask
	return nil
}

// ReportTask marks a task completed.
func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	var tasks []task
	var completedCount *int
	switch args.Type {
	case MapTask:
		tasks = c.mapTasks
		completedCount = &c.mapsDone
	case ReduceTask:
		if c.mapsDone != len(c.mapTasks) {
			return nil
		}
		tasks = c.reduceTasks
		completedCount = &c.reducesDone
	default:
		return nil
	}

	if args.ID < 0 || args.ID >= len(tasks) || tasks[args.ID].state != inProgress {
		return nil
	}

	tasks[args.ID].state = completed
	(*completedCount)++
	return nil
}

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.mapsDone == len(c.mapTasks) &&
		c.reducesDone == len(c.reduceTasks)
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{
		files:       append([]string(nil), files...),
		nReduce:     nReduce,
		mapTasks:    make([]task, len(files)),
		reduceTasks: make([]task, nReduce),
	}

	c.server()
	return &c
}
