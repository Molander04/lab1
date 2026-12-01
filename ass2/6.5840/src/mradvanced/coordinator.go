package mradvanced

import (
	"fmt"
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

type attempt struct {
	ID                  uint64
	WorkerID, RequestID string
	Address             string
}

type task struct {
	attempts []attempt
	winner   uint64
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
	nextAttempt uint64
	persistErr  error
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

// GetTask persists assignments before returning them. A repeated request
// returns its original assignment after a lost response or coordinator restart.
func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.persistErr != nil {
		return c.persistErr
	}
	reply.Type = WaitTask
	reply.NMap = len(c.files)
	reply.NReduce = c.nReduce
	if args.WorkerID == "" || args.RequestID == "" || args.Address == "" {
		return fmt.Errorf("worker ID, request ID, and address are required")
	}
	for phase, tasks := range [][]task{c.mapTasks, c.reduceTasks} {
		for i, t := range tasks {
			for _, a := range t.attempts {
				if a.WorkerID == args.WorkerID && a.RequestID == args.RequestID {
					reply.Type = TaskType(phase)
					reply.ID = i
					reply.AttemptID = a.ID
					if reply.Type == MapTask {
						if err := c.setMapInput(reply, i); err != nil {
							return err
						}
					} else if reply.Type == ReduceTask {
						reply.MapOutputs = c.mapOutputs()
					}
					return nil
				}
			}
		}
	}
	var tasks []task
	if c.mapsDone < len(c.mapTasks) {
		tasks = c.mapTasks
		reply.Type = MapTask
	} else if c.reducesDone < len(c.reduceTasks) {
		tasks = c.reduceTasks
		reply.Type = ReduceTask
	} else {
		reply.Type = ExitTask
		return nil
	}
	// Both ordinary and speculative scheduling mutate the chosen task.
	before := append([]task(nil), tasks...)
	id := pick(tasks)
	if id < 0 {
		id = pickSpeculative(tasks, time.Now())
	}
	if id < 0 {
		reply.Type = WaitTask
		return nil
	}
	c.nextAttempt++
	tasks[id].attempts = append(append([]attempt(nil), tasks[id].attempts...), attempt{
		ID: c.nextAttempt, WorkerID: args.WorkerID, RequestID: args.RequestID, Address: args.Address,
	})
	if err := c.saveState(); err != nil {
		copy(tasks, before)
		c.nextAttempt--
		c.persistErr = err
		return err
	}
	reply.ID = id
	reply.AttemptID = c.nextAttempt
	if reply.Type == MapTask {
		if err := c.setMapInput(reply, id); err != nil {
			return err
		}
	} else if reply.Type == ReduceTask {
		reply.MapOutputs = c.mapOutputs()
	}
	return nil
}

func (c *Coordinator) setMapInput(reply *GetTaskReply, id int) error {
	reply.File = c.files[id]
	input, err := os.ReadFile(c.files[id])
	if err != nil {
		return fmt.Errorf("read map input %q: %w", c.files[id], err)
	}
	reply.Input = input
	return nil
}

func (c *Coordinator) mapOutputs() []MapOutput {
	outputs := make([]MapOutput, 0, len(c.mapTasks))
	for id, t := range c.mapTasks {
		for _, a := range t.attempts {
			if a.ID == t.winner {
				outputs = append(outputs, MapOutput{MapID: id, AttemptID: a.ID, Address: a.Address})
				break
			}
		}
	}
	return outputs
}

// ReportTask marks a task completed.
func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.persistErr != nil {
		return c.persistErr
	}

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

	if args.ID < 0 || args.ID >= len(tasks) {
		return nil
	}
	t := &tasks[args.ID]
	if t.state == completed {
		return nil
	}
	valid := false
	for _, a := range t.attempts {
		if a.ID == args.AttemptID && a.WorkerID == args.WorkerID {
			valid = true
			break
		}
	}
	if !valid || t.state != inProgress {
		return nil
	}
	old := *t
	t.state = completed
	t.winner = args.AttemptID
	(*completedCount)++
	if err := c.saveState(); err != nil {
		*t = old
		(*completedCount)--
		c.persistErr = err
		return err
	}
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
	l, e := net.Listen("tcp", coordinatorListenAddress())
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

	if _, err := c.loadState(); err != nil {
		log.Fatalf("load coordinator state: %v", err)
	}
	if err := c.saveState(); err != nil {
		log.Fatalf("save coordinator state: %v", err)
	}
	c.server()
	return &c
}
